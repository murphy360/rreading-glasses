package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Khan/genqlient/graphql"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/parser"
	"github.com/graphql-go/graphql/language/source"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeHCWorks is a fake Hardcover for search warming. Work w has primary
// author 100+w and two editions: 1000+w (its best) and 2000+w. Every HTTP
// request is logged as the top-level fields it held, with their id counts.
type fakeHCWorks struct {
	t         *testing.T
	hits      []int64
	failWorks atomic.Bool // Leave GetWorks fields out of the response.

	mu       sync.Mutex
	requests [][]string
}

func hcWorkJSON(w int64) string {
	contrib := fmt.Sprintf(`[{"contribution": null, "author": {"id": %d, "name": "Author %d", "slug": "a-%d", "bio": "", "cached_image": null}}]`, 100+w, w, w)
	return fmt.Sprintf(`"id": %d, "title": "Work %d", "subtitle": "", "description": "About work %d.",
		"release_date": "2020-01-01", "cached_tags": [{"tag": "Fiction"}], "cached_image": "https://example.com/%d.jpg",
		"slug": "work-%d", "state": "normalized", "canonical_id": null, "book_series": [], "rating": 4.2, "ratings_count": 10,
		"contributions": %s, "default_cover_edition": {"id": %d, "contributions": %s}, "fallback": [{"id": %d}]`,
		w, w, w, w, w, contrib, 1000+w, contrib, 2000+w)
}

func hcWorkEditionJSON(w, e int64, format string) string {
	return fmt.Sprintf(`{"id": %d, "title": "Work %d", "subtitle": "", "asin": "", "isbn_13": "", "edition_format": %q,
		"reading_format_id": 2, "pages": 0, "audio_seconds": 3600, "language": {"code3": "eng"}, "publisher": {"name": "Pub"},
		"release_date": "2020-01-01", "physical_format": "", "physical_information": "", "edition_information": "",
		"users_read_count": 1, "book_id": %d, "score": 5,
		"contributions": [{"contribution": null, "author": {"id": %d, "name": "Author %d"}}]}`,
		e, w, format, w, 100+w, w)
}

func hcWorkWithEditionsJSON(w int64) string {
	return "{" + hcWorkJSON(w) + `, "editions": [` + hcWorkEditionJSON(w, 1000+w, "Audible Audio") + "," +
		hcWorkEditionJSON(w, 2000+w, "Paperback") + "]}"
}

func (f *fakeHCWorks) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Query     string         `json:"query"`
		Variables map[string]any `json:"variables"`
	}
	require.NoError(f.t, json.NewDecoder(r.Body).Decode(&req))
	doc, err := parser.Parse(parser.ParseParams{Source: source.NewSource(&source.Source{Body: []byte(req.Query)})})
	require.NoError(f.t, err)

	logged := []string{}
	data := map[string]json.RawMessage{}
	for _, def := range doc.Definitions {
		op, ok := def.(*ast.OperationDefinition)
		if !ok {
			continue
		}
		for _, sel := range op.SelectionSet.Selections {
			field := sel.(*ast.Field)
			key, prefix := field.Name.Value, ""
			if field.Alias != nil {
				key, prefix = field.Alias.Value, field.Alias.Value+"_"
			}
			v := func(name string) any { return req.Variables[prefix+name] }

			name := field.Name.Value
			if name == "books" && selectsField(field, "editions") {
				name = "works" // GetWorks; GetSearchHits selects no editions.
			}
			ids, _ := v("ids").([]any)
			if ids != nil {
				name = fmt.Sprintf("%s[%d]", name, len(ids))
			}
			logged = append(logged, name)

			if strings.HasPrefix(name, "works") && f.failWorks.Load() {
				continue // Strict errors fail the query.
			}
			data[key] = json.RawMessage(f.respond(field.Name.Value, ids, v))
		}
	}

	f.mu.Lock()
	f.requests = append(f.requests, logged)
	f.mu.Unlock()

	_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
}

// selectsField says whether a field selects a child field directly.
func selectsField(field *ast.Field, name string) bool {
	if field.SelectionSet == nil {
		return false
	}
	return slices.ContainsFunc(field.SelectionSet.Selections, func(s ast.Selection) bool {
		f, ok := s.(*ast.Field)
		return ok && f.Name.Value == name
	})
}

func (f *fakeHCWorks) respond(field string, ids []any, v func(string) any) string {
	switch field {
	case "search":
		out, _ := json.Marshal(map[string]any{"ids": f.hits})
		return string(out)
	case "books":
		// GetSearchHits and GetWorks: extra fields are ignored.
		books := []string{}
		for _, id := range ids {
			books = append(books, hcWorkWithEditionsJSON(int64(id.(float64))))
		}
		return "[" + strings.Join(books, ",") + "]"
	case "books_by_pk":
		return hcWorkWithEditionsJSON(int64(v("bookID").(float64)))
	case "editions_by_pk":
		e := int64(v("editionID").(float64))
		w := e % 1000
		return strings.TrimSuffix(hcWorkEditionJSON(w, e, "Audible Audio"), "}") + `, "book": {` + hcWorkJSON(w) + "}}"
	default:
		return `null` // Authors and anything else: not found.
	}
}

// fieldsSent counts the top-level fields of each kind sent so far, and the
// requests that held at least one.
func (f *fakeHCWorks) fieldsSent(prefix string) (fields, requests int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, r := range f.requests {
		n := 0
		for _, field := range r {
			if strings.HasPrefix(field, prefix) {
				n++
			}
		}
		fields += n
		if n > 0 {
			requests++
		}
	}
	return fields, requests
}

// noWorkBatches hides a getter's getWorks, as the code before warming had.
type noWorkBatches struct{ getter }

// bookshelfLookup does what Bookshelf does for a book lookup: one search,
// then every hit's author, then every hit's work, one after the other. It
// calls searched once the search answered, and returns each work's body.
func bookshelfLookup(t *testing.T, mux http.Handler, term string, searched func()) map[int64]string {
	t.Helper()
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/search?q="+term, nil))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var hits []SearchResource
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &hits))
	require.NotEmpty(t, hits)
	searched()

	for _, hit := range hits {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/author/%d", hit.Author.ID), nil))
		// This fake Hardcover has no authors: a 404, cached.
		require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
	}

	works := map[int64]string{}
	for _, hit := range hits {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/work/%d", hit.WorkID), nil))
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		works[hit.WorkID] = rec.Body.String()
	}
	return works
}

func newWarmTestServer(t *testing.T, fake *fakeHCWorks, warm bool) http.Handler {
	t.Helper()
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	gql, err := NewBatchedGraphQLClient(srv.URL, srv.Client(), 20*time.Millisecond, 8, prometheus.NewRegistry(),
		WithStrictErrors(), WithLanes(20*time.Second))
	require.NoError(t, err)

	cache := newMemoryCache()
	hc, err := NewHardcoverGetter(cache, gql)
	require.NoError(t, err)
	var g getter = hc
	if !warm {
		g = noWorkBatches{hc}
	}
	ctrl, err := NewController(cache, g, nil, nil)
	require.NoError(t, err)
	ctrl.searchNewAuthors = 10 // Every hit's author, so both servers answer the same works.
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go ctrl.Run(ctx)

	return NewMux(NewHandler(ctrl), prometheus.NewRegistry())
}

// TestSearchWarmsWorks is the acceptance test for search warming
// (murphy360/tome#224). Before it, each of a search's 10 hits cost Bookshelf
// a GetWork and then a GetEdition request when it looked the work up: 20
// requests one after the other, each waiting for the batched client's flush
// (a second on Hardcover). Now the search loads the 10 works in two queries
// of 8 and 2, and the 10 authors, sent together in batches of 8, and every
// lookup is a cache hit.
func TestSearchWarmsWorks(t *testing.T) {
	t.Parallel()
	hits := []int64{11, 12, 13, 14, 15, 16, 17, 18, 19, 20}

	before := &fakeHCWorks{t: t, hits: hits}
	want := bookshelfLookup(t, newWarmTestServer(t, before, false), "herbert", func() {})
	byPK, byPKRequests := before.fieldsSent("books_by_pk")
	editions, _ := before.fieldsSent("editions_by_pk")
	assert.Equal(t, 10, byPK, "before: a GetWork per hit")
	assert.Equal(t, 10, byPKRequests, "before: one request per lookup")
	assert.Equal(t, 10, editions, "before: and a GetEdition per hit")

	after := &fakeHCWorks{t: t, hits: hits}
	authorsBySearch := 0
	got := bookshelfLookup(t, newWarmTestServer(t, after, true), "herbert", func() {
		authorsBySearch, _ = after.fieldsSent("authors_by_pk")
	})
	assert.Equal(t, want, got, "the same works either way")
	assert.Equal(t, 10, authorsBySearch, "the search loaded every hit's author")
	authors, _ := after.fieldsSent("authors_by_pk")
	assert.Equal(t, 10, authors, "and the author lookups that followed came from the cache")

	works, _ := after.fieldsSent("works")
	assert.Equal(t, 2, works, "10 works in 2 queries")
	after.mu.Lock()
	sent := slices.Concat(after.requests...)
	assert.True(t, slices.Contains(sent, "works[8]") && slices.Contains(sent, "works[2]"),
		"8 works to a query: %v", after.requests)
	assert.LessOrEqual(t, len(after.requests), 4,
		"the search, its hits, and its works and authors in batches of 8: %v", after.requests)
	after.mu.Unlock()
	byPK, _ = after.fieldsSent("books_by_pk")
	editions, _ = after.fieldsSent("editions_by_pk")
	assert.Zero(t, byPK, "every lookup came from the cache")
	assert.Zero(t, editions)

	t.Run("a failed warm falls back to the lookups", func(t *testing.T) {
		t.Parallel()
		failing := &fakeHCWorks{t: t, hits: hits}
		failing.failWorks.Store(true)
		got := bookshelfLookup(t, newWarmTestServer(t, failing, true), "herbert", func() {})
		assert.Equal(t, want, got)
		byPK, _ := failing.fieldsSent("books_by_pk")
		assert.Equal(t, 10, byPK, "each lookup loaded its own work")
	})
}

// TestWarmWorksSkipsCachedAndCanonical checks which hits are warmed: every
// hit's author, and the works not already cached, except a work that points
// at a canonical work, which is left for GetWork, which follows the link.
func TestWarmWorksSkipsCachedAndCanonical(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	asked := [][]int64{}
	lanes := []Lane{}
	authors := map[int64]Lane{}
	gql := ctxFuncClient(func(ctx context.Context, op string, vars any) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		switch op {
		case "Search":
			return `{"search": {"ids": [1, 2, 3]}}`, nil
		case "GetSearchHits":
			return `{"books": [` + searchHitJSON(1, 0, 1001, 101) + `,` + searchHitJSON(2, 0, 1002, 102) + `,` +
				searchHitJSON(3, 0, 1003, 103) + `]}`, nil
		case "GetAuthorEditions":
			b, _ := json.Marshal(vars)
			var v struct {
				ID int64 `json:"id"`
			}
			_ = json.Unmarshal(b, &v)
			authors[v.ID] = laneOf(ctx)
			return `{"authors_by_pk": null}`, nil
		case "GetWorks":
			lanes = append(lanes, laneOf(ctx))
			b, _ := json.Marshal(vars)
			var v struct {
				IDs []int64 `json:"ids"`
			}
			_ = json.Unmarshal(b, &v)
			asked = append(asked, v.IDs)
			// 3 points at a canonical work.
			return `{"books": [` + hcWorkWithEditionsJSON(2) + `,` +
				strings.Replace(hcWorkWithEditionsJSON(3), `"canonical_id": null`, `"canonical_id": 30`, 1) + `]}`, nil
		}
		return "", fmt.Errorf("unexpected %s", op)
	})

	cache := newMemoryCache()
	cached, _ := json.Marshal(workResource{ForeignID: 1, BestBookID: 1001, Authors: []AuthorResource{{ForeignID: 101}}})
	cache.Set(t.Context(), WorkKey(1), cached, time.Hour)

	g, err := NewHardcoverGetter(cache, gql)
	require.NoError(t, err)
	ctrl, err := NewController(cache, g, nil, nil)
	require.NoError(t, err)
	go ctrl.Run(t.Context())

	_, err = ctrl.Search(WithLane(t.Context(), LaneInteractive), "dune")
	require.NoError(t, err)

	mu.Lock()
	assert.Equal(t, [][]int64{{2, 3}}, asked, "work 1 was cached")
	assert.Equal(t, []Lane{LaneInteractive}, lanes, "in the search's lane")
	assert.Equal(t, map[int64]Lane{101: LaneInteractive, 102: LaneInteractive, 103: LaneInteractive}, authors,
		"every hit's author, cached work or not, in the search's lane")
	mu.Unlock()

	_, ttl, ok := cache.GetWithTTL(t.Context(), WorkKey(2))
	assert.True(t, ok && ttl > 0, "work 2 is warm")
	_, _, ok = cache.GetWithTTL(t.Context(), WorkKey(3))
	assert.False(t, ok, "work 3 is left for GetWork")
}

// ctxFuncClient answers GraphQL requests with a function that sees the
// request's context.
type ctxFuncClient func(ctx context.Context, op string, vars any) (string, error)

func (f ctxFuncClient) MakeRequest(ctx context.Context, req *graphql.Request, resp *graphql.Response) error {
	data, err := f(ctx, req.OpName, req.Variables)
	if err != nil {
		return err
	}
	return json.Unmarshal([]byte(data), resp.Data)
}

// TestSearchWarmsFewNewAuthors checks that a search warms only the first
// searchNewAuthors uncached authors, in hit order, and leaves out the hits of
// the others; a cached author is always kept (murphy360/tome#226).
func TestSearchWarmsFewNewAuthors(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	loaded := []int64{}
	gql := ctxFuncClient(func(ctx context.Context, op string, vars any) (string, error) {
		switch op {
		case "Search":
			return `{"search": {"ids": [1, 2, 3, 4]}}`, nil
		case "GetSearchHits":
			// Authors 101, 102 and 103 are new; 104 is cached.
			return `{"books": [` + searchHitJSON(1, 0, 1001, 101) + `,` + searchHitJSON(2, 0, 1002, 102) + `,` +
				searchHitJSON(3, 0, 1003, 103) + `,` + searchHitJSON(4, 0, 1004, 104) + `]}`, nil
		case "GetAuthorEditions":
			b, _ := json.Marshal(vars)
			var v struct {
				ID int64 `json:"id"`
			}
			_ = json.Unmarshal(b, &v)
			mu.Lock()
			loaded = append(loaded, v.ID)
			mu.Unlock()
			return `{"authors_by_pk": null}`, nil
		case "GetWorks":
			return `{"books": []}`, nil
		}
		return "", fmt.Errorf("unexpected %s", op)
	})

	cache := newMemoryCache()
	cache.Set(t.Context(), AuthorKey(104), _missing, time.Hour)
	g, err := NewHardcoverGetter(cache, gql)
	require.NoError(t, err)
	ctrl, err := NewController(cache, g, nil, nil)
	require.NoError(t, err)
	ctrl.searchNewAuthors = 2
	go ctrl.Run(t.Context())

	results, err := ctrl.Search(WithLane(t.Context(), LaneInteractive), "dune")
	require.NoError(t, err)
	works := []int64{}
	for _, r := range results {
		works = append(works, r.WorkID)
	}
	assert.Equal(t, []int64{1, 2, 4}, works, "author 103 was not warmed")
	mu.Lock()
	slices.Sort(loaded)
	assert.Equal(t, []int64{101, 102}, loaded, "only the first two new authors were loaded")
	mu.Unlock()
}

// TestSearchLeavesOutHitsWhoseAuthorIsLoading checks that a search answers
// once its authors' wait is over, without the hits whose author is still
// loading or failed to load, so a client never asks for one of them
// (murphy360/tome#226). If no author loaded in time, it answers with every hit.
func TestSearchLeavesOutHitsWhoseAuthorIsLoading(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name string
		slow map[int64]bool
		fail map[int64]bool
		want []int64
	}{
		{name: "one author slow", slow: map[int64]bool{102: true}, want: []int64{1, 3}},
		{name: "one author refused", fail: map[int64]bool{102: true}, want: []int64{1, 3}},
		{name: "every author slow", slow: map[int64]bool{101: true, 102: true}, want: []int64{1, 2, 3}},
		{name: "none slow", slow: map[int64]bool{}, want: []int64{1, 2, 3}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			gql := ctxFuncClient(func(ctx context.Context, op string, vars any) (string, error) {
				switch op {
				case "Search":
					return `{"search": {"ids": [1, 2, 3]}}`, nil
				case "GetSearchHits":
					// Hits 1 and 3 are by author 101, hit 2 by author 102.
					return `{"books": [` + searchHitJSON(1, 0, 1001, 101) + `,` + searchHitJSON(2, 0, 1002, 102) + `,` +
						searchHitJSON(3, 0, 1003, 101) + `]}`, nil
				case "GetAuthorEditions":
					b, _ := json.Marshal(vars)
					var v struct {
						ID int64 `json:"id"`
					}
					_ = json.Unmarshal(b, &v)
					if tc.fail[v.ID] {
						return "", errors.New("429 Too Many Requests")
					}
					if tc.slow[v.ID] {
						select {
						case <-release:
						case <-ctx.Done():
							return "", ctx.Err()
						}
					}
					return `{"authors_by_pk": null}`, nil
				case "GetWorks":
					return `{"books": []}`, nil
				}
				return "", fmt.Errorf("unexpected %s", op)
			})

			cache := newMemoryCache()
			g, err := NewHardcoverGetter(cache, gql)
			require.NoError(t, err)
			ctrl, err := NewController(cache, g, nil, nil)
			require.NoError(t, err)
			ctrl.searchAuthorWait = 200 * time.Millisecond
			go ctrl.Run(t.Context())

			start := time.Now()
			results, err := ctrl.Search(WithLane(t.Context(), LaneInteractive), "dune")
			require.NoError(t, err)
			assert.Less(t, time.Since(start), 5*time.Second, "the search did not wait for the slow author")
			works := []int64{}
			for _, r := range results {
				works = append(works, r.WorkID)
			}
			assert.Equal(t, tc.want, works)
		})
	}
}
