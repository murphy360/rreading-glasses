package internal

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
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

// Recorded-style Hardcover responses. Ray Porter (1001) narrates; Andy Weir
// (2001) writes and, on one edition, narrates too.

const _hcRayPorter = `{"id": 1001, "name": "Ray Porter", "slug": "ray-porter"}`

func hcNarratedEdition(id, bookID int64, title, date, role, authorName string, authorID int64) string {
	release := "null"
	if date != "" {
		release = `"` + date + `"`
	}
	return fmt.Sprintf(`{
	  "id": %d, "title": %q, "subtitle": null, "asin": "B0TEST%04d", "isbn_13": null,
	  "edition_format": "Audible Audio", "audio_seconds": 58000, "release_date": %s,
	  "language": {"code3": "eng"}, "book_id": %d,
	  "narrator": [{"contribution": %q, "author": %s}],
	  "book": {"id": %d, "title": %q, "contributions": [
	    {"contribution": null, "author": {"id": %d, "name": %q}}
	  ]}
	}`, id, title, id%10000, release, bookID, role, _hcRayPorter, bookID, title, authorID, authorName)
}

const _hcEdition = `{
  "id": 30000001, "title": "Project Hail Mary", "subtitle": null, "asin": "B08G9PRS1K",
  "isbn_13": null, "edition_format": "Audible Audio", "pages": null, "audio_seconds": 58000,
  "language": {"code3": "eng"}, "publisher": {"name": "Audible Studios"},
  "release_date": "2021-05-04", "physical_format": null, "physical_information": null,
  "edition_information": null, "users_read_count": 10, "book_id": 9001, "score": 100,
  "contributions": [
    {"contribution": null, "author": {"id": 2001, "name": "Andy Weir"}},
    {"contribution": "Narrator", "author": {"id": 1001, "name": "Ray Porter"}},
    {"contribution": "narrator", "author": {"id": 1001, "name": "Ray Porter"}},
    {"contribution": "Translator", "author": {"id": 4001, "name": "Someone Else"}},
    {"contribution": "Author/Narrator", "author": {"id": 2001, "name": "Andy Weir"}}
  ],
  "book": {
    "id": 9001, "title": "Project Hail Mary", "subtitle": null, "description": "A lone astronaut.",
    "release_date": "2021-05-04", "cached_tags": [], "cached_image": "https://example.com/c.jpg",
    "slug": "project-hail-mary", "state": "normalized", "canonical_id": null, "book_series": [],
    "rating": 4.5, "ratings_count": 1000,
    "contributions": [
      {"contribution": null, "author": {"id": 2001, "name": "Andy Weir", "slug": "andy-weir", "bio": "", "cached_image": ""}}
    ],
    "default_audio_edition": null, "default_physical_edition": null, "default_ebook_edition": null,
    "default_cover_edition": {"id": 30000001, "contributions": [
      {"contribution": null, "author": {"id": 2001, "name": "Andy Weir", "slug": "andy-weir", "bio": "", "cached_image": ""}}
    ]},
    "fallback": [{"id": 30000001}]
  }
}`

// fakeHardcover serves recorded responses for the top-level fields in a
// query. It understands plain and batched queries: batched fields carry an
// alias, and their variables are prefixed with it.
type fakeHardcover struct {
	t        *testing.T
	requests atomic.Int64
	mu       sync.Mutex
	queries  []string

	narrated []string // Ray Porter's editions, in the order Hardcover returns them.
}

func (f *fakeHardcover) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.requests.Add(1)

	var req struct {
		Query     string         `json:"query"`
		Variables map[string]any `json:"variables"`
	}
	require.NoError(f.t, json.NewDecoder(r.Body).Decode(&req))

	f.mu.Lock()
	f.queries = append(f.queries, req.Query)
	f.mu.Unlock()

	doc, err := parser.Parse(parser.ParseParams{Source: source.NewSource(&source.Source{Body: []byte(req.Query)})})
	require.NoError(f.t, err)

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
			data[key] = json.RawMessage(f.respond(field.Name.Value, v))
		}
	}

	_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
}

func (f *fakeHardcover) respond(field string, v func(string) any) string {
	switch field {
	case "editions":
		roles, _ := v("roles").([]any)
		assert.Contains(f.t, roles, "Narrator")
		if v("id") != float64(1001) {
			return `[]`
		}
		limit, offset := int(v("limit").(float64)), int(v("offset").(float64))
		end := min(offset+limit, len(f.narrated))
		if offset >= end {
			return `[]`
		}
		return "[" + strings.Join(f.narrated[offset:end], ",") + "]"
	case "editions_by_pk":
		return _hcEdition
	case "search":
		return `{"ids": [3001, 1002, 1001]}`
	case "authors":
		return `[
		  {"id": 1001, "name": "Ray Porter", "slug": "ray-porter", "contributions": [
		    {"contributable_id": 1}, {"contributable_id": 2}, {"contributable_id": 3}]},
		  {"id": 3001, "name": "Ray Porterfield", "slug": "ray-porterfield", "contributions": []},
		  {"id": 1002, "name": "Ray Porter Jr", "slug": "ray-porter-jr", "contributions": [
		    {"contributable_id": 9}]}
		]`
	default:
		f.t.Errorf("unexpected field %q", field)
		return `null`
	}
}

func newFakeHardcover(t *testing.T) (*fakeHardcover, *httptest.Server) {
	t.Helper()
	f := &fakeHardcover{t: t, narrated: []string{
		hcNarratedEdition(501, 9001, "Project Hail Mary", "2021-05-04", "Narrator", "Andy Weir", 2001),
		hcNarratedEdition(502, 9002, "A Pre-order", "2099-01-01", "reading", "Dennis E. Taylor", 2002),
		hcNarratedEdition(503, 9003, "Undated", "", "Narrator", "Dennis E. Taylor", 2002),
		hcNarratedEdition(504, 9004, "We Are Legion", "2016-09-20", "Author/Narrator", "Dennis E. Taylor", 2002),
	}}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return f, srv
}

func newNarratorGetter(t *testing.T, srv *httptest.Server) *HCGetter {
	t.Helper()
	g, err := NewHardcoverGetter(newMemoryCache(), graphql.NewClient(srv.URL, srv.Client()))
	require.NoError(t, err)
	return g
}

func TestEditionNarrators(t *testing.T) {
	t.Parallel()
	_, srv := newFakeHardcover(t)
	g := newNarratorGetter(t, srv)

	out, workID, authorID, err := g.GetBook(t.Context(), 30000001, nil)
	require.NoError(t, err)
	assert.Equal(t, int64(9001), workID)
	assert.Equal(t, int64(2001), authorID)

	var work workResource
	require.NoError(t, json.Unmarshal(out, &work))
	require.Len(t, work.Books, 1)

	// The primary author stays first and unchanged, so Bookshelf (which reads
	// Contributors.First()) still sees the author. Narrators follow, once
	// each, with "reading" and "author/narrator" included and others skipped.
	assert.Equal(t, []contributorResource{
		{ForeignID: 2001, Role: "Author"},
		{ForeignID: 1001, Role: "Narrator", Name: "Ray Porter"},
		{ForeignID: 2001, Role: "Narrator", Name: "Andy Weir"},
	}, work.Books[0].Contributors)
	assert.Equal(t, int64(2001), work.Authors[0].ForeignID)

	// The author contributor serializes exactly as before.
	raw, err := json.Marshal(work.Books[0].Contributors[0])
	require.NoError(t, err)
	assert.JSONEq(t, `{"ForeignId": 2001, "Role": "Author"}`, string(raw))
}

func TestIsNarratorRole(t *testing.T) {
	t.Parallel()
	for _, role := range []string{"Narrator", "narrator", "Reading", "reading", "Narration", "Reader", "Author/Narrator", "author/narrator", " Narrator "} {
		assert.True(t, isNarratorRole(role), role)
	}
	for _, role := range []string{"", "Author", "Translator", "Illustrator", "Narrated"} {
		assert.False(t, isNarratorRole(role), role)
	}
}

func TestGetNarrator(t *testing.T) {
	t.Parallel()
	_, srv := newFakeHardcover(t)
	g := newNarratorGetter(t, srv)

	n, err := g.GetNarrator(t.Context(), 1001)
	require.NoError(t, err)

	assert.Equal(t, int64(1001), n.ForeignID)
	assert.Equal(t, "Ray Porter", n.Name)
	assert.Equal(t, "https://hardcover.app/authors/ray-porter", n.URL)

	ids := []int64{}
	for _, b := range n.Books {
		ids = append(ids, b.ForeignID)
	}
	// Newest first, the pre-order on top, undated last.
	assert.Equal(t, []int64{502, 501, 504, 503}, ids)

	pre := n.Books[0]
	assert.Equal(t, "2099-01-01", pre.ReleaseDate)
	assert.Equal(t, int64(9002), pre.ForeignWorkID)
	assert.Equal(t, "eng", pre.Language)
	assert.Equal(t, "Audible Audio", pre.Format)
	assert.Equal(t, "reading", pre.Role)
	require.NotNil(t, pre.Author)
	assert.Equal(t, NarratedAuthorResource{ForeignID: 2002, Name: "Dennis E. Taylor"}, *pre.Author)

	assert.Equal(t, "Andy Weir", n.Books[1].Author.Name)
	assert.Empty(t, n.Books[3].ReleaseDate)

	_, err = g.GetNarrator(t.Context(), 999)
	assert.ErrorIs(t, err, errNotFound)
}

func TestGetNarratorPages(t *testing.T) {
	t.Parallel()
	f, srv := newFakeHardcover(t)
	f.narrated = nil
	for i := range _narratorPageSize + 2 {
		date := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, -i).Format(time.DateOnly)
		f.narrated = append(f.narrated, hcNarratedEdition(int64(1000+i), int64(5000+i), fmt.Sprint("Book ", i), date, "Narrator", "Someone", 2002))
	}
	g := newNarratorGetter(t, srv)

	n, err := g.GetNarrator(t.Context(), 1001)
	require.NoError(t, err)
	assert.Len(t, n.Books, _narratorPageSize+2)
	assert.Equal(t, int64(2), f.requests.Load(), "a full page, then a short last page")
	assert.Equal(t, int64(1000), n.Books[0].ForeignID)
}

func TestSearchNarrators(t *testing.T) {
	t.Parallel()
	f, srv := newFakeHardcover(t)
	g := newNarratorGetter(t, srv)

	results, err := g.SearchNarrators(t.Context(), "Ray Porter")
	require.NoError(t, err)
	assert.Equal(t, []NarratorSearchResource{
		{ForeignID: 1001, Name: "Ray Porter", URL: "https://hardcover.app/authors/ray-porter", NarratedCount: 3},
		{ForeignID: 1002, Name: "Ray Porter Jr", URL: "https://hardcover.app/authors/ray-porter-jr", NarratedCount: 1},
	}, results)
	assert.Equal(t, int64(2), f.requests.Load())
	assert.Contains(t, f.queries[0], `query_type: "author"`)

	_, err = g.SearchNarrators(t.Context(), "  ")
	assert.ErrorIs(t, err, errBadRequest)
}

func TestNarratorsBatched(t *testing.T) {
	// The real server sends queries through the batching client, which
	// renames variables and aliases fields. Make sure ours survive that.
	t.Parallel()
	_, srv := newFakeHardcover(t)

	gql, err := NewBatchedGraphQLClient(srv.URL, srv.Client(), 10*time.Millisecond, 10, prometheus.NewRegistry())
	require.NoError(t, err)
	g, err := NewHardcoverGetter(newMemoryCache(), gql)
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Go(func() {
		n, err := g.GetNarrator(ctx, 1001)
		if assert.NoError(t, err) {
			assert.Len(t, n.Books, 4)
			assert.Equal(t, "Ray Porter", n.Name)
		}
	})
	wg.Go(func() {
		results, err := g.SearchNarrators(ctx, "Ray Porter")
		if assert.NoError(t, err) {
			assert.Len(t, results, 2)
		}
	})
	wg.Go(func() {
		out, _, _, err := g.GetBook(ctx, 30000001, nil)
		if assert.NoError(t, err) {
			var work workResource
			require.NoError(t, json.Unmarshal(out, &work))
			assert.Len(t, work.Books[0].Contributors, 3)
		}
	})
	wg.Wait()
}

func TestNarratorEndpoints(t *testing.T) {
	t.Parallel()
	f, srv := newFakeHardcover(t)
	g := newNarratorGetter(t, srv)

	ctrl, err := NewController(newMemoryCache(), g, nil, nil)
	require.NoError(t, err)
	mux := NewMux(NewHandler(ctrl), prometheus.NewRegistry())

	get := func(path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec
	}

	rec := get("/narrator/1001")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var n NarratorResource
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &n))
	assert.Len(t, n.Books, 4)
	assert.Contains(t, rec.Header().Get("Cache-Control"), "s-maxage")

	// Served from the cache the second time.
	before := f.requests.Load()
	rec = get("/narrator/1001")
	require.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, before, f.requests.Load())

	// Not a narrator: 404, and the 404 is cached.
	assert.Equal(t, http.StatusNotFound, get("/narrator/999").Code)
	before = f.requests.Load()
	assert.Equal(t, http.StatusNotFound, get("/narrator/999").Code)
	assert.Equal(t, before, f.requests.Load())

	rec = get("/narrator/search?q=" + url.QueryEscape("Ray Porter"))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var results []NarratorSearchResource
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &results))
	require.Len(t, results, 2)
	assert.Equal(t, int64(1001), results[0].ForeignID)

	before = f.requests.Load()
	assert.Equal(t, http.StatusOK, get("/narrator/search?q=ray%20%20porter").Code, "same lookup, cached")
	assert.Equal(t, before, f.requests.Load())

	assert.Equal(t, http.StatusBadRequest, get("/narrator/search").Code)
	assert.Equal(t, http.StatusBadRequest, get("/narrator/abc").Code)
}

func TestNarratorEndpointsGoodreads(t *testing.T) {
	// The Goodreads build has no narrators: the endpoints say so and nothing
	// else changes.
	t.Parallel()

	ctrl, err := NewController(newMemoryCache(), &GRGetter{}, nil, nil)
	require.NoError(t, err)
	mux := NewMux(NewHandler(ctrl), prometheus.NewRegistry())

	for _, path := range []string{"/narrator/1001", "/narrator/search?q=Ray"} {
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		assert.Equal(t, http.StatusNotImplemented, rec.Code, path)
	}
}
