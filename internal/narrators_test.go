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
	"github.com/blampe/rreading-glasses/hardcover"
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
	return hcNarratedEditionFormat(id, bookID, title, date, role, authorName, authorID, "Audible Audio", 2)
}

func hcNarratedEditionFormat(id, bookID int64, title, date, role, authorName string, authorID int64, format string, readingFormat int64) string {
	release := "null"
	if date != "" {
		release = `"` + date + `"`
	}
	return fmt.Sprintf(`{
	  "id": %d, "title": %q, "subtitle": null, "asin": "B0TEST%04d", "isbn_13": null,
	  "edition_format": %q, "reading_format_id": %d, "audio_seconds": 58000, "release_date": %s,
	  "language": {"code3": "eng"}, "book_id": %d,
	  "narrator": [{"contribution": %q, "author": %s}],
	  "book": {"id": %d, "title": %q, "contributions": [
	    {"contribution": null, "author": {"id": %d, "name": %q}}
	  ]}
	}`, id, title, id%10000, format, readingFormat, release, bookID, role, _hcRayPorter, bookID, title, authorID, authorName)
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

	// The primary author stays first, so Bookshelf (which reads
	// Contributors.First().ForeignId) still sees the author. Narrators follow,
	// once each, with "reading" and "author/narrator" included. Every other
	// credit comes after them (credits.go).
	assert.Equal(t, []contributorResource{
		{ForeignID: 2001, Role: "Author", Name: "Andy Weir"},
		{ForeignID: 1001, Role: "Narrator", Name: "Ray Porter", RoleRaw: "Narrator"},
		{ForeignID: 2001, Role: "Narrator", Name: "Andy Weir", RoleRaw: "Author/Narrator"},
		{ForeignID: 4001, Role: "Translator", Name: "Someone Else", RoleRaw: "Translator"},
	}, work.Books[0].Contributors)
	assert.Equal(t, int64(2001), work.Authors[0].ForeignID)

	// The author contributor keeps its id and role where Bookshelf reads them.
	raw, err := json.Marshal(work.Books[0].Contributors[0])
	require.NoError(t, err)
	assert.JSONEq(t, `{"ForeignId": 2001, "Role": "Author", "Name": "Andy Weir"}`, string(raw))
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

func TestNarratorRoleSpellings(t *testing.T) {
	t.Parallel()
	// Every spelling the query sent before the role table still goes out.
	for _, role := range []string{
		"Narrator", "narrator", "NARRATOR",
		"Reading", "reading",
		"Narration", "narration",
		"Reader", "reader",
		"Author/Narrator", "Author/narrator", "author/narrator",
	} {
		assert.Contains(t, _narratorRoles, role)
	}
	for _, role := range _narratorRoles {
		assert.True(t, isNarratorRole(role), role)
	}
}

func TestIsAudioEdition(t *testing.T) {
	t.Parallel()
	tests := []struct {
		readingFormat int64
		format        string
		want          bool
	}{
		{2, "", true},          // Listened.
		{3, "Paperback", true}, // Both.
		{1, "Audio CD", true},  // Marked Read, but a CD.
		{1, "MP3 CD", true},
		{1, "Audio Cassette", true},
		{4, "eAudiobook", true},
		{0, "Audible Audio", true},
		{1, "Audiobook", true},
		{1, "cd", true},
		{1, "Hardcover", false},
		{4, "Kindle Edition", false},
		{1, "", false},
		{1, "McDonald Press", false}, // "cd" inside a word.
		{1, "Cdrom", false},
		{1, "CD-ROM", false}, // Data, not audio.
		{1, "Abcd Paperback", false},
		{0, "Mass Market Paperback", false},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, isAudioEdition(tt.readingFormat, tt.format), "%d %q", tt.readingFormat, tt.format)
	}
}

func TestHardcoverNarratorsAudioRule(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name          string
		role          string
		readingFormat int64
		format        string
		want          bool
	}{
		{"reader on audio CD marked read", "Reader", 1, "Audio CD", true},
		{"reader on hardcover", "Reader", 1, "Hardcover", false},
		{"reader on listened edition", "reader", 2, "", true},
		{"reading on paperback", "Reading", 1, "Paperback", false},
		{"narration on audiobook", "Narration", 0, "Audiobook", true},
		{"narrator on print", "Narrator", 1, "Hardcover", true},
		{"author/narrator on print", "author/narrator", 1, "Paperback", true},
		{"reader with cd inside a word", "Reader", 1, "McDonald Hardcover", false},
		{"translator on audio", "Translator", 2, "Audible Audio", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var c hardcover.EditionInfoContributions
			c.Contribution = tt.role
			c.Author.Id = 1001
			c.Author.Name = "Ray Porter"
			got := hardcoverNarrators([]hardcover.EditionInfoContributions{c}, tt.readingFormat, tt.format)
			if tt.want {
				assert.Equal(t, []contributorResource{{ForeignID: 1001, Role: "Narrator", Name: "Ray Porter"}}, got)
			} else {
				assert.Empty(t, got)
			}
		})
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

func TestNarratorEndpointAudioRule(t *testing.T) {
	// "Reader" on a print book is not a narration. It is dropped; "Reader"
	// on an audio CD marked Read and "Narrator" on print are kept.
	t.Parallel()
	f, srv := newFakeHardcover(t)
	f.narrated = []string{
		hcNarratedEditionFormat(601, 9601, "Look For Me", "2024-03-01", "Reader", "Someone", 2002, "Hardcover", 1),
		hcNarratedEditionFormat(602, 9602, "On CD", "2023-03-01", "Reader", "Someone", 2002, "Audio CD", 1),
		hcNarratedEditionFormat(603, 9603, "In Print", "2022-03-01", "Narrator", "Someone", 2002, "Paperback", 1),
		hcNarratedEditionFormat(604, 9604, "Also Print", "2021-03-01", "Reading", "Someone", 2002, "McDonald Paperback", 1),
	}
	g := newNarratorGetter(t, srv)

	ctrl, err := NewController(newMemoryCache(), g, nil, nil)
	require.NoError(t, err)
	mux := NewMux(NewHandler(ctrl), prometheus.NewRegistry())

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/narrator/1001", nil))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())

	var n NarratorResource
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &n))
	ids := []int64{}
	for _, b := range n.Books {
		ids = append(ids, b.ForeignID)
	}
	assert.Equal(t, []int64{602, 603}, ids)
	assert.Equal(t, "Reader", n.Books[0].Role)

	// Only print "Reader" credits: not a narrator.
	f.narrated = f.narrated[:1]
	_, err = g.GetNarrator(t.Context(), 1001)
	assert.ErrorIs(t, err, errNotFound)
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
			assert.Len(t, work.Books[0].Contributors, 4)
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
