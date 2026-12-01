package internal

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Khan/genqlient/graphql"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/parser"
	"github.com/graphql-go/graphql/language/source"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Made-up Hardcover rows in the shape of the real ones, as GetSeriesBooks
// orders them: numbered by position (featured first), then unnumbered.
const _hcSeriesRows = `[
  {"position": 1, "details": "1", "featured": true, "book": {
    "id": 7001, "title": "Horus Rising", "release_date": "2006-04-25",
    "cached_image": "https://assets.example.test/7001.jpg", "compilation": false,
    "contributions": [
      {"contribution": null, "author": {"id": 80, "name": "Dan Abnett"}},
      {"contribution": "Narrator", "author": {"id": 90, "name": "Test Reader"}}
    ],
    "book_series": [
      {"position": null, "series": {"id": 501, "name": "Warhammer 40,000", "books_count": 1239}},
      {"position": 1, "series": {"id": 503, "name": "The Horus Heresy", "books_count": 93}},
      {"position": 1, "series": {"id": 503, "name": "The Horus Heresy", "books_count": 93}}
    ]}},
  {"position": 1, "details": "1", "featured": false, "book": {
    "id": 7101, "title": "Der Aufstieg des Horus", "release_date": "2010-01-01",
    "cached_image": null, "compilation": false,
    "contributions": [{"contribution": null, "author": {"id": 80, "name": "Dan Abnett"}}],
    "book_series": [{"position": 1, "series": {"id": 503, "name": "The Horus Heresy", "books_count": 93}}]}},
  {"position": 2.5, "details": "2.5", "featured": true, "book": {
    "id": 7002, "title": "False Gods", "release_date": "",
    "cached_image": "https://assets.example.test/7002.jpg", "compilation": false,
    "contributions": [{"contribution": "Editor", "author": {"id": 81, "name": "Test Editor"}}],
    "book_series": [{"position": 2.5, "series": {"id": 503, "name": "The Horus Heresy", "books_count": 93}}]}},
  {"position": null, "details": "", "featured": false, "book": {
    "id": 7003, "title": "The Horus Heresy Omnibus", "release_date": "2012-05-01",
    "cached_image": "", "compilation": true,
    "contributions": [],
    "book_series": [{"position": null, "series": {"id": 503, "name": "The Horus Heresy", "books_count": 93}}]}}
]`

type fakeSeriesBooksHardcover struct {
	t        *testing.T
	requests atomic.Int64
	// rows answers a page at an offset.
	rows func(offset int64) string
}

func (f *fakeSeriesBooksHardcover) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.requests.Add(1)
	var req struct {
		Query     string         `json:"query"`
		Variables map[string]any `json:"variables"`
	}
	require.NoError(f.t, json.NewDecoder(r.Body).Decode(&req))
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
			key := field.Name.Value
			if field.Alias != nil {
				key = field.Alias.Value
			}
			if field.Name.Value != "book_series" {
				f.t.Errorf("unexpected field %q", field.Name.Value)
				continue
			}
			var offset int64
			for _, arg := range field.Arguments {
				if arg.Name.Value != "offset" {
					continue
				}
				if v, ok := arg.Value.(*ast.Variable); ok {
					offset = int64(req.Variables[v.Name.Value].(float64))
				}
			}
			data[key] = json.RawMessage(f.rows(offset))
		}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
}

func newSeriesBooksMux(t *testing.T, rows func(offset int64) string) (*fakeSeriesBooksHardcover, http.Handler) {
	t.Helper()
	f := &fakeSeriesBooksHardcover{t: t, rows: rows}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	g, err := NewHardcoverGetter(newMemoryCache(), graphql.NewClient(srv.URL, srv.Client()))
	require.NoError(t, err)
	ctrl, err := NewController(newMemoryCache(), g, nil, nil)
	require.NoError(t, err)
	return f, NewMux(NewHandler(ctrl), prometheus.NewRegistry())
}

func TestSeriesBooks(t *testing.T) {
	t.Parallel()
	f, mux := newSeriesBooksMux(t, func(offset int64) string {
		if offset > 0 {
			return `[]`
		}
		return _hcSeriesRows
	})

	rec := getPath(mux, "/series/503/books")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Header().Get("Cache-Control"), "s-maxage")

	// The translation at position 1 is dropped; narrators are not authors;
	// with no author credit, the other credits stand in; a book's series come
	// once each.
	assert.JSONEq(t, `{
	  "ForeignId": 503, "Name": "The Horus Heresy", "BooksCount": 93,
	  "Books": [
	    {"ForeignId": 7001, "Title": "Horus Rising", "Position": 1, "Details": "1",
	     "Authors": ["Dan Abnett"], "ReleaseDate": "2006-04-25",
	     "ImageUrl": "https://assets.example.test/7001.jpg", "Compilation": false,
	     "Series": [
	       {"ForeignId": 501, "Name": "Warhammer 40,000", "Position": null, "BooksCount": 1239},
	       {"ForeignId": 503, "Name": "The Horus Heresy", "Position": 1, "BooksCount": 93}
	     ]},
	    {"ForeignId": 7002, "Title": "False Gods", "Position": 2.5, "Details": "2.5",
	     "Authors": ["Test Editor"], "ReleaseDate": "",
	     "ImageUrl": "https://assets.example.test/7002.jpg", "Compilation": false,
	     "Series": [{"ForeignId": 503, "Name": "The Horus Heresy", "Position": 2.5, "BooksCount": 93}]},
	    {"ForeignId": 7003, "Title": "The Horus Heresy Omnibus", "Position": null, "Details": "",
	     "Authors": [], "ReleaseDate": "2012-05-01", "ImageUrl": "", "Compilation": true,
	     "Series": [{"ForeignId": 503, "Name": "The Horus Heresy", "Position": null, "BooksCount": 93}]}
	  ]
	}`, rec.Body.String())
	// Hardcover counts 93 books, so a short page is not taken as the last:
	// the empty page after it is.
	assert.Equal(t, int64(2), f.requests.Load())

	// Cached: asking again asks Hardcover nothing.
	assert.Equal(t, http.StatusOK, getPath(mux, "/series/503/books").Code)
	assert.Equal(t, int64(2), f.requests.Load())

	// DELETE drops the cached answer.
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, "/series/503/books", nil))
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, http.StatusOK, getPath(mux, "/series/503/books").Code)
	assert.Equal(t, int64(4), f.requests.Load())

	assert.Equal(t, http.StatusBadRequest, getPath(mux, "/series/abc/books").Code)
}

func TestSeriesBooksPages(t *testing.T) {
	t.Parallel()
	// A full first page, then a short one: an umbrella of 252 unnumbered
	// books. Its count is reached, so no third page is asked for.
	f, mux := newSeriesBooksMux(t, func(offset int64) string {
		n := _seriesBooksPage
		if offset > 0 {
			n = 2
		}
		rows := make([]string, 0, n)
		for i := range n {
			id := offset + int64(i) + 1
			rows = append(rows, fmt.Sprintf(`{"position": null, "details": "", "featured": false, "book": {
			  "id": %d, "title": "Book %d", "release_date": "", "cached_image": null, "compilation": false,
			  "contributions": [], "book_series": [{"position": null, "series": {"id": 501, "name": "Warhammer 40,000", "books_count": 252}}]}}`, id, id))
		}
		return "[" + strings.Join(rows, ",") + "]"
	})

	rec := getPath(mux, "/series/501/books")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var got SeriesBooksResource
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &got))
	assert.Len(t, got.Books, _seriesBooksPage+2)
	assert.Equal(t, "Warhammer 40,000", got.Name)
	assert.Equal(t, int64(2), f.requests.Load())
}

func TestSeriesBooksNotFound(t *testing.T) {
	t.Parallel()
	f, mux := newSeriesBooksMux(t, func(int64) string { return `[]` })
	assert.Equal(t, http.StatusNotFound, getPath(mux, "/series/999/books").Code)
	// The 404 is cached.
	assert.Equal(t, http.StatusNotFound, getPath(mux, "/series/999/books").Code)
	assert.Equal(t, int64(1), f.requests.Load())
}

func TestSeriesBooksGoodreads(t *testing.T) {
	t.Parallel()
	ctrl, err := NewController(newMemoryCache(), &GRGetter{}, nil, nil)
	require.NoError(t, err)
	mux := NewMux(NewHandler(ctrl), prometheus.NewRegistry())
	assert.Equal(t, http.StatusNotImplemented, getPath(mux, "/series/503/books").Code)
}
