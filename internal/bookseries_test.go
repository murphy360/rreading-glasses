package internal

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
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

// Made-up Hardcover answers in the shape of the real ones. A book can be in
// a big unnumbered series, a numbered one and a translated one at once.
const _hcSeriesBooks = `[
  {"id": 7002, "title": "Horus Rising", "contributions": [
    {"contribution": null, "author": {"id": 81, "name": "Someone Else"}}
  ], "book_series": []},
  {"id": 7001, "title": "Horus Rising", "contributions": [
    {"contribution": null, "author": {"id": 80, "name": "Dan Abnett"}},
    {"contribution": "Narrator", "author": {"id": 90, "name": "Test Reader"}}
  ], "book_series": [
    {"position": null, "series": {"id": 501, "name": "Warhammer 40,000", "books_count": 1239}},
    {"position": 1, "series": {"id": 502, "name": "Der große Bruderkrieg", "books_count": 13}},
    {"position": 1, "series": {"id": 503, "name": "The Horus Heresy", "books_count": 93}},
    {"position": 1, "series": {"id": 503, "name": "The Horus Heresy", "books_count": 93}},
    {"position": 2, "series": null}
  ]},
  {"id": 7003, "title": "A Storm of Swords", "contributions": [
    {"contribution": null, "author": {"id": 82, "name": "George R. R. Martin"}}
  ], "book_series": [
    {"position": 3, "series": {"id": 504, "name": "A Song of Ice and Fire", "books_count": 24}}
  ]}
]`

type fakeSeriesHardcover struct {
	t        *testing.T
	requests atomic.Int64
	ids      string // Search hits.
}

func (f *fakeSeriesHardcover) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.requests.Add(1)
	var req struct {
		Query string `json:"query"`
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
			switch field.Name.Value {
			case "search":
				data[key] = json.RawMessage(`{"ids": ` + f.ids + `}`)
			case "books":
				data[key] = json.RawMessage(_hcSeriesBooks)
			default:
				f.t.Errorf("unexpected field %q", field.Name.Value)
			}
		}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
}

func newBookSeriesMux(t *testing.T, ids string) (*fakeSeriesHardcover, http.Handler) {
	t.Helper()
	f := &fakeSeriesHardcover{t: t, ids: ids}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	g, err := NewHardcoverGetter(newMemoryCache(), graphql.NewClient(srv.URL, srv.Client()))
	require.NoError(t, err)
	ctrl, err := NewController(newMemoryCache(), g, nil, nil)
	require.NoError(t, err)
	return f, NewMux(NewHandler(ctrl), prometheus.NewRegistry())
}

func getPath(mux http.Handler, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func TestBookSeries(t *testing.T) {
	t.Parallel()
	f, mux := newBookSeriesMux(t, `[7002, 7001, 7003]`)

	path := "/book/series?title=" + url.QueryEscape("Horus Rising: The Seeds of Heresy Are Sown") +
		"&author=" + url.QueryEscape("Dan Abnett")
	rec := getPath(mux, path)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	assert.Contains(t, rec.Header().Get("Cache-Control"), "s-maxage")

	// The first hit has the title but another author, so the second wins.
	// Every series comes back once, unnumbered ones with a null position.
	assert.JSONEq(t, `{
	  "ForeignId": 7001, "Title": "Horus Rising", "Authors": ["Dan Abnett", "Test Reader"],
	  "Contributors": [
	    {"ForeignId": 80, "Name": "Dan Abnett", "Role": "Author"},
	    {"ForeignId": 90, "Name": "Test Reader", "Role": "Narrator", "RoleRaw": "Narrator"}
	  ],
	  "Series": [
	    {"ForeignId": 501, "Name": "Warhammer 40,000", "Position": null, "BooksCount": 1239},
	    {"ForeignId": 502, "Name": "Der große Bruderkrieg", "Position": 1, "BooksCount": 13},
	    {"ForeignId": 503, "Name": "The Horus Heresy", "Position": 1, "BooksCount": 93}
	  ]
	}`, rec.Body.String())

	// Cached: the same lookup, spelled differently, asks Hardcover nothing.
	before := f.requests.Load()
	assert.Equal(t, http.StatusOK, getPath(mux, "/book/series?title=horus%20%20rising:%20the%20seeds%20of%20heresy%20are%20sown&author=DAN%20ABNETT").Code)
	assert.Equal(t, before, f.requests.Load())

	// A title alone takes the first hit with that title.
	rec = getPath(mux, "/book/series?title="+url.QueryEscape("The Storm of Swords"))
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var b BookSeriesResource
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &b))
	assert.Equal(t, int64(7003), b.ForeignID)
	require.Len(t, b.Series, 1)
	require.NotNil(t, b.Series[0].Position)
	assert.InDelta(t, 3, *b.Series[0].Position, 0.001)

	// No hit fits the author: 404, and the 404 is cached.
	path = "/book/series?title=Horus%20Rising&author=Dan%20Brown"
	assert.Equal(t, http.StatusNotFound, getPath(mux, path).Code)
	before = f.requests.Load()
	assert.Equal(t, http.StatusNotFound, getPath(mux, path).Code)
	assert.Equal(t, before, f.requests.Load())

	assert.Equal(t, http.StatusBadRequest, getPath(mux, "/book/series?author=Dan%20Abnett").Code)

	// DELETE drops the cached answer.
	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodDelete, "/book/series?title=Horus%20Rising&author=Dan%20Brown", nil))
	assert.Equal(t, http.StatusOK, rec.Code)
	before = f.requests.Load()
	assert.Equal(t, http.StatusNotFound, getPath(mux, path).Code)
	assert.Greater(t, f.requests.Load(), before)
}

func TestBookSeriesNoHits(t *testing.T) {
	t.Parallel()
	_, mux := newBookSeriesMux(t, `[]`)
	assert.Equal(t, http.StatusNotFound, getPath(mux, "/book/series?title=Nothing%20Like%20It").Code)
}

func TestBookSeriesGoodreads(t *testing.T) {
	t.Parallel()
	ctrl, err := NewController(newMemoryCache(), &GRGetter{}, nil, nil)
	require.NoError(t, err)
	mux := NewMux(NewHandler(ctrl), prometheus.NewRegistry())
	assert.Equal(t, http.StatusNotImplemented, getPath(mux, "/book/series?title=Horus%20Rising").Code)
}

func TestTitlesAndAuthorsFit(t *testing.T) {
	t.Parallel()
	assert.True(t, titlesFit("Horus Rising", "horus rising"))
	assert.True(t, titlesFit("The Name of the Wind", "Name of the Wind"))
	assert.True(t, titlesFit("Fire & Blood", "Fire and Blood"))
	assert.True(t, titlesFit("Nightbringer", "Nightbringer (Ultramarines, Book 1)"))
	assert.True(t, titlesFit("Ender's Game", "Enders Game"))
	assert.False(t, titlesFit("Horus Rising", "Horus Rising Again"))
	assert.False(t, titlesFit("", ""))

	assert.True(t, authorsFit("Dan Abnett", "dan abnett"))
	assert.True(t, authorsFit("George R. R. Martin", "George R.R. Martin"))
	assert.True(t, authorsFit("D. Abnett", "Dan Abnett"))
	assert.True(t, authorsFit("Abnett", "Dan Abnett"))
	assert.False(t, authorsFit("Dan Brown", "Dan Abnett"))
	assert.False(t, authorsFit("Mark Abnett", "Dan Abnett"))
}
