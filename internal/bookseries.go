package internal

// Fork: every series of a book, from Hardcover. See FORK.md.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/blampe/rreading-glasses/hardcover"
)

const (
	// _bookSeriesCandidates is how many search hits are loaded to find the
	// book. The best hits come first, so a few are enough.
	_bookSeriesCandidates = 5
)

// BookSeriesResource is a Hardcover book with every series it is in.
type BookSeriesResource struct {
	ForeignID int64                     `json:"ForeignId"` // Work ID, as on /work/{id}.
	Title     string                    `json:"Title"`
	Authors   []string                  `json:"Authors"`
	Series    []BookSeriesEntryResource `json:"Series"`
	// Fork: every credit, with a normalised role (credits.go).
	Contributors []BookCreditResource `json:"Contributors"`
}

// BookSeriesEntryResource is one series a book is in.
type BookSeriesEntryResource struct {
	ForeignID  int64    `json:"ForeignId"` // Series ID, as on /series/{id}.
	Name       string   `json:"Name"`
	Position   *float32 `json:"Position"` // Null when the book is not numbered in it.
	BooksCount int64    `json:"BooksCount"`
}

// bookSeriesGetter is implemented by metadata sources that know every series
// of a book. It is separate from getter so the Goodreads build is unchanged.
type bookSeriesGetter interface {
	GetBookSeries(ctx context.Context, title, author string) (*BookSeriesResource, error)
}

var _ bookSeriesGetter = (*HCGetter)(nil)

// GetBookSeries finds a book by title (and author, when given) and returns
// every series Hardcover puts it in. Two requests: a search and one query
// for the hits' series. A book the search does not find is not found.
func (g *HCGetter) GetBookSeries(ctx context.Context, title, author string) (*BookSeriesResource, error) {
	title, author = strings.TrimSpace(title), strings.TrimSpace(author)
	if title == "" {
		return nil, errors.Join(errBadRequest, errors.New("title missing"))
	}

	search, err := hardcover.Search(ctx, g.gql, strings.TrimSpace(title+" "+author), _bookSeriesCandidates, 1)
	if err != nil {
		return nil, fmt.Errorf("searching books: %w", err)
	}
	ids := search.Search.Ids
	if len(ids) > _bookSeriesCandidates {
		ids = ids[:_bookSeriesCandidates]
	}
	if len(ids) == 0 {
		return nil, errors.Join(errNotFound, errors.New("no search hits"))
	}

	resp, err := hardcover.GetBooksSeries(ctx, g.gql, ids)
	if err != nil {
		return nil, fmt.Errorf("getting books' series: %w", err)
	}

	// Hardcover returns the books in id order; keep the search's order.
	order := map[int64]int{}
	for i, id := range ids {
		order[id] = i
	}
	books := slices.Clone(resp.Books)
	slices.SortStableFunc(books, func(a, b hardcover.GetBooksSeriesBooks) int {
		return order[a.Id] - order[b.Id]
	})

	best := pickBookSeries(books, title, author)
	if best == nil {
		return nil, errors.Join(errNotFound, errors.New("no hit matches the title and author"))
	}

	rsc := &BookSeriesResource{
		ForeignID: best.Id,
		Title:     best.Title,
		Authors:   []string{},
		Series:    []BookSeriesEntryResource{},

		Contributors: bookCredits(best.Contributions),
	}
	for _, c := range best.Contributions {
		if c.Author.Name == "" || slices.Contains(rsc.Authors, c.Author.Name) {
			continue
		}
		rsc.Authors = append(rsc.Authors, c.Author.Name)
	}
	seen := map[int64]bool{}
	for _, bs := range best.Book_series {
		if bs.Series.Id == 0 || seen[bs.Series.Id] {
			continue
		}
		seen[bs.Series.Id] = true
		rsc.Series = append(rsc.Series, BookSeriesEntryResource{
			ForeignID:  bs.Series.Id,
			Name:       bs.Series.Name,
			Position:   bs.Position,
			BooksCount: bs.Series.Books_count,
		})
	}
	return rsc, nil
}

// pickBookSeries returns the first hit whose title fits and, when an author
// is given, whose credits name them. A title that fits with no author match
// is not enough: two books can share a title.
func pickBookSeries(books []hardcover.GetBooksSeriesBooks, title, author string) *hardcover.GetBooksSeriesBooks {
	for i, b := range books {
		if !titlesFit(b.Title, title) {
			continue
		}
		if author == "" {
			return &books[i]
		}
		for _, c := range b.Contributions {
			if authorsFit(c.Author.Name, author) {
				return &books[i]
			}
		}
	}
	return nil
}

// normalWords lowers a name and keeps only its letters and digits, as
// words. "&" counts as "and", and a leading article is dropped.
func normalWords(s string) []string {
	s = strings.ReplaceAll(strings.ToLower(s), "&", " and ")
	words := strings.FieldsFunc(s, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r) && r != '\''
	})
	out := make([]string, 0, len(words))
	for _, w := range words {
		w = strings.ReplaceAll(w, "'", "")
		if w != "" {
			out = append(out, w)
		}
	}
	if len(out) > 1 && slices.Contains([]string{"the", "a", "an"}, out[0]) {
		out = out[1:]
	}
	return out
}

// mainTitle is a title without its subtitle: the part before a colon or an
// opening bracket.
func mainTitle(s string) string {
	if i := strings.IndexAny(s, ":(["); i > 0 {
		return s[:i]
	}
	return s
}

// titlesFit reports whether two titles name the same book: the same words,
// with or without a subtitle on either side.
func titlesFit(a, b string) bool {
	for _, x := range []string{a, mainTitle(a)} {
		for _, y := range []string{b, mainTitle(b)} {
			wx, wy := normalWords(x), normalWords(y)
			if len(wx) > 0 && slices.Equal(wx, wy) {
				return true
			}
		}
	}
	return false
}

// authorsFit reports whether a Hardcover credit names the given author: the
// same surname (last word), and the same first initial when both have one.
// "Dan Abnett" fits "Dan Abnett" and "D. Abnett", not "Dan Brown".
func authorsFit(credit, author string) bool {
	c, a := normalWords(credit), normalWords(author)
	if len(c) == 0 || len(a) == 0 || c[len(c)-1] != a[len(a)-1] {
		return false
	}
	if len(c) > 1 && len(a) > 1 && c[0][0] != a[0][0] {
		return false
	}
	return true
}

// bookSeriesKey returns a cache key for a title and author.
func bookSeriesKey(title, author string) string {
	return "bs" + strings.Join(normalWords(title), " ") + "|" + strings.Join(normalWords(author), " ")
}

// GetBookSeries returns a book's cached series or looks them up. Not found
// is cached like it is for books.
func (c *Controller) GetBookSeries(ctx context.Context, title, author string) ([]byte, time.Duration, error) {
	bg, ok := c.getter.(bookSeriesGetter)
	if !ok {
		return nil, 0, errors.Join(errNotImplemented, errors.New("book series need the Hardcover build"))
	}

	key := bookSeriesKey(title, author)
	p, err, _ := c.group.Do(key, func() (any, error) {
		return c.serveCached(ctx, key, func(ctx context.Context, _ []byte) (ttlpair, error) {
			return c.loadBookSeries(ctx, bg, title, author)
		})
	})
	pair := p.(ttlpair)
	return pair.bytes, pair.ttl, err
}

// loadBookSeries looks a book's series up and caches them.
func (c *Controller) loadBookSeries(ctx context.Context, bg bookSeriesGetter, title, author string) (ttlpair, error) {
	key := bookSeriesKey(title, author)
	rsc, err := bg.GetBookSeries(ctx, title, author)
	if errors.Is(err, errNotFound) {
		c.cache.Set(ctx, key, _missing, c.ttl.missing)
		return ttlpair{}, err
	}
	if err != nil {
		Log(ctx).Warn("problem getting book series", "err", err, "title", title)
		return ttlpair{}, err
	}

	out, err := json.Marshal(rsc)
	if err != nil {
		return ttlpair{}, err
	}
	ttl := fuzz(c.ttl.bookSeries, 1.5)
	c.cache.Set(ctx, key, out, ttl)
	return ttlpair{bytes: out, ttl: ttl}, nil
}

// getBookSeries handles /book/series?title={title}&author={author}.
//
// @summary Every series a book is in
// @description Fork, Hardcover build only. Finds the book by title and author and lists every series Hardcover puts it in, with the book's position (null when unnumbered) and each series' book count. Returns 501 on the Goodreads build. DELETE refreshes the cached entry.
// @success 200 {object} BookSeriesResource
// @failure 400
// @failure 404
// @failure 501
// @param title query string true "The book's title"
// @param author query string false "The book's author"
// @router /book/series [get]
func (h *Handler) getBookSeries(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	title := strings.TrimSpace(r.URL.Query().Get("title"))
	author := strings.TrimSpace(r.URL.Query().Get("author"))

	if r.Method == http.MethodDelete {
		_ = h.ctrl.cache.Expire(ctx, bookSeriesKey(title, author))
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}
	if title == "" {
		h.error(w, errors.Join(errBadRequest, errors.New(`missing "title"`)))
		return
	}

	out, ttl, err := h.ctrl.GetBookSeries(ctx, title, author)
	if err != nil {
		h.error(w, err)
		return
	}

	if ttl > 0 {
		cacheFor(w, ttl, false)
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out)
}
