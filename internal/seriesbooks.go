package internal

// Fork: every book of a series, in order, from Hardcover. See FORK.md.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/blampe/rreading-glasses/hardcover"
)

const (
	// _seriesBooksPage is how many books one request asks for. Each page is
	// one request and one token, so an umbrella of 1,239 books costs 5.
	_seriesBooksPage = 250

	// _seriesBooksMax caps the books read for one series.
	_seriesBooksMax = 5000
)

// SeriesBooksResource is a Hardcover series with its books in order.
type SeriesBooksResource struct {
	ForeignID  int64                `json:"ForeignId"` // Series ID, as on /series/{id}.
	Name       string               `json:"Name"`
	BooksCount int64                `json:"BooksCount"` // Hardcover's count, duplicates included.
	Books      []SeriesBookResource `json:"Books"`
}

// SeriesBookResource is one book of a series.
type SeriesBookResource struct {
	ForeignID   int64    `json:"ForeignId"` // Work ID, as on /work/{id}.
	Title       string   `json:"Title"`
	Position    *float32 `json:"Position"` // Null when the book is not numbered in the series.
	Details     string   `json:"Details"`  // Hardcover's own label for the position, such as "1-3".
	Authors     []string `json:"Authors"`
	ReleaseDate string   `json:"ReleaseDate"`
	ImageURL    string   `json:"ImageUrl"`
	Compilation bool     `json:"Compilation"`
	// Every series the book is in, this one included.
	Series []BookSeriesEntryResource `json:"Series"`
}

// seriesBooksGetter is implemented by metadata sources that can list a
// series' books with their details. It is separate from getter so the
// Goodreads build is unchanged.
type seriesBooksGetter interface {
	GetSeriesBooks(ctx context.Context, seriesID int64) (*SeriesBooksResource, error)
}

var _ seriesBooksGetter = (*HCGetter)(nil)

// GetSeriesBooks lists a series' books in order: numbered books by position,
// one per position (the featured one, else the most read), then the
// unnumbered ones, most read first. One request per page of
// [_seriesBooksPage] rows. A series with no books is not found.
func (g *HCGetter) GetSeriesBooks(ctx context.Context, seriesID int64) (*SeriesBooksResource, error) {
	rsc := &SeriesBooksResource{ForeignID: seriesID, Books: []SeriesBookResource{}}
	positions := map[float32]bool{}
	books := map[int64]bool{}
	// Pages go on until one is shorter than asked. Hardcover's books_count is
	// no guide: The Horus Heresy counts 93 books but has over 280 rows, with
	// translations, editions and unnumbered stories. Hardcover answered 1,000
	// rows to one request, so a full page is not capped below 250.
	for offset := int64(0); offset < _seriesBooksMax; {
		resp, err := hardcover.GetSeriesBooks(ctx, g.gql, seriesID, _seriesBooksPage, offset)
		if err != nil {
			return nil, fmt.Errorf("getting books of series %d: %w", seriesID, err)
		}
		for _, row := range resp.Book_series {
			b := row.Book
			if b.Id == 0 || books[b.Id] {
				continue
			}
			if row.Position != nil {
				if positions[*row.Position] {
					continue // A less popular duplicate, such as a translation.
				}
				positions[*row.Position] = true
			}
			books[b.Id] = true
			rsc.Books = append(rsc.Books, seriesBook(row))
			for _, s := range b.Book_series {
				if s.Series.Id == seriesID {
					rsc.Name, rsc.BooksCount = s.Series.Name, s.Series.Books_count
				}
			}
		}
		offset += int64(len(resp.Book_series))
		if len(resp.Book_series) < _seriesBooksPage {
			break
		}
	}
	if len(rsc.Books) == 0 {
		return nil, errors.Join(errNotFound, fmt.Errorf("series %d has no books", seriesID))
	}
	return rsc, nil
}

// seriesBook is one row of a series page as a resource.
func seriesBook(row hardcover.GetSeriesBooksBook_series) SeriesBookResource {
	b := row.Book
	out := SeriesBookResource{
		ForeignID:   b.Id,
		Title:       b.Title,
		Position:    row.Position,
		Details:     row.Details,
		Authors:     []string{},
		ReleaseDate: hcReleaseDate(b.Release_date),
		ImageURL:    strings.ReplaceAll(string(b.Cached_image), `"`, ``),
		Compilation: b.Compilation,
		Series:      []BookSeriesEntryResource{},
	}
	if out.ImageURL == "null" {
		out.ImageURL = ""
	}
	// Authors are the credits with no role (or "Author"); narrators and
	// editors are left out. With no such credit, every name counts.
	var others []string
	for _, c := range b.Contributions {
		name := c.Author.Name
		if name == "" || slices.Contains(out.Authors, name) || slices.Contains(others, name) {
			continue
		}
		if role := strings.ToLower(c.Contribution); role == "" || role == "author" {
			out.Authors = append(out.Authors, name)
		} else {
			others = append(others, name)
		}
	}
	if len(out.Authors) == 0 {
		out.Authors = append(out.Authors, others...)
	}
	seen := map[int64]bool{}
	for _, s := range b.Book_series {
		if s.Series.Id == 0 || seen[s.Series.Id] {
			continue
		}
		seen[s.Series.Id] = true
		out.Series = append(out.Series, BookSeriesEntryResource{
			ForeignID:  s.Series.Id,
			Name:       s.Series.Name,
			Position:   s.Position,
			BooksCount: s.Series.Books_count,
		})
	}
	return out
}

// seriesBooksKey returns a cache key for a series' books.
func seriesBooksKey(seriesID int64) string {
	return "sb" + strconv.FormatInt(seriesID, 10)
}

// GetSeriesBooks returns a series' cached books or looks them up. Not found
// is cached like it is for books.
func (c *Controller) GetSeriesBooks(ctx context.Context, seriesID int64) ([]byte, time.Duration, error) {
	sg, ok := c.getter.(seriesBooksGetter)
	if !ok {
		return nil, 0, errors.Join(errNotImplemented, errors.New("series books need the Hardcover build"))
	}

	key := seriesBooksKey(seriesID)
	p, err, _ := c.group.Do(key, func() (any, error) {
		return c.serveCached(ctx, key, func(ctx context.Context, _ []byte) (ttlpair, error) {
			return c.loadSeriesBooks(ctx, sg, seriesID)
		})
	})
	pair := p.(ttlpair)
	return pair.bytes, pair.ttl, err
}

// loadSeriesBooks looks a series' books up and caches them.
func (c *Controller) loadSeriesBooks(ctx context.Context, sg seriesBooksGetter, seriesID int64) (ttlpair, error) {
	key := seriesBooksKey(seriesID)
	rsc, err := sg.GetSeriesBooks(ctx, seriesID)
	if errors.Is(err, errNotFound) {
		c.cache.Set(ctx, key, _missing, c.ttl.missing)
		return ttlpair{}, err
	}
	if err != nil {
		Log(ctx).Warn("problem getting series books", "err", err, "seriesID", seriesID)
		return ttlpair{}, err
	}

	out, err := json.Marshal(rsc)
	if err != nil {
		return ttlpair{}, err
	}
	ttl := fuzz(c.ttl.seriesBooks, 1.5)
	c.cache.Set(ctx, key, out, ttl)
	return ttlpair{bytes: out, ttl: ttl}, nil
}

// getSeriesBooks handles /series/{seriesID}/books.
//
// @summary Every book of a series, in order
// @description Fork, Hardcover build only. Lists the series' books: numbered ones by position, one per position (the featured one, else the most read), then the unnumbered ones. Each book has its authors, release date, cover and every series it is in. One request to Hardcover per 250 books. Kept indefinitely: after about 7 days (RG_CACHE_FRESH) the cached list is still served and refreshed in the background. Returns 501 on the Goodreads build. DELETE refreshes the cached entry.
// @success 200 {object} SeriesBooksResource
// @failure 400
// @failure 404
// @failure 501
// @param seriesId path int true "Series ID"
// @router /series/{seriesId}/books [get]
func (h *Handler) getSeriesBooks(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	seriesID, err := strconv.ParseInt(r.PathValue("seriesID"), 10, 64)
	if err != nil || seriesID <= 0 {
		h.error(w, errors.Join(errBadRequest, errors.New("bad series id")))
		return
	}

	if r.Method == http.MethodDelete {
		_ = h.ctrl.cache.Expire(ctx, seriesBooksKey(seriesID))
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}

	out, ttl, err := h.ctrl.GetSeriesBooks(ctx, seriesID)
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
