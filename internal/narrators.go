package internal

// Fork: narrators from Hardcover. See FORK.md.

import (
	"cmp"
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

var (
	// _narratorTTL matches authors: new narrated editions (pre-orders too)
	// show up within a week.
	_narratorTTL = _authorTTL

	// _narratorSearchTTL matches search.
	_narratorSearchTTL = _searchTTL

	// errNotImplemented is returned by metadata sources without narrators
	// (the Goodreads build).
	errNotImplemented = statusErr(http.StatusNotImplemented)
)

const (
	// _narratorPageSize is how many editions one Hardcover request returns.
	_narratorPageSize = 100
	// _narratorMaxPages bounds a narrator's list (1,000 editions) so one
	// lookup never spends much of the daily request budget.
	_narratorMaxPages = 10
	// _narratorCountLimit caps the per-candidate count in narrator search.
	_narratorCountLimit = 1000
)

// narratorRole is a Hardcover contribution string that can mean "narrated
// this".
type narratorRole struct {
	name string
	// audioOnly roles are ambiguous: "Reader" is also used on print books.
	// They count only on audio editions (see isAudioEdition).
	audioOnly bool
}

// _narratorRoleTable is the single source of truth for narrator roles. Both
// the Go matcher and the Hardcover query variables come from it.
var _narratorRoleTable = []narratorRole{
	{name: "Narrator"},
	{name: "Author/Narrator"},
	{name: "Reading", audioOnly: true},
	{name: "Narration", audioOnly: true},
	{name: "Reader", audioOnly: true},
}

// _narratorRoles are the spellings sent to Hardcover. Its filters are
// case-sensitive, so each role is sent as written, lower case, upper case
// and with only the first letter capitalised ("Author/narrator").
var _narratorRoles = narratorRoleSpellings(_narratorRoleTable)

func narratorRoleSpellings(table []narratorRole) []string {
	spellings := []string{}
	for _, r := range table {
		lower := strings.ToLower(r.name)
		for _, s := range []string{r.name, lower, strings.ToUpper(r.name), strings.ToUpper(lower[:1]) + lower[1:]} {
			if !slices.Contains(spellings, s) {
				spellings = append(spellings, s)
			}
		}
	}
	return spellings
}

// lookupNarratorRole finds a contribution string in the role table, in any
// case.
func lookupNarratorRole(contribution string) (narratorRole, bool) {
	contribution = strings.TrimSpace(contribution)
	for _, r := range _narratorRoleTable {
		if strings.EqualFold(r.name, contribution) {
			return r, true
		}
	}
	return narratorRole{}, false
}

// isNarratorRole reports whether a contribution string can name a narrator,
// whatever the edition.
func isNarratorRole(contribution string) bool {
	_, ok := lookupNarratorRole(contribution)
	return ok
}

// countsAsNarrator reports whether a contribution names a narrator on an
// edition: always for "Narrator", only on audio editions for "Reader" and
// the like.
func countsAsNarrator(contribution string, audio bool) bool {
	r, ok := lookupNarratorRole(contribution)
	return ok && (audio || !r.audioOnly)
}

// Hardcover reading formats.
const (
	_readingFormatListened = 2
	_readingFormatBoth     = 3
)

// _audioFormatWords mark an audio edition anywhere in edition_format
// ("eAudiobook", "Audible Audio", "Listened").
var _audioFormatWords = []string{"audio", "audible", "mp3", "cassette", "listen"}

// isAudioEdition reports whether an edition is audio. reading_format_id is
// sometimes wrong (audio CDs marked Read), so the free-text edition_format
// counts too.
func isAudioEdition(readingFormatID int64, editionFormat string) bool {
	if readingFormatID == _readingFormatListened || readingFormatID == _readingFormatBoth {
		return true
	}
	format := strings.ToLower(editionFormat)
	for _, w := range _audioFormatWords {
		if strings.Contains(format, w) {
			return true
		}
	}
	// "CD" only as a whole word, so "Cdrom" or "Card" do not count. A CD-ROM
	// is data, not audio.
	words := strings.FieldsFunc(format, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	for i, w := range words {
		if w == "cd" && (i+1 == len(words) || words[i+1] != "rom") {
			return true
		}
	}
	return false
}

// hardcoverNarrators returns an edition's narrators as contributors with
// role "Narrator", in Hardcover's order, without duplicates. Ambiguous roles
// count only when the edition is audio.
func hardcoverNarrators(contributions []hardcover.EditionInfoContributions, readingFormatID int64, editionFormat string) []contributorResource {
	audio := isAudioEdition(readingFormatID, editionFormat)
	narrators := []contributorResource{}
	seen := map[int64]bool{}
	for _, c := range contributions {
		if !countsAsNarrator(c.Contribution, audio) || c.Author.Id == 0 || seen[c.Author.Id] {
			continue
		}
		seen[c.Author.Id] = true
		narrators = append(narrators, contributorResource{
			ForeignID: c.Author.Id,
			Role:      "Narrator",
			Name:      c.Author.Name,
		})
	}
	return narrators
}

// NarratorResource is a narrator with the editions they narrated, newest
// first.
type NarratorResource struct {
	ForeignID int64                  `json:"ForeignId"`
	Name      string                 `json:"Name"`
	URL       string                 `json:"Url"`
	Books     []NarratedBookResource `json:"Books"`
}

// NarratedBookResource is one narrated edition.
type NarratedBookResource struct {
	ForeignID      int64                   `json:"ForeignId"`     // Edition ID, as on /book/{id}.
	ForeignWorkID  int64                   `json:"ForeignWorkId"` // Work ID, as on /work/{id}.
	Title          string                  `json:"Title"`
	FullTitle      string                  `json:"FullTitle"`
	ReleaseDate    string                  `json:"ReleaseDate,omitempty"`
	ReleaseDateRaw string                  `json:"ReleaseDateRaw,omitempty"`
	Language       string                  `json:"Language"`
	Format         string                  `json:"Format"`
	Asin           string                  `json:"Asin,omitempty"`
	Isbn13         string                  `json:"Isbn13,omitempty"`
	AudioSeconds   int64                   `json:"AudioSeconds,omitempty"`
	Role           string                  `json:"Role"` // Hardcover's contribution, e.g. "Narrator".
	Author         *NarratedAuthorResource `json:"Author,omitempty"`
}

// NarratedAuthorResource is the primary author of a narrated edition.
type NarratedAuthorResource struct {
	ForeignID int64  `json:"ForeignId"`
	Name      string `json:"Name"`
}

// NarratorSearchResource is one candidate from a narrator name lookup.
type NarratorSearchResource struct {
	ForeignID     int64  `json:"ForeignId"`
	Name          string `json:"Name"`
	URL           string `json:"Url"`
	NarratedCount int    `json:"NarratedCount"` // Narrated editions, capped at 1,000.
}

// narratorGetter is implemented by metadata sources that know narrators.
// It is separate from getter so the Goodreads build is unchanged.
type narratorGetter interface {
	GetNarrator(ctx context.Context, narratorID int64) (*NarratorResource, error)
	SearchNarrators(ctx context.Context, query string) ([]NarratorSearchResource, error)
}

var _ narratorGetter = (*HCGetter)(nil)

// GetNarrator lists the editions a Hardcover author narrated, newest first.
// Pre-orders (future release dates) are included. An author with no narrated
// editions is not found.
func (g *HCGetter) GetNarrator(ctx context.Context, narratorID int64) (*NarratorResource, error) {
	if narratorID == 0 {
		return nil, errors.Join(errBadRequest, errors.New("narrator ID missing"))
	}

	Log(ctx).Debug("getting narrator", "narratorID", narratorID)

	rsc := &NarratorResource{ForeignID: narratorID, Books: []NarratedBookResource{}}
	seen := map[int64]bool{}

	for page := range _narratorMaxPages {
		resp, err := hardcover.GetNarratorEditions(ctx, g.gql, narratorID, _narratorRoles, _narratorPageSize, int64(page*_narratorPageSize))
		if err != nil {
			return nil, fmt.Errorf("getting narrator editions: %w", err)
		}

		for _, e := range resp.Editions {
			if e.Id == 0 || seen[e.Id] {
				continue
			}
			seen[e.Id] = true

			// Hardcover matched any narrator role. Keep the edition only if
			// one of this author's credits counts here: "Reader" on a print
			// book does not. Filtering in Go keeps the query light.
			audio := isAudioEdition(e.Reading_format_id, e.Edition_format)
			role := ""
			for _, n := range e.Narrator {
				if n.Author.Id != narratorID || !countsAsNarrator(n.Contribution, audio) {
					continue
				}
				if role == "" {
					role = n.Contribution
				}
				if rsc.Name == "" {
					rsc.Name = n.Author.Name
					rsc.URL = "https://hardcover.app/authors/" + n.Author.Slug
				}
			}
			if role == "" {
				continue
			}

			title, fullTitle := splitSubtitle(e.Title, e.Subtitle)
			book := NarratedBookResource{
				ForeignID:      e.Id,
				ForeignWorkID:  e.Book_id,
				Title:          title,
				FullTitle:      fullTitle,
				ReleaseDate:    hcReleaseDate(e.Release_date),
				ReleaseDateRaw: e.Release_date,
				Language:       e.Language.Code3,
				Format:         e.Edition_format,
				Asin:           e.Asin,
				Isbn13:         e.Isbn_13,
				AudioSeconds:   e.Audio_seconds,
				Role:           role,
			}
			if author, err := primaryAuthor(e.Book.Contributions); err == nil {
				book.Author = &NarratedAuthorResource{ForeignID: author.Id, Name: author.Name}
			}
			rsc.Books = append(rsc.Books, book)
		}

		if len(resp.Editions) < _narratorPageSize {
			break // Last page.
		}
	}

	if len(rsc.Books) == 0 {
		return nil, errors.Join(errNotFound, errors.New("no narrated editions"))
	}

	// Hardcover already orders by release date; sort again so the order holds
	// across pages. Undated editions go last.
	slices.SortStableFunc(rsc.Books, func(a, b NarratedBookResource) int {
		if (a.ReleaseDate == "") != (b.ReleaseDate == "") {
			if a.ReleaseDate == "" {
				return 1
			}
			return -1
		}
		return -cmp.Compare(a.ReleaseDate, b.ReleaseDate)
	})

	return rsc, nil
}

// SearchNarrators finds Hardcover authors by name and counts the editions
// each narrated. Candidates who narrated nothing are dropped. Two requests.
func (g *HCGetter) SearchNarrators(ctx context.Context, query string) ([]NarratorSearchResource, error) {
	query = strings.TrimSpace(query)
	if query == "" {
		return nil, errors.Join(errBadRequest, errors.New("query missing"))
	}

	search, err := hardcover.SearchNarrators(ctx, g.gql, query)
	if err != nil {
		return nil, fmt.Errorf("searching narrators: %w", err)
	}

	results := []NarratorSearchResource{}
	if len(search.Search.Ids) == 0 {
		return results, nil
	}

	// The count is a ranking hint, so it is not filtered by the audio rule:
	// that needs each edition's format, and a heavier query timed out on
	// Hardcover before. It can include "Reader" credits on print books.
	candidates, err := hardcover.GetNarratorCandidates(ctx, g.gql, search.Search.Ids, _narratorRoles, _narratorCountLimit)
	if err != nil {
		return nil, fmt.Errorf("getting narrator candidates: %w", err)
	}

	for _, a := range candidates.Authors {
		if len(a.Contributions) == 0 {
			continue // Not a narrator.
		}
		results = append(results, NarratorSearchResource{
			ForeignID:     a.Id,
			Name:          a.Name,
			URL:           "https://hardcover.app/authors/" + a.Slug,
			NarratedCount: len(a.Contributions),
		})
	}

	// Most narrated first; ties keep the search order.
	order := map[int64]int{}
	for i, id := range search.Search.Ids {
		order[id] = i
	}
	slices.SortStableFunc(results, func(a, b NarratorSearchResource) int {
		if c := -cmp.Compare(a.NarratedCount, b.NarratedCount); c != 0 {
			return c
		}
		return cmp.Compare(order[a.ForeignID], order[b.ForeignID])
	})

	return results, nil
}

// primaryAuthor applies bestAuthor's rules to light contributions.
func primaryAuthor(contributions []hardcover.GetNarratorEditionsEditionsBookBooksContributions) (hardcover.EditionContributionAuthorAuthors, error) {
	full := make([]hardcover.Contributions, 0, len(contributions))
	for _, c := range contributions {
		full = append(full, hardcover.Contributions{
			Contribution: c.Contribution,
			Author: hardcover.ContributionsAuthorAuthors{AuthorInfo: hardcover.AuthorInfo{
				Id:   c.Author.Id,
				Name: c.Author.Name,
			}},
		})
	}
	author, err := bestAuthor(full)
	if err != nil {
		return hardcover.EditionContributionAuthorAuthors{}, err
	}
	return hardcover.EditionContributionAuthorAuthors{Id: author.Id, Name: author.Name}, nil
}

// splitSubtitle returns the short and full titles, as mapHardcoverToWorkResource does.
func splitSubtitle(title, subtitle string) (string, string) {
	if subtitle == "" {
		return title, title
	}
	title = strings.ReplaceAll(title, ": "+subtitle, "")
	return title, title + ": " + subtitle
}

// narratorKey returns a cache key for a narrator ID.
func narratorKey(narratorID int64) string {
	return fmt.Sprintf("n%d", narratorID)
}

// narratorSearchKey returns a cache key for a narrator name lookup.
func narratorSearchKey(query string) string {
	return "ns" + strings.ToLower(strings.Join(strings.Fields(query), " "))
}

// GetNarrator returns a cached narrator or loads it. Not found is cached
// like it is for authors.
func (c *Controller) GetNarrator(ctx context.Context, narratorID int64) ([]byte, time.Duration, error) {
	ng, ok := c.getter.(narratorGetter)
	if !ok {
		return nil, 0, errors.Join(errNotImplemented, errors.New("narrators need the Hardcover build"))
	}

	key := narratorKey(narratorID)
	p, err, _ := c.group.Do(key, func() (any, error) {
		cached, ttl, ok := c.cache.GetWithTTL(ctx, key)
		if ok && ttl > 0 {
			if slices.Equal(cached, _missing) {
				return ttlpair{}, errNotFound
			}
			return ttlpair{bytes: cached, ttl: ttl}, nil
		}

		rsc, err := ng.GetNarrator(ctx, narratorID)
		if errors.Is(err, errNotFound) {
			c.cache.Set(ctx, key, _missing, _missingTTL)
			return ttlpair{}, err
		}
		if err != nil {
			Log(ctx).Warn("problem getting narrator", "err", err, "narratorID", narratorID)
			return ttlpair{}, err
		}

		out, err := json.Marshal(rsc)
		if err != nil {
			return ttlpair{}, err
		}
		ttl = fuzz(_narratorTTL, 1.5)
		c.cache.Set(ctx, key, out, ttl)
		return ttlpair{bytes: out, ttl: ttl}, nil
	})
	pair := p.(ttlpair)
	return pair.bytes, pair.ttl, err
}

// SearchNarrators returns cached narrator candidates for a name or looks
// them up.
func (c *Controller) SearchNarrators(ctx context.Context, query string) ([]byte, error) {
	ng, ok := c.getter.(narratorGetter)
	if !ok {
		return nil, errors.Join(errNotImplemented, errors.New("narrators need the Hardcover build"))
	}

	key := narratorSearchKey(query)
	p, err, _ := c.group.Do(key, func() (any, error) {
		if cached, ttl, ok := c.cache.GetWithTTL(ctx, key); ok && ttl > 0 {
			return cached, nil
		}

		results, err := ng.SearchNarrators(ctx, query)
		if err != nil {
			return []byte(nil), err
		}
		out, err := json.Marshal(results)
		if err != nil {
			return []byte(nil), err
		}
		c.cache.Set(ctx, key, out, _narratorSearchTTL)
		return out, nil
	})
	return p.([]byte), err
}

// getNarratorID handles /narrator/{id}.
//
// @summary Fetch a narrator and the editions they narrated
// @description Fork, Hardcover build only. Editions are newest first and include pre-orders. Returns 501 on the Goodreads build. DELETE refreshes the cached entry.
// @success 200 {object} NarratorResource
// @failure 404
// @failure 501
// @param narratorId path int true "Narrator ID (a Hardcover author ID)"
// @router /narrator/{narratorId} [get]
func (h *Handler) getNarratorID(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	narratorID, err := pathToID(r.PathValue("narratorID"))
	if err != nil {
		h.error(w, err)
		return
	}

	if r.Method == http.MethodDelete {
		_ = h.ctrl.cache.Expire(ctx, narratorKey(narratorID))
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}

	out, ttl, err := h.ctrl.GetNarrator(ctx, narratorID)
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

// searchNarrators handles /narrator/search?q={name}.
//
// @summary Find narrators by name
// @description Fork, Hardcover build only. Candidates who narrated nothing are left out; the most narrated come first. Returns 501 on the Goodreads build.
// @success 200 {object} []NarratorSearchResource
// @failure 400
// @failure 501
// @param q query string true "The narrator's name"
// @router /narrator/search [get]
func (h *Handler) searchNarrators(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	query := strings.TrimSpace(r.URL.Query().Get("q"))

	if r.Method == http.MethodDelete {
		_ = h.ctrl.cache.Expire(ctx, narratorSearchKey(query))
		w.WriteHeader(http.StatusOK)
		return
	}
	if r.Method != http.MethodGet {
		http.NotFound(w, r)
		return
	}
	if query == "" {
		h.error(w, errors.Join(errBadRequest, errors.New(`missing "q"`)))
		return
	}

	out, err := h.ctrl.SearchNarrators(ctx, query)
	if err != nil {
		h.error(w, err)
		return
	}

	cacheFor(w, _narratorSearchTTL, true)
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(out)
}
