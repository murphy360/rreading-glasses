package internal

// Fork: every credit of an edition, with a normalised role. See FORK.md,
// "Every credit (Hardcover build)".

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/blampe/rreading-glasses/hardcover"
)

// Normalised roles. Hardcover's contribution field is free text in many
// languages, so clients get one of these and Hardcover's own text beside it.
const (
	RoleAuthor      = "Author"
	RoleCoAuthor    = "Co-author"
	RoleNarrator    = "Narrator"
	RoleTranslator  = "Translator"
	RoleEditor      = "Editor"
	RoleIllustrator = "Illustrator"
	RoleAdapter     = "Adapter"
	RoleForeword    = "Foreword"
	RoleOther       = "Other"
)

// _creditRoleTable maps whole contribution texts (lower case, trimmed) to a
// role. It is tried first. An author role here means "wrote it": the primary
// author is RoleAuthor and every other writer RoleCoAuthor.
var _creditRoleTable = map[string]string{
	"":                RoleAuthor,
	"author":          RoleAuthor,
	"authors":         RoleAuthor,
	"writer":          RoleAuthor,
	"text":            RoleAuthor,
	"story":           RoleAuthor,
	"autor":           RoleAuthor, // German, Spanish, Portuguese, Polish
	"autora":          RoleAuthor,
	"auteur":          RoleAuthor, // French
	"autore":          RoleAuthor, // Italian
	"auteur(e)":       RoleAuthor,
	"schrijver":       RoleAuthor, // Dutch
	"författare":      RoleAuthor, // Swedish
	"forfatter":       RoleAuthor, // Danish, Norwegian
	"автор":           RoleAuthor, // Russian
	"著":               RoleAuthor, // Japanese
	"作者":              RoleAuthor, // Chinese
	"co-author":       RoleCoAuthor,
	"coauthor":        RoleCoAuthor,
	"co author":       RoleCoAuthor,
	"c0-author":       RoleCoAuthor, // a typo Hardcover has
	"co-writer":       RoleCoAuthor,
	"with":            RoleCoAuthor,
	"contributor":     RoleOther,
	"contributer":     RoleOther,
	"pseudonym":       RoleOther,
	"brand":           RoleOther,
	"art":             RoleIllustrator,
	"author/narrator": RoleAuthor, // the narrator credit is listed on its own
}

// _creditRoleWords match parts of a contribution text when the whole text is
// not in the table. The first role in this list that matches wins, so
// "Editor and Translator" is a translator and "Writer, editor" an editor.
var _creditRoleWords = []struct {
	role  string
	words []string
}{
	{RoleTranslator, []string{"translat", "übersetz", "uebersetz", "traduc", "tradut", "traduz", "vertal", "övers", "overs", "tłumacz", "przekład", "перев", "翻訳", "译"}},
	{RoleEditor, []string{"editor", "edited", "editing", "herausgeb", "redakt", "redact", "a cura", "compiler", "compiled", "anthologist", "curator", "編"}},
	{RoleAdapter, []string{"adapt", "dramati", "full cast", "bearbeit"}},
	{RoleForeword, []string{"foreword", "foreward", "introduc", "preface", "afterword", "epilogue", "prologue", "vorwort", "nachwort", "einleitung", "préface", "prefacio", "prefazione", "prólogo", "prologo", "postface"}},
	{RoleIllustrator, []string{"illustr", "ilustr", "artist", "cover", "drawing", "dibujo", "zeichn", "penciller", "penciler", "inker", "colorist", "colourist", "letterer", "photograph", "maps", "design"}},
	{RoleNarrator, []string{"narrat", "reader", "reading", "sprecher", "lecteur", "lu par", "narrador", "voice", "perform"}},
	{RoleCoAuthor, []string{"co-author", "coauthor", "co-writer"}},
	{RoleAuthor, []string{"author", "writer", "autor", "auteur"}},
}

// normaliseRole returns the role a contribution text names, and RoleOther
// for one it does not know. RoleAuthor means "wrote it"; the caller decides
// whether that is the primary author or a co-author.
func normaliseRole(raw string) string {
	text := strings.ToLower(strings.TrimSpace(raw))
	if role, ok := _creditRoleTable[text]; ok {
		return role
	}
	for _, r := range _creditRoleWords {
		for _, w := range r.words {
			if strings.Contains(text, w) {
				return r.role
			}
		}
	}
	return RoleOther
}

// credit is one contribution, from an edition or a work, in a shape both
// share.
type credit struct {
	id   int64
	name string
	raw  string
}

func editionCredits(contributions []hardcover.EditionInfoContributions) []credit {
	out := make([]credit, 0, len(contributions))
	for _, c := range contributions {
		out = append(out, credit{id: c.Author.Id, name: c.Author.Name, raw: c.Contribution})
	}
	return out
}

func workCredits(contributions []hardcover.Contributions) []credit {
	out := make([]credit, 0, len(contributions))
	for _, c := range contributions {
		out = append(out, credit{id: c.Author.Id, name: c.Author.Name, raw: c.Contribution})
	}
	return out
}

// hardcoverCredits returns every credit of an edition as contributors. The
// primary author comes first, as Bookshelf and saveEditions read only the
// first contributor. The narrators follow (hardcoverNarrators), then every
// other credit in Hardcover's order: the work's credits, then the edition's.
// A writer other than the primary author is a co-author. "Reader" and the
// like on a print edition are RoleOther, since only audio editions have
// narrators. Each person is listed once per role.
func hardcoverCredits(primary hardcover.ContributionsAuthorAuthors, work []credit, edition []hardcover.EditionInfoContributions, readingFormatID int64, editionFormat string) []contributorResource {
	out := []contributorResource{{ForeignID: primary.Id, Role: RoleAuthor, Name: primary.Name}}
	for _, n := range hardcoverNarrators(edition, readingFormatID, editionFormat) {
		n.RoleRaw = narratorRaw(edition, n.ForeignID)
		out = append(out, n)
	}
	audio := isAudioEdition(readingFormatID, editionFormat)
	seen := map[string]bool{}
	for _, c := range out {
		seen[creditKey(c.ForeignID, c.Role)] = true
	}
	for _, c := range append(slices.Clone(work), editionCredits(edition)...) {
		if c.id == 0 {
			continue
		}
		role := normaliseRole(c.raw)
		switch {
		case role == RoleAuthor && c.id == primary.Id:
			continue // already first
		case role == RoleAuthor:
			role = RoleCoAuthor
		case role == RoleNarrator && countsAsNarrator(c.raw, audio):
			continue // listed with the narrators
		case role == RoleNarrator:
			role = RoleOther // "Reader" on a print book, or an unusual spelling
		}
		key := creditKey(c.id, role)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, contributorResource{ForeignID: c.id, Role: role, RoleRaw: strings.TrimSpace(c.raw), Name: c.name})
	}
	return out
}

// narratorRaw is the contribution text that made someone a narrator.
func narratorRaw(contributions []hardcover.EditionInfoContributions, id int64) string {
	for _, c := range contributions {
		if c.Author.Id == id && isNarratorRole(c.Contribution) {
			return strings.TrimSpace(c.Contribution)
		}
	}
	return ""
}

func creditKey(id int64, role string) string {
	return fmt.Sprintf("%d|%s", id, role)
}

// alternateNames reads Hardcover's alternate_names (a JSON list of names).
// Anything else, or a blank name, is left out.
func alternateNames(raw json.RawMessage) []string {
	out := []string{}
	var names []string
	if len(raw) == 0 || json.Unmarshal(raw, &names) != nil {
		return out
	}
	for _, n := range names {
		n = strings.TrimSpace(n)
		if n != "" && !slices.Contains(out, n) {
			out = append(out, n)
		}
	}
	return out
}

// BookCreditResource is one credit of a book on GET /book/series.
type BookCreditResource struct {
	ForeignID      int64    `json:"ForeignId"` // Author ID, as on /author/{id}.
	Name           string   `json:"Name"`
	Role           string   `json:"Role"`              // A normalised role (see FORK.md).
	RoleRaw        string   `json:"RoleRaw,omitempty"` // Hardcover's text, as given.
	AlternateNames []string `json:"AlternateNames,omitempty"`
}

// bookCredits returns a work's credits for GET /book/series: the first
// writer is the author, later writers co-authors, every other credit with
// its normalised role. A work has no format, so narrator roles count only
// when they are plain ("Narrator", "Author/Narrator").
func bookCredits(contributions []hardcover.GetBooksSeriesBooksContributions) []BookCreditResource {
	out := []BookCreditResource{}
	seen := map[string]bool{}
	add := func(c hardcover.GetBooksSeriesBooksContributions, role string) {
		key := creditKey(c.Author.Id, role)
		if c.Author.Name == "" || seen[key] {
			return
		}
		seen[key] = true
		out = append(out, BookCreditResource{
			ForeignID:      c.Author.Id,
			Name:           c.Author.Name,
			Role:           role,
			RoleRaw:        strings.TrimSpace(c.Contribution),
			AlternateNames: alternateNames(c.Author.Alternate_names),
		})
	}
	author := int64(-1)
	for _, c := range contributions {
		role := normaliseRole(c.Contribution)
		if role == RoleAuthor {
			if author == -1 || author == c.Author.Id {
				author = c.Author.Id
			} else {
				role = RoleCoAuthor
			}
		}
		if role == RoleNarrator && !countsAsNarrator(c.Contribution, false) {
			role = RoleOther
		}
		add(c, role)
		if strings.EqualFold(strings.TrimSpace(c.Contribution), "author/narrator") {
			add(c, RoleNarrator)
		}
	}
	return out
}
