package internal

import (
	"encoding/json"
	"testing"

	"github.com/blampe/rreading-glasses/hardcover"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Recorded-style Hardcover credits. Book titles and authors are published
// ones; narrators and other people are made up.

func TestNormaliseRole(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		"":                          RoleAuthor,
		"Author":                    RoleAuthor,
		" author ":                  RoleAuthor,
		"Autor":                     RoleAuthor,
		"Co-Author":                 RoleCoAuthor,
		"c0-author":                 RoleCoAuthor,
		"With":                      RoleCoAuthor,
		"Narrator":                  RoleNarrator,
		"Reader":                    RoleNarrator,
		"Translator":                RoleTranslator,
		"Übersetzer":                RoleTranslator,
		"Traductor":                 RoleTranslator,
		"Traduction":                RoleTranslator,
		"Editor":                    RoleEditor,
		"Herausgeber":               RoleEditor,
		"Writer, editor":            RoleEditor,
		"Editor and Translator":     RoleTranslator,
		"Illustrator":               RoleIllustrator,
		"Ilustrador":                RoleIllustrator,
		"Cover Art":                 RoleIllustrator,
		"Adaptation: Audio":         RoleAdapter,
		"Adaptation: Dramatization": RoleAdapter,
		"Foreword":                  RoleForeword,
		"Introduction":              RoleForeword,
		"Vorwort":                   RoleForeword,
		"Contributor":               RoleOther,
		"Pseudonym":                 RoleOther,
		"Packager":                  RoleOther,
	}
	for raw, want := range cases {
		assert.Equal(t, want, normaliseRole(raw), raw)
	}
}

func editionContribution(id int64, name, role string) hardcover.EditionInfoContributions {
	return hardcover.EditionInfoContributions{EditionContribution: hardcover.EditionContribution{
		Contribution: role,
		Author:       hardcover.EditionContributionAuthorAuthors{Id: id, Name: name},
	}}
}

func TestHardcoverCreditsCoAuthors(t *testing.T) {
	t.Parallel()
	// Starship Liberator: Hardcover lists VanDyke, then Larson, both with no
	// role. VanDyke is the primary author; Larson becomes a co-author.
	primary := hardcover.ContributionsAuthorAuthors{AuthorInfo: hardcover.AuthorInfo{Id: 11, Name: "David VanDyke"}}
	work := []credit{{id: 11, name: "David VanDyke"}, {id: 12, name: "B. V. Larson"}}
	edition := []hardcover.EditionInfoContributions{
		editionContribution(11, "David VanDyke", ""),
		editionContribution(12, "B. V. Larson", "Author"),
		editionContribution(13, "Ada Fernwood", "Narrator"),
		editionContribution(14, "Bram Okonkwo", "Übersetzung"),
		editionContribution(15, "Cleo Marsh", "Packager"),
		editionContribution(16, "Dov Lindqvist", "Adaptation: Dramatization"),
	}

	got := hardcoverCredits(primary, work, edition, _readingFormatListened, "Audible Audio")

	assert.Equal(t, []contributorResource{
		{ForeignID: 11, Role: RoleAuthor, Name: "David VanDyke"},
		{ForeignID: 13, Role: RoleNarrator, Name: "Ada Fernwood", RoleRaw: "Narrator"},
		{ForeignID: 12, Role: RoleCoAuthor, Name: "B. V. Larson"},
		{ForeignID: 14, Role: RoleTranslator, Name: "Bram Okonkwo", RoleRaw: "Übersetzung"},
		{ForeignID: 15, Role: RoleOther, Name: "Cleo Marsh", RoleRaw: "Packager"},
		{ForeignID: 16, Role: RoleAdapter, Name: "Dov Lindqvist", RoleRaw: "Adaptation: Dramatization"},
	}, got)
}

func TestHardcoverCreditsReaderOnPrint(t *testing.T) {
	t.Parallel()
	// "Reader" on a print book is not a narrator: it stays, as Other.
	primary := hardcover.ContributionsAuthorAuthors{AuthorInfo: hardcover.AuthorInfo{Id: 21, Name: "Cixin Liu"}}
	edition := []hardcover.EditionInfoContributions{
		editionContribution(21, "Cixin Liu", ""),
		editionContribution(22, "Ken Liu", "Translator"),
		editionContribution(23, "Eli Brandt", "Reader"),
	}

	got := hardcoverCredits(primary, []credit{{id: 21, name: "Cixin Liu"}}, edition, 1, "Hardcover")

	assert.Equal(t, []contributorResource{
		{ForeignID: 21, Role: RoleAuthor, Name: "Cixin Liu"},
		{ForeignID: 22, Role: RoleTranslator, Name: "Ken Liu", RoleRaw: "Translator"},
		{ForeignID: 23, Role: RoleOther, Name: "Eli Brandt", RoleRaw: "Reader"},
	}, got)
}

func TestEditionCreditsNoExtraRequests(t *testing.T) {
	t.Parallel()
	f, srv := newFakeHardcover(t)
	g := newNarratorGetter(t, srv)

	_, _, _, err := g.GetBook(t.Context(), 30000001, nil)
	require.NoError(t, err)

	// One edition lookup, as before the credits: they come in the same query.
	assert.Equal(t, int64(1), f.requests.Load())
}

func TestAlternateNames(t *testing.T) {
	t.Parallel()
	assert.Equal(t, []string{"Shirtaloon", "T. Deverell"}, alternateNames(json.RawMessage(`["Shirtaloon", " ", "T. Deverell", "Shirtaloon"]`)))
	assert.Equal(t, []string{}, alternateNames(nil))
	assert.Equal(t, []string{}, alternateNames(json.RawMessage(`{"a": 1}`)))
}

func bookContribution(id int64, name, role, alternates string) hardcover.GetBooksSeriesBooksContributions {
	return hardcover.GetBooksSeriesBooksContributions{CreditContribution: hardcover.CreditContribution{
		Contribution: role,
		Author: hardcover.CreditContributionAuthorAuthors{
			Id: id, Name: name, Alternate_names: json.RawMessage(alternates),
		},
	}}
}

func TestBookCredits(t *testing.T) {
	t.Parallel()
	// He Who Fights with Monsters: Hardcover lists the pen name and the real
	// name as two authors.
	got := bookCredits([]hardcover.GetBooksSeriesBooksContributions{
		bookContribution(31, "Shirtaloon", "", `["Travis Deverell"]`),
		bookContribution(32, "Travis Deverell", "", `null`),
		bookContribution(33, "Fen Ito", "Narrator", ``),
		bookContribution(34, "Gil Moreau", "Reader", ``),
		bookContribution(35, "Hana Sato", "Foreword", ``),
	})

	assert.Equal(t, []BookCreditResource{
		{ForeignID: 31, Name: "Shirtaloon", Role: RoleAuthor, AlternateNames: []string{"Travis Deverell"}},
		{ForeignID: 32, Name: "Travis Deverell", Role: RoleCoAuthor, AlternateNames: []string{}},
		{ForeignID: 33, Name: "Fen Ito", Role: RoleNarrator, RoleRaw: "Narrator", AlternateNames: []string{}},
		{ForeignID: 34, Name: "Gil Moreau", Role: RoleOther, RoleRaw: "Reader", AlternateNames: []string{}},
		{ForeignID: 35, Name: "Hana Sato", Role: RoleForeword, RoleRaw: "Foreword", AlternateNames: []string{}},
	}, got)
}
