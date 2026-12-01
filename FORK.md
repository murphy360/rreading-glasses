# About this fork

This is a fork of [blampe/rreading-glasses](https://github.com/blampe/rreading-glasses).
It follows upstream `main`. Features are written so each can be offered
upstream on its own.

## Build and image (fork only)

- `.github/workflows/fork-image.yml` publishes two images for `linux/amd64` on
  pushes to `main`:
  - `ghcr.io/murphy360/rreading-glasses:goodreads` is upstream's Goodreads
    build (`RGPATH=./cmd/rggr`), the same as `blampe/rreading-glasses:latest`.
  - `ghcr.io/murphy360/rreading-glasses:hardcover` is the Hardcover build
    (`RGPATH=./cmd/rghc`), with the free-tier changes below.
  - Each push also tags `goodreads-<commit>` and `hardcover-<commit>`.
- Tests are upstream's `ci` workflow, which runs on every pull request. The
  image workflow does not run them again: run after run, a different
  timing-sensitive test hung without upstream's CI secrets.
- No `arm64` build. Use upstream's images for that.
- This workflow and this file are fork-only. They are never offered upstream.

## Hardcover's free tier

Upstream's Hardcover build fails on a free-tier API key
([blampe/rreading-glasses#595](https://github.com/blampe/rreading-glasses/issues/595)).
Hardcover's free tier limits a key with a token bucket and a daily count:

```
ratelimit-policy: "Free";q=60;w=60;burst=10, "daily";q=5000;w=86400
```

The bucket holds 10 tokens and refills at 1 a second (60 a minute). Every
top-level field in a request costs one token, so a batch of 8 queries costs
8. A request that needs more tokens than the bucket holds gets a 429, and one
with more than 10 fields gets a 403. The daily limit counts accepted
requests, whatever their size. A 429 does not count against the day.
Hardcover reports both on every response:

```
x-ratelimit-limit: 10
x-ratelimit-remaining: 3
ratelimit: "Free";r=3;t=7, "daily";r=4980;t=80000
retry-after: 5        (on a 429)
```

Upstream sends batches of 25 fields, so Hardcover refuses them with a 403
`request_exceeds_capacity`. It does not retry a 429. A refresh that failed is
then cached as the author's full list of works, and searches come back empty
with HTTP 200.

The fork changes this. The Goodreads build does not use any of it.

| Change | Where | Setting |
| --- | --- | --- |
| Batch size for Hardcover, default 8 | `cmd/rghc/main.go` | `--hardcover-batch-size`, `RG_HC_BATCH_SIZE` |
| A batch Hardcover says is too big is split to the size Hardcover reports and sent again. Later batches use that size. | `internal/graphql.go` (`WithCapacitySplit`) | always on for Hardcover |
| Retry on 429 and 5XX: 5 tries. A 5XX waits 2, 4, 8 and 16 seconds, or longer if `Retry-After` says so. A 429 waits for its `Retry-After` (or the backoff if it has none) in the budget, once, and then for the tokens the request needs | `internal/hclimit.go` (`RetryTransport`) | always on for Hardcover |
| Request budget, a token bucket like Hardcover's: it holds `RG_HC_BURST` tokens (10), refills at `RG_HC_MINUTE_LIMIT` a minute (60, so 1 a second), and a request costs one token per query in its batch. It follows Hardcover's headers: `x-ratelimit-remaining` (or `ratelimit` `r=`), less requests still in flight, lowers the tokens left after each response and sets them after a 429, and a `Retry-After` holds every request until then. Daily: 5,000 accepted requests in a sliding day, unless Hardcover reports its own daily remaining (`x-ratelimit-daily-remaining`, or `ratelimit` `"daily";r=`), which wins until its day resets. Past 90% of the daily limit, requests are paced to one every 17 seconds (the rate 5,000 a day sustains). A request that cannot get a slot before its deadline fails at once with a 429. | `internal/hclimit.go` (`RequestBudget`) | `--hardcover-minute-limit`, `RG_HC_MINUTE_LIMIT`; `--hardcover-burst`, `RG_HC_BURST`; `--hardcover-daily-limit`, `RG_HC_DAILY_LIMIT` (0 turns a limit off) |
| Batches wait in the queue until the bucket has room for them, so work beyond Hardcover's rate queues up instead of timing out in the HTTP client. A batch size bigger than `RG_HC_BURST` is lowered to it at startup, with a warning. | `internal/graphql.go` (`WithPacer`), `cmd/rghc/main.go` | always on for Hardcover |
| A batch error that names no query, or a response with no data for a query, fails those queries. Upstream hands them empty data, which looks like "not found" and is cached for a week. | `internal/graphql.go` (`WithStrictErrors`) | always on for Hardcover |
| An author refresh that found no works, or failed for a reason that may pass (429, 5XX, timeout, a listing page that failed), is not kept as the truth. The cached author is expired and refreshed again on its next request. | `internal/controller.go` (`WithIncompleteAuthorRetry`), one call in `internal/hardcover.go` | always on for Hardcover |
| A batch timeout of 2 minutes instead of 60 seconds, to leave room for retries | `internal/graphql.go` (`WithTimeout`) | always on for Hardcover |
| Two lanes: requests a client waits on go ahead of background work, which keeps a reserve of tokens free. See "Interactive lane" below. | `internal/lanes.go`, `internal/graphql.go` (`WithLanes`), `internal/hclimit.go` (`SetReserve`) | `--hardcover-reserve`, `RG_HC_RESERVE` (two thirds of the burst); `--hardcover-interactive-wait`, `RG_HC_INTERACTIVE_WAIT` (20s) |
| A search loads its hits in one request (one token) instead of a work and an edition request per hit (about 31 tokens for 15 hits) | `internal/hardcover.go` (`Search`, query `GetSearchHits`) | always on for Hardcover |
| A search warms its hits' authors and works (8 works to a query) before it answers, so the lookups a client makes next come from the cache. See "Search warms its works" below. | `internal/controller.go` (`warmSearch`, `warmWorks`), `internal/hardcover.go` (`getWorks`, query `GetWorks`) | always on for Hardcover |
| A search returns up to 40 hits (upstream asks for 15). Hardcover gives at most 25 a page, so it asks for two pages at once (a token each). The hits load in one request, and a broad query such as a fictional universe finds more of its books. `GET /book/series` still asks for 5. | `internal/hardcover.go` (`Search`, `searchPages`, `SetSearchLimit`), query `Search` | `--search-limit`, `RG_SEARCH_LIMIT` (40) |
| A search warms its hits' authors and works for at most 4 seconds. Hits whose author has not loaded by then (still loading, timed out or refused) are left out of that answer (metric `search_hits_deferred`). Unfinished loads are cancelled, so they do not hold the interactive lane's tokens from the next search; the works' background loads fetch those authors, so asking again later shows more. Only the first 8 authors that are not cached yet are warmed (two or three tokens each); hits by later new authors are left out too. Bookshelf asks for every hit's author one at a time, so a broad query by many new authors took it over a minute. | `internal/controller.go` (`warmSearch`, `_searchAuthorWait`) | always on for Hardcover |

Prometheus metrics on `/metrics`:

- `rg_upstream_daily_requests`: requests sent to Hardcover in the last 24 hours.
- `rg_upstream_daily_limit`: the configured daily limit.
- `rg_upstream_daily_remaining`: Hardcover's own daily remaining, as it last
  reported (-1 until it does).
- `rg_upstream_burst_tokens`: tokens left in the budget's bucket.
- `rg_upstream_requests_total{status}`: Hardcover responses by status.
- `rg_upstream_retries_total`: retried requests.
- `rg_upstream_budget_total{type}`: requests the budget delayed or refused
  (`burst`, `retry_after`, `daily`, `daily_pace`; `ready_*` for batches held
  in the queue).
- `rg_gql_total{type="batches_split"}`: batches split because they were too big.
- `rg_controller_total_operations{type="author_refresh_incomplete"}`: author
  refreshes that will be retried.
- `rg_gql_lane_queued{lane}`: queries waiting to be sent, `interactive` or
  `background`.
- `rg_gql_lane_wait_seconds{lane}`: how long queries waited to be sent.
- `rg_gql_total{type="interactive_wait_exceeded"}`: interactive queries that
  waited longer than `RG_HC_INTERACTIVE_WAIT`;
  `rg_gql_total{type="batches_abandoned"}`: batches dropped because every
  caller had given up.
- `rg_controller_total_operations{type="search_partial"}`: searches answered
  with only their cached hits.
- `rg_controller_total_operations{type="search_warmed_works"}`: works a
  search loaded into the cache; `{type="search_warmed_authors"}`: authors a
  search loaded (or found cached); `{type="search_warm_failed"}`: searches whose
  warming failed (their lookups load the works themselves).

The budget's own counts start when the server starts. Hardcover's headers
fill the gap: the first response after a restart, or after another client of
the same key used some of it, sets the bucket and the daily remaining to what
Hardcover says.

Before this (fork PR #4 as first merged) the minute limit counted requests,
not fields. With batches of 8 that let up to 480 tokens a minute through
against a refill of 60, and a library rebuild logged about 150 "upstream
throttled, retrying" lines every 10 minutes.

### Interactive lane

Before this, every query shared one queue. On 2026-11-30, after Bookshelf
moved to this server, eight author refreshes (whole bibliographies) used every
token, and a search waited 1m47s behind them, past Bookshelf's and Tome's
timeouts (murphy360/tome#221).

- **Two lanes.** Every HTTP request a client sends is interactive: `/search`,
  `/narrator/search`, `/book/series`, and single `/book`, `/work` and `/author`
  lookups. Work the server does on its own is background: author refreshes,
  the work and author fetches a book lookup starts, and denormalization. Work
  with no lane is background.
- **Interactive first.** The batched client keeps one queue per lane. Each
  flush sends every batch the bucket has room for, interactive batches first.
  No background batch goes while an interactive one waits, so a waiting search
  gets every token as it refills. Background work gets every token interactive
  work does not use.
- **Reserve.** Background work leaves `RG_HC_RESERVE` tokens (by default
  two thirds of the burst: 6 of 10, 20 of 30; it was 5 until the search
  warm-up below) in the
  bucket, so a search can start at once. The reserve shrinks for a batch too
  big to fit beside it, so background work never waits forever. It costs
  background work no rate, only its burst.
- **Bounded wait.** An interactive query that waits in the queue longer than
  `RG_HC_INTERACTIVE_WAIT` (20 s) gives up with a 503. A search then answers
  with its cached hits, as a 200 with `Cache-Control: no-store`; with none it
  returns the 503. A `/book/bulk` leaves the book out, as it always did for a
  book that failed. If every query of a batch gave up, the batch is not sent.
- **Cheaper searches.** A search used to load each hit's work and then its best
  edition: about 31 tokens for 15 hits, half a minute at one token a second,
  and the getter cached none of it. It now reads cached works and loads the
  rest in one `GetSearchHits` request (plus one if a hit points at a canonical
  work), and works out the best edition and primary author the same way. A
  cold search costs 2 or 3 tokens.

`TestLanesSearchDuringRefreshes` runs 8 refreshes (3 rounds of 8 queries each)
against a fake Hardcover with a bucket of 30 that refills at 1 a second. In
Hardcover time, a cold search took 1m43s with one shared queue and 1.2 s with
lanes; the refreshes finished in 2m52s (the bucket's floor is 2m44s). The test
runs 40 times faster than real time; `RG_LANE_REALTIME=1` runs it at the real
rate.

### Search warms its works

After the interactive lane, a search was fast, but a Bookshelf book lookup
for a new name still took 31 to 32 s, past Tome's 30 s timeout
(murphy360/tome#224). Bookshelf looks up every hit's work right after the
search, one at a time: about 15 `GET /work/{id}`. Cold, each was a `GetWork`
and then a `GetEdition` request, one after the other, and each waited for the
batched client's next flush (every second): about 2 s apiece.

- **Warm before answering.** When a search has hits whose works are not
  cached, it loads them before it answers, with `GetWorks`: one query per 8
  works (one token each, as a query costs one token however many rows it
  returns), all sent together in one request. Each work is built from its own
  editions exactly as `GetWork` builds it, and cached the way a `/work` lookup
  caches it, with the same background edition and author work.
- **Same lane as the search.** A search a client waits on warms in the
  interactive lane.
- **Authors first.** Bookshelf also asks for every hit's author
  (`GET /author/{id}`), before the works. The search loads each hit's author
  too, and starts those loads before the works, in its own lane. Warming a
  work starts background work that loads the same authors, and a lookup that
  joins a load in flight waits at that load's lane. The first deploy warmed
  only works: Bookshelf's `/author` calls joined the background loads and
  waited behind the author refreshes the warmed works started, 1 to 1m13s, so
  lookups took 64 and 84 s. Started first, the interactive loads are the ones
  the background work joins.
- **Left for `/work`.** Works that point at a canonical work, works with no
  primary author, and works whose best edition is not among their editions are
  not warmed. Their lookup loads them as before.
- **Best effort.** Warming waits at most 15 s. If it fails, the search still
  answers, and each lookup loads its own work as before.
- **Cost.** 15 works cost 2 tokens instead of 30. Each author costs what a
  `/author` lookup costs (2 tokens), now in the search instead of after it.

A search by an author's name now costs 15 to 25 tokens at once. With a
reserve of 5, background work held the bucket at 5, and such a search waited
for most of its tokens at one a second: 11.3 s for "rivers solomon" on
dontpanic (9 authors). The reserve now defaults to two thirds of the burst
(`DefaultReserve`, 20 of 30), so the search's burst is there. Background work
loses only burst, not rate.

`TestSearchWarmsWorks` plays Bookshelf against a fake Hardcover: a search with
10 hits, then each hit's author, then each hit's work. Before, the lookups sent
10 `GetWork` and 10 `GetEdition` requests; now the search sends two `GetWorks`
queries (8 and 2 works) and the 10 authors, and every lookup is a cache hit,
with the same bodies. `TestWarmWorksSkipsCachedAndCanonical` checks the
authors and works load in the search's lane. On dontpanic
(2026-11-30) a cold Bookshelf book lookup took 27 to 32 s before.

### Credit

[bmbarnett/rreading-glasses](https://github.com/bmbarnett/rreading-glasses),
by the author of #595, showed the fixes first (branch
`hardcover-ratelimit-resilience`): the `RG_HC_BATCH_SIZE` setting with a
default of 8, and a retry with 2, 4, 8 second backoff over 5 tries. This
fork's code is its own. It retries in an HTTP transport, so it can read
`Retry-After`, instead of matching status codes in error text. Both projects
are GPL-3.0.

### Offering it upstream

Each change can go as its own small pull request, after the owner approves
(upstream has been quiet since April 2026):

1. Batch size setting for `rghc`. Smallest and fixes the empty searches.
2. `RetryTransport` and `RequestBudget`, wired only in `cmd/rghc`.
3. `WithCapacitySplit`, so a smaller tier or a new limit does not need a
   setting change.
4. `WithStrictErrors` and `WithIncompleteAuthorRetry`. These touch shared
   code, so upstream may want them on for Goodreads too. Here they are options
   so the Goodreads build behaves exactly as upstream's.

## Narrators (Hardcover build)

Upstream drops narrators: `bestAuthor()` skips Hardcover contributions such
as "narrator" and "reading". This fork passes them through, so a client can
follow narrators. The Goodreads build is unchanged.

What differs:

- **Editions list their narrators.** Each edition's `Contributors` keeps the
  primary author first, as before (`{"ForeignId": ..., "Role": "Author"}`).
  After it come the narrators (and then every other credit, see "Every
  credit"): `{"ForeignId": <Hardcover author id>, "Role":
  "Narrator", "Name": "..."}`, once each. An author who narrates is listed
  twice: as Author and as Narrator.
- **Which credits count.** "Narrator" and "Author/Narrator" always count.
  "Reader", "Reading" and "Narration" count only on audio editions, because
  Hardcover also uses "Reader" on print books. An edition is audio when its
  `reading_format_id` is 2 (Listened) or 3 (Both), or its `edition_format`
  looks like audio ("audio", "audible", "mp3", "cassette", "listen", or "CD"
  as a whole word but not "CD-ROM"). Both checks are needed: audio CDs are
  sometimes marked Read. Any case matches. The roles live in one table
  (`_narratorRoleTable` in `internal/narrators.go`) that feeds both the Go
  check and the spellings sent to Hardcover.
- **Two new endpoints**, below. They return 501 on the Goodreads build.
- The edition query asks Hardcover for each edition's contributions (id and
  name only). The request count does not change.

Why contributors and not a new field: Bookshelf reads only
`Contributors.First().ForeignId` as the author (`BookInfoProxy.cs`,
`MapBulkBook` and `GetAuthorId`). It never reads `Role`, and it ignores
unknown JSON members. So narrators after the author change nothing there.
The server itself (`saveEditions`) also reads only the first contributor.

### API

`GET /narrator/{id}`: a narrator (a Hardcover author id) and the editions
they narrated, newest first. Pre-orders (future dates) are included; undated
editions come last. Cached like authors (about 7 days); `DELETE` refreshes it.
404 if the id narrated nothing. Up to 1,000 editions, 100 per Hardcover
request. Hardcover returns every edition with any narrator role; editions
whose only credit is an audio-only role on a print book are dropped in Go.
The query stays as light as before: a server-side filter on book credits made
Hardcover time out.

```json
{
  "ForeignId": 1001, "Name": "Ray Porter", "Url": "https://hardcover.app/authors/ray-porter",
  "Books": [{
    "ForeignId": 502, "ForeignWorkId": 9002,
    "Title": "...", "FullTitle": "...",
    "ReleaseDate": "2099-01-01", "ReleaseDateRaw": "2099-01-01",
    "Language": "eng", "Format": "Audible Audio",
    "Asin": "...", "Isbn13": "...", "AudioSeconds": 58000,
    "Role": "Narrator",
    "Author": {"ForeignId": 2002, "Name": "Dennis E. Taylor"}
  }]
}
```

`ForeignId` is the edition (`/book/{id}`), `ForeignWorkId` the work
(`/work/{id}`), `Author` the primary author (`/author/{id}`). One work can
appear more than once (several audio editions); dedupe by `ForeignWorkId`.

`GET /narrator/search?q=Ray%20Porter`: candidates for a narrator's name, as
found by Hardcover's author search (10 hits), with the number of editions
each narrated (capped at 1,000). The count is a ranking hint: it includes
"Reader" credits on print books. Candidates who narrated nothing are left
out; the most narrated come first. Two Hardcover requests; cached 24 hours.

```json
[{"ForeignId": 1001, "Name": "Ray Porter", "Url": "https://hardcover.app/authors/ray-porter", "NarratedCount": 450}]
```

### Offering it upstream

It is written to stand alone: one new file (`internal/narrators.go`), new
queries, two routes, and the contributor change in `hardcover.go`. Upstream
could take the contributor change on its own first, since it is invisible to
existing clients. Not offered yet; the owner decides.

## Every credit (Hardcover build)

Upstream keeps only the primary author. Hardcover's edition query already
fetches every contribution, so the rest were thrown away at no saving
(murphy360/tome#167): co-authors, translators, editors, adaptations, a
foreword. The Goodreads build is unchanged.

- **Editions list every credit.** Each edition's `Contributors` keeps the
  primary author first, as before, now with its `Name`. The narrators follow
  (see "Narrators"). Then every other credit, in Hardcover's order: the
  work's credits, then the edition's. Each has `ForeignId` (a Hardcover
  author id), `Name`, a normalised `Role`, and `RoleRaw`, Hardcover's text as
  given. A person is listed once per role.
- **Roles.** Hardcover's role is free text in many languages, with typos.
  `internal/credits.go` maps it to one of these. A whole-text table is tried
  first, then words inside the text, in this order; the first match wins.
  Unknown text is `Other`, with `RoleRaw` kept.

  | Role | Examples of Hardcover's text |
  | --- | --- |
  | `Author` | none, "Author", "Writer", "Autor", "Auteur", "Autore" (the primary author only) |
  | `Co-author` | any author text on someone other than the primary author; "Co-author", "c0-author", "With" |
  | `Narrator` | "Narrator", "Author/Narrator"; "Reader", "Reading", "Narration" on audio editions only |
  | `Translator` | "Translator", "Übersetzer", "Traductor", "Traduction", "Tłumacz" |
  | `Editor` | "Editor", "Edited by", "Herausgeber", "Writer, editor", "Compiler" |
  | `Illustrator` | "Illustrator", "Ilustrador", "Cover Art", "Artist", "Colorist" |
  | `Adapter` | "Adaptation: Audio", "Adaptation: Dramatization" (full cast) |
  | `Foreword` | "Foreword", "Introduction", "Preface", "Afterword", "Vorwort" |
  | `Other` | "Contributor", "Pseudonym", "Reader" on a print book, anything else |

- **Bookshelf is unchanged.** It reads only `Contributors.First().ForeignId`
  (`BookInfoProxy.cs`), so a co-written book stays one book under one author.
  Co-authors must never become Bookshelf authors: the book would turn into
  two, could be grabbed twice, and monitoring would change.
- **Authors carry their other names.** Hardcover's `alternate_names` (pen
  names, other spellings) is on every author, as `AlternateNames` on
  `/author/{id}` and in each work's authors. It is a list, never null on this
  build, so a client can tell "none" from an answer cached before this field
  existed (the key is missing there).
- **`GET /book/series` lists the credits too**, as `Contributors`: the first
  writer is `Author`, later writers `Co-author`, each credit with `Role`,
  `RoleRaw` and the person's `AlternateNames`. A work has no format, so only
  plain narrator roles count there. Tome reads a library book's credits from
  it.
- **No extra requests.** The fields come in the queries already sent
  (`TestEditionCreditsNoExtraRequests`).

Tests: `internal/credits_test.go` (co-authors, a translator, an unknown
role, roles in other languages, "Reader" on print, the book series credits).

## Every series of a book (Hardcover build)

Hardcover puts a book in several series at once. *Horus Rising* is in
"Warhammer 40,000" (unnumbered, over 1,000 books), "The Horus Heresy" #1 and a
German "Der große Bruderkrieg" #1. Bookshelf's work resource carries series,
but not whether a book is numbered in them or how big each series is. Tome
(murphy360/tome#187) uses both to suggest a "universe" above series: a big
unnumbered series beside a numbered one.

`GET /book/series?title=Horus%20Rising&author=Dan%20Abnett` finds the book with
Hardcover's book search, loads the first 5 hits' series in one light query,
and returns the first hit whose title fits (the same words, with or without a
subtitle, "&" as "and", a leading article dropped) and, when an author is
given, whose credits have the same surname and first initial:

```json
{
  "ForeignId": 7001, "Title": "Horus Rising", "Authors": ["Dan Abnett"],
  "Series": [
    {"ForeignId": 501, "Name": "Warhammer 40,000", "Position": null, "BooksCount": 1239},
    {"ForeignId": 503, "Name": "The Horus Heresy", "Position": 1, "BooksCount": 93}
  ]
}
```

`ForeignId` is the work (`/work/{id}`); a series' `ForeignId` is `/series/{id}`.
`Position` is null when the book is in the series unnumbered. Each series is
listed once. Two Hardcover requests (2 tokens); found answers are cached about
30 days, not found ones like books (7 days). `DELETE` with the same query
refreshes it. 404 when no hit fits, 501 on the Goodreads build.

It is one new file (`internal/bookseries.go`), one query and one route, and
could be offered upstream on its own. Not offered; the owner decides.

## Every book of a series (Hardcover build)

Tome (murphy360/tome#228) shows every book of a series, owned or not, and the
series a "universe" such as Warhammer 40,000 is made of. Upstream's
`/series/{id}` gives only work ids and positions, with no titles, authors or
covers, so a client would need one more lookup per book.

`GET /series/{id}/books` lists the series' books in order:

```json
{
  "ForeignId": 503, "Name": "The Horus Heresy", "BooksCount": 93,
  "Books": [
    {"ForeignId": 7001, "Title": "Horus Rising", "Position": 1, "Details": "1",
     "Authors": ["Dan Abnett"], "ReleaseDate": "2006-04-25",
     "ImageUrl": "https://...", "Compilation": false,
     "Series": [
       {"ForeignId": 501, "Name": "Warhammer 40,000", "Position": null, "BooksCount": 1239},
       {"ForeignId": 503, "Name": "The Horus Heresy", "Position": 1, "BooksCount": 93}
     ]}
  ]
}
```

- Numbered books come first, by position, one per position: the featured one,
  else the most read. Hardcover keeps translations and other duplicates at the
  same position. Unnumbered books follow, most read first.
- `Authors` are the credits with no role (or "Author"). With none, every
  credit counts.
- `Series` is every series the book is in, so a client can see which numbered
  series make up an unnumbered umbrella.
- One request (one token) per 250 books, so an umbrella of 1,239 books costs
  5. Pages go on until one is shorter than asked. Hardcover's `books_count`
  is no guide: The Horus Heresy counts 93 books but has over 280 rows
  (translations, editions, unnumbered stories). The query starts from `book_series`, so it nests no deeper than the
  other queries. Answers are kept indefinitely and refreshed in the
  background after 7 days (see "Cache: serve stale, refresh in the
  background"); not found ones are asked again after a day. `DELETE`
  refreshes one. 404 for a series with no books, 501 on the Goodreads
  build.

It is one new file (`internal/seriesbooks.go`), one query and one route, and
could be offered upstream on its own. Not offered; the owner decides.

## Cache: serve stale, refresh in the background (both builds)

Owner, 2026-12-01 (murphy360/tome#231): "Why 5 days? Can we cache
indefinitely and remove older items". Upstream treats an entry past its TTL
as a miss: the next request waits for Hardcover (or Goodreads) again and
spends tokens, even when nothing changed. An author past its TTL was loaded
again in the request, then its whole bibliography in the background.

The fork keeps answers indefinitely:

- **Serve stale.** A cached answer never expires for serving. Past its
  freshness window it is still served at once (with no `Cache-Control`
  header, so no one else caches the stale copy), and a refresh is queued.
- **Refresh in the background lane.** Each stale key is queued once, and up to
  8 refresh at a time. They run in the background lane (see "Interactive
  lane"), so they never go ahead of a request a client waits on. The new answer
  replaces the entry; a stale author's refresh is the usual one (the author,
  then all its works). A refresh that fails leaves the stale entry served,
  and that key is not tried again for an hour.
- **Freshness windows.** One setting, `RG_CACHE_FRESH` (7 days): authors,
  works, series, series book lists and narrators use it; editions and a book's
  series four times it (they change least; upstream kept them 28 and 30
  days); narrator searches a day at most. Each window is spread by up to half
  again, as before, so refreshes do not bunch.
- **Exceptions.** Not found answers are kept `RG_CACHE_MISSING_TTL` (1 day,
  was 7), then asked again in the request: they may be fixed soon. Errors are
  never cached. An entry expired on purpose (a `DELETE`, or an incomplete
  author refresh) is loaded again before it is served, as before. In-flight
  author refreshes (`ra<id>` keys) keep their handling.
- **Least recently used eviction.** `RG_CACHE_MAX_MB` (2048) caps the
  Postgres cache. Every hit, from memory or Postgres, notes the key once a day
  in memory; a minute later one statement writes the new `last_access`
  column for those keys, skipping rows already marked that day. Every
  `RG_CACHE_EVICT_EVERY` (1h, and a minute after start) the job adds up every
  row's stored size (`pg_column_size`, not the table's size on disk, which does
  not shrink on `DELETE`), and while it is over the cap drops the rows read
  least recently, down to nine tenths of the cap. It never drops `ra<id>`
  (refreshes in flight), `z<asin>` or `i<isbn>` keys (lookups that are only
  learned while loading editions). Dropped keys leave the memory cache too.
- **Clients can refresh in the background lane.** A request with the header
  `X-Request-Lane: background`, or the query parameter `lane=background`, runs
  in the background lane instead of the interactive one. Tome sends it when it
  refreshes a stale copy it holds itself.
- **New releases** do not depend on the cache: Tome reads them from the
  release feed (murphy360/tome#181), so a long-lived cache never hides a new
  book.

Schema change, through the usual "ensuring DB schema" step at start: `ALTER
TABLE cache ADD COLUMN IF NOT EXISTS last_access TIMESTAMPTZ NOT NULL DEFAULT
NOW()` and an index on it. A constant default makes the column instant on a
live table; existing rows count as read at upgrade time.

The Postgres layer now reports an entry expired with `Expire` with a
negative TTL, and one past its expiry with 0, so the controller can tell
them apart (`internal/postgres.go`, `classify` in `internal/revalidate.go`).

Metrics:

- `rg_controller_total_operations{type="cache_fresh"|"cache_stale"|"cache_miss"}`:
  how the answers clients asked for were found. Hit rate is
  (fresh + stale) / all three; `cache_stale` counts stale serves.
- `rg_controller_total_operations{type="revalidations"}` and
  `{type="revalidation_failures"}`: background refreshes done and failed;
  `rg_controller_pending_operations{type="revalidation"}`: queued or running.
- `rg_cache_size{type="bytes"|"entries"}`: the Postgres cache, measured
  hourly; `rg_cache_total{type="evictions"}`: entries dropped.
- `rg_cache_total{type="hits"|"misses"}` (upstream) counts every cache read,
  internal ones too.

Files: `internal/revalidate.go` and `internal/eviction.go` (new),
`internal/controller.go`, `internal/postgres.go`, `internal/schema.sql`,
`cmd/root.go` (`CacheConfig`). Tests: `internal/swr_test.go`, with a fake
clock. Could be offered upstream as one PR; not offered, the owner decides.

## Where it runs

One self-hosted instance with its own Postgres serves the owner's Bookshelf
audiobook instance on the home server, so it does not depend on the shared
`api.bookinfo.pro`.

## Keeping up with upstream

Merge upstream `main` into a branch and open a pull request (merge, never
rebase a published branch).
