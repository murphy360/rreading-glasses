# Upstream ledger

Fork of [blampe/rreading-glasses](https://github.com/blampe/rreading-glasses). Patches this fork carries and where each one stands upstream. The process is the owner's `upstream-fix` skill. The daily "Upstream PR watcher" reads this file. Feature details are in [FORK.md](FORK.md).

- **Upstream default branch:** `main`
- **Carry branch (image built from it):** `main` (upstream comes in by merge, never rebase)
- **Tracking issue:** murphy360/tome#168
- **Upstream rules:** no CONTRIBUTING file, no PR template, no CLA or DCO, no AI policy found. CODE_OF_CONDUCT.md only. CI (`ci` workflow) runs `make lint` and `make test`.
- **Upstream activity (checked 2026-11-28):** last commit 2026-04-25. About 10 outside PRs open with no maintainer response (oldest 2026-09-02). No GitHub releases or tags. Expect no answer. Do not nudge.
- **Test command (Docker, from the repo root):** start `docker run -d --rm --name rg-pg -e POSTGRES_USER=postgres -e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=test postgres:17`, then `docker run --rm --network container:rg-pg -v $PWD:/src -w /src golang:1.26-alpine go test -count=1 -short -timeout 5m ./...`. Add `-skip 'TestGRGetBookDataIntegrity'` (it waits on a live Goodreads without secrets). TestIncrementalDenormalization no longer hangs since #10. Then give files back to uid 1000.
- **Released means:** no releases upstream. A fix is released once upstream's Docker Hub image (`blampe/rreading-glasses:hardcover` for Hardcover changes, `:latest` for Goodreads) is built from a commit that contains the merge (its SLSA provenance names the revision).
- **Rollback:** `blampe/rreading-glasses:hardcover` with the same token file and Postgres (drop the fork-only endpoints from clients first).

## Patches

| Patch | Fork branch / PR | Upstream issue | Upstream PR | Offer branch | Status | Drop when |
|---|---|---|---|---|---|---|
| Denormalization pending count race (CI hang) | `fix/denorm-pending-race` (#10) | #612 | none | `offer/denorm-pending-race` | queued | released upstream |
| Narrators on editions (Hardcover) | `feat/narrators` (#3, #5, #6) | none | none | none | local | upstream has narrators on editions |
| Narrator endpoints `/narrator/{id}`, `/narrator/search` | (#3, #6) | none | none | none | local | upstream has an equivalent |
| Ambiguous narrator roles only on audio editions | `feat/reader-audio-only` (#9) | none | none | none | local | goes with narrators |
| Free-tier limits: batch size, 429 retry, daily cap, capacity split, strict batch errors, failed author lists retried | `feat/hardcover-free-tier` (#4) | #595 | #596 by bmbarnett covers batch size and retry | none | carried | upstream merges #596 or equivalent; then offer the extras one at a time |
| Every credit on editions with a normalised role, authors' alternate names, credits on `GET /book/series` (Hardcover) | `feat/all-credits` | none | none | none | local | upstream keeps every credit; goes with narrators |
| Every series of a book, `GET /book/series` (Hardcover) | `feat/book-series-all` | none | none | none | local | upstream has an equivalent |
| Every book of a series in order, `GET /series/{id}/books` (Hardcover) | `feat/series-books` | none | none | none | local | upstream has an equivalent |
| Interactive lane: searches and lookups ahead of background refreshes, a token reserve, a bounded wait, one-request search hits (Hardcover) | `feat/interactive-lane` | none | none | none | local | upstream has an equivalent; offer after the free-tier PRs |
| Search warms its hits' authors and works (8 works to a query), so the lookups that follow are cache hits (Hardcover) | `feat/search-warm-works`, `feat/search-warm-authors` | none | none | none | local | upstream has an equivalent; goes with the interactive lane |
| Serve stale and refresh in the background, short-lived not found answers, a size cap with least recently used eviction (both builds) | `feat/stale-while-revalidate` | none | none | none | local | upstream has an equivalent |
| Keep earlier batches when denormalizing (by jlafuenti) | `carry/upstream-614` (#7) | #602 | #614 (not ours) | none | carried | upstream merges #614 |

Offer order: 1) the race fix (small, helps every contributor's CI). 2) An issue asking whether narrators on editions are wanted (blampe planned it in #205), then a small PR if yes. The free-tier extras wait for #596. Draft texts: `~/Software/rreading-glasses-upstream-*.md` on dontpanic.

Offer branches are built from upstream `main` with fresh, generic commit messages. This fork's own commits name private repos and must never be offered as they are.

## Fork-only commits

Never offered upstream (subjects start with `Fork:`).

- `.github/workflows/fork-image.yml`: publishes `ghcr.io/murphy360/rreading-glasses:goodreads` and `:hardcover` (amd64) from `main` (#1, #2, #4).
- FORK.md and this ledger.

## Log

- 2026-11-28: forked; image workflow; free-tier limits (#4) and narrators (#3, #5, #6) merged; `:hardcover` deployed on dontpanic.
- 2026-11-28: carried upstream #614 (#7, rebased to keep jlafuenti as author); audio-only rule for Reader, Reading and Narration (#9); both deployed. Race fix for #612 in progress.
- 2026-11-28: race fix for #612 merged in the fork (#10): 4 hangs in 620 stress runs before, none in 3,600 after. Offer branch `offer/denorm-pending-race` (one commit on upstream main, authored by the owner), draft `~/Software/rreading-glasses-upstream-pr-denorm-race.md`, not posted.
- 2026-11-28: thank-you comment for #614 drafted (`~/Software/rreading-glasses-upstream-comment-614.md`), waiting for a real cold-rebuild result and the owner's yes.
- 2026-11-28: draft upstream issue for narrators written (`~/Software/rreading-glasses-upstream-issue-narrators.md`), not posted.
- 2026-11-28: free-tier row: the minute limit is now a token bucket like Hardcover's (10 tokens, 1 a second, one per query in a batch), synced from Hardcover's rate limit headers, with `RG_HC_BURST` (`fix/hardcover-token-bucket`). The request count let 8-query batches through 8 times too fast.
- 2026-11-29: `GET /book/series?title=&author=` lists every series of a Hardcover book with its position (null when unnumbered) and book count, for Tome's universes (murphy360/tome#187).
- 2026-11-30: interactive lane (`feat/interactive-lane`, murphy360/tome#221): requests a client waits on go ahead of author refreshes and denormalization, background work leaves 5 tokens (`RG_HC_RESERVE`), an interactive query waits at most 20 s (`RG_HC_INTERACTIVE_WAIT`), and a search loads its hits in one request. Built on the free-tier budget, so it waits with that row.
- 2026-11-30: search warms its works (`feat/search-warm-works`, murphy360/tome#224): a search loads its uncached hits' works with `GetWorks`, 8 to a query, before it answers, so Bookshelf's `/work` lookups that follow come from the cache. A cold Bookshelf book lookup took 27 to 32 s before.
- 2026-11-30: search warms its hits' authors too, first, in its own lane (`feat/search-warm-authors`, murphy360/tome#224). With works only, Bookshelf's `/author` lookups joined background author loads and waited up to 1m13s.
- 2026-11-30: the reserve defaults to two thirds of the burst (`DefaultReserve`, 20 of 30; was 5), so a search with its warm-up (15 to 25 tokens) starts at once (`feat/reserve-scales-with-burst`, murphy360/tome#224).
- 2026-11-30: a search returns up to 40 hits, not 15 (`RG_SEARCH_LIMIT`, `feat/search-40-hits`, murphy360/tome#226). Broad queries such as "warhammer 40,000" found too few books. Goes with the interactive lane row.
- 2026-12-01: Hardcover gives at most 25 hits a page, so a search asks for two pages to reach 40; and a search waits at most 4 s for its hits' authors, leaving out hits whose author is still loading (`feat/search-fast-hits`, murphy360/tome#226). Cold Bookshelf lookups for broad queries ("dragon", "pirates") took 47 s and 114 s with 25 hits before.
- 2026-12-01: the search's warm-up ends at its 4 s deadline: unfinished author loads are cancelled, and a hit whose author timed out or was refused is left out too (`fix/search-warm-deadline`, murphy360/tome#226). Live after #18, loads left running in the interactive lane made the next search wait 22 s, and hits whose author had timed out sent Bookshelf to load them one at a time.
- 2026-12-01: `GET /series/{id}/books` (`feat/series-books`, murphy360/tome#228): a series' books in order with titles, authors, covers and their other series. Local only.
- 2026-12-01: a search warms at most 8 uncached authors (`fix/search-warm-few-authors`, murphy360/tome#226). Warming every new author of a broad query emptied the 30-token bucket, so the next cold search spent 4 to 5 s waiting for tokens and then kept 1 hit of 39 ("knights").
- 2026-12-01: `/series/{id}/books` pages until a short page, not until Hardcover's `books_count` (`fix/series-books-pages`, murphy360/tome#228). The Horus Heresy counts 93 books but has over 280 rows, so the list stopped at book 31.
- 2026-12-01: cache answers indefinitely (`feat/stale-while-revalidate`, murphy360/tome#231): a stale entry is served at once and refreshed in the background lane; not found answers kept 1 day (was 7); Postgres capped at 2 GB with least recently used eviction (new `last_access` column, written once a day per key). Settings `RG_CACHE_FRESH` (7 days), `RG_CACHE_MISSING_TTL`, `RG_CACHE_MAX_MB`, `RG_CACHE_EVICT_EVERY`. Touches upstream's controller and Postgres cache, so a merge from upstream may conflict there.
