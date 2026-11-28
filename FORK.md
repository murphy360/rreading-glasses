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
Hardcover's free tier allows 60 requests a minute, 10 top-level fields in one
request, and 5,000 requests a day:

```
ratelimit-policy: "Free";q=60;w=60;burst=10, "daily";q=5000;w=86400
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
| Retry on 429 and 5XX: 5 tries, waits of 2, 4, 8 and 16 seconds, or longer if `Retry-After` says so | `internal/hclimit.go` (`RetryTransport`) | always on for Hardcover |
| Request budget: at most 60 a minute and 5,000 a day, both sliding windows. Past 90% of the daily limit, requests are paced to one every 17 seconds (the rate 5,000 a day sustains). A request that cannot get a slot before its deadline fails at once with a 429. | `internal/hclimit.go` (`RequestBudget`) | `--hardcover-minute-limit`, `RG_HC_MINUTE_LIMIT`; `--hardcover-daily-limit`, `RG_HC_DAILY_LIMIT` (0 turns a limit off) |
| A batch error that names no query, or a response with no data for a query, fails those queries. Upstream hands them empty data, which looks like "not found" and is cached for a week. | `internal/graphql.go` (`WithStrictErrors`) | always on for Hardcover |
| An author refresh that found no works, or failed for a reason that may pass (429, 5XX, timeout, a listing page that failed), is not kept as the truth. The cached author is expired and refreshed again on its next request. | `internal/controller.go` (`WithIncompleteAuthorRetry`), one call in `internal/hardcover.go` | always on for Hardcover |
| A batch timeout of 2 minutes instead of 60 seconds, to leave room for retries | `internal/graphql.go` (`WithTimeout`) | always on for Hardcover |

Prometheus metrics on `/metrics`:

- `rg_upstream_daily_requests`: requests sent to Hardcover in the last 24 hours.
- `rg_upstream_daily_limit`: the configured daily limit.
- `rg_upstream_requests_total{status}`: Hardcover responses by status.
- `rg_upstream_retries_total`: retried requests.
- `rg_upstream_budget_total{type}`: requests the budget delayed or refused.
- `rg_gql_total{type="batches_split"}`: batches split because they were too big.
- `rg_controller_total_operations{type="author_refresh_incomplete"}`: author
  refreshes that will be retried.

The budget counts from when the server starts. It does not know about
requests made before a restart, or by other clients using the same key.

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

## Where it runs

One self-hosted instance with its own Postgres serves the owner's Bookshelf
audiobook instance on the home server, so it does not depend on the shared
`api.bookinfo.pro`.

## Keeping up with upstream

Merge upstream `main` into a branch and open a pull request (merge, never
rebase a published branch).
