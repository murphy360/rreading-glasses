# About this fork

This is a fork of [blampe/rreading-glasses](https://github.com/blampe/rreading-glasses).
It follows upstream `main`. Features are written so each can be offered
upstream on its own.

## Build and image (fork only)

- `.github/workflows/fork-image.yml` publishes one image,
  `ghcr.io/murphy360/rreading-glasses:goodreads`, for `linux/amd64`, on pushes
  to `main`. It is upstream's Goodreads build (`RGPATH=./cmd/rggr`), the same as
  `blampe/rreading-glasses:latest`. Each push also tags `goodreads-<commit>`.
- Tests are upstream's `ci` workflow, which runs on every pull request. The
  image workflow does not run them again: run after run, a different
  timing-sensitive test hung without upstream's CI secrets.
- No Hardcover image and no `arm64` build. Use upstream's images for those.
- This workflow and this file are fork-only. They are never offered upstream.

## Narrators (Hardcover build)

Upstream drops narrators: `bestAuthor()` skips Hardcover contributions such
as "narrator" and "reading". This fork passes them through, so a client can
follow narrators. The Goodreads build is unchanged.

What differs:

- **Editions list their narrators.** Each edition's `Contributors` keeps the
  primary author first, as before (`{"ForeignId": ..., "Role": "Author"}`).
  After it come the narrators: `{"ForeignId": <Hardcover author id>, "Role":
  "Narrator", "Name": "..."}`, from contributions "narrator", "reading" and
  "author/narrator" (any case), once each. An author who narrates is listed
  twice: as Author and as Narrator.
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
request.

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
each narrated (capped at 1,000). Candidates who narrated nothing are left
out; the most narrated come first. Two Hardcover requests; cached 24 hours.

```json
[{"ForeignId": 1001, "Name": "Ray Porter", "Url": "https://hardcover.app/authors/ray-porter", "NarratedCount": 450}]
```

### Offering it upstream

It is written to stand alone: one new file (`internal/narrators.go`), new
queries, two routes, and the contributor change in `hardcover.go`. Upstream
could take the contributor change on its own first, since it is invisible to
existing clients. Not offered yet; the owner decides.

## Where it runs

One self-hosted instance with its own Postgres serves the owner's Bookshelf
audiobook instance on the home server, so it does not depend on the shared
`api.bookinfo.pro`.

## Keeping up with upstream

Merge upstream `main` into a branch and open a pull request (merge, never
rebase a published branch).
