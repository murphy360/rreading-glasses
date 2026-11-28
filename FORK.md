# About this fork

This is a fork of [blampe/rreading-glasses](https://github.com/blampe/rreading-glasses).
It follows upstream `main`. Features are written so each can be offered
upstream on its own.

## Build and image (fork only)

- `.github/workflows/fork-image.yml` publishes one image,
  `ghcr.io/murphy360/rreading-glasses:goodreads`, for `linux/amd64`, on pushes
  to `main`. It is upstream's Goodreads build (`RGPATH=./cmd/rggr`), the same as
  `blampe/rreading-glasses:latest`. Each push also tags `goodreads-<commit>`.
- Before the image is built, the unit tests run with `-short`, a Postgres
  service and no secrets. `TestGRGetBookDataIntegrity` is skipped: without
  upstream's CI secrets it waits on a live upstream until the timeout.
- No Hardcover image and no `arm64` build. Use upstream's images for those.
- This workflow and this file are fork-only. They are never offered upstream.

## Where it runs

One self-hosted instance with its own Postgres serves the owner's Bookshelf
audiobook instance on the home server, so it does not depend on the shared
`api.bookinfo.pro`.

## Keeping up with upstream

Merge upstream `main` into a branch and open a pull request (merge, never
rebase a published branch).
