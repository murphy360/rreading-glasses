package internal

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/go-chi/chi/v5/middleware"
)

// Fork (murphy360/tome#231): stale-while-revalidate. A cached answer never
// expires for serving. An entry past its freshness window is served at once
// and refreshed in the background lane, so it never goes ahead of a request a
// client waits on (murphy360/tome#221), and the refreshed answer replaces it.
// Not found answers stay short-lived, and an entry expired on purpose (a
// DELETE, or an incomplete author refresh) is loaded again before it is
// served, as before.

const (
	// _defaultFresh is how long a cached answer counts as fresh. Older ones
	// are still served, and refreshed in the background.
	_defaultFresh = 7 * 24 * time.Hour

	// _defaultMissingTTL is how long a not found answer is kept. It may be
	// fixed upstream soon, so it is asked again once this passes.
	_defaultMissingTTL = 24 * time.Hour

	// _revalidateRetry is how long a stale entry whose refresh failed is
	// served before its refresh is tried again.
	_revalidateRetry = time.Hour

	// _revalidateTimeout bounds one background refresh.
	_revalidateTimeout = 5 * time.Minute

	// _revalidateWorkers is how many background refreshes run at once.
	// Their queries share the background lane with author refreshes.
	_revalidateWorkers = 8
)

// freshness holds how long each kind of cached answer counts as fresh.
type freshness struct {
	author, work, edition, series, seriesBooks, bookSeries, narrator, narratorSearch time.Duration

	// missing is how long a not found answer is kept.
	missing time.Duration
}

// newFreshness derives every kind's window from one setting. Editions and a
// book's series change least, so they stay fresh four times as long, as they
// did before (28 and 30 days). Narrator searches stay fresh a day at most,
// like searches.
func newFreshness(fresh, missing time.Duration) freshness {
	if fresh <= 0 {
		fresh = _defaultFresh
	}
	if missing <= 0 {
		missing = _defaultMissingTTL
	}
	return freshness{
		author:         fresh,
		work:           fresh,
		edition:        4 * fresh,
		series:         fresh,
		seriesBooks:    fresh,
		bookSeries:     4 * fresh,
		narrator:       fresh,
		narratorSearch: min(fresh, _searchTTL),
		missing:        missing,
	}
}

// WithFreshness sets how long cached answers count as fresh (fresh, the base
// for every kind, see newFreshness) and how long not found answers are kept
// (missing). Zero keeps the default.
func WithFreshness(fresh, missing time.Duration) ControllerOption {
	return func(c *Controller) { c.ttl = newFreshness(fresh, missing) }
}

// withClock replaces the controller's clock in tests.
func withClock(now func() time.Time) ControllerOption {
	return func(c *Controller) { c.now = now }
}

// cacheState says how a cached entry may be used.
type cacheState int

const (
	// cacheMiss means there is nothing to serve: load it now.
	cacheMiss cacheState = iota
	// cacheFresh means serve it.
	cacheFresh
	// cacheStale means serve it and refresh it in the background.
	cacheStale
)

func (s cacheState) String() string {
	switch s {
	case cacheFresh:
		return "fresh"
	case cacheStale:
		return "stale"
	}
	return "miss"
}

// classify says how an entry read from the cache may be used. See the cache
// interface for what its TTL means.
func classify(val []byte, ttl time.Duration, ok bool) cacheState {
	switch {
	case !ok:
		return cacheMiss
	case ttl > 0:
		return cacheFresh
	case ttl < 0:
		return cacheMiss // Expired on purpose: load it again now.
	case slices.Equal(val, _missing):
		return cacheMiss // Not found is short-lived: ask again once it is stale.
	}
	return cacheStale
}

// lookup reads key for an answer and counts how it can be used.
func (c *Controller) lookup(ctx context.Context, key string) ([]byte, time.Duration, cacheState) {
	val, ttl, ok := c.cache.GetWithTTL(ctx, key)
	state := classify(val, ttl, ok)
	c.metrics.cacheLookupInc(state)
	return val, ttl, state
}

// serveCached answers from the cache when it can: a fresh entry as it is, a
// stale one at once while load refreshes it in the background. With nothing
// to serve, load runs now.
//
// load loads the answer and caches it, a not found answer too. It gets the
// value cached before, if any, which can help it.
func (c *Controller) serveCached(ctx context.Context, key string, load func(ctx context.Context, cached []byte) (ttlpair, error)) (ttlpair, error) {
	cached, ttl, state := c.lookup(ctx, key)
	if slices.Equal(cached, _missing) {
		if state == cacheFresh {
			return ttlpair{}, errNotFound
		}
		cached = nil
	}
	switch state {
	case cacheFresh:
		return ttlpair{bytes: cached, ttl: ttl}, nil
	case cacheStale:
		c.revalidate(key, func(ctx context.Context) error {
			_, err := load(ctx, cached)
			return err
		})
		return ttlpair{bytes: cached}, nil
	}
	return load(ctx, cached)
}

// revalidation is a stale entry's background refresh.
type revalidation struct {
	key     string
	refresh func(context.Context) error
}

// revalidate queues a stale entry's refresh in the background lane. A key
// already queued, or whose last refresh failed less than _revalidateRetry ago,
// is not queued again.
func (c *Controller) revalidate(key string, refresh func(context.Context) error) {
	if until, failed := c.revalFailed.Load(key); failed {
		if c.now().Before(until.(time.Time)) {
			return
		}
		c.revalFailed.Delete(key)
	}
	if _, queued := c.revalPending.LoadOrStore(key, struct{}{}); queued {
		return
	}
	c.metrics.revalidationsWaitingAdd(1)
	go func() { c.revalC <- revalidation{key: key, refresh: refresh} }()
}

// runRevalidations refreshes queued stale entries, a few at a time, until ctx
// is done.
func (c *Controller) runRevalidations(ctx context.Context) {
	revals := accumulate(c.revalC, &slicebuffer[revalidation]{})
	for {
		select {
		case <-ctx.Done():
			return
		case r := <-revals:
			c.revalG.Go(func() error {
				c.runRevalidation(ctx, r)
				return nil
			})
		}
	}
}

func (c *Controller) runRevalidation(ctx context.Context, r revalidation) {
	// No client waits on this: it is background work.
	ctx = context.WithValue(background(context.WithoutCancel(ctx)), middleware.RequestIDKey, "revalidate-"+r.key)
	ctx, cancel := context.WithTimeout(ctx, _revalidateTimeout)
	defer cancel()

	defer func() {
		if p := recover(); p != nil {
			Log(ctx).Error("panic", "details", p)
		}
		c.revalPending.Delete(r.key)
		c.metrics.revalidationsWaitingAdd(-1)
	}()

	err := r.refresh(ctx)
	if errors.Is(err, errNotFound) {
		err = nil // A real answer, and cached as one.
	}
	c.metrics.revalidationInc(err)
	if err != nil {
		Log(ctx).Warn("problem refreshing stale entry", "key", r.key, "err", err)
		c.revalFailed.Store(r.key, c.now().Add(_revalidateRetry))
	}
}
