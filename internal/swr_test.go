package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newFakeClock returns a fake clock (see hclimit_test.go) tests move with
// Advance.
func newFakeClock() *fakeClock {
	return &fakeClock{now: time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)}
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// clockCache is an in-memory cache whose entries go stale on a fake clock,
// the way the Postgres layer's do.
type clockCache struct {
	mu      sync.Mutex
	now     func() time.Time
	entries map[string]clockEntry
}

type clockEntry struct {
	val     []byte
	expires time.Time
}

var _ cache[[]byte] = (*clockCache)(nil)

func newClockCache(now func() time.Time) *clockCache {
	return &clockCache{now: now, entries: map[string]clockEntry{}}
}

func (c *clockCache) Get(ctx context.Context, key string) ([]byte, bool) {
	val, _, ok := c.GetWithTTL(ctx, key)
	return val, ok
}

func (c *clockCache) GetWithTTL(_ context.Context, key string) ([]byte, time.Duration, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok {
		return nil, 0, false
	}
	if !e.expires.After(_expiredOnPurpose) {
		return e.val, -1, true
	}
	return e.val, max(e.expires.Sub(c.now()), 0), true
}

func (c *clockCache) Set(_ context.Context, key string, val []byte, ttl time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[key] = clockEntry{val: val, expires: c.now().Add(ttl)}
}

func (c *clockCache) Expire(_ context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if e, ok := c.entries[key]; ok {
		e.expires = _expiredOnPurpose
		c.entries[key] = e
	}
	return nil
}

func (c *clockCache) Delete(_ context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, key)
	return nil
}

// seriesBooksSource answers series book lists, one version per call, and
// records the lane of each call. A call waits while gate is closed.
type seriesBooksSource struct {
	getter // Unused; only GetSeriesBooks is called.

	calls    atomic.Int32
	notFound atomic.Bool
	fail     atomic.Bool

	mu    sync.Mutex
	lanes []Lane
	gate  chan struct{}
}

func (s *seriesBooksSource) GetSeriesBooks(ctx context.Context, seriesID int64) (*SeriesBooksResource, error) {
	s.mu.Lock()
	gate := s.gate
	s.mu.Unlock()
	if gate != nil {
		<-gate
	}

	n := s.calls.Add(1)
	s.mu.Lock()
	s.lanes = append(s.lanes, laneOf(ctx))
	s.mu.Unlock()

	if s.notFound.Load() {
		return nil, errNotFound
	}
	if s.fail.Load() {
		return nil, errors.New("hardcover is down")
	}
	return &SeriesBooksResource{ForeignID: seriesID, Name: fmt.Sprintf("v%d", n)}, nil
}

func (s *seriesBooksSource) close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.gate = make(chan struct{})
}

func (s *seriesBooksSource) open() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.gate != nil {
		close(s.gate)
		s.gate = nil
	}
}

func (s *seriesBooksSource) lastLane() Lane {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lanes[len(s.lanes)-1]
}

func newSWRController(t *testing.T, clock *fakeClock, src *seriesBooksSource) (*Controller, *clockCache) {
	t.Helper()
	cache := newClockCache(clock.Now)
	ctrl, err := NewController(cache, src, nil, nil, WithFreshness(7*24*time.Hour, 24*time.Hour), withClock(clock.Now))
	require.NoError(t, err)
	go ctrl.Run(t.Context())
	return ctrl, cache
}

func seriesBooksName(t *testing.T, out []byte) string {
	t.Helper()
	var rsc SeriesBooksResource
	require.NoError(t, json.Unmarshal(out, &rsc))
	return rsc.Name
}

// TestStaleSeriesServedThenRefreshed is the ticket's first acceptance check:
// a series screen last fetched 30 days ago opens from the cache at once, and
// is refreshed in the background lane.
func TestStaleSeriesServedThenRefreshed(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	src := &seriesBooksSource{}
	ctrl, _ := newSWRController(t, clock, src)

	// A client's request is interactive.
	ctx := WithLane(t.Context(), LaneInteractive)

	out, ttl, err := ctrl.GetSeriesBooks(ctx, 42)
	require.NoError(t, err)
	assert.Equal(t, "v1", seriesBooksName(t, out))
	assert.Greater(t, ttl, time.Duration(0))
	assert.Equal(t, LaneInteractive, src.lastLane(), "a miss loads in the client's lane")

	// Within the freshness window the cache answers alone.
	clock.Advance(6 * 24 * time.Hour)
	out, _, err = ctrl.GetSeriesBooks(ctx, 42)
	require.NoError(t, err)
	assert.Equal(t, "v1", seriesBooksName(t, out))
	assert.EqualValues(t, 1, src.calls.Load())

	// 30 days later the upstream is slow, but the cached answer comes back
	// at once, as often as it is asked for.
	clock.Advance(24 * 24 * time.Hour)
	src.close()
	for range 5 {
		start := time.Now()
		out, ttl, err = ctrl.GetSeriesBooks(ctx, 42)
		require.NoError(t, err)
		assert.Equal(t, "v1", seriesBooksName(t, out))
		assert.Equal(t, time.Duration(0), ttl, "a stale answer gets no cache headers")
		assert.Less(t, time.Since(start), time.Second)
	}
	assert.EqualValues(t, 1, src.calls.Load(), "the refresh waits for the upstream")

	// The refresh runs once, in the background lane, and replaces the entry.
	src.open()
	require.Eventually(t, func() bool {
		out, _, err := ctrl.GetSeriesBooks(ctx, 42)
		return err == nil && seriesBooksName(t, out) == "v2"
	}, 5*time.Second, 10*time.Millisecond)
	assert.EqualValues(t, 2, src.calls.Load(), "five stale reads queue one refresh")
	assert.Equal(t, LaneBackground, src.lastLane())

	assert.GreaterOrEqual(t, counterValue(t, ctrl.metrics.totals.WithLabelValues("cache_stale")), float64(5))
	assert.Equal(t, float64(1), counterValue(t, ctrl.metrics.totals.WithLabelValues("revalidations")))
}

// TestNotFoundExpiresQuickly checks that a not found answer is kept only a
// short while, then asked again before answering.
func TestNotFoundExpiresQuickly(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	src := &seriesBooksSource{}
	src.notFound.Store(true)
	ctrl, _ := newSWRController(t, clock, src)
	ctx := t.Context()

	_, _, err := ctrl.GetSeriesBooks(ctx, 7)
	assert.ErrorIs(t, err, errNotFound)

	clock.Advance(12 * time.Hour)
	_, _, err = ctrl.GetSeriesBooks(ctx, 7)
	assert.ErrorIs(t, err, errNotFound)
	assert.EqualValues(t, 1, src.calls.Load(), "not found is cached for a while")

	// Hardcover adds the series; a day later it shows, in the same request.
	src.notFound.Store(false)
	clock.Advance(13 * time.Hour)
	out, _, err := ctrl.GetSeriesBooks(ctx, 7)
	require.NoError(t, err)
	assert.Equal(t, "v2", seriesBooksName(t, out))
}

// TestErrorsAreNotCached checks that a failed load is not kept, so the next
// request tries again.
func TestErrorsAreNotCached(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	src := &seriesBooksSource{}
	src.fail.Store(true)
	ctrl, _ := newSWRController(t, clock, src)

	_, _, err := ctrl.GetSeriesBooks(t.Context(), 8)
	require.Error(t, err)

	src.fail.Store(false)
	out, _, err := ctrl.GetSeriesBooks(t.Context(), 8)
	require.NoError(t, err)
	assert.Equal(t, "v2", seriesBooksName(t, out))
}

// TestExpiredOnPurposeLoadsNow checks that an entry expired on purpose (a
// DELETE) is loaded again before it is served, as before.
func TestExpiredOnPurposeLoadsNow(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	src := &seriesBooksSource{}
	ctrl, cache := newSWRController(t, clock, src)
	ctx := t.Context()

	_, _, err := ctrl.GetSeriesBooks(ctx, 9)
	require.NoError(t, err)

	require.NoError(t, cache.Expire(ctx, seriesBooksKey(9)))
	out, _, err := ctrl.GetSeriesBooks(ctx, 9)
	require.NoError(t, err)
	assert.Equal(t, "v2", seriesBooksName(t, out))
}

// TestFailedRefreshServesStale checks that a stale entry whose background
// refresh failed is still served, and is not refreshed again for a while.
func TestFailedRefreshServesStale(t *testing.T) {
	t.Parallel()
	clock := newFakeClock()
	src := &seriesBooksSource{}
	ctrl, _ := newSWRController(t, clock, src)
	ctx := t.Context()

	_, _, err := ctrl.GetSeriesBooks(ctx, 10)
	require.NoError(t, err)

	clock.Advance(30 * 24 * time.Hour)
	src.fail.Store(true)
	out, _, err := ctrl.GetSeriesBooks(ctx, 10)
	require.NoError(t, err)
	assert.Equal(t, "v1", seriesBooksName(t, out))
	require.Eventually(t, func() bool {
		return counterValue(t, ctrl.metrics.totals.WithLabelValues("revalidation_failures")) == 1
	}, 5*time.Second, 10*time.Millisecond)
	require.Eventually(t, func() bool {
		_, pending := ctrl.revalPending.Load(seriesBooksKey(10))
		return !pending
	}, 5*time.Second, 10*time.Millisecond)

	// Served stale, and not tried again within the hour.
	out, _, err = ctrl.GetSeriesBooks(ctx, 10)
	require.NoError(t, err)
	assert.Equal(t, "v1", seriesBooksName(t, out))
	time.Sleep(50 * time.Millisecond)
	assert.EqualValues(t, 2, src.calls.Load())

	// Later it is.
	src.fail.Store(false)
	clock.Advance(2 * time.Hour)
	_, _, err = ctrl.GetSeriesBooks(ctx, 10)
	require.NoError(t, err)
	require.Eventually(t, func() bool {
		out, _, err := ctrl.GetSeriesBooks(ctx, 10)
		return err == nil && seriesBooksName(t, out) == "v3"
	}, 5*time.Second, 10*time.Millisecond)
}

func TestClassify(t *testing.T) {
	t.Parallel()
	assert.Equal(t, cacheMiss, classify(nil, 0, false))
	assert.Equal(t, cacheFresh, classify([]byte("x"), time.Hour, true))
	assert.Equal(t, cacheFresh, classify(_missing, time.Hour, true), "not found is served while fresh")
	assert.Equal(t, cacheStale, classify([]byte("x"), 0, true))
	assert.Equal(t, cacheMiss, classify(_missing, 0, true), "stale not found is asked again")
	assert.Equal(t, cacheMiss, classify([]byte("x"), -1, true), "expired on purpose is loaded again")
}

func TestNewFreshness(t *testing.T) {
	t.Parallel()
	f := newFreshness(0, 0)
	assert.Equal(t, _defaultFresh, f.author)
	assert.Equal(t, _defaultFresh, f.work)
	assert.Equal(t, 4*_defaultFresh, f.edition)
	assert.Equal(t, _defaultMissingTTL, f.missing)
	assert.Equal(t, _searchTTL, f.narratorSearch)

	f = newFreshness(time.Hour, time.Minute)
	assert.Equal(t, time.Hour, f.seriesBooks)
	assert.Equal(t, time.Hour, f.narratorSearch)
	assert.Equal(t, time.Minute, f.missing)
}

// TestPostgresStaleAndExpiredOnPurpose checks the TTLs the Postgres layer
// reports, on a fake clock.
func TestPostgresStaleAndExpiredOnPurpose(t *testing.T) {
	ctx := t.Context()
	pg, err := newPostgresCache(ctx, "postgres://postgres@localhost:5432/test", nil)
	require.NoError(t, err)
	clock := newFakeClock()
	pg.now = clock.Now

	key := "swr-test-" + fmt.Sprint(time.Now().UnixNano())
	pg.Set(ctx, key, []byte("x"), time.Hour)
	_, ttl, ok := pg.GetWithTTL(ctx, key)
	require.True(t, ok)
	assert.InDelta(t, time.Hour.Seconds(), ttl.Seconds(), 1)

	clock.Advance(30 * 24 * time.Hour)
	val, ttl, ok := pg.GetWithTTL(ctx, key)
	require.True(t, ok)
	assert.Equal(t, []byte("x"), val, "a stale entry keeps its value")
	assert.Equal(t, time.Duration(0), ttl)

	require.NoError(t, pg.Expire(ctx, key))
	val, ttl, ok = pg.GetWithTTL(ctx, key)
	require.True(t, ok)
	assert.Equal(t, []byte("x"), val)
	assert.Less(t, ttl, time.Duration(0))

	require.NoError(t, pg.Delete(ctx, key))
}

// newEvictionCache returns a cache on its own schema, so eviction only sees
// the test's rows.
func newEvictionCache(t *testing.T, clock *fakeClock) (*LayeredCache, *pgcache) {
	t.Helper()
	ctx := t.Context()
	base, err := newDB(ctx, "postgres://postgres@localhost:5432/test")
	require.NoError(t, err)
	_, err = base.Exec(ctx, `CREATE SCHEMA IF NOT EXISTS evict_test; DROP TABLE IF EXISTS evict_test.cache;`)
	require.NoError(t, err)
	base.Close()

	pg, err := newPostgresCache(ctx, "postgres://postgres@localhost:5432/test?search_path=evict_test", nil)
	require.NoError(t, err)
	pg.now = clock.Now
	return &LayeredCache{wrapped: []cache[[]byte]{pg}, metrics: newCacheMetrics(nil), pg: pg}, pg
}

// TestEvictLeastRecentlyUsed is the ticket's second acceptance check: the
// cache stays under its cap, and the least recently used entries go first.
// Refreshes in flight and ASIN and ISBN lookups are never evicted.
func TestEvictLeastRecentlyUsed(t *testing.T) {
	ctx := t.Context()
	clock := newFakeClock()
	c, pg := newEvictionCache(t, clock)

	// 30 entries of about 8 kB each, written on day 0. Random bytes do not
	// compress, so each keeps its size.
	key := func(i int) string { return fmt.Sprintf("w%d", i) }
	for i := 1; i <= 30; i++ {
		val := make([]byte, 8000)
		for j := range val {
			val[j] = byte((i*7919 + j*104729) % 251)
		}
		c.Set(ctx, key(i), val, time.Hour)
	}
	c.Set(ctx, refreshAuthorKey(1), []byte("refreshing"), time.Hour)
	c.Set(ctx, asinKey("B000000001"), []byte("asin"), time.Hour)

	// Day 1: w21-w30 are read. Day 2: w11-w20 are. w1-w10 never are.
	clock.Advance(24 * time.Hour)
	for i := 21; i <= 30; i++ {
		_, ok := c.Get(ctx, key(i))
		require.True(t, ok)
	}
	require.NoError(t, pg.flushAccess(ctx))
	clock.Advance(24 * time.Hour)
	for i := 11; i <= 20; i++ {
		_, ok := c.Get(ctx, key(i))
		require.True(t, ok)
		_, ok = c.Get(ctx, key(i)) // A second read the same day costs nothing.
		require.True(t, ok)
	}
	pg.accessMu.Lock()
	assert.Len(t, pg.pendingAccess, 10, "each key is recorded once a day")
	pg.accessMu.Unlock()

	before, err := pg.size(ctx)
	require.NoError(t, err)
	limit := before.bytes * 6 / 10

	c.Evict(ctx, limit)

	after, err := pg.size(ctx)
	require.NoError(t, err)
	assert.LessOrEqual(t, after.bytes, limit)
	assert.Equal(t, float64(after.bytes), gaugeValue(t, c.metrics.size.WithLabelValues("bytes")))

	present := func(k string) bool {
		_, ok := pg.Get(ctx, k)
		return ok
	}
	for i := 1; i <= 10; i++ {
		assert.False(t, present(key(i)), "never read, so evicted first: %s", key(i))
	}
	for i := 11; i <= 20; i++ {
		assert.True(t, present(key(i)), "read most recently, so kept: %s", key(i))
	}
	kept := slices.DeleteFunc([]int{21, 22, 23, 24, 25, 26, 27, 28, 29, 30}, func(i int) bool { return !present(key(i)) })
	assert.NotEmpty(t, kept, "no more is evicted than needed")
	assert.True(t, present(refreshAuthorKey(1)), "an in-flight refresh is never evicted")
	assert.True(t, present(asinKey("B000000001")), "an ASIN lookup is never evicted")
	assert.Equal(t, float64(30-10-len(kept)), counterValue(t, c.metrics.totals.WithLabelValues("evictions")))

	// Under the cap, nothing more goes.
	c.Evict(ctx, limit)
	again, err := pg.size(ctx)
	require.NoError(t, err)
	assert.Equal(t, after, again)
}
