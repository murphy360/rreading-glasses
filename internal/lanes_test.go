package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Khan/genqlient/graphql"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBudgetReserve(t *testing.T) {
	t.Parallel()

	b, clock := newTestBudget(60, 10, 0)
	b.SetReserve(5)
	bg := context.Background()
	interactive := WithLane(bg, LaneInteractive)

	// A background batch too big to fit beside the reserve may still empty
	// the bucket down to what is left over, so it never waits forever.
	start := clock.Now()
	require.NoError(t, b.Wait(bg, 8))
	assert.Equal(t, start, clock.Now(), "8 of 10 leaves 2, so only 2 are kept")
	b.Observe(8, http.StatusOK, nil)

	// Background work leaves 5 tokens: with 2 left it waits for 4 more.
	assert.Equal(t, 4*time.Second, b.ReadyIn(LaneBackground, 1, 0))
	// Interactive work takes what is there at once.
	assert.Zero(t, b.ReadyIn(LaneInteractive, 2, 0))
	assert.Equal(t, time.Second, b.ReadyIn(LaneInteractive, 2, 1), "tokens promised to batches on their way count as taken")

	require.NoError(t, b.Wait(interactive, 2))
	assert.Equal(t, start, clock.Now())
	b.Observe(2, http.StatusOK, nil)

	require.NoError(t, b.Wait(bg, 1))
	assert.Equal(t, 6*time.Second, clock.Now().Sub(start), "the bucket refilled to 6 before 1 was taken")
	b.Observe(1, http.StatusOK, nil)
}

// TestDefaultReserve checks a search with its warm-up starts at once on a
// bucket of 30 that background work keeps as low as it may.
func TestDefaultReserve(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 6, DefaultReserve(10))
	assert.Equal(t, 20, DefaultReserve(30))
	assert.Zero(t, DefaultReserve(0))

	searchCost := 20 // A search, its hits, 2 queries of works and 8 authors.
	for _, tc := range []struct {
		reserve int
		wait    time.Duration
	}{{5, 15 * time.Second}, {DefaultReserve(30), 0}} {
		b, _ := newTestBudget(60, 30, 0)
		b.SetReserve(tc.reserve)
		bg := context.Background()
		// Background work takes the bucket down to the reserve.
		for b.ReadyIn(LaneBackground, 1, 0) == 0 {
			require.NoError(t, b.Wait(bg, 1))
			b.Observe(1, http.StatusOK, nil)
		}
		assert.Equal(t, tc.wait, b.ReadyIn(LaneInteractive, searchCost, 0), "reserve %d", tc.reserve)
	}
}

func TestBudgetBackgroundYieldsToWaitingInteractive(t *testing.T) {
	t.Parallel()

	b := NewRequestBudget(600, 10, 0, nil) // Real time: 10 tokens a second.
	b.SetReserve(2)
	require.NoError(t, b.Wait(context.Background(), 8)) // Leaves 2.

	// An interactive request waiting for tokens holds background requests
	// back until it is through, even ones that would fit beside the reserve.
	done := make(chan struct{})
	go func() {
		defer close(done)
		assert.NoError(t, b.Wait(WithLane(t.Context(), LaneInteractive), 8))
	}()
	require.Eventually(t, func() bool {
		b.mu.Lock()
		defer b.mu.Unlock()
		return b.waitingInteractive == 1
	}, time.Second, time.Millisecond)

	b.mu.Lock()
	d, reason := b.delay(b.now(), 1, LaneBackground, 0, true)
	b.mu.Unlock()
	assert.Equal(t, "interactive", reason)
	assert.Positive(t, d)

	<-done
	b.mu.Lock()
	assert.Zero(t, b.waitingInteractive)
	b.mu.Unlock()
}

// laneScale runs the lane test at Hardcover's real rate or faster. At scale k,
// the bucket refills k times faster and every interval is k times shorter.
func laneScale() float64 {
	if os.Getenv("RG_LANE_REALTIME") != "" {
		return 1
	}
	return 40
}

// TestLanesSearchDuringRefreshes is the acceptance test for interactive lanes:
// 8 author refreshes keep the queue full while a cold search runs.
//
// The fake upstream is Hardcover's Supporter tier: a bucket of 30 tokens that
// refills at 1 a second, one token per top-level field. A refresh is 3 rounds
// of 8 queries at once, the way a refresh fans out over an author's books.
// The cold search is 2 queries one after the other: the search, then its hits
// in one request.
//
// Time is scaled up (see laneScale): set RG_LANE_REALTIME=1 to run it at
// Hardcover's real rate (about 3 minutes).
func TestLanesSearchDuringRefreshes(t *testing.T) {
	t.Parallel()
	k := laneScale()
	scaled := func(d time.Duration) time.Duration { return time.Duration(float64(d) / k) }

	const refreshes, rounds, fanout = 8, 3, 8

	run := func(t *testing.T, lanes bool) (search, total time.Duration, throttled int) {
		fake := newFakeHCBucket(time.Now)
		fake.capacity, fake.tokens, fake.rate = 30, 30, k
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)

		b := NewRequestBudget(int(60*k), 30, 0, nil)
		opts := []BatchOption{WithTimeout(scaled(10 * time.Minute)), WithStrictErrors(), WithPacer(b)}
		if lanes {
			b.SetReserve(5)
			opts = append(opts, WithLanes(scaled(20*time.Second)))
		}
		gql, err := NewBatchedGraphQLClient(srv.URL, &http.Client{Transport: NewRetryTransport(http.DefaultTransport, b, nil)},
			scaled(time.Second), 8, prometheus.NewRegistry(), opts...)
		require.NoError(t, err)

		start := time.Now()
		var wg sync.WaitGroup
		for r := range refreshes {
			wg.Go(func() {
				for round := range rounds {
					var fan sync.WaitGroup
					for i := range fanout {
						fan.Go(func() {
							id := 1 + r*1000 + round*100 + i
							got, err := getThing(t.Context(), gql, id)
							assert.NoError(t, err)
							assert.Equal(t, id, got)
						})
					}
					fan.Wait()
				}
			})
		}

		// Let the refreshes empty the bucket and fill the queue.
		time.Sleep(scaled(5 * time.Second))

		ctx := WithLane(t.Context(), LaneInteractive)
		searchStart := time.Now()
		for _, id := range []int{900001, 900002} {
			got, err := getThing(ctx, gql, id)
			require.NoError(t, err)
			assert.Equal(t, id, got)
		}
		search = time.Since(searchStart)

		wg.Wait()
		total = time.Since(start)
		_, throttled = fake.counts()
		return search, total, throttled
	}

	// Every token goes somewhere: 192 for the refreshes and 2 for the
	// search, less the 30 the bucket starts with, at one a second.
	floor := scaled(164 * time.Second)

	t.Run("lanes", func(t *testing.T) {
		t.Parallel()
		search, total, throttled := run(t, true)
		t.Logf("cold search %s, refreshes done in %s (Hardcover time: %s and %s)",
			search, total, time.Duration(float64(search)*k), time.Duration(float64(total)*k))
		assert.Less(t, search, scaled(10*time.Second), "a cold search answers in under 10 s")
		assert.Less(t, total, floor+scaled(30*time.Second), "background work still finishes, close to the bucket's rate")
		assert.Zero(t, throttled, "no 429s")
	})

	t.Run("one shared queue", func(t *testing.T) {
		t.Parallel()
		search, total, _ := run(t, false)
		t.Logf("before lanes: cold search %s, refreshes done in %s (Hardcover time: %s and %s)",
			search, total, time.Duration(float64(search)*k), time.Duration(float64(total)*k))
		assert.Greater(t, search, scaled(20*time.Second), "the search waits behind the refreshes")
	})
}

func TestLanesInteractiveWaitIsBounded(t *testing.T) {
	t.Parallel()

	fake := newFakeHCBucket(time.Now)
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	b := NewRequestBudget(60, 10, 0, nil)
	reg := prometheus.NewRegistry()
	c, err := NewBatchedGraphQLClient(srv.URL, &http.Client{Transport: NewRetryTransport(http.DefaultTransport, b, nil)},
		10*time.Millisecond, 8, reg, WithTimeout(10*time.Second), WithPacer(b), WithLanes(200*time.Millisecond))
	require.NoError(t, err)
	gql := c.(*batchedgqlclient)

	// Hardcover said to wait a minute.
	b.Block(time.Now().Add(time.Minute))

	start := time.Now()
	_, err = getThing(WithLane(t.Context(), LaneInteractive), gql, 1)
	require.ErrorIs(t, err, errInteractiveWait)
	assert.Less(t, time.Since(start), 2*time.Second)
	assert.InDelta(t, 1, counterValue(t, gql.metrics.totals.WithLabelValues("interactive_wait_exceeded")), 0)

	// Background work waits as long as it takes.
	bgDone := make(chan error, 1)
	go func() {
		_, err := getThing(t.Context(), gql, 2)
		bgDone <- err
	}()
	require.Eventually(t, func() bool {
		// The abandoned query's batch is dropped, not sent.
		return gaugeValue(t, gql.metrics.laneQueued.WithLabelValues("background")) == 1 &&
			gaugeValue(t, gql.metrics.laneQueued.WithLabelValues("interactive")) == 0
	}, time.Second, time.Millisecond)

	// Once Hardcover lets us in, only the background query is sent.
	b.mu.Lock()
	b.blockedUntil = time.Time{}
	b.mu.Unlock()
	require.NoError(t, <-bgDone)
	accepted, _ := fake.counts()
	assert.Equal(t, 1, accepted)
	assert.InDelta(t, 1, counterValue(t, gql.metrics.totals.WithLabelValues("batches_abandoned")), 0)
}

// recordingPacer has room for everything and records the lane of each batch
// it is asked about, in order.
type recordingPacer struct {
	mu    sync.Mutex
	lanes []Lane
}

func (p *recordingPacer) Ready(context.Context, int) error { return nil }

func (p *recordingPacer) ReadyIn(lane Lane, _, _ int) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.lanes = append(p.lanes, lane)
	return 0
}

func TestLanesInteractiveGoesFirst(t *testing.T) {
	t.Parallel()

	fake := newFakeHCBucket(time.Now)
	fake.capacity, fake.tokens = 100, 100
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	pacer := &recordingPacer{}
	c, err := NewBatchedGraphQLClient(srv.URL, srv.Client(), time.Hour, 1, nil,
		WithTimeout(10*time.Second), WithPacer(pacer), WithLanes(0))
	require.NoError(t, err)
	gql := c.(*batchedgqlclient)

	var wg sync.WaitGroup
	for i := range 3 {
		wg.Go(func() { _, _ = getThing(t.Context(), gql, i+1) })
	}
	require.Eventually(t, func() bool { return gaugeValue(t, gql.metrics.laneQueued.WithLabelValues("background")) == 3 },
		time.Second, time.Millisecond)
	wg.Go(func() { _, _ = getThing(WithLane(t.Context(), LaneInteractive), gql, 100) })
	require.Eventually(t, func() bool { return gaugeValue(t, gql.metrics.laneQueued.WithLabelValues("interactive")) == 1 },
		time.Second, time.Millisecond)

	gql.flush(t.Context()) // Flush by hand: every batch has room, so all go.
	wg.Wait()

	pacer.mu.Lock()
	defer pacer.mu.Unlock()
	assert.Equal(t, []Lane{LaneInteractive, LaneBackground, LaneBackground, LaneBackground}, pacer.lanes,
		"the interactive query went first though it came last")
	accepted, _ := fake.counts()
	assert.Equal(t, 4, accepted)
}

// funcClient answers GraphQL requests with a function.
type funcClient func(req *graphql.Request) (string, error)

func (f funcClient) MakeRequest(_ context.Context, req *graphql.Request, resp *graphql.Response) error {
	data, err := f(req)
	if err != nil {
		return err
	}
	return json.Unmarshal([]byte(data), resp.Data)
}

// searchHitJSON is a GetSearchHits book by the given author whose cover
// edition is the best edition.
func searchHitJSON(id, canonical, edition, author int64) string {
	contrib := fmt.Sprintf(`[{"contribution": "", "author": {"id": %d, "name": "A", "slug": "a"}}]`, author)
	return fmt.Sprintf(`{"id": %d, "canonical_id": %d, "contributions": %s,
		"default_cover_edition": {"id": %d, "contributions": %s}, "fallback": []}`, id, canonical, contrib, edition, contrib)
}

func TestSearchLoadsHitsInOneRequest(t *testing.T) {
	t.Parallel()

	cache := newMemoryCache()
	cached, _ := json.Marshal(workResource{ForeignID: 4, BestBookID: 40, Authors: []AuthorResource{{ForeignID: 400}}})
	cache.Set(t.Context(), WorkKey(4), cached, time.Hour)

	var mu sync.Mutex
	ops := []string{}
	hitsErr := error(nil)
	gql := funcClient(func(req *graphql.Request) (string, error) {
		mu.Lock()
		defer mu.Unlock()
		if req.OpName == "GetAuthorEditions" {
			return `{"authors_by_pk": null}`, nil // The search warms its authors (see TestSearchWarmsWorks).
		}
		if req.OpName != "Search" {
			ops = append(ops, fmt.Sprintf("%s %v", req.OpName, req.Variables))
		}
		switch req.OpName {
		case "Search":
			return `{"search": {"ids": [1, 2, 3, 4, 5]}}`, nil
		case "GetSearchHits":
			if hitsErr != nil {
				return "", hitsErr
			}
			ids := fmt.Sprint(req.Variables)
			if ids == "&{[1 2 3 5]}" {
				// 2 points at canonical work 20; 3 has no best edition;
				// 5 is not on Hardcover.
				return `{"books": [` + searchHitJSON(1, 0, 10, 100) + `,` + searchHitJSON(2, 20, 0, 0) + `,` +
					searchHitJSON(3, 0, 0, 300) + `]}`, nil
			}
			return `{"books": [` + searchHitJSON(20, 0, 200, 2000) + `]}`, nil
		}
		return "", fmt.Errorf("unexpected %s", req.OpName)
	})

	g, err := NewHardcoverGetter(cache, gql)
	require.NoError(t, err)
	ctrl, err := NewController(cache, g, nil, nil)
	require.NoError(t, err)

	results, err := ctrl.Search(t.Context(), "snow crash")
	require.NoError(t, err)
	assert.Equal(t, []SearchResource{
		{BookID: 10, WorkID: 1, Author: SearchResourceAuthor{ID: 100}},
		{BookID: 200, WorkID: 20, Author: SearchResourceAuthor{ID: 2000}},
		{BookID: 40, WorkID: 4, Author: SearchResourceAuthor{ID: 400}},
	}, results, "in Hardcover's order, the canonical work for 2, the cached work for 4")
	assert.Equal(t, []string{
		"GetSearchHits &{[1 2 3 5]}",
		"GetSearchHits &{[20]}",
		"GetWorks &{[1 20]}",
	}, ops, "3 tokens, not 2 per hit, and 1 to warm the works that are not cached (see TestSearchWarmsWorks)")

	t.Run("partial", func(t *testing.T) {
		mu.Lock()
		hitsErr = errInteractiveWait
		mu.Unlock()

		results, err := ctrl.Search(t.Context(), "snow crash")
		require.ErrorIs(t, err, errPartial)
		assert.Equal(t, []SearchResource{{BookID: 40, WorkID: 4, Author: SearchResourceAuthor{ID: 400}}}, results,
			"only the cached hit")

		// Over HTTP it is a 200 nobody may cache.
		rec := httptest.NewRecorder()
		NewHandler(ctrl).search(rec, httptest.NewRequest(http.MethodGet, "/search?q=snow+crash", nil))
		assert.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, "no-store", rec.Header().Get("Cache-Control"))

		// With nothing cached there is no safe partial answer.
		require.NoError(t, cache.Expire(t.Context(), WorkKey(4)))
		_, err = ctrl.Search(t.Context(), "snow crash")
		require.ErrorIs(t, err, errInteractiveWait)
		assert.False(t, errors.Is(err, errPartial))
	})
}

func counterValue(t *testing.T, c prometheus.Counter) float64 {
	t.Helper()
	m := &dto.Metric{}
	require.NoError(t, c.Write(m))
	return m.GetCounter().GetValue()
}

// TestSearchLimit checks the pages a search asks Hardcover for: it gives at
// most 25 hits a page, so the default of 40 takes two pages, cut to 40, and
// RG_SEARCH_LIMIT changes it (murphy360/tome#226).
func TestSearchLimit(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name    string
		limit   int
		perPage int64
		pages   []int64
		hits    int
	}{
		{name: "default", limit: -1, perPage: 25, pages: []int64{1, 2}, hits: 40},
		{name: "one page", limit: 25, perPage: 25, pages: []int64{1}, hits: 25},
		{name: "small", limit: 10, perPage: 10, pages: []int64{1}, hits: 10},
		{name: "zero keeps the default", limit: 0, perPage: 25, pages: []int64{1, 2}, hits: 40},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			var mu sync.Mutex
			perPage := map[int64]bool{}
			pages := []int64{}
			gql := funcClient(func(req *graphql.Request) (string, error) {
				if req.OpName != "Search" {
					return `{"books": []}`, nil
				}
				vars := req.Variables.(interface {
					GetPerPage() int64
					GetPage() int64
				})
				mu.Lock()
				perPage[vars.GetPerPage()] = true
				pages = append(pages, vars.GetPage())
				mu.Unlock()
				// A full page of distinct ids, numbered by page; page 2 repeats one.
				ids := []string{}
				for n := range vars.GetPerPage() {
					ids = append(ids, fmt.Sprint((vars.GetPage()-1)*100+n+1))
				}
				if vars.GetPage() == 2 {
					ids[0] = "1"
				}
				return `{"search": {"ids": [` + strings.Join(ids, ",") + `]}}`, nil
			})

			g, err := NewHardcoverGetter(newMemoryCache(), gql)
			require.NoError(t, err)
			if tc.limit >= 0 {
				g.SetSearchLimit(tc.limit)
			}

			ids, err := g.searchPages(t.Context(), "warhammer 40,000")
			require.NoError(t, err)
			assert.Len(t, ids, tc.hits)
			assert.Equal(t, int64(1), ids[0])
			assert.NotContains(t, ids[1:], int64(1), "a repeat on a later page is left out")
			assert.Equal(t, map[int64]bool{tc.perPage: true}, perPage)
			slices.Sort(pages)
			assert.Equal(t, tc.pages, pages)
		})
	}
}

// TestSearchLaterPageFailing keeps the first page's hits when a later page
// fails, and fails the search when the first page does.
func TestSearchLaterPageFailing(t *testing.T) {
	t.Parallel()

	failPage := int64(2)
	gql := funcClient(func(req *graphql.Request) (string, error) {
		page := req.Variables.(interface{ GetPage() int64 }).GetPage()
		if page == failPage {
			return "", errors.New("page failed")
		}
		ids := []string{}
		for n := range int64(25) {
			ids = append(ids, fmt.Sprint((page-1)*100+n+1))
		}
		return `{"search": {"ids": [` + strings.Join(ids, ",") + `]}}`, nil
	})
	g, err := NewHardcoverGetter(newMemoryCache(), gql)
	require.NoError(t, err)

	ids, err := g.searchPages(t.Context(), "dragon")
	require.NoError(t, err)
	assert.Len(t, ids, 25)

	failPage = 1
	_, err = g.searchPages(t.Context(), "dragon")
	assert.Error(t, err)
}

// TestRequestLane checks that every request is interactive unless it says it
// is background work, by header or by query parameter (murphy360/tome#231).
func TestRequestLane(t *testing.T) {
	t.Parallel()
	var got Lane
	h := InteractiveLane(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		got = laneOf(r.Context())
	}))

	for _, tt := range []struct {
		name   string
		target string
		header string
		want   Lane
	}{
		{name: "plain", target: "/series/1/books", want: LaneInteractive},
		{name: "header", target: "/series/1/books", header: "background", want: LaneBackground},
		{name: "header any case", target: "/series/1/books", header: "Background", want: LaneBackground},
		{name: "query", target: "/series/1/books?lane=background", want: LaneBackground},
		{name: "other value", target: "/series/1/books?lane=fast", header: "interactive", want: LaneInteractive},
	} {
		r := httptest.NewRequest(http.MethodGet, tt.target, nil)
		if tt.header != "" {
			r.Header.Set(LaneHeader, tt.header)
		}
		h.ServeHTTP(httptest.NewRecorder(), r)
		assert.Equal(t, tt.want, got, tt.name)
	}
}
