package internal

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/parser"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeHCBucket acts like Hardcover's free tier: a token bucket where each
// top-level field costs a token, a daily count of accepted requests, and the
// same rate limit headers.
type fakeHCBucket struct {
	now        func() time.Time
	capacity   float64 // capacity is the bucket size.
	rate       float64 // rate is the refill in tokens a second.
	dailyLimit int

	dailyHeader    bool // dailyHeader sends x-ratelimit-daily-remaining.
	structuredOnly bool // structuredOnly sends only the ratelimit header, not x-ratelimit-*.
	noHeaders      bool // noHeaders sends no rate limit headers, except Retry-After.

	mu        sync.Mutex
	tokens    float64
	updated   time.Time
	start     time.Time
	daily     int // daily is how many requests were accepted today.
	accepted  int
	throttled int
}

func newFakeHCBucket(now func() time.Time) *fakeHCBucket {
	return &fakeHCBucket{
		now:        now,
		capacity:   10,
		rate:       1,
		dailyLimit: 5000,
		tokens:     10,
		updated:    now(),
		start:      now(),
	}
}

func (f *fakeHCBucket) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Query     string         `json:"query"`
		Variables map[string]any `json:"variables"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	cost, err := topLevelFields(body.Query)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	now := f.now()
	f.tokens = min(f.capacity, f.tokens+now.Sub(f.updated).Seconds()*f.rate)
	f.updated = now

	if f.tokens < float64(cost) {
		f.throttled++
		f.headers(w, now)
		w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil((float64(cost)-f.tokens)/f.rate))))
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":"Throttled"}`)
		return
	}
	f.tokens -= float64(cost)
	f.daily++
	f.accepted++
	f.headers(w, now)

	data := map[string]any{}
	for name, value := range body.Variables {
		data[strings.TrimSuffix(name, "_id")] = map[string]any{"id": value}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
}

// headers sets Hardcover's rate limit headers. It must be called with the
// lock held.
func (f *fakeHCBucket) headers(w http.ResponseWriter, now time.Time) {
	if f.noHeaders {
		return
	}
	remaining := int(math.Floor(f.tokens))
	reset := int(math.Ceil((f.capacity - f.tokens) / f.rate))
	dayRemaining := f.dailyLimit - f.daily
	dayReset := int((24*time.Hour - now.Sub(f.start)).Seconds())

	h := w.Header()
	h.Set("Ratelimit-Policy", `"Free";q=60;w=60;burst=10, "daily";q=5000;w=86400`)
	h.Set("Ratelimit", fmt.Sprintf(`"Free";r=%d;t=%d, "daily";r=%d;t=%d`, remaining, reset, dayRemaining, dayReset))
	if f.structuredOnly {
		return
	}
	h.Set("X-Ratelimit-Limit", strconv.Itoa(int(f.capacity)))
	h.Set("X-Ratelimit-Remaining", strconv.Itoa(remaining))
	if f.dailyHeader {
		h.Set("X-Ratelimit-Daily-Remaining", strconv.Itoa(dayRemaining))
	}
}

func (f *fakeHCBucket) counts() (accepted, throttled int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.accepted, f.throttled
}

// topLevelFields counts the top-level fields of a GraphQL query.
func topLevelFields(query string) (int, error) {
	doc, err := parser.Parse(parser.ParseParams{Source: query})
	if err != nil {
		return 0, err
	}
	n := 0
	for _, def := range doc.Definitions {
		if op, ok := def.(*ast.OperationDefinition); ok {
			n += len(op.SelectionSet.Selections)
		}
	}
	return n, nil
}

// batchBody builds a request body with n aliased "thing" queries, the shape
// the batched client sends.
func batchBody(n int) string {
	vars := map[string]any{}
	defs := []string{}
	fields := []string{}
	for i := range n {
		alias := fmt.Sprintf("q%d", i)
		vars[alias+"_id"] = i + 1
		defs = append(defs, fmt.Sprintf("$%s_id: Int!", alias))
		fields = append(fields, fmt.Sprintf("%s: thing(id: $%s_id) { id }", alias, alias))
	}
	query := fmt.Sprintf("query GetThing(%s) { %s }", strings.Join(defs, ", "), strings.Join(fields, " "))
	body, _ := json.Marshal(map[string]any{"query": query, "variables": vars})
	return string(body)
}

// postBatch sends one batch of n queries and returns its status.
func postBatch(ctx context.Context, t *testing.T, client *http.Client, url string, n int) int {
	t.Helper()
	req, err := http.NewRequestWithContext(WithRequestCost(ctx, n), http.MethodPost, url, strings.NewReader(batchBody(n)))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	require.NoError(t, err)
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	return resp.StatusCode
}

// windowTransport is the old limiter: a count of requests in a sliding
// minute, whatever their size.
type windowTransport struct {
	clock *fakeClock
	w     window
}

func (t *windowTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if d := t.w.wait(t.clock.Now()); d > 0 {
		_ = t.clock.Sleep(r.Context(), d)
	}
	t.w.add(t.clock.Now())
	return http.DefaultTransport.RoundTrip(r)
}

func TestBucketSustainedBatchesAreNotThrottled(t *testing.T) {
	t.Parallel()

	const batches, size = 60, 8

	t.Run("token bucket", func(t *testing.T) {
		t.Parallel()
		b, clock := newTestBudget(60, 10, 5000)
		fake := newFakeHCBucket(clock.Now)
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)

		rt := NewRetryTransport(http.DefaultTransport, b, nil)
		rt.Tries = 1 // Show every 429 instead of retrying it.
		client := &http.Client{Transport: rt}

		start := clock.Now()
		for range batches {
			assert.Equal(t, http.StatusOK, postBatch(t.Context(), t, client, srv.URL, size))
		}
		accepted, throttled := fake.counts()
		assert.Equal(t, batches, accepted)
		assert.Zero(t, throttled, "no 429s")
		// 480 tokens less the 10 the bucket starts with, at one a second.
		assert.Equal(t, 470*time.Second, clock.Now().Sub(start), "and no slower than the bucket allows")
	})

	t.Run("old request count", func(t *testing.T) {
		t.Parallel()
		clock := &fakeClock{now: time.Now()}
		fake := newFakeHCBucket(clock.Now)
		srv := httptest.NewServer(fake)
		t.Cleanup(srv.Close)

		client := &http.Client{Transport: &windowTransport{clock: clock, w: window{limit: 60, length: time.Minute}}}
		for range batches {
			_ = postBatch(t.Context(), t, client, srv.URL, size)
		}
		accepted, throttled := fake.counts()
		assert.Equal(t, 1, accepted, "60 requests a minute is 480 tokens a minute")
		assert.Equal(t, batches-1, throttled)
	})
}

func TestBucketFollowsHeaders(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		setup     func(*fakeHCBucket)
		throttled int
	}{
		{name: "x-ratelimit-remaining", setup: func(*fakeHCBucket) {}},
		{name: "ratelimit only", setup: func(f *fakeHCBucket) { f.structuredOnly = true }},
		{name: "no headers", setup: func(f *fakeHCBucket) { f.noHeaders = true }, throttled: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			b, clock := newTestBudget(60, 10, 5000)
			fake := newFakeHCBucket(clock.Now)
			fake.tokens = 1 // Another client of the key used the rest.
			tt.setup(fake)
			srv := httptest.NewServer(fake)
			t.Cleanup(srv.Close)

			rt := NewRetryTransport(http.DefaultTransport, b, nil)
			rt.Tries = 1
			client := &http.Client{Transport: rt}

			assert.Equal(t, http.StatusOK, postBatch(t.Context(), t, client, srv.URL, 1))
			_ = postBatch(t.Context(), t, client, srv.URL, 8)

			_, throttled := fake.counts()
			assert.Equal(t, tt.throttled, throttled)
			if tt.throttled == 0 {
				// Hardcover said the bucket was empty, so the batch waited
				// for 8 tokens.
				assert.InDelta(t, 0, gaugeValue(t, b.metrics.burstTokens), 1e-9)
			}
		})
	}
}

func TestBucketHonoursRetryAfter(t *testing.T) {
	t.Parallel()

	b, clock := newTestBudget(60, 10, 5000)
	fake := newFakeHCBucket(clock.Now)
	fake.tokens = 0 // The budget thinks the bucket is full; Hardcover says no.
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	sleeper := &noSleep{}
	rt := NewRetryTransport(http.DefaultTransport, b, nil)
	rt.sleep = sleeper.sleep
	client := &http.Client{Transport: rt}

	start := clock.Now()
	assert.Equal(t, http.StatusOK, postBatch(t.Context(), t, client, srv.URL, 5))

	accepted, throttled := fake.counts()
	assert.Equal(t, 1, accepted)
	assert.Equal(t, 1, throttled)
	assert.Equal(t, 5*time.Second, clock.Now().Sub(start), "waited Retry-After once, with no backoff on top")
	assert.Empty(t, sleeper.waits, "the budget did the waiting, not the transport")
}

func TestBucketRetryWithoutHeadersBacksOff(t *testing.T) {
	t.Parallel()

	b, clock := newTestBudget(60, 10, 5000)
	calls := atomic.Int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_, _ = io.WriteString(w, `{"data":{}}`)
	}))
	t.Cleanup(srv.Close)

	client := &http.Client{Transport: NewRetryTransport(http.DefaultTransport, b, nil)}
	start := clock.Now()
	assert.Equal(t, http.StatusOK, postBatch(t.Context(), t, client, srv.URL, 1))
	assert.Equal(t, 2*time.Second, clock.Now().Sub(start), "a 429 with no Retry-After waits the backoff")
}

func TestBucketUsesDailyHeader(t *testing.T) {
	t.Parallel()

	// A fresh budget, as after a restart, knows nothing of earlier requests.
	b, clock := newTestBudget(60, 10, 5000)
	assert.InDelta(t, -1, gaugeValue(t, b.metrics.dailyRemaining), 0)

	fake := newFakeHCBucket(clock.Now)
	fake.dailyHeader = true
	fake.daily = 4998 // Hardcover counted these before the restart.
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	rt := NewRetryTransport(http.DefaultTransport, b, nil)
	rt.Tries = 1
	client := &http.Client{Transport: rt}

	start := clock.Now()
	assert.Equal(t, http.StatusOK, postBatch(t.Context(), t, client, srv.URL, 1))
	assert.InDelta(t, 1, gaugeValue(t, b.metrics.dailyRemaining), 0)

	// Past 90% of the day, requests are paced: 86,400 s / 5,000.
	assert.Equal(t, http.StatusOK, postBatch(t.Context(), t, client, srv.URL, 1))
	assert.Equal(t, 17280*time.Millisecond, clock.Now().Sub(start))
	assert.InDelta(t, 0, gaugeValue(t, b.metrics.dailyRemaining), 0)

	// Hardcover says the day is used up, so a request with a deadline fails
	// at once, though our own count says only 2 were sent.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL, strings.NewReader(batchBody(1)))
	require.NoError(t, err)
	resp, err := client.Do(req)
	if resp != nil {
		_ = resp.Body.Close()
	}
	require.ErrorIs(t, err, errBudgetExhausted)

	// Without a deadline it waits for Hardcover's day to reset.
	assert.Equal(t, http.StatusOK, postBatch(context.Background(), t, client, srv.URL, 1))
	assert.InDelta(t, (24 * time.Hour).Seconds(), clock.Now().Sub(start).Seconds(), 1)

	accepted, throttled := fake.counts()
	assert.Equal(t, 3, accepted)
	assert.Zero(t, throttled)
}

func TestParseRateLimitHeaders(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

	h := http.Header{}
	h.Set("Ratelimit", `"Free";r=3;t=7, "daily";r=4980;t=80000`)
	l := parseRateLimitHeaders(h, now)
	assert.True(t, l.burstKnown)
	assert.Equal(t, 3, l.burst)
	assert.True(t, l.dayKnown)
	assert.Equal(t, 4980, l.day)
	assert.Equal(t, now.Add(80000*time.Second), l.dayReset)

	// The x-ratelimit-* headers win over the structured one.
	h.Set("X-Ratelimit-Remaining", "2")
	h.Set("X-Ratelimit-Daily-Remaining", "4000")
	h.Set("Retry-After", "4")
	l = parseRateLimitHeaders(h, now)
	assert.Equal(t, 2, l.burst)
	assert.Equal(t, 4000, l.day)
	assert.Equal(t, 4*time.Second, l.retryAfter)

	l = parseRateLimitHeaders(http.Header{"Ratelimit": {"nonsense"}}, now)
	assert.False(t, l.burstKnown)
	assert.False(t, l.dayKnown)
}

func TestBatchPacedByBudget(t *testing.T) {
	t.Parallel()

	// Real time, scaled up: a bucket of 10 that refills at 10 a second.
	fake := newFakeHCBucket(time.Now)
	fake.rate = 10
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	b := NewRequestBudget(600, 10, 0, nil)
	rt := NewRetryTransport(http.DefaultTransport, b, nil)
	gql, err := NewBatchedGraphQLClient(srv.URL, &http.Client{Transport: rt}, 10*time.Millisecond, 8, nil,
		WithTimeout(10*time.Second), WithStrictErrors(), WithPacer(b))
	require.NoError(t, err)

	for _, err := range getThings(t, gql, 40) {
		assert.NoError(t, err)
	}
	_, throttled := fake.counts()
	assert.Zero(t, throttled, "batches wait in the queue until the bucket has room")
}
