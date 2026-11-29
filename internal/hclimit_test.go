package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Khan/genqlient/graphql"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeTierServer is a stand-in for Hardcover's GraphQL endpoint. It answers
// batched "thing" queries, and can refuse requests the way Hardcover's free
// tier does.
type fakeTierServer struct {
	capacity   int    // capacity is the most top-level fields allowed in one request (0 for no limit).
	throttle   int32  // throttle is how many requests get a 429 before the rest succeed.
	retryAfter string // retryAfter is sent with each 429.

	mu        sync.Mutex
	requests  []int // requests holds the number of fields in each request.
	auth      []string
	throttled atomic.Int32
}

func (f *fakeTierServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Query     string         `json:"query"`
		Variables map[string]any `json:"variables"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Each batched query has one variable, named "<alias>_id".
	fields := len(body.Variables)

	f.mu.Lock()
	f.requests = append(f.requests, fields)
	f.auth = append(f.auth, strings.Join(r.Header.Values("Authorization"), ","))
	f.mu.Unlock()

	if f.throttled.Add(1) <= f.throttle {
		if f.retryAfter != "" {
			w.Header().Set("Retry-After", f.retryAfter)
		}
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = io.WriteString(w, `{"error":"Throttled"}`)
		return
	}

	if f.capacity > 0 && fields > f.capacity {
		w.WriteHeader(http.StatusForbidden)
		_, _ = fmt.Fprintf(w, `{"errors":["request_exceeds_capacity"],"message":"This request has %d top-level fields, which exceeds your tier's burst capacity of %d. Split it into smaller requests."}`, fields, f.capacity)
		return
	}

	data := map[string]any{}
	for name, value := range body.Variables {
		alias := strings.TrimSuffix(name, "_id")
		data[alias] = map[string]any{"id": value}
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
}

func (f *fakeTierServer) fieldsPerRequest() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int(nil), f.requests...)
}

const _thingQuery = `query GetThing($id: Int!) { thing(id: $id) { id } }`

type thingResponse struct {
	Thing *struct {
		ID int `json:"id"`
	} `json:"thing"`
}

// getThing sends one "thing" query through the client.
func getThing(ctx context.Context, gql graphql.Client, id int) (int, error) {
	var data thingResponse
	err := gql.MakeRequest(ctx,
		&graphql.Request{Query: _thingQuery, Variables: map[string]any{"id": id}, OpName: "GetThing"},
		&graphql.Response{Data: &data},
	)
	if err != nil {
		return 0, err
	}
	if data.Thing == nil {
		return 0, errNotFound
	}
	return data.Thing.ID, nil
}

// noSleep records waits instead of sleeping.
type noSleep struct {
	mu    sync.Mutex
	waits []time.Duration
}

func (s *noSleep) sleep(_ context.Context, d time.Duration) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.waits = append(s.waits, d)
	return nil
}

func TestRetryTransportHonoursRetryAfter(t *testing.T) {
	t.Parallel()

	fake := &fakeTierServer{throttle: 1, retryAfter: "7"}
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	sleeper := &noSleep{}
	rt := NewRetryTransport(&HeaderTransport{Key: "Authorization", Value: "Bearer x", RoundTripper: http.DefaultTransport}, nil, nil)
	rt.sleep = sleeper.sleep

	resp, err := (&http.Client{Transport: rt}).Post(srv.URL, "application/json",
		strings.NewReader(`{"query":"q","variables":{"a_id":1}}`))
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()

	assert.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, []time.Duration{7 * time.Second}, sleeper.waits, "Retry-After is longer than the first backoff")
	// The body was sent again, and the header was not added twice.
	assert.Equal(t, []int{1, 1}, fake.fieldsPerRequest())
	assert.Equal(t, []string{"Bearer x", "Bearer x"}, fake.auth)
}

func TestRetryTransportBacksOff(t *testing.T) {
	t.Parallel()

	calls := atomic.Int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(srv.Close)

	sleeper := &noSleep{}
	rt := NewRetryTransport(http.DefaultTransport, nil, nil)
	rt.sleep = sleeper.sleep

	resp, err := (&http.Client{Transport: rt}).Get(srv.URL)
	require.NoError(t, err)
	_ = resp.Body.Close()

	assert.Equal(t, http.StatusServiceUnavailable, resp.StatusCode)
	assert.Equal(t, int32(5), calls.Load())
	assert.Equal(t, []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second}, sleeper.waits)
}

func TestRetryTransportIgnoresClientErrors(t *testing.T) {
	t.Parallel()

	calls := atomic.Int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)

	rt := NewRetryTransport(http.DefaultTransport, nil, nil)
	resp, err := (&http.Client{Transport: rt}).Get(srv.URL)
	require.NoError(t, err)
	_ = resp.Body.Close()

	assert.Equal(t, http.StatusForbidden, resp.StatusCode)
	assert.Equal(t, int32(1), calls.Load())
}

func TestRetryAfter(t *testing.T) {
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)
	assert.Equal(t, time.Duration(0), retryAfter("", now))
	assert.Equal(t, time.Duration(0), retryAfter("soon", now))
	assert.Equal(t, 3*time.Second, retryAfter("3", now))
	assert.Equal(t, 90*time.Second, retryAfter(now.Add(90*time.Second).Format(http.TimeFormat), now))
	assert.Equal(t, time.Duration(0), retryAfter(now.Add(-time.Hour).Format(http.TimeFormat), now))
}

// fakeClock is a clock that only moves when the budget sleeps.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Sleep(_ context.Context, d time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
	return nil
}

func newTestBudget(perMinute, burst, perDay int) (*RequestBudget, *fakeClock) {
	// Start at the real time: tests compare the fake clock with real context
	// deadlines.
	clock := &fakeClock{now: time.Now()}
	b := NewRequestBudget(perMinute, burst, perDay, nil)
	b.now = clock.Now
	b.sleep = clock.Sleep
	return b, clock
}

func TestRequestBudgetBucket(t *testing.T) {
	t.Parallel()

	b, clock := newTestBudget(60, 10, 0)
	start := clock.Now()

	// A full bucket lets ten one-field requests through at once.
	for range 10 {
		require.NoError(t, b.Wait(t.Context(), 1))
	}
	assert.Equal(t, start, clock.Now(), "the first ten fit in the bucket")
	assert.InDelta(t, 0, gaugeValue(t, b.metrics.burstTokens), 1e-9)

	// The bucket refills at one token a second.
	require.NoError(t, b.Wait(t.Context(), 1))
	assert.Equal(t, start.Add(time.Second), clock.Now())

	// A batch of 8 costs 8 tokens, so it waits for 8 of them.
	require.NoError(t, b.Wait(t.Context(), 8))
	assert.Equal(t, start.Add(9*time.Second), clock.Now())

	// A cost bigger than the bucket is clamped, so it does not wait forever.
	require.NoError(t, b.Wait(t.Context(), 50))
	assert.Equal(t, start.Add(19*time.Second), clock.Now())

	// Ready waits for room but takes nothing.
	_ = clock.Sleep(t.Context(), 10*time.Second)
	require.NoError(t, b.Ready(t.Context(), 8))
	require.NoError(t, b.Ready(t.Context(), 8))
	assert.Equal(t, start.Add(29*time.Second), clock.Now())
}

func TestRequestBudgetDaily(t *testing.T) {
	t.Parallel()

	b, clock := newTestBudget(0, 0, 10)
	start := clock.Now()

	// Up to 90% of the limit goes at once.
	for range 9 {
		require.NoError(t, b.Wait(t.Context(), 1))
	}
	assert.Equal(t, start, clock.Now())
	assert.InDelta(t, 9, gaugeValue(t, b.metrics.dailyRequests), 0)

	// Past that, requests are paced at the rate the limit sustains: 10 a day
	// is one every 2.4 hours.
	require.NoError(t, b.Wait(t.Context(), 1))
	assert.Equal(t, start.Add(144*time.Minute), clock.Now())

	// At the limit, a request with a deadline that can't be met fails at once.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	err := b.Wait(ctx, 1)
	require.ErrorIs(t, err, errBudgetExhausted)
	assert.ErrorIs(t, err, statusErr(http.StatusTooManyRequests))
	assert.True(t, transientErr(err))

	// Without a deadline it waits for the oldest request to age out.
	require.NoError(t, b.Wait(context.Background(), 1))
	assert.Equal(t, start.Add(24*time.Hour), clock.Now())
}

func gaugeValue(t *testing.T, g prometheus.Gauge) float64 {
	t.Helper()
	m := &dto.Metric{}
	require.NoError(t, g.Write(m))
	return m.GetGauge().GetValue()
}

// newTierClient wires a batched client to the fake server the way
// cmd/rghc does, with backoff shortened for tests.
func newTierClient(t *testing.T, fake *fakeTierServer, every time.Duration, batchSize int) *batchedgqlclient {
	t.Helper()
	srv := httptest.NewServer(fake)
	t.Cleanup(srv.Close)

	rt := NewRetryTransport(http.DefaultTransport, NewRequestBudget(0, 0, 0, nil), nil)
	rt.Backoff = time.Millisecond

	gql, err := NewBatchedGraphQLClient(srv.URL, &http.Client{Transport: rt}, every, batchSize, nil,
		WithTimeout(10*time.Second), WithStrictErrors(), WithCapacitySplit())
	require.NoError(t, err)
	return gql.(*batchedgqlclient)
}

// getThings sends n queries at once and returns their errors. A query which
// got back the wrong record counts as an error.
func getThings(t *testing.T, gql graphql.Client, n int) []error {
	t.Helper()
	errs := make([]error, n)
	wg := sync.WaitGroup{}
	for i := range n {
		wg.Go(func() {
			got, err := getThing(t.Context(), gql, i+1)
			if err == nil && got != i+1 {
				err = fmt.Errorf("query %d got %d", i+1, got)
			}
			errs[i] = err
		})
	}
	wg.Wait()
	return errs
}

func TestBatchSplitsOverCapacity(t *testing.T) {
	t.Parallel()

	fake := &fakeTierServer{capacity: 3}
	// Flush by hand, so all 8 queries are sure to land in one batch.
	gql := newTierClient(t, fake, time.Hour, 8)

	var errs []error
	done := make(chan struct{})
	go func() {
		errs = getThings(t, gql, 8)
		close(done)
	}()
	require.Eventually(t, func() bool {
		gql.mu.Lock()
		defer gql.mu.Unlock()
		return len(gql.queue) == 1 && len(gql.queue[0].subscribers) == 8
	}, 5*time.Second, time.Millisecond)
	gql.flush(t.Context())
	<-done

	for _, err := range errs {
		assert.NoError(t, err)
	}

	gql.mu.Lock()
	batchSize := gql.batchSize
	gql.mu.Unlock()
	assert.Equal(t, 3, batchSize, "the batch size drops to the capacity Hardcover reported")

	requests := fake.fieldsPerRequest()
	assert.Equal(t, 8, requests[0], "the first request was refused")
	assert.ElementsMatch(t, []int{3, 3, 2}, requests[1:], "then sent again in parts that fit")
}

func TestBatchRetries429(t *testing.T) {
	t.Parallel()

	fake := &fakeTierServer{throttle: 2, retryAfter: "0"}
	gql := newTierClient(t, fake, 10*time.Millisecond, 8)

	for _, err := range getThings(t, gql, 5) {
		assert.NoError(t, err)
	}
	assert.GreaterOrEqual(t, len(fake.fieldsPerRequest()), 3, "two 429s and then a success")
}

func TestBatchStrictErrors(t *testing.T) {
	t.Parallel()

	respond := func(body string) *httptest.Server {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, body)
		}))
		t.Cleanup(srv.Close)
		return srv
	}

	tests := []struct {
		name string
		body string
	}{
		{name: "error without a path", body: `{"data":{},"errors":[{"message":"query timed out"}]}`},
		{name: "missing field", body: `{"data":{}}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			srv := respond(tt.body)

			strict, err := NewBatchedGraphQLClient(srv.URL, srv.Client(), 10*time.Millisecond, 8, nil, WithStrictErrors())
			require.NoError(t, err)
			_, err = getThing(t.Context(), strict, 1)
			require.Error(t, err)
			assert.NotErrorIs(t, err, errNotFound, "a failed batch must not look like a missing record")

			// Without the option the query resolves to empty data, as before.
			loose, err := NewBatchedGraphQLClient(srv.URL, srv.Client(), 10*time.Millisecond, 8, nil)
			require.NoError(t, err)
			_, err = getThing(t.Context(), loose, 1)
			assert.ErrorIs(t, err, errNotFound)
		})
	}
}

func TestGQLStatusErrHTTPError(t *testing.T) {
	err := gqlStatusErr(&graphql.HTTPError{StatusCode: http.StatusTooManyRequests})
	assert.ErrorIs(t, err, statusErr(http.StatusTooManyRequests))
	assert.True(t, transientErr(err))

	_, ok := exceedsCapacity(errors.New("request_exceeds_capacity"))
	assert.False(t, ok, "only a 403 counts")
}
