package internal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// This file keeps the Hardcover client inside an API tier's limits. Hardcover
// publishes its limits in a ratelimit-policy header, for example on the free
// tier:
//
//	"Free";q=60;w=60;burst=10, "daily";q=5000;w=86400
//
// That is 60 requests a minute, at most 10 top-level fields in one request,
// and 5,000 requests a day. The burst limit is handled by the batched GraphQL
// client (see [WithCapacitySplit]); the request limits are handled here.

// errBudgetExhausted is returned when a request would have to wait for the
// request budget longer than its context allows.
var errBudgetExhausted = errors.Join(statusErr(http.StatusTooManyRequests), errors.New("upstream request budget exhausted"))

// slowZone is the share of the daily limit after which requests are paced
// to the rate the limit sustains (limit per window) instead of as fast as the
// per-minute limit allows.
const slowZone = 0.9

// RequestBudget limits how many requests are sent to an upstream in a minute
// and in a day. Both are sliding windows, so they never reset all at once.
//
// Near the daily limit it slows down to the rate the daily limit sustains, so
// a busy day degrades to slower responses instead of hard failures. A request
// that would have to wait longer than its context deadline fails at once with
// a 429 instead of waiting.
type RequestBudget struct {
	mu     sync.Mutex
	minute window
	day    window
	last   time.Time // last is when the most recent request was let through.

	now   func() time.Time
	sleep func(context.Context, time.Duration) error

	metrics *hcMetrics
}

// NewRequestBudget returns a budget of perMinute requests a minute and perDay
// requests a day. A zero or negative limit disables that window.
func NewRequestBudget(perMinute, perDay int, reg *prometheus.Registry) *RequestBudget {
	b := &RequestBudget{
		minute:  window{limit: perMinute, length: time.Minute},
		day:     window{limit: perDay, length: 24 * time.Hour},
		now:     time.Now,
		sleep:   sleepCtx,
		metrics: newHCMetrics(reg),
	}
	b.metrics.dailyLimit.Set(float64(max(perDay, 0)))
	return b
}

// Wait blocks until a request may be sent and then records it.
func (b *RequestBudget) Wait(ctx context.Context) error {
	for {
		b.mu.Lock()
		now := b.now()
		delay, reason := b.delay(now)
		if delay <= 0 {
			b.minute.add(now)
			b.day.add(now)
			b.last = now
			b.metrics.dailyRequests.Set(float64(b.day.count()))
			b.mu.Unlock()
			return nil
		}
		b.mu.Unlock()

		if deadline, ok := ctx.Deadline(); ok && now.Add(delay).After(deadline) {
			b.metrics.budget.WithLabelValues(reason + "_refused").Inc()
			return fmt.Errorf("%w: %s limit, next slot in %s", errBudgetExhausted, reason, delay.Round(time.Second))
		}
		b.metrics.budget.WithLabelValues(reason + "_wait").Inc()
		if err := b.sleep(ctx, delay); err != nil {
			return err
		}
	}
}

// delay returns how long to wait before the next request may be sent, and
// which limit caused the wait. It must be called with the lock held.
func (b *RequestBudget) delay(now time.Time) (time.Duration, string) {
	var delay time.Duration
	reason := ""

	if d := b.minute.wait(now); d > delay {
		delay, reason = d, "minute"
	}
	if d := b.day.wait(now); d > delay {
		delay, reason = d, "daily"
	}
	if b.day.limit > 0 && float64(b.day.count()) >= slowZone*float64(b.day.limit) {
		pace := b.day.length / time.Duration(b.day.limit)
		if d := b.last.Add(pace).Sub(now); d > delay {
			delay, reason = d, "daily_pace"
		}
	}

	return delay, reason
}

// window records request times inside a sliding window of the given length.
type window struct {
	limit  int
	length time.Duration
	times  []time.Time // Oldest first.
}

// prune drops request times that have left the window.
func (w *window) prune(now time.Time) {
	cutoff := now.Add(-w.length)
	i := 0
	for i < len(w.times) && !w.times[i].After(cutoff) {
		i++
	}
	if i > 0 {
		w.times = append(w.times[:0], w.times[i:]...)
	}
}

// wait returns how long until the window has room for one more request.
func (w *window) wait(now time.Time) time.Duration {
	if w.limit <= 0 {
		return 0
	}
	w.prune(now)
	if len(w.times) < w.limit {
		return 0
	}
	// The window is full: wait for enough of the oldest requests to age out.
	oldest := w.times[len(w.times)-w.limit]
	return oldest.Add(w.length).Sub(now)
}

func (w *window) add(now time.Time) {
	if w.limit <= 0 {
		return
	}
	w.times = append(w.times, now)
}

func (w *window) count() int {
	return len(w.times)
}

// RetryTransport retries upstream requests which failed with a 429 or a 5XX
// status. It waits with exponential backoff between tries, or longer if the
// upstream sent a Retry-After header. Every try first waits for room in the
// Budget, if one is set.
//
// Only use it for idempotent requests. GraphQL queries are.
type RetryTransport struct {
	http.RoundTripper

	Budget  *RequestBudget // Budget optionally limits the request rate.
	Tries   int            // Tries is the most attempts made. Defaults to 5.
	Backoff time.Duration  // Backoff is the first wait, doubled after each try. Defaults to 2s.

	sleep   func(context.Context, time.Duration) error
	metrics *hcMetrics
}

// NewRetryTransport wraps next with retries and an optional request budget.
func NewRetryTransport(next http.RoundTripper, budget *RequestBudget, reg *prometheus.Registry) *RetryTransport {
	t := &RetryTransport{RoundTripper: next, Budget: budget}
	if budget != nil {
		t.metrics = budget.metrics // Share one set of collectors.
	} else {
		t.metrics = newHCMetrics(reg)
	}
	return t
}

// RoundTrip implements http.RoundTripper.
func (t *RetryTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	tries := t.Tries
	if tries <= 0 {
		tries = 5
	}
	backoff := t.Backoff
	if backoff <= 0 {
		backoff = 2 * time.Second
	}
	sleep := t.sleep
	if sleep == nil {
		sleep = sleepCtx
	}
	ctx := r.Context()

	for attempt := 1; ; attempt++ {
		if t.Budget != nil {
			if err := t.Budget.Wait(ctx); err != nil {
				return nil, err
			}
		}

		// Send a fresh copy each time, so wrapped transports which add
		// headers don't add them twice.
		req := r.Clone(ctx)
		if r.Body != nil && r.Body != http.NoBody {
			if r.GetBody == nil {
				return nil, errors.New("retry transport needs a request with GetBody")
			}
			body, err := r.GetBody()
			if err != nil {
				return nil, fmt.Errorf("rewinding request body: %w", err)
			}
			req.Body = body
		}

		resp, err := t.RoundTripper.RoundTrip(req)
		if err != nil {
			t.metric("error")
			return nil, err
		}
		t.metric(statusClass(resp.StatusCode))

		if !retriable(resp.StatusCode) || attempt >= tries {
			return resp, nil
		}

		wait := max(backoff, retryAfter(resp.Header.Get("Retry-After"), time.Now()))
		if deadline, ok := ctx.Deadline(); ok && time.Now().Add(wait).After(deadline) {
			return resp, nil // No time left to retry, so return what we have.
		}

		// Drain the body so the connection can be reused.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()

		Log(ctx).Warn("upstream throttled, retrying", "status", resp.StatusCode, "attempt", attempt, "wait", wait.String())
		t.metrics.retries.Inc()
		if err := sleep(ctx, wait); err != nil {
			return nil, err
		}
		backoff *= 2
	}
}

func (t *RetryTransport) metric(status string) {
	if t.metrics != nil {
		t.metrics.requests.WithLabelValues(status).Inc()
	}
}

func retriable(status int) bool {
	return status == http.StatusTooManyRequests || status >= 500
}

func statusClass(status int) string {
	switch status {
	case http.StatusTooManyRequests:
		return "429"
	case http.StatusForbidden:
		return "403"
	default:
		return fmt.Sprintf("%dxx", status/100)
	}
}

// retryAfter parses a Retry-After header, which is either a number of seconds
// or an HTTP date. It returns zero if the header is missing or invalid.
func retryAfter(header string, now time.Time) time.Duration {
	if header == "" {
		return 0
	}
	if secs, err := strconv.Atoi(header); err == nil {
		return time.Duration(max(secs, 0)) * time.Second
	}
	if at, err := http.ParseTime(header); err == nil {
		return max(at.Sub(now), 0)
	}
	return 0
}

// sleepCtx sleeps for d or until ctx is done.
func sleepCtx(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
