package internal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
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
// The per-minute limit is a token bucket, not a request count. The bucket
// holds burst tokens (10) and refills at q/w tokens a second (1). Every
// top-level field in a request costs one token, so a batch of 8 queries costs
// 8. The daily limit counts accepted requests, whatever their size.
//
// Hardcover reports its side of the bucket on every response:
//
//	x-ratelimit-limit: 10
//	x-ratelimit-remaining: 3
//	ratelimit: "Free";r=3;t=7, "daily";r=4980;t=80000
//	retry-after: 5 (on a 429)
//
// The budget follows these headers when they are there, so it stays in step
// with Hardcover across restarts and other clients of the same key.

// errBudgetExhausted is returned when a request would have to wait for the
// request budget longer than its context allows.
var errBudgetExhausted = errors.Join(statusErr(http.StatusTooManyRequests), errors.New("upstream request budget exhausted"))

// slowZone is the share of the daily limit after which requests are paced
// to the rate the limit sustains (limit per window) instead of as fast as the
// per-minute limit allows.
const slowZone = 0.9

// requestCostKey is the context key for a request's cost in tokens.
type requestCostKey struct{}

// WithRequestCost records how many tokens a request costs: the number of
// top-level fields it holds. A request without a cost costs one token.
func WithRequestCost(ctx context.Context, cost int) context.Context {
	return context.WithValue(ctx, requestCostKey{}, cost)
}

func requestCost(ctx context.Context) int {
	if cost, ok := ctx.Value(requestCostKey{}).(int); ok && cost > 0 {
		return cost
	}
	return 1
}

// RequestBudget keeps requests to an upstream inside a token bucket and a
// daily request limit.
//
// The bucket holds up to burst tokens and refills at perMinute tokens a
// minute. A request takes as many tokens as it has top-level fields. The
// daily limit is a sliding window of accepted requests, unless the upstream
// reports how many it has left, which then wins.
//
// Near the daily limit it slows down to the rate the daily limit sustains, so
// a busy day degrades to slower responses instead of hard failures. A request
// that would have to wait longer than its context deadline fails at once with
// a 429 instead of waiting.
type RequestBudget struct {
	mu sync.Mutex

	capacity float64   // capacity is the bucket size in tokens (0 for no bucket).
	rate     float64   // rate is the refill in tokens a second.
	tokens   float64   // tokens is what the bucket holds as of updated.
	updated  time.Time // updated is when tokens was last refilled.

	inflight     int // inflight is the tokens taken by requests not yet answered.
	inflightReqs int // inflightReqs is how many requests are not yet answered.

	blockedUntil time.Time // blockedUntil is set by a Retry-After header.

	day          window
	dayKnown     bool      // dayKnown is set once the upstream reported its daily remaining.
	dayRemaining int       // dayRemaining is the upstream's daily remaining, less our requests since.
	dayReset     time.Time // dayReset is when the upstream's day resets, if it said.

	last time.Time // last is when the most recent request was let through.

	reserve            int // reserve is the tokens background work may not take. See SetReserve.
	waitingInteractive int // waitingInteractive is how many interactive requests are waiting in Wait.

	now   func() time.Time
	sleep func(context.Context, time.Duration) error

	metrics *hcMetrics
}

// NewRequestBudget returns a budget whose bucket holds burst tokens and
// refills at perMinute tokens a minute, with perDay requests a day. A zero or
// negative perMinute or perDay turns that limit off. A zero or negative burst
// makes the bucket as big as perMinute.
func NewRequestBudget(perMinute, burst, perDay int, reg *prometheus.Registry) *RequestBudget {
	b := &RequestBudget{
		day:     window{limit: perDay, length: 24 * time.Hour},
		now:     time.Now,
		sleep:   sleepCtx,
		metrics: newHCMetrics(reg),
	}
	if perMinute > 0 {
		if burst <= 0 {
			burst = perMinute
		}
		b.capacity = float64(burst)
		b.rate = float64(perMinute) / 60
		b.tokens = b.capacity
	}
	b.metrics.dailyLimit.Set(float64(max(perDay, 0)))
	b.metrics.burstTokens.Set(b.tokens)
	return b
}

// Capacity returns the bucket size in tokens, or 0 if there is no bucket.
func (b *RequestBudget) Capacity() int {
	return int(b.capacity)
}

// SetReserve keeps n tokens of the bucket for interactive work (see [Lane]):
// background work waits until the bucket would still hold n tokens after it
// takes its own, so a search can always start at once. The reserve shrinks
// for a request too big to fit beside it, so background work never waits
// forever. It does not lower the rate background work gets: every token
// interactive work does not use still goes to it.
func (b *RequestBudget) SetReserve(n int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.reserve = max(n, 0)
}

// DefaultReserve is the reserve for a bucket of the given capacity when none
// is set: two thirds of it, 6 of the free tier's 10 and 20 of a bucket of 30.
// A search with its warm-up (see Controller.warmSearch) costs about 2 tokens
// plus 2 per author and 1 per 8 works, so 15 to 25 for a search by an
// author's name. With the old 5, background work kept the bucket at 5 and
// such a search waited for most of its tokens at the refill rate of one a
// second (murphy360/tome#224). Background work keeps every token of the
// rate, and loses only burst.
func DefaultReserve(capacity int) int {
	return max(capacity, 0) * 2 / 3
}

// reserveFor returns the tokens a background request of the given cost must
// leave in the bucket. It must be called with the lock held.
func (b *RequestBudget) reserveFor(cost int) int {
	if b.capacity <= 0 {
		return 0
	}
	return min(b.reserve, max(int(b.capacity)-cost, 0))
}

// _interactivePoll is how often background work waiting behind interactive
// work looks again.
const _interactivePoll = 100 * time.Millisecond

// ReadyIn returns how long until a request of the given cost in the given
// lane could be sent, if promised tokens are first taken by requests already
// on their way. It takes nothing and waits for nothing. Like Ready it ignores
// the daily limit. Background requests also leave the reserve.
func (b *RequestBudget) ReadyIn(lane Lane, cost, promised int) time.Duration {
	cost = b.clampCost(cost)
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	b.refill(now)
	delay, _ := b.delay(now, cost, lane, max(promised, 0), false)
	return delay
}

// Wait blocks until a request costing cost tokens may be sent, and then takes
// the tokens. Every Wait must be followed by one Observe with the same cost
// once the request has an answer.
func (b *RequestBudget) Wait(ctx context.Context, cost int) error {
	return b.wait(ctx, cost, true)
}

// Ready blocks until a request costing cost tokens could be sent without
// waiting for the bucket or a Retry-After, but takes nothing. It ignores the
// daily limit, so callers which hold work back until the bucket has room do
// not hold it for hours. Wait still enforces the daily limit.
func (b *RequestBudget) Ready(ctx context.Context, cost int) error {
	return b.wait(ctx, cost, false)
}

func (b *RequestBudget) wait(ctx context.Context, cost int, take bool) error {
	cost = b.clampCost(cost)
	lane := laneOf(ctx)
	waiting := false // waiting is set while this interactive request is counted in waitingInteractive.
	defer func() {
		if waiting {
			b.mu.Lock()
			b.waitingInteractive--
			b.mu.Unlock()
		}
	}()
	for {
		b.mu.Lock()
		now := b.now()
		b.refill(now)
		delay, reason := b.delay(now, cost, lane, 0, take)
		if delay <= 0 {
			if take {
				b.take(now, cost)
			}
			b.mu.Unlock()
			return nil
		}
		if lane == LaneInteractive && !waiting {
			// Background requests yield to us until we are through.
			waiting = true
			b.waitingInteractive++
		}
		b.mu.Unlock()

		if !take {
			reason = "ready_" + reason
		}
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

// clampCost keeps a cost inside the bucket, so a request bigger than the
// bucket can still be sent (and refused by the upstream) instead of waiting
// forever.
func (b *RequestBudget) clampCost(cost int) int {
	cost = max(cost, 1)
	if b.capacity > 0 && float64(cost) > b.capacity {
		cost = int(b.capacity)
	}
	return cost
}

// take records a request being sent. It must be called with the lock held.
func (b *RequestBudget) take(now time.Time, cost int) {
	if b.capacity > 0 {
		b.tokens -= float64(cost)
	}
	b.inflight += cost
	b.inflightReqs++
	b.day.add(now)
	if b.dayKnown {
		b.dayRemaining--
	}
	b.last = now
	b.metrics.dailyRequests.Set(float64(b.day.count()))
	b.metrics.burstTokens.Set(b.tokens)
}

// Observe records the answer to a request let through by Wait with the same
// cost. status is 0 and header nil if the request failed without an answer.
//
// It reads the upstream's rate limit headers when they are there: the
// tokens left in its bucket, its daily remaining and Retry-After. Requests
// still in flight are taken off what the upstream reports, since it may not
// have counted them yet. The bucket follows the upstream down after an
// accepted request, and both ways after a 429.
func (b *RequestBudget) Observe(cost, status int, header http.Header) {
	cost = b.clampCost(cost)
	b.mu.Lock()
	defer b.mu.Unlock()

	now := b.now()
	b.refill(now)
	b.inflight = max(b.inflight-cost, 0)
	b.inflightReqs = max(b.inflightReqs-1, 0)

	limits := parseRateLimitHeaders(header, now)

	// A refused request is not counted against the day. A request with no
	// answer may have been counted, so it stays.
	if status == http.StatusTooManyRequests {
		b.day.removeLast()
		if b.dayKnown {
			b.dayRemaining++
		}
	}

	if b.capacity > 0 && limits.burstKnown {
		upstream := min(max(float64(limits.burst-b.inflight), 0), b.capacity)
		if status == http.StatusTooManyRequests {
			// The upstream took nothing for a refusal, so its count is
			// the whole truth.
			b.tokens = upstream
		} else {
			// After an accepted request, only lower our count. That stays
			// safe whether the upstream reports its count before or after
			// taking this request's tokens.
			b.tokens = min(b.tokens, upstream)
		}
	}
	if limits.dayKnown {
		b.dayKnown = true
		b.dayRemaining = limits.day - b.inflightReqs
		if !limits.dayReset.IsZero() {
			b.dayReset = limits.dayReset
		}
		b.metrics.dailyRemaining.Set(float64(limits.day))
	}
	if limits.retryAfter > 0 {
		b.block(now.Add(limits.retryAfter))
	}

	b.metrics.dailyRequests.Set(float64(b.day.count()))
	b.metrics.burstTokens.Set(b.tokens)
}

// Block holds every request until the given time. It is how a 429 without a
// Retry-After header pauses the budget.
func (b *RequestBudget) Block(until time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.block(until)
}

func (b *RequestBudget) block(until time.Time) {
	if until.After(b.blockedUntil) {
		b.blockedUntil = until
	}
}

// refill adds the tokens earned since the last refill. It must be called with
// the lock held.
func (b *RequestBudget) refill(now time.Time) {
	if b.capacity <= 0 {
		return
	}
	if !b.updated.IsZero() && now.After(b.updated) {
		b.tokens = min(b.capacity, b.tokens+now.Sub(b.updated).Seconds()*b.rate)
	}
	b.updated = now
}

// delay returns how long to wait before a request of the given cost in the
// given lane may be sent, after promised tokens are taken by requests already
// on their way, and which limit caused the wait. Background requests leave the
// reserve and yield to interactive requests waiting for tokens. The daily
// limit only counts when daily is set. It must be called with the lock held.
func (b *RequestBudget) delay(now time.Time, cost int, lane Lane, promised int, daily bool) (time.Duration, string) {
	var delay time.Duration
	reason := ""

	if d := b.blockedUntil.Sub(now); d > delay {
		delay, reason = d, "retry_after"
	}
	if b.capacity > 0 {
		need := float64(cost + promised)
		if lane == LaneBackground {
			need += float64(b.reserveFor(cost))
			if b.waitingInteractive > 0 && delay < _interactivePoll {
				delay, reason = _interactivePoll, "interactive"
			}
		}
		// A tiny allowance absorbs float rounding after a timed sleep.
		if short := need - b.tokens; short > 1e-9 {
			d := time.Duration(math.Ceil(short / b.rate * float64(time.Second)))
			if d > delay {
				delay, reason = d, "burst"
			}
		}
	}
	if !daily {
		return delay, reason
	}

	if d := b.dayWait(now); d > delay {
		delay, reason = d, "daily"
	}
	if b.day.limit > 0 && float64(b.dayUsed(now)) >= slowZone*float64(b.day.limit) {
		pace := b.day.length / time.Duration(b.day.limit)
		if d := b.last.Add(pace).Sub(now); d > delay {
			delay, reason = d, "daily_pace"
		}
	}

	return delay, reason
}

// dayKnownNow reports whether the upstream's daily count is still current:
// it was reported, and its day has not reset since.
func (b *RequestBudget) dayKnownNow(now time.Time) bool {
	if b.dayKnown && !b.dayReset.IsZero() && !now.Before(b.dayReset) {
		b.dayKnown = false // The day reset; go by our own count until told again.
	}
	return b.dayKnown
}

// dayWait returns how long until the day has room for one more request.
func (b *RequestBudget) dayWait(now time.Time) time.Duration {
	if !b.dayKnownNow(now) {
		return b.day.wait(now)
	}
	if b.dayRemaining > 0 {
		return 0
	}
	if !b.dayReset.IsZero() {
		return b.dayReset.Sub(now)
	}
	// The upstream said none are left but not when that ends. Ask again
	// at the rate the limit sustains; a 429 does not use up the day.
	if b.day.limit > 0 {
		return b.last.Add(b.day.length / time.Duration(b.day.limit)).Sub(now)
	}
	return time.Minute
}

// dayUsed returns how many requests the day has used.
func (b *RequestBudget) dayUsed(now time.Time) int {
	if b.dayKnownNow(now) && b.day.limit > 0 {
		return b.day.limit - b.dayRemaining
	}
	return b.day.count()
}

// rateLimits is what one response said about the upstream's limits.
type rateLimits struct {
	burst      int // burst is the tokens left in the upstream's bucket.
	burstKnown bool
	day        int // day is the upstream's daily remaining.
	dayKnown   bool
	dayReset   time.Time
	retryAfter time.Duration
}

// parseRateLimitHeaders reads Hardcover's rate limit headers. It prefers
// x-ratelimit-remaining and x-ratelimit-daily-remaining, and falls back to
// the structured ratelimit header:
//
//	ratelimit: "Free";r=3;t=7, "daily";r=4980;t=80000
//
// The item named "daily" is the daily limit, and the first other item is the
// bucket.
func parseRateLimitHeaders(h http.Header, now time.Time) rateLimits {
	var l rateLimits
	if h == nil {
		return l
	}

	for item := range strings.SplitSeq(h.Get("Ratelimit"), ",") {
		name, r, t, ok := parseRateLimitItem(item)
		if !ok {
			continue
		}
		if strings.EqualFold(name, "daily") {
			l.day, l.dayKnown = r, true
			if t > 0 {
				l.dayReset = now.Add(time.Duration(t) * time.Second)
			}
		} else if !l.burstKnown {
			l.burst, l.burstKnown = r, true
		}
	}

	if n, err := strconv.Atoi(strings.TrimSpace(h.Get("X-Ratelimit-Remaining"))); err == nil {
		l.burst, l.burstKnown = n, true
	}
	if n, err := strconv.Atoi(strings.TrimSpace(h.Get("X-Ratelimit-Daily-Remaining"))); err == nil {
		l.day, l.dayKnown = n, true
	}
	l.retryAfter = retryAfter(h.Get("Retry-After"), now)
	return l
}

// parseRateLimitItem parses one item of a ratelimit header, for example
// "Free";r=3;t=7. t is -1 if the item has none.
func parseRateLimitItem(item string) (name string, r, t int, ok bool) {
	parts := strings.Split(strings.TrimSpace(item), ";")
	name = strings.Trim(strings.TrimSpace(parts[0]), `"`)
	t = -1
	for _, p := range parts[1:] {
		key, value, found := strings.Cut(strings.TrimSpace(p), "=")
		if !found {
			continue
		}
		n, err := strconv.Atoi(strings.TrimSpace(value))
		if err != nil {
			continue
		}
		switch strings.TrimSpace(key) {
		case "r":
			r, ok = n, true
		case "t":
			t = n
		}
	}
	return name, r, t, ok && name != ""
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

// removeLast takes back the most recent request, for one the upstream did not
// count.
func (w *window) removeLast() {
	if len(w.times) > 0 {
		w.times = w.times[:len(w.times)-1]
	}
}

func (w *window) count() int {
	return len(w.times)
}

// RetryTransport retries upstream requests which failed with a 429 or a 5XX
// status. It waits with exponential backoff between tries, or longer if the
// upstream sent a Retry-After header. Every try first waits for room in the
// Budget, if one is set.
//
// With a Budget, a 429 does not sleep here: the Budget learns the wait from
// the response (Retry-After and the rate limit headers, or the backoff if
// there are none) and the next try waits for it there. So a try waits once,
// not once here and again in the Budget.
//
// A request costs the tokens set with [WithRequestCost], or one.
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

// now is the Budget's clock, so tests can fake both at once.
func (t *RetryTransport) now() time.Time {
	if t.Budget != nil {
		return t.Budget.now()
	}
	return time.Now()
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
	cost := requestCost(ctx)

	for attempt := 1; ; attempt++ {
		if t.Budget != nil {
			if err := t.Budget.Wait(ctx, cost); err != nil {
				return nil, err
			}
		}

		// Send a fresh copy each time, so wrapped transports which add
		// headers don't add them twice.
		req := r.Clone(ctx)
		if r.Body != nil && r.Body != http.NoBody {
			if r.GetBody == nil {
				t.observe(cost, 0, nil)
				return nil, errors.New("retry transport needs a request with GetBody")
			}
			body, err := r.GetBody()
			if err != nil {
				t.observe(cost, 0, nil)
				return nil, fmt.Errorf("rewinding request body: %w", err)
			}
			req.Body = body
		}

		resp, err := t.RoundTripper.RoundTrip(req)
		if err != nil {
			t.observe(cost, 0, nil)
			t.metric("error")
			return nil, err
		}
		t.observe(cost, resp.StatusCode, resp.Header)
		t.metric(statusClass(resp.StatusCode))

		if !retriable(resp.StatusCode) || attempt >= tries {
			return resp, nil
		}

		now := t.now()
		after := retryAfter(resp.Header.Get("Retry-After"), now)
		wait := max(backoff, after)
		budgetWaits := t.Budget != nil && resp.StatusCode == http.StatusTooManyRequests
		if budgetWaits && after > 0 {
			wait = after // Retry-After is the upstream's own answer; no backoff on top.
		}
		if deadline, ok := ctx.Deadline(); ok && now.Add(wait).After(deadline) {
			return resp, nil // No time left to retry, so return what we have.
		}

		// Drain the body so the connection can be reused.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()

		Log(ctx).Warn("upstream throttled, retrying", "status", resp.StatusCode, "attempt", attempt, "wait", wait.String(), "cost", cost)
		t.metrics.retries.Inc()
		backoff *= 2
		if budgetWaits {
			// The budget already holds every request until Retry-After.
			// Without one, hold it for the backoff instead.
			if after <= 0 {
				t.Budget.Block(now.Add(wait))
			}
			continue
		}
		if err := sleep(ctx, wait); err != nil {
			return nil, err
		}
	}
}

func (t *RetryTransport) observe(cost, status int, header http.Header) {
	if t.Budget != nil {
		t.Budget.Observe(cost, status, header)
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
