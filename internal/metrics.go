package internal

import (
	"context"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/IBM/pgxpoolprometheus"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	dto "github.com/prometheus/client_model/go"
)

// NewMetrics creates a new Rrometheus registry with default collectors already
// registered.
func NewMetrics() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(
			collectors.WithGoCollectorRuntimeMetrics(collectors.MetricsAll),
		),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{
			Namespace: _metricsNamespace,
		}),
		collectors.NewBuildInfoCollector(),
	)

	return reg
}

var _metricsNamespace = "rg"

// _patternRE is used for stripping all `{...}` segments from the pattern
// to build a label.
var _patternRE = regexp.MustCompile(`\{[^/]+\}`)

type controllerMetrics struct {
	totals *prometheus.CounterVec
	gauge  *prometheus.GaugeVec
}

type cacheMetrics struct {
	totals *prometheus.CounterVec
	size   *prometheus.GaugeVec // size is the Postgres cache's bytes and entries.
}

type gqlMetrics struct {
	totals *prometheus.CounterVec
	gauge  *prometheus.GaugeVec

	laneQueued *prometheus.GaugeVec     // laneQueued is how many queries wait in each lane.
	laneWait   *prometheus.HistogramVec // laneWait is how long queries waited to be sent, by lane.
}

type cloudflareMetrics struct {
	totals *prometheus.CounterVec
	gauge  *prometheus.GaugeVec
}

type dbMetrics struct {
	dirty atomic.Bool // dirty signals that the DB has been modified so stats should be collected.
	gauge *prometheus.GaugeVec
}

// instrument wraps an HTTP handler to automatically record timing and status
// codes.
func instrument(reg *prometheus.Registry, next http.Handler) http.Handler {
	prometheus.ExponentialBuckets(0.001, 2, 10)
	requests := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: _metricsNamespace,
			Subsystem: "http",
			Name:      "requests",
			Help:      "HTTP request latencies by method & path",
			// Buckets:   []float64{0.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.0, 5, 10, 30, 60, 120},
			Buckets: prometheus.ExponentialBucketsRange(0.001, 120, 10),
		},
		[]string{"method", "path", "status"},
	)

	inflight := prometheus.NewGauge(
		prometheus.GaugeOpts{
			Namespace: _metricsNamespace,
			Subsystem: "http",
			Name:      "inflight",
			Help:      "Current number of inbound in-flight HTTP requests.",
		},
	)

	normalized := map[string]string{}

	reg.MustRegister(requests, inflight)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()

		inflight.Inc()
		defer inflight.Dec()

		ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
		next.ServeHTTP(ww, r)

		path, ok := normalized[r.Pattern]
		if !ok {
			path = normalizePattern(r.Pattern)
			normalized[r.Pattern] = path
		}
		if path == "" && ww.Status() != http.StatusTooManyRequests {
			// Don't record traffic for unrecognized endpoints.
			return
		}

		duration := time.Since(start).Seconds()
		requests.WithLabelValues(r.Method, path, fmt.Sprint(ww.Status())).Observe(duration)
	})
}

func newControllerMetrics(reg *prometheus.Registry) *controllerMetrics {
	totals := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: _metricsNamespace,
			Subsystem: "controller",
			Name:      "total_operations",
			Help:      "Counts of controller operations by type.",
		},
		[]string{"type"},
	)
	gauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: _metricsNamespace,
			Subsystem: "controller",
			Name:      "pending_operations",
			Help:      "Counts of pending controller operations by type.",
		},
		[]string{"type"},
	)
	if reg != nil {
		reg.MustRegister(totals, gauge)
	}
	return &controllerMetrics{
		totals: totals,
		gauge:  gauge,
	}
}

func newCacheMetrics(reg *prometheus.Registry) *cacheMetrics {
	totals := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: _metricsNamespace,
			Subsystem: "cache",
			Name:      "total",
			Help:      "Totals for cache system.",
		},
		[]string{"type"},
	)
	size := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: _metricsNamespace,
			Subsystem: "cache",
			Name:      "size",
			Help:      "Size of the Postgres cache: stored bytes and entries.",
		},
		[]string{"type"},
	)
	if reg != nil {
		reg.MustRegister(totals, size)
	}
	return &cacheMetrics{totals: totals, size: size}
}

func (cm *cacheMetrics) evictionsAdd(n int) {
	cm.totals.WithLabelValues("evictions").Add(float64(n))
}

func (cm *cacheMetrics) sizeSet(sz cacheSize) {
	cm.size.WithLabelValues("bytes").Set(float64(sz.bytes))
	cm.size.WithLabelValues("entries").Set(float64(sz.entries))
}

func newGQLMetrics(reg *prometheus.Registry) *gqlMetrics {
	totals := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: _metricsNamespace,
			Subsystem: "gql",
			Name:      "total",
			Help:      "How many batches have been sent.",
		},
		[]string{"type"},
	)
	gauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: _metricsNamespace,
			Subsystem: "gql",
			Name:      "pending_operations",
			Help:      "Counts of pending gql operations by type.",
		},
		[]string{"type"},
	)
	laneQueued := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: _metricsNamespace,
			Subsystem: "gql",
			Name:      "lane_queued",
			Help:      "Queries waiting to be sent, by lane (interactive or background).",
		},
		[]string{"lane"},
	)
	laneWait := prometheus.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: _metricsNamespace,
			Subsystem: "gql",
			Name:      "lane_wait_seconds",
			Help:      "How long queries waited in the queue before being sent, by lane.",
			Buckets:   []float64{0.5, 1, 2, 5, 10, 20, 30, 60, 120, 300, 600},
		},
		[]string{"lane"},
	)
	if reg != nil {
		reg.MustRegister(totals, gauge, laneQueued, laneWait)
	}
	return &gqlMetrics{totals: totals, gauge: gauge, laneQueued: laneQueued, laneWait: laneWait}
}

// hcMetrics tracks requests sent to Hardcover and the request budget.
type hcMetrics struct {
	requests      *prometheus.CounterVec // requests counts upstream responses by status.
	retries       prometheus.Counter     // retries counts retried requests.
	budget        *prometheus.CounterVec // budget counts waits and refusals by limit.
	dailyRequests prometheus.Gauge       // dailyRequests is how many requests were sent in the last 24 hours.
	dailyLimit    prometheus.Gauge       // dailyLimit is the configured daily request limit.

	burstTokens    prometheus.Gauge // burstTokens is the tokens left in the budget's bucket.
	dailyRemaining prometheus.Gauge // dailyRemaining is the upstream's own daily remaining count.
}

func newHCMetrics(reg *prometheus.Registry) *hcMetrics {
	m := &hcMetrics{
		requests: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: _metricsNamespace,
				Subsystem: "upstream",
				Name:      "requests_total",
				Help:      "Upstream responses by status.",
			},
			[]string{"status"},
		),
		retries: prometheus.NewCounter(
			prometheus.CounterOpts{
				Namespace: _metricsNamespace,
				Subsystem: "upstream",
				Name:      "retries_total",
				Help:      "Upstream requests retried after a 429 or 5XX response.",
			},
		),
		budget: prometheus.NewCounterVec(
			prometheus.CounterOpts{
				Namespace: _metricsNamespace,
				Subsystem: "upstream",
				Name:      "budget_total",
				Help:      "Requests delayed or refused by the request budget, by limit.",
			},
			[]string{"type"},
		),
		dailyRequests: prometheus.NewGauge(
			prometheus.GaugeOpts{
				Namespace: _metricsNamespace,
				Subsystem: "upstream",
				Name:      "daily_requests",
				Help:      "Upstream requests sent in the last 24 hours.",
			},
		),
		dailyLimit: prometheus.NewGauge(
			prometheus.GaugeOpts{
				Namespace: _metricsNamespace,
				Subsystem: "upstream",
				Name:      "daily_limit",
				Help:      "Configured daily upstream request limit (0 means none).",
			},
		),
		burstTokens: prometheus.NewGauge(
			prometheus.GaugeOpts{
				Namespace: _metricsNamespace,
				Subsystem: "upstream",
				Name:      "burst_tokens",
				Help:      "Tokens left in the request budget's bucket (one per top-level field).",
			},
		),
		dailyRemaining: prometheus.NewGauge(
			prometheus.GaugeOpts{
				Namespace: _metricsNamespace,
				Subsystem: "upstream",
				Name:      "daily_remaining",
				Help:      "Daily requests left, as the upstream last reported (-1 until it does).",
			},
		),
	}
	m.dailyRemaining.Set(-1)
	if reg != nil {
		reg.MustRegister(m.requests, m.retries, m.budget, m.dailyRequests, m.dailyLimit, m.burstTokens, m.dailyRemaining)
	}
	return m
}

func newCloudflareMetrics(reg *prometheus.Registry) *cloudflareMetrics {
	totals := prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: _metricsNamespace,
			Subsystem: "cloudflare",
			Name:      "total",
			Help:      "How many cache entries have been busted.",
		},
		[]string{"type"},
	)
	gauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: _metricsNamespace,
			Subsystem: "cloudflare",
			Name:      "pending_operations",
			Help:      "How many cache entries remain to be busted.",
		},
		[]string{"type"},
	)
	if reg != nil {
		reg.MustRegister(totals, gauge)
	}
	return &cloudflareMetrics{totals: totals, gauge: gauge}
}

func newDBMetrics(db *pgxpool.Pool, reg *prometheus.Registry) *dbMetrics {
	gauge := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Namespace: _metricsNamespace,
			Subsystem: "db",
			Name:      "total",
			Help:      "Counts of persisted objects by type.",
		},
		[]string{"type"},
	)
	if reg != nil {
		reg.MustRegister(gauge, pgxpoolprometheus.NewCollector(db, nil))
	}
	dbm := &dbMetrics{gauge: gauge}
	// This is an expensive query so we only run it every 5 minutes,
	// and only if there's been some DB activity that changed the
	// relevant stats.
	dbm.dirty.Store(true) // Start dirty to trigger an initial query.
	go func() {
		ctx := context.Background()
		for {
			row := db.QueryRow(ctx, `
			  SELECT
				sum(CASE WHEN key LIKE 'a%'  THEN 1 ELSE 0 END) AS authors,
				sum(CASE WHEN key LIKE 'b%'  THEN 1 ELSE 0 END) AS editions,
				sum(CASE WHEN key LIKE 'w%'  THEN 1 ELSE 0 END) AS works,
				sum(CASE WHEN key LIKE 'ra%' THEN 1 ELSE 0 END) AS refreshing,
				sum(CASE WHEN key LIKE 's%'  THEN 1 ELSE 0 END) AS seriess,
				sum(CASE WHEN key LIKE 'z%'  THEN 1 ELSE 0 END) AS asin,
				sum(CASE WHEN key LIKE 'i%'  THEN 1 ELSE 0 END) AS isbn
			  FROM cache;
			`)
			var authors, editions, works, refreshing, series, asin, isbn int64
			err := row.Scan(&authors, &editions, &works, &refreshing, &series, &asin, &isbn)
			if err != nil {
				Log(ctx).Warn("problem collecting db stats", "err", err)
			} else {
				dbm.authorsSet(authors)
				dbm.editionsSet(editions)
				dbm.worksSet(works)
				dbm.refreshingSet(refreshing)
				dbm.seriesSet(series)
				dbm.asinSet(asin)
				dbm.isbnSet(isbn)
			}
			dbm.dirty.Store(false)
			time.Sleep(5 * time.Minute)
		}
	}()
	return &dbMetrics{gauge: gauge}
}

func (dbm *dbMetrics) authorsSet(n int64) {
	dbm.gauge.WithLabelValues("authors").Set(float64(n))
}

func (dbm *dbMetrics) editionsSet(n int64) {
	dbm.gauge.WithLabelValues("editions").Set(float64(n))
}

func (dbm *dbMetrics) worksSet(n int64) {
	dbm.gauge.WithLabelValues("works").Set(float64(n))
}

func (dbm *dbMetrics) refreshingSet(n int64) {
	dbm.gauge.WithLabelValues("refreshing").Set(float64(n))
}

func (dbm *dbMetrics) asinSet(n int64) {
	dbm.gauge.WithLabelValues("asins").Set(float64(n))
}

func (dbm *dbMetrics) isbnSet(n int64) {
	dbm.gauge.WithLabelValues("isbns").Set(float64(n))
}

func (dbm *dbMetrics) seriesSet(n int64) {
	dbm.gauge.WithLabelValues("series").Set(float64(n))
}

func (cm *controllerMetrics) denormWaitingSet(n int) {
	cm.gauge.WithLabelValues("denormalization").Set(float64(n))
}

func (cm *controllerMetrics) denormWaitingGet() float64 {
	m := &dto.Metric{}
	err := cm.gauge.WithLabelValues("denormalization").Write(m)
	if err != nil {
		return 0.0
	}
	return m.GetGauge().GetValue()
}

func (cm *controllerMetrics) refreshWaitingAdd(delta int64) {
	if delta == 0 {
		return
	}
	cm.gauge.WithLabelValues("refresh").Add(float64(delta))
}

func (cm *controllerMetrics) refreshWaitingGet() float64 {
	m := &dto.Metric{}
	err := cm.gauge.WithLabelValues("refresh").Write(m)
	if err != nil {
		return 0.0
	}
	return m.GetGauge().GetValue()
}

// cacheLookupInc counts a lookup a client's answer is served from: fresh,
// stale (served, then refreshed in the background) or miss (loaded now).
func (cm *controllerMetrics) cacheLookupInc(state cacheState) {
	cm.totals.WithLabelValues("cache_" + state.String()).Inc()
}

func (cm *controllerMetrics) revalidationInc(err error) {
	if err != nil {
		cm.totals.WithLabelValues("revalidation_failures").Inc()
		return
	}
	cm.totals.WithLabelValues("revalidations").Inc()
}

func (cm *controllerMetrics) revalidationsWaitingAdd(delta int) {
	cm.gauge.WithLabelValues("revalidation").Add(float64(delta))
}

func (cm *controllerMetrics) partialSearchInc() {
	cm.totals.WithLabelValues("search_partial").Inc()
}

func (cm *controllerMetrics) searchWarmedInc() {
	cm.totals.WithLabelValues("search_warmed_works").Inc()
}

func (cm *controllerMetrics) searchWarmedAuthorInc() {
	cm.totals.WithLabelValues("search_warmed_authors").Inc()
}

func (cm *controllerMetrics) searchHitsDeferredAdd(n int) {
	cm.totals.WithLabelValues("search_hits_deferred").Add(float64(n))
}

func (cm *controllerMetrics) searchWarmFailedInc() {
	cm.totals.WithLabelValues("search_warm_failed").Inc()
}

func (cm *controllerMetrics) incompleteRefreshInc() {
	cm.totals.WithLabelValues("author_refresh_incomplete").Inc()
}

func (cm *controllerMetrics) etagMatchesInc() {
	cm.totals.WithLabelValues("etag_matches").Inc()
}

func (cm *controllerMetrics) etagMatchesGet() float64 {
	m := &dto.Metric{}
	err := cm.totals.WithLabelValues("etag_matches").Write(m)
	if err != nil {
		return 0.0
	}
	return m.GetCounter().GetValue()
}

func (cm *controllerMetrics) etagMismatchesInc() {
	cm.totals.WithLabelValues("etag_mismatches").Inc()
}

func (cm *controllerMetrics) etagMismatchesGet() float64 {
	m := &dto.Metric{}
	err := cm.totals.WithLabelValues("etag_mismatches").Write(m)
	if err != nil {
		return 0.0
	}
	return m.GetCounter().GetValue()
}

func (cm *controllerMetrics) etagRatioGet() float64 {
	hits := cm.etagMatchesGet()
	misses := cm.etagMismatchesGet()
	if hits+misses == 0 {
		return 0.0
	}
	ratio := hits / (hits + misses)
	return ratio
}

func (cm *cacheMetrics) cacheHitInc() {
	cm.totals.WithLabelValues("hits").Inc()
}

func (cm *cacheMetrics) cacheHitGet() int64 {
	m := &dto.Metric{}
	err := cm.totals.WithLabelValues("hits").Write(m)
	if err != nil {
		return 0.0
	}
	return int64(m.GetCounter().GetValue())
}

func (cm *cacheMetrics) cacheMissInc() {
	cm.totals.WithLabelValues("misses").Inc()
}

func (cm *cacheMetrics) cacheMissGet() int64 {
	m := &dto.Metric{}
	err := cm.totals.WithLabelValues("misses").Write(m)
	if err != nil {
		return 0.0
	}
	return int64(m.GetCounter().GetValue())
}

func (cm *cacheMetrics) cacheHitRatioGet() float64 {
	hits := cm.cacheHitGet()
	misses := cm.cacheMissGet()
	if hits+misses == 0 {
		return 0.0
	}
	ratio := float64(hits) / float64(hits+misses)
	return ratio
}

func (gm *gqlMetrics) batchesSentInc() {
	gm.totals.WithLabelValues("batches_sent").Inc()
}

func (gm *gqlMetrics) batchesSentGet() int64 {
	m := &dto.Metric{}
	err := gm.totals.WithLabelValues("batches_sent").Write(m)
	if err != nil {
		return 0
	}
	return int64(m.GetCounter().GetValue())
}

func (gm *gqlMetrics) batchesSplitInc() {
	gm.totals.WithLabelValues("batches_split").Inc()
}

func (gm *gqlMetrics) queriesSentAdd(delta int64) {
	if delta <= 0 {
		return
	}
	gm.totals.WithLabelValues("queries_sent").Add(float64(delta))
}

func (gm *gqlMetrics) queriesSentGet() int64 {
	m := &dto.Metric{}
	err := gm.totals.WithLabelValues("queries_sent").Write(m)
	if err != nil {
		return 0
	}
	return int64(m.GetCounter().GetValue())
}

func (gm *gqlMetrics) batchesWaitingSet(n int) {
	gm.gauge.WithLabelValues("batches").Set(float64(n))
}

func (gm *gqlMetrics) batchesWaitingGet() int {
	m := &dto.Metric{}
	err := gm.totals.WithLabelValues("batches").Write(m)
	if err != nil {
		return 0
	}
	return int(m.GetCounter().GetValue())
}

func (cm *cloudflareMetrics) urlsBustedAdd(delta int) {
	if delta <= 0 {
		return
	}
	cm.totals.WithLabelValues("urls_busted").Add(float64(delta))
}

func (cm *cloudflareMetrics) batchesWaitingSet(n int) {
	cm.gauge.WithLabelValues("urls").Set(float64(n))
}

func (cm cloudflareMetrics) batchesWaitingGet() int {
	m := &dto.Metric{}
	err := cm.gauge.WithLabelValues("urls").Write(m)
	if err != nil {
		return 0
	}
	return int(m.GetCounter().GetValue())
}

// normalizePattern derives the constant label from the pattern:
//
//	"/author/{foreignAuthorID}" → "/author"
//	"/book/bulk"                → "/book/bulk"
func normalizePattern(pattern string) string {
	p := _patternRE.ReplaceAllString(pattern, "")
	p = strings.TrimSuffix(p, "/")
	p = strings.ReplaceAll(p, "//", "/")
	return p
}
