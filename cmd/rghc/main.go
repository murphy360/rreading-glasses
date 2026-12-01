// Package main runs a metadata server using Hardcover as an upstream.
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"time"

	"github.com/alecthomas/kong"
	"github.com/blampe/rreading-glasses/cmd"
	"github.com/blampe/rreading-glasses/internal"
	"github.com/go-chi/chi/v5/middleware"
)

// cli contains our command-line flags.
type cli struct {
	Serve server `cmd:"" help:"Run an HTTP server."`

	Bust cmd.Bust `cmd:"" help:"Bust cache entries."`
}

type server struct {
	cmd.PGConfig
	cmd.LogConfig
	cmd.CloudflareConfig
	cmd.CacheConfig

	Port     int    `default:"8788" env:"PORT" help:"Port to serve traffic on."`
	Proxy    string `default:"" env:"PROXY" help:"HTTP proxy URL to use for upstream requests."`
	Upstream string `default:"api.hardcover.app" env:"UPSTREAM" help:"Upstream host (e.g. www.example.com)."`

	HardcoverAuth     string `required:"" env:"HARDCOVER_AUTH" xor:"hardcover-auth" help:"Hardcover Authorization header, e.g. 'Bearer ...'"`
	HardcoverAuthFile []byte `required:"" type:"filecontent" xor:"hardcover-auth" env:"HARDCOVER_AUTH_FILE" help:"File containing the Hardcover Authorization header, e.g. 'Bearer ...'"`

	// The defaults fit Hardcover's free tier: a bucket of 10 tokens that
	// refills at 60 a minute, where each top-level field (each query in a
	// batch) costs a token, and 5,000 requests a day.
	HardcoverBatchSize   int `default:"8" env:"RG_HC_BATCH_SIZE" help:"Most queries sent to Hardcover in one request. At most the burst size."`
	HardcoverMinuteLimit int `default:"60" env:"RG_HC_MINUTE_LIMIT" help:"Tokens a minute Hardcover allows; each query in a batch costs one (0 for no limit)."`
	HardcoverBurst       int `default:"10" env:"RG_HC_BURST" help:"Most tokens Hardcover lets build up: the burst size of your tier."`
	HardcoverDailyLimit  int `default:"5000" env:"RG_HC_DAILY_LIMIT" help:"Most requests sent to Hardcover a day (0 for no limit). Requests slow down near it."`

	// Searches and lookups a client waits on go ahead of background author
	// refreshes and denormalization.
	HardcoverReserve         int           `default:"-1" env:"RG_HC_RESERVE" help:"Tokens background work leaves in the bucket, so a search can always start at once (0 for none, -1 for two thirds of the burst)."`
	HardcoverInteractiveWait time.Duration `default:"20s" env:"RG_HC_INTERACTIVE_WAIT" help:"Longest a query a client waits on stays queued before the client gets a partial answer or a 503 (0 for no limit)."`

	// A search loads all its hits in one request, so the limit costs no tokens.
	SearchLimit int `default:"40" env:"RG_SEARCH_LIMIT" help:"Most hits a search returns."`
}

func (s *server) Run() error {
	_ = s.LogConfig.Run()
	reg := internal.NewMetrics()

	cf, err := s.Cache(reg)
	if err != nil {
		return fmt.Errorf("setting up cloudflare: %w", err)
	}

	ctx := context.Background()
	cache, err := internal.NewCache(ctx, s.DSN(), cf, reg)
	if err != nil {
		return fmt.Errorf("setting up cache: %w", err)
	}

	if len(s.HardcoverAuthFile) > 0 {
		s.HardcoverAuth = string(bytes.TrimSpace(s.HardcoverAuthFile))
	}

	hcTransport := internal.ScopedTransport{
		Host: s.Upstream,
		RoundTripper: &internal.HeaderTransport{
			Key:          "Authorization",
			Value:        s.HardcoverAuth,
			RoundTripper: http.DefaultTransport,
		},
	}

	// Retry 429s and 5XXs, and stay inside the tier's limits.
	budget := internal.NewRequestBudget(s.HardcoverMinuteLimit, s.HardcoverBurst, s.HardcoverDailyLimit, reg)
	reserve := s.HardcoverReserve
	if reserve < 0 {
		reserve = internal.DefaultReserve(budget.Capacity())
	}
	budget.SetReserve(reserve)
	hcClient := &http.Client{Transport: internal.NewRetryTransport(hcTransport, budget, reg)}

	// A batch bigger than the burst size can never be sent without a 429.
	burst := s.HardcoverBurst
	if burst <= 0 {
		burst = budget.Capacity()
	}
	if burst > 0 && s.HardcoverBatchSize > burst {
		slog.Warn("batch size is bigger than the burst size, using the burst size",
			"RG_HC_BATCH_SIZE", s.HardcoverBatchSize, "RG_HC_BURST", burst)
		s.HardcoverBatchSize = burst
	}

	gql, err := internal.NewBatchedGraphQLClient(
		"https://api.hardcover.app/v1/graphql", hcClient, time.Second, s.HardcoverBatchSize, reg,
		internal.WithTimeout(2*time.Minute), // Room for retries.
		internal.WithStrictErrors(),
		internal.WithCapacitySplit(),
		internal.WithPacer(budget),
		internal.WithLanes(s.HardcoverInteractiveWait),
	)
	if err != nil {
		return err
	}

	getter, err := internal.NewHardcoverGetter(cache, gql)
	if err != nil {
		return err
	}
	getter.SetSearchLimit(s.SearchLimit)

	persister, err := internal.NewPersister(ctx, cache, s.DSN())
	if err != nil {
		return err
	}

	ctrl, err := internal.NewController(cache, getter, persister, reg, append(s.Options(), internal.WithIncompleteAuthorRetry())...)
	if err != nil {
		return err
	}
	s.Maintain(ctx, cache)

	h := internal.NewHandler(ctrl)
	mux := internal.NewMux(h, reg)

	mux = middleware.RequestSize(1024)(mux)  // Limit request bodies.
	mux = internal.Requestlogger{}.Wrap(mux) // Log requests.
	mux = middleware.RequestID(mux)          // Include a request ID header.
	mux = middleware.Recoverer(mux)          // Recover from panics.

	// TODO: The client doesn't send Accept-Encoding and doesn't handle
	// Content-Encoding responses. This would allow us to send compressed bytes
	// directly from the cache.

	addr := fmt.Sprintf(":%d", s.Port)
	server := &http.Server{
		Handler:  mux,
		Addr:     addr,
		ErrorLog: slog.NewLogLogger(slog.Default().Handler(), slog.LevelError),
	}

	go func() {
		slog.Info("listening on " + addr)
		err := server.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			internal.Log(ctx).Error(err.Error())
			os.Exit(1)
		}
	}()

	shutdown := make(chan os.Signal, 1)
	signal.Notify(shutdown, os.Interrupt)

	go func() {
		<-shutdown
		os.Exit(0)
		// slog.Info("shutting down http server")
		// _ = server.Shutdown(ctx)
		// slog.Info("waiting for denormalization to finish")
		// ctrl.Shutdown(ctx)
	}()

	ctrl.Run(ctx)

	slog.Info("au revoir!")

	return nil
}

func main() {
	kctx := kong.Parse(&cli{})
	err := kctx.Run()
	if err != nil {
		internal.Log(context.Background()).Error("fatal", "err", err)
		os.Exit(1)
	}
}
