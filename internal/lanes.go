package internal

import (
	"context"
	"errors"
	"net/http"
	"strings"
)

// Lane says whether a client is waiting on upstream work.
//
// Interactive work is a request a client is waiting on: a search, or a single
// book, work or author lookup. Background work is everything the server does
// on its own: author refreshes and denormalization. With lanes on (see
// [WithLanes]) the batched client sends interactive queries first, and
// background queries never take the last few tokens of the bucket (see
// [RequestBudget.SetReserve]), so a search can start at once even while big
// author refreshes are running.
type Lane int

const (
	// LaneBackground is work no client waits on. Work with no lane is
	// background, so goroutines started from context.Background() are.
	LaneBackground Lane = iota
	// LaneInteractive is work a client is waiting on.
	LaneInteractive
)

// String returns the lane's metric label.
func (l Lane) String() string {
	if l == LaneInteractive {
		return "interactive"
	}
	return "background"
}

// laneKey is the context key for a request's lane.
type laneKey struct{}

// WithLane marks the work done with ctx as belonging to a lane.
func WithLane(ctx context.Context, lane Lane) context.Context {
	return context.WithValue(ctx, laneKey{}, lane)
}

// laneOf returns ctx's lane. Work with no lane is background.
func laneOf(ctx context.Context) Lane {
	if lane, ok := ctx.Value(laneKey{}).(Lane); ok {
		return lane
	}
	return LaneBackground
}

// background moves work started from a client's request to the background
// lane, for goroutines that outlive the request.
func background(ctx context.Context) context.Context {
	return WithLane(ctx, LaneBackground)
}

// LaneHeader, or the query parameter "lane", set to "background" says a
// request is background work: a client refreshing an answer it already holds,
// such as Tome's stale series lists (murphy360/tome#231). It then never goes
// ahead of requests a client waits on.
const LaneHeader = "X-Request-Lane"

// InteractiveLane marks every request it serves as interactive: a client is
// waiting on it. Work the request starts in the background must move itself
// back to the background lane. A request that says it is background work (see
// LaneHeader) stays in the background lane.
func InteractiveLane(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		lane := LaneInteractive
		if strings.EqualFold(r.Header.Get(LaneHeader), "background") || r.URL.Query().Get("lane") == "background" {
			lane = LaneBackground
		}
		next.ServeHTTP(w, r.WithContext(WithLane(r.Context(), lane)))
	})
}

// errInteractiveWait is returned to an interactive query that waited in the
// queue longer than the interactive wait. Callers give their best partial
// answer where that is safe.
var errInteractiveWait = errors.Join(statusErr(http.StatusServiceUnavailable), errors.New("upstream busy: query waited too long in the queue"))

// errPartial marks an answer that is short of the full one, for example
// search hits whose details could not be loaded in time. It must not be
// cached as the truth.
var errPartial = errors.New("partial answer")
