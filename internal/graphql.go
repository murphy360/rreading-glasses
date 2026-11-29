package internal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Khan/genqlient/graphql"
	"github.com/bytedance/sonic"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/graphql-go/graphql/language/ast"
	"github.com/graphql-go/graphql/language/parser"
	"github.com/graphql-go/graphql/language/printer"
	"github.com/graphql-go/graphql/language/source"
	"github.com/graphql-go/graphql/language/visitor"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/exp/rand"
)

// batchedgqlclient accumulates queries and executes them in batch in order to
// make better use of RPS limits.
type batchedgqlclient struct {
	mu sync.Mutex

	batchSize int            // batchSize is the max number of queries per batch.
	queue     []batchedQuery // queue contains spillover in cases where we've accumulated more queries than our batch size allows.
	every     time.Duration  // every controls how often requests are flushed.
	metrics   *gqlMetrics    // metrics tracks batches and queries sent.

	timeout       time.Duration // timeout bounds one batch request, retries included.
	strict        bool          // strict fails queries instead of resolving them to empty data. See WithStrictErrors.
	capacitySplit bool          // capacitySplit splits batches the upstream says are too big. See WithCapacitySplit.
	pacer         Pacer         // pacer holds batches back until the upstream has room. See WithPacer.

	wrapped graphql.Client
}

// BatchOption configures a batched GraphQL client.
type BatchOption func(*batchedgqlclient)

// WithTimeout sets how long one batch request may take, including any retries
// done by the HTTP client's transport. The default is 60 seconds.
func WithTimeout(d time.Duration) BatchOption {
	return func(c *batchedgqlclient) {
		if d > 0 {
			c.timeout = d
		}
	}
}

// WithStrictErrors makes a batch fail its queries instead of resolving them to
// empty data when the response has an error without a path, or has no field
// for a query at all. Without it those queries look like "not found", which
// callers may cache.
func WithStrictErrors() BatchOption {
	return func(c *batchedgqlclient) { c.strict = true }
}

// WithCapacitySplit handles upstreams which limit how many top-level fields
// one request may hold (Hardcover's "burst capacity"). When a batch is
// rejected as too big it is split and sent again in smaller parts, and the
// batch size is lowered so later batches fit.
func WithCapacitySplit() BatchOption {
	return func(c *batchedgqlclient) { c.capacitySplit = true }
}

// Pacer says when the upstream has room for a request of a given cost.
// [RequestBudget] is one.
type Pacer interface {
	Ready(ctx context.Context, cost int) error
}

// WithPacer holds each batch in the queue until the pacer has room for it.
// Without it a batch is sent every flush and waits in the HTTP transport,
// where its timeout runs. With it, work beyond the upstream's rate waits in
// the queue, where batches also fill up.
func WithPacer(p Pacer) BatchOption {
	return func(c *batchedgqlclient) { c.pacer = p }
}

// NewBatchedGraphQLClient creates a batching GraphQL client. Queries are
// accumulated and executed regularly accurding to the given rate.
func NewBatchedGraphQLClient(url string, client *http.Client, every time.Duration, batchSize int, reg *prometheus.Registry, opts ...BatchOption) (graphql.Client, error) {
	wrapped := graphql.NewClient(url, client)

	c := &batchedgqlclient{
		batchSize: max(batchSize, 1),
		wrapped:   wrapped,
		queue:     []batchedQuery{},
		metrics:   newGQLMetrics(reg),
		every:     every,
		timeout:   60 * time.Second,
	}
	for _, opt := range opts {
		opt(c)
	}

	go func() {
		ctx := context.WithValue(context.Background(), middleware.RequestIDKey, fmt.Sprintf("batch-flush-%d", time.Now().Unix()))
		for {
			time.Sleep(c.every)
			c.flush(ctx)
		}
	}()

	// Log gql stats every minute.
	go func() {
		ctx := context.Background()
		for {
			time.Sleep(1 * time.Minute)
			batchesWaiting := c.metrics.batchesWaitingGet()
			batchesSent := c.metrics.batchesSentGet()
			queriesSent := c.metrics.queriesSentGet()

			Log(ctx).Debug("query stats",
				"batchesWaiting", batchesWaiting,
				"batchesSent", batchesSent,
				"queriesSent", queriesSent,
				"averageBatchSize", (float32(queriesSent) / float32(batchesSent)),
			)
		}
	}()

	return c, nil
}

// flush pops the oldest batchedQuery off the queue and executes it.
// Individualized errors are returned to listeners if possible, so one query
// can fail without the entire batch failing. The whole batch can still fail in
// other cases, e.g. 4XX response codes.
func (c *batchedgqlclient) flush(ctx context.Context) {
	batch, req, ok := c.pop(ctx)
	if !ok {
		return
	}

	if c.pacer != nil {
		// Wait here, outside the lock, so queries keep queueing. A batch
		// sent now would only wait in the transport with its timeout running.
		_ = c.pacer.Ready(ctx, batch.fields())
	}

	// Issue the request in a separate goroutine so we can continue to
	// accumulate queries without needing to wait for the network call.
	go c.send(ctx, batch, req)
}

// pop takes the oldest batch off the queue and builds its request.
func (c *batchedgqlclient) pop(ctx context.Context) (batchedQuery, *graphql.Request, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.metrics.batchesWaitingSet(len(c.queue))

	if len(c.queue) == 0 {
		return batchedQuery{}, nil, false // Nothing to do yet.
	}

	// Take our oldest batch off the queue.
	batch := c.queue[0]
	c.queue = c.queue[1:]

	c.metrics.batchesSentInc()
	c.metrics.queriesSentAdd(int64(len(batch.subscribers)))

	req, err := batch.request()
	if err != nil {
		Log(ctx).Error("unable to build query", "err", err)
		return batchedQuery{}, nil, false
	}
	return batch, req, true
}

// fields returns how many top-level fields the batch's request holds, which
// is what it costs against a burst limit.
func (b batchedQuery) fields() int {
	if b.qb != nil && b.qb.op != nil && b.qb.op.SelectionSet != nil {
		return len(b.qb.op.SelectionSet.Selections)
	}
	return len(b.subscribers)
}

// request builds the batch's merged query.
func (b batchedQuery) request() (*graphql.Request, error) {
	query, vars, err := b.qb.build()
	if err != nil {
		return nil, err
	}
	return &graphql.Request{
		Query:     query,
		Variables: vars,
		OpName:    b.qb.op.Name.Value,
	}, nil
}

// send executes one batch and hands each subscriber its result.
func (c *batchedgqlclient) send(ctx context.Context, batch batchedQuery, req *graphql.Request) {
	data := map[string]any{}
	resp := &graphql.Response{
		Data: &data,
	}

	reqCtx, cancel := context.WithTimeout(WithRequestCost(ctx, batch.fields()), c.timeout)
	err := c.wrapped.MakeRequest(reqCtx, req, resp)
	cancel()

	if c.capacitySplit && len(batch.subscribers) > 1 {
		if limit, ok := exceedsCapacity(err); ok {
			for _, part := range c.split(ctx, batch, limit) {
				c.send(ctx, part.batch, part.req)
			}
			return
		}
	}

	// Extract any field-level errors, and return them to their
	// subscribers. We can ignore the top-level err in this case, because
	// it's just the wrapped version of our response errors.
	if resp != nil && len(resp.Errors) > 0 {
		var unmatched error
		for _, e := range resp.Errors {
			sub, ok := batch.subscribers[e.Path.String()]
			if !ok {
				unmatched = errors.Join(unmatched, e)
				continue
			}
			sub.respC <- gqlStatusErr(e)
			// Remove our subscriber because we already responded.
			delete(batch.subscribers, e.Path.String())
		}
		if c.strict && unmatched != nil {
			// An error we can't attribute to one query may have affected
			// all of them, so don't hand out partial data as if it were
			// complete.
			Log(ctx).Warn("batched query error", "count", len(batch.subscribers), "err", unmatched)
			for _, sub := range batch.subscribers {
				sub.respC <- gqlStatusErr(unmatched)
			}
			return
		}
	} else if err != nil {
		// For everything else return the status code to all our subscribers.
		Log(ctx).Warn("batched query error", "count", len(batch.subscribers), "err", err, "resp.Errors", resp.Errors)
		for _, sub := range batch.subscribers {
			sub.respC <- gqlStatusErr(err)
		}
		return
	}

	for id, sub := range batch.subscribers {
		result, ok := data[id]
		if !ok && c.strict {
			sub.respC <- fmt.Errorf("batched query: no data for %q", sub.field)
			continue
		}
		byt, err := json.Marshal(map[string]any{
			sub.field: result,
		})
		if err != nil {
			sub.respC <- err
			continue
		}

		sub.respC <- sonic.ConfigStd.Unmarshal(byt, &sub.resp.Data)
	}
}

// batchPart is one part of a split batch, ready to send.
type batchPart struct {
	batch batchedQuery
	req   *graphql.Request
}

// split breaks a batch the upstream rejected as too big into parts of at most
// limit queries, and lowers the batch size so later batches fit. If limit is
// unknown, or no smaller than the batch, the batch is halved.
func (c *batchedgqlclient) split(ctx context.Context, batch batchedQuery, limit int) []batchPart {
	c.mu.Lock() // Guards batchSize and the shared fragment cache used by add.
	defer c.mu.Unlock()

	n := len(batch.subscribers)
	if limit <= 0 || limit >= n {
		limit = n / 2
	}
	limit = max(limit, 1)

	if c.batchSize > limit {
		Log(ctx).Warn("upstream rejected batch as too big, lowering batch size", "from", c.batchSize, "to", limit)
		c.batchSize = limit
	}
	c.metrics.batchesSplitInc()

	subs := slices.Collect(maps.Values(batch.subscribers))
	parts := []batchPart{}
	for chunk := range slices.Chunk(subs, limit) {
		part := batchedQuery{qb: newQueryBuilder(), subscribers: map[string]*subscription{}}
		for _, sub := range chunk {
			id, field, err := part.qb.add(sub.query, sub.vars)
			if err != nil {
				sub.respC <- err
				continue
			}
			sub.field = field
			part.subscribers[id] = sub
		}
		if len(part.subscribers) == 0 {
			continue
		}
		req, err := part.request()
		if err != nil {
			for _, sub := range part.subscribers {
				sub.respC <- err
			}
			continue
		}
		parts = append(parts, batchPart{batch: part, req: req})
	}
	return parts
}

// _capacityRE finds the limit in Hardcover's message, e.g. "This request has
// 15 top-level fields, which exceeds your tier's burst capacity of 10."
var _capacityRE = regexp.MustCompile(`burst capacity of (\d+)`)

// exceedsCapacity reports whether err is an upstream refusal because the
// request held too many top-level fields, and the limit if it said one.
func exceedsCapacity(err error) (limit int, ok bool) {
	var httpErr *graphql.HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusForbidden {
		return 0, false
	}
	msg := httpErr.Error()
	if !strings.Contains(msg, "request_exceeds_capacity") {
		return 0, false
	}
	if m := _capacityRE.FindStringSubmatch(msg); m != nil {
		limit, _ = strconv.Atoi(m[1])
	}
	return limit, true
}

// MakeRequest implements graphql.Client.
func (c *batchedgqlclient) MakeRequest(
	ctx context.Context,
	req *graphql.Request,
	resp *graphql.Response,
) error {
	err := <-c.enqueue(ctx, req, resp).respC
	return err
}

// enqueue adds a query to the batch and returns a subscription whose result
// channel resolves when the batch is executed.
func (c *batchedgqlclient) enqueue(
	ctx context.Context,
	req *graphql.Request,
	resp *graphql.Response,
) *subscription {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Take the youngest batch if it isn't full yet, otherwise start a new batch.
	if len(c.queue) == 0 || len(c.queue[len(c.queue)-1].subscribers) >= c.batchSize {
		c.queue = append(c.queue, batchedQuery{
			qb:          newQueryBuilder(),
			subscribers: map[string]*subscription{},
		})
	}
	batch := c.queue[len(c.queue)-1]

	respC := make(chan error, 1)

	sub := &subscription{
		ctx:   ctx,
		resp:  resp,
		respC: respC,
	}

	var vars map[string]any
	out, _ := json.Marshal(req.Variables)
	_ = sonic.ConfigStd.Unmarshal(out, &vars)

	id, field, err := batch.qb.add(req.Query, vars)
	if err != nil {
		respC <- err
	}

	batch.subscribers[id] = &subscription{
		ctx:   ctx,
		resp:  resp,
		respC: respC,
		field: field,
		query: req.Query,
		vars:  vars,
	}

	return sub
}

// subscription holds information about a caller who is waiting for a query to
// be resolved as part of a batch.
type subscription struct {
	ctx   context.Context
	resp  *graphql.Response
	respC chan error
	field string

	// query and vars are the caller's original request, kept so the query
	// can be added to a new batch if this one has to be split.
	query string
	vars  map[string]any
}

// gqlStatusErr translates errors into meaningful status codes. The client
// normally returns error responses with a 200 OK status code and a populated
// "Errors" field containing stringed errors. We want to instead surface e.g.
// 404 errors directly.
//
// The error is returned unchanged if it doesn't include a status code.
func gqlStatusErr(err error) error {
	var httpErr *graphql.HTTPError
	if errors.As(err, &httpErr) && httpErr.StatusCode >= 400 {
		return errors.Join(err, statusErr(httpErr.StatusCode))
	}
	errStr := err.Error()
	idx := strings.Index(errStr, "Request failed with status code")
	if idx == -1 {
		return err
	}
	code, _ := pathToID(errStr[idx:])
	return errors.Join(err, statusErr(code))
}

// queryBuilder accumulates queries into one query with multiple fields so they
// can all be executed as part of one request.
type queryBuilder struct {
	op        *ast.OperationDefinition
	fragments map[string]struct{}
	vars      map[string]any
}

type batchedQuery struct {
	qb          *queryBuilder
	subscribers map[string]*subscription
}

// _fragments holds string representations of fragment nodes since they are static.
var _fragments = map[string]string{}

// newQueryBuilder initializes a new QueryBuilder with an empty Document.
func newQueryBuilder() *queryBuilder {
	return &queryBuilder{
		vars:      make(map[string]any),
		fragments: map[string]struct{}{},
	}
}

var runes = []rune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ")

// randRunes returns a short random string of length n.
func randRunes(n int) string {
	b := make([]rune, n)
	for i := range b {
		b[i] = runes[rand.Intn(len(runes))]
	}
	return string(b)
}

// add extends the current query with a new field. The field's alias and name
// are returned so they can be recovered later.
func (qb *queryBuilder) add(query string, vars map[string]any) (id string, field string, err error) {
	src := source.NewSource(&source.Source{
		Body: []byte(query),
	})

	parsedDoc, err := parser.Parse(parser.ParseParams{Source: src})
	if err != nil {
		return "", "", fmt.Errorf("failed to parse query: %w", err)
	}

	id = randRunes(8)

	varRename := make(map[string]string)

	// TODO: Only handle one def
	for _, def := range parsedDoc.Definitions {
		// Include fragments, if there are any, and cache their strings because
		// they don't change.
		if fragDef, ok := def.(*ast.FragmentDefinition); ok {
			name := fragDef.Name.Value
			if _, seen := qb.fragments[name]; !seen {
				if _, cached := _fragments[name]; !cached {
					_fragments[name] = printer.Print(fragDef).(string)
				}
				qb.fragments[name] = struct{}{}
			}
		}

		opDef, ok := def.(*ast.OperationDefinition)
		if !ok {
			continue
		}

		if qb.op == nil {
			qb.op = opDef
		}

		// Visit the AST to rename vars and alias fields
		opts := visitor.VisitInParallel(&visitor.VisitorOptions{
			Enter: func(p visitor.VisitFuncParams) (string, any) {
				switch node := p.Node.(type) {
				case *ast.VariableDefinition:
					oldName := node.Variable.Name.Value
					newName := id + "_" + oldName
					varRename[oldName] = newName
					node.Variable.Name.Value = newName
					qb.vars[newName] = vars[oldName]
				case *ast.Variable:
					if newName, ok := varRename[node.Name.Value]; ok {
						node.Name.Value = newName
					}
				case *ast.Field:
					if len(p.Ancestors) == 3 {
						field = node.Name.Value
						node.Alias = &ast.Name{Value: id, Kind: "Name"}
					}
				}
				return visitor.ActionNoChange, nil
			},
		})
		visitor.Visit(opDef, opts, nil)

		if qb.op == opDef {
			continue
		}

		qb.op.SelectionSet.Selections = append(qb.op.SelectionSet.Selections, opDef.SelectionSet.Selections...)
		qb.op.VariableDefinitions = append(qb.op.VariableDefinitions, opDef.VariableDefinitions...)
	}

	return id, field, nil
}

// Build returns the merged query string and variables map.
func (qb *queryBuilder) build() (string, map[string]any, error) {
	builder := strings.Builder{}

	builder.WriteString(printer.Print(qb.op).(string))

	for _, fragName := range slices.Sorted(maps.Keys(qb.fragments)) {
		builder.WriteString("\n")
		builder.WriteString(_fragments[fragName])
	}

	return builder.String(), qb.vars, nil
}
