package internal

import (
	"bytes"
	"compress/gzip"
	"context"
	_ "embed" // For schema.
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib" // pgx driver
	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/zap/buffer"
)

//go:embed schema.sql
var _schema string

var _ cache[[]byte] = (*pgcache)(nil)

// _buffers reduces GC.
var _buffers = buffer.NewPool()

// _zipWriters caches gzip writers so we don't constantly re-alloc their
// internal buffers.
var _zipWriters = sync.Pool{New: func() any {
	return &gzip.Writer{}
}}

// _zipReaders caches gzip readers so we don't constantly re-alloc their
// internal buffers.
var _zipReaders = sync.Pool{New: func() any {
	return &gzip.Reader{}
}}

func newPostgresCache(ctx context.Context, dsn string, reg *prometheus.Registry) (*pgcache, error) {
	db, err := newDB(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("creating db: %w", err)
	}
	return &pgcache{db: db, metrics: newDBMetrics(db, reg), now: time.Now}, nil
}

// newDB connects to our DB and applies our schema.
func newDB(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parsing postgres config: %w", err)
	}

	cfg.MaxConns = 25
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("establishing db connection: %w", err)
	}

	err = db.Ping(ctx)
	if err != nil {
		return nil, fmt.Errorf("pinging db: %w", err)
	}

	_logHandler.Info("ensuring DB schema")
	_, err = db.Exec(ctx, _schema)
	if err != nil {
		return nil, fmt.Errorf("ensuring schema: %w", err)
	}

	return db, nil
}

// pgcache implements a cacher for use with layeredcache.
type pgcache struct {
	db      *pgxpool.Pool
	metrics *dbMetrics

	// now is the clock; tests replace it.
	now func() time.Time

	// accessMu guards accessDay, accessed and pendingAccess.
	accessMu sync.Mutex
	// accessDay is the day (UTC) accessed covers.
	accessDay time.Time
	// accessed holds the keys read today, so each is recorded once a day.
	accessed map[string]struct{}
	// pendingAccess holds the keys read today whose last_access is not
	// written yet. flushAccess writes them in one statement.
	pendingAccess []string
}

// _expiredOnPurpose is the expiry Expire writes. GetWithTTL reports an entry
// expired this way with a negative TTL, so callers load it again at once
// rather than serving it stale.
var _expiredOnPurpose = time.UnixMicro(0)

func (pg *pgcache) Get(ctx context.Context, key string) ([]byte, bool) {
	val, _, ok := pg.GetWithTTL(ctx, key)
	return val, ok
}

func (pg *pgcache) GetWithTTL(ctx context.Context, key string) ([]byte, time.Duration, bool) {
	cbuf := _buffers.Get()
	defer cbuf.Free()

	cb := cbuf.Bytes()

	var expires time.Time
	err := pg.db.QueryRow(ctx, `SELECT value, expires FROM cache WHERE key = $1;`, key).Scan(&cb, &expires)
	if err != nil {
		return nil, 0, false
	}

	// TODO: The client doesn't support gzip content-encoding, which is
	// bade because we could just return compressed bytes as-is.
	dbuf := _buffers.Get()
	defer dbuf.Free()

	err = decompress(ctx, bytes.NewReader(cb), dbuf)
	if err != nil {
		Log(ctx).Warn("problem decompressing", "err", err, "key", key)
		return nil, 0, false
	}

	// We can't return the buffer's underlying byte slice, so make a copy.
	// Still allocates but simpler than returning the raw buffer for now.
	uncompressed := bytes.Clone(dbuf.Bytes())

	// An entry past its expiry is stale: its TTL is 0 and it is still
	// served while it is refreshed in the background (murphy360/tome#231).
	// An entry expired on purpose (Expire) has a negative TTL: it is loaded
	// again at once, but the old value is still returned because it can help
	// the refresh.
	if !expires.After(_expiredOnPurpose) {
		return uncompressed, -1, true
	}
	ttl := expires.Sub(pg.now())
	if ttl <= 0 {
		return uncompressed, 0, true
	}

	return uncompressed, ttl, true
}

func (pg *pgcache) Set(ctx context.Context, key string, val []byte, ttl time.Duration) {
	// We intentionally ignore things like the request closing and killing our
	// context, because if we've made it this far we definitely want to persist
	// the data.
	ctx = context.WithoutCancel(ctx)

	now := pg.now()
	expires := now.Add(ttl)

	buf := _buffers.Get()
	defer buf.Free()

	err := compress(bytes.NewReader(val), buf)
	if err != nil {
		Log(ctx).Error("problem compressing value", "err", err, "key", key)
	}
	_, err = pg.db.Exec(ctx,
		`INSERT INTO cache (key, value, expires, last_access) VALUES ($1, $2, $3, $4)
		 ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, expires = EXCLUDED.expires, last_access = EXCLUDED.last_access;`,
		key, buf.Bytes(), expires, now,
	)
	if err != nil {
		Log(ctx).Error("problem setting cache", "err", err, "key", key)
	}
}

// Expire expires a row by setting its ttl to 0. The data is still persisted.
func (pg *pgcache) Expire(ctx context.Context, key string) error {
	_, err := pg.db.Exec(ctx, `UPDATE cache SET expires = $1 WHERE key = $2;`, _expiredOnPurpose, key)
	return err
}

// Delete deletes a row.
func (pg *pgcache) Delete(ctx context.Context, key string) error {
	_, err := pg.db.Exec(ctx, `DELETE FROM cache WHERE key = $1;`, key)
	return err
}

func compress(plaintext io.Reader, buf *buffer.Buffer) error {
	zw := _zipWriters.Get().(*gzip.Writer)
	zw.Reset(buf)
	defer _zipWriters.Put(zw)

	// gzip.Writer implements WriterTo so an intermediate buffer isn't needed.
	_, err := io.Copy(zw, plaintext)
	err = errors.Join(err, zw.Close())
	return err
}

func decompress(ctx context.Context, compressed io.Reader, buf *buffer.Buffer) error {
	zr := _zipReaders.Get().(*gzip.Reader)
	err := zr.Reset(compressed)
	if err != nil {
		return fmt.Errorf("problem resetting zip reader: %w", err)
	}
	defer _zipReaders.Put(zr)

	ibuf := _buffers.Get()
	defer ibuf.Free()
	intermediate := ibuf.Bytes()
	intermediate = intermediate[:cap(intermediate)]

	// buffer.Buffer doesn't implement WriterTo so we use an intermediate
	// buffer to spare an additional alloc.
	_, err = io.CopyBuffer(buf, zr, intermediate)

	if err != nil && !errors.Is(err, io.EOF) {
		Log(ctx).Warn("problem decompressing", "err", err)
		return err
	}
	if err := zr.Close(); err != nil {
		Log(ctx).Warn("problem closing zip writer", "err", err)
	}

	return nil
}
