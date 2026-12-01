package internal

import (
	"context"
	"slices"
	"time"
)

// Fork (murphy360/tome#231): cached answers are kept indefinitely and served
// stale while they are refreshed in the background, so the cache would only
// grow. It is capped instead: when it is over its size, the entries read
// least recently go first. When an entry was last read is recorded cheaply,
// at most once a day per key, in the last_access column.

// _evictable is the condition for rows eviction may drop. It keeps in-flight
// author refreshes (ra), which the persister resumes after a restart, and the
// ASIN (z) and ISBN (i) lookups, which are only learned while loading editions
// and cannot be loaded on their own. All are small.
const _evictable = `key NOT LIKE 'ra%' AND key NOT LIKE 'z%' AND key NOT LIKE 'i%'`

// _evictBatch is how many rows one eviction statement drops.
const _evictBatch = 500

// cacheSize is how big the Postgres cache is.
type cacheSize struct {
	bytes   int64 // bytes is the stored size of every key and value.
	entries int64
}

// recordAccess notes that key was read. Its last_access is written by the
// next flushAccess, once a day per key at most.
func (pg *pgcache) recordAccess(key string) {
	day := pg.now().UTC().Truncate(24 * time.Hour)

	pg.accessMu.Lock()
	defer pg.accessMu.Unlock()

	if !day.Equal(pg.accessDay) {
		pg.accessDay = day
		pg.accessed = map[string]struct{}{}
	}
	if _, ok := pg.accessed[key]; ok {
		return
	}
	pg.accessed[key] = struct{}{}
	pg.pendingAccess = append(pg.pendingAccess, key)
}

// flushAccess writes last_access for the keys read since the last flush. Rows
// already marked today are left alone, so a key costs one write a day.
func (pg *pgcache) flushAccess(ctx context.Context) error {
	pg.accessMu.Lock()
	keys := pg.pendingAccess
	pg.pendingAccess = nil
	day := pg.accessDay
	pg.accessMu.Unlock()

	now := pg.now()
	for chunk := range slices.Chunk(keys, 5000) {
		_, err := pg.db.Exec(ctx,
			`UPDATE cache SET last_access = $1 WHERE key = ANY($2) AND last_access < $3;`,
			now, chunk, day,
		)
		if err != nil {
			return err
		}
	}
	return nil
}

// size measures the cache. It reads every row's stored size, not the table's
// size on disk, which does not shrink when rows are deleted.
func (pg *pgcache) size(ctx context.Context) (cacheSize, error) {
	var sz cacheSize
	err := pg.db.QueryRow(ctx,
		`SELECT count(*), coalesce(sum(pg_column_size(key) + pg_column_size(value)), 0) FROM cache;`,
	).Scan(&sz.entries, &sz.bytes)
	return sz, err
}

// evict drops the least recently read entries while the cache is bigger than
// maxBytes, down to nine tenths of it, so it does not run again at once. It
// returns the keys it dropped and the cache's size afterwards. A maxBytes of 0
// or less never evicts.
func (pg *pgcache) evict(ctx context.Context, maxBytes int64) ([]string, cacheSize, error) {
	sz, err := pg.size(ctx)
	if err != nil || maxBytes <= 0 || sz.bytes <= maxBytes {
		return nil, sz, err
	}

	excess := sz.bytes - (maxBytes - maxBytes/10)
	dropped := []string{}
	for excess > 0 {
		// About as many rows as the excess holds, so a small cache does
		// not lose more than it must.
		limit := int64(_evictBatch)
		if sz.entries > 0 {
			limit = min(limit, excess/max(sz.bytes/sz.entries, 1)+1)
		}
		rows, err := pg.db.Query(ctx,
			`DELETE FROM cache WHERE key IN (
			   SELECT key FROM cache WHERE `+_evictable+` ORDER BY last_access, expires LIMIT $1
			 ) RETURNING key, pg_column_size(key) + pg_column_size(value);`,
			limit,
		)
		if err != nil {
			return dropped, sz, err
		}
		n := 0
		for rows.Next() {
			var key string
			var size int64
			if err := rows.Scan(&key, &size); err != nil {
				rows.Close()
				return dropped, sz, err
			}
			dropped = append(dropped, key)
			excess -= size
			sz.bytes -= size
			sz.entries--
			n++
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return dropped, sz, err
		}
		if n == 0 {
			break // Only rows eviction keeps are left.
		}
	}
	return dropped, sz, nil
}

// RunMaintenance records when entries were read (every minute) and keeps the
// cache under maxBytes (every evictEvery, and a minute after it starts). It
// returns when ctx is done.
func (c *LayeredCache) RunMaintenance(ctx context.Context, maxBytes int64, evictEvery time.Duration) {
	if c.pg == nil {
		return
	}
	flush := time.NewTicker(time.Minute)
	defer flush.Stop()
	if evictEvery <= 0 {
		evictEvery = time.Hour
	}
	evict := time.NewTimer(time.Minute)
	defer evict.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-flush.C:
			if err := c.pg.flushAccess(ctx); err != nil {
				Log(ctx).Warn("problem recording cache reads", "err", err)
			}
		case <-evict.C:
			c.Evict(ctx, maxBytes)
			evict.Reset(evictEvery)
		}
	}
}

// Evict records pending reads, then drops the least recently read entries
// while the cache is bigger than maxBytes, and reports its size as metrics.
func (c *LayeredCache) Evict(ctx context.Context, maxBytes int64) {
	if c.pg == nil {
		return
	}
	if err := c.pg.flushAccess(ctx); err != nil {
		Log(ctx).Warn("problem recording cache reads", "err", err)
	}
	start := time.Now()
	dropped, sz, err := c.pg.evict(ctx, maxBytes)
	if err != nil {
		Log(ctx).Warn("problem evicting cache entries", "err", err)
	}
	// Drop them from memory too, so every layer agrees.
	for _, key := range dropped {
		for _, cc := range c.wrapped {
			if cc != c.pg {
				_ = cc.Delete(ctx, key)
			}
		}
	}
	c.metrics.evictionsAdd(len(dropped))
	c.metrics.sizeSet(sz)
	if len(dropped) > 0 {
		Log(ctx).Info("evicted least recently used cache entries",
			"count", len(dropped), "bytes", sz.bytes, "entries", sz.entries, "max", maxBytes,
			"duration", time.Since(start).String())
	}
}
