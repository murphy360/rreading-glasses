CREATE TABLE IF NOT EXISTS "cache" (
  "key" TEXT NOT NULL PRIMARY KEY,
  "value" BYTEA NOT NULL,
  "expires" TIMESTAMPTZ NOT NULL DEFAULT NOW() + INTERVAL '7 day'
);
CREATE INDEX IF NOT EXISTS cache_expires_idx ON "cache" (expires);

-- Fork (murphy360/tome#231): when an entry was last read or written, to the
-- day, so the eviction job drops the least recently used entries first.
-- Adding the column with a constant default is instant on a live table.
ALTER TABLE "cache" ADD COLUMN IF NOT EXISTS "last_access" TIMESTAMPTZ NOT NULL DEFAULT NOW();
CREATE INDEX IF NOT EXISTS cache_last_access_idx ON "cache" (last_access);
