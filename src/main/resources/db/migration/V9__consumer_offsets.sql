-- ---------------------------------------------------------------------------
-- V9: replace per-message dedup with per-partition offset watermarks.
-- ---------------------------------------------------------------------------

CREATE TABLE consumer_offsets (
                                  consumer_group VARCHAR(64)  NOT NULL,
                                  topic          VARCHAR(128) NOT NULL,
                                  partition_id   INTEGER      NOT NULL,
                                  last_offset    BIGINT       NOT NULL,
                                  updated_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),

                                  CONSTRAINT pk_consumer_offsets
                                      PRIMARY KEY (consumer_group, topic, partition_id)
);

-- Tiny, hot, updated once per batch. Keep it in cache and vacuum aggressively
-- so the HOT-update chain never grows long.
ALTER TABLE consumer_offsets SET (
    fillfactor = 50,
    autovacuum_vacuum_scale_factor = 0.0,
    autovacuum_vacuum_threshold = 50
    );

-- Bulk release claims reservations with a single UPDATE filtered by
-- order_id + status. The V3 partial index only covers order_id; this makes
-- the = ANY(array) form index-friendly.
CREATE INDEX IF NOT EXISTS idx_reservations_order_sku_active
    ON stock_reservations (order_id, sku)
    WHERE status = 'RESERVED';

-- The outbox is a queue: every row inserted, read once, deleted. Highest-churn
-- table in the system. fillfactor 100 is correct (rows are never updated in
-- place), but autovacuum must be aggressive or the "ORDER BY id LIMIT n" claim
-- scan starts wading through dead tuples.
ALTER TABLE outbox_events SET (
    fillfactor = 100,
    autovacuum_vacuum_scale_factor = 0.0,
    autovacuum_vacuum_threshold = 1000,
    autovacuum_vacuum_cost_delay = 0
    );

COMMENT ON TABLE processed_messages IS
    'DEPRECATED as of V9 - superseded by consumer_offsets + the (order_id, sku) '
        'uniqueness constraint on stock_reservations. Safe to drop after one release.';