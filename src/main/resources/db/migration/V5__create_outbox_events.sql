CREATE TABLE outbox_events (
                               id            BIGSERIAL   PRIMARY KEY,
                               aggregate_id  VARCHAR(64) NOT NULL,
                               event_type    VARCHAR(64) NOT NULL,
                               topic         VARCHAR(128) NOT NULL,
                               partition_key VARCHAR(64) NOT NULL,
                               payload       JSONB       NOT NULL,
                               created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE outbox_events SET (
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_vacuum_threshold = 100
    );