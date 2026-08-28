CREATE TABLE processed_messages (
                                    message_id   VARCHAR(64)  NOT NULL,
                                    handler      VARCHAR(64)  NOT NULL,
                                    processed_at TIMESTAMPTZ  NOT NULL DEFAULT now(),

                                    CONSTRAINT pk_processed_messages PRIMARY KEY (message_id, handler)
);

CREATE INDEX idx_processed_messages_age ON processed_messages (processed_at);

ALTER TABLE processed_messages SET (
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_analyze_scale_factor = 0.01
    );