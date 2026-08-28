CREATE TABLE inventory_items (
                                 id           BIGSERIAL    PRIMARY KEY,
                                 sku          VARCHAR(64)  NOT NULL UNIQUE,
                                 name         VARCHAR(255) NOT NULL,
                                 bucket_count SMALLINT     NOT NULL DEFAULT 1,
                                 version      BIGINT       NOT NULL DEFAULT 0,
                                 created_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),
                                 updated_at   TIMESTAMPTZ  NOT NULL DEFAULT now(),

                                 CONSTRAINT chk_bucket_count CHECK (bucket_count BETWEEN 1 AND 64)
);