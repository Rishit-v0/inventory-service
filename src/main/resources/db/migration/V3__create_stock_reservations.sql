CREATE TABLE stock_reservations (
                                    id          BIGSERIAL    PRIMARY KEY,
                                    order_id    VARCHAR(64)  NOT NULL,
                                    sku         VARCHAR(64)  NOT NULL,
                                    bucket_id   SMALLINT     NOT NULL,
                                    quantity    INTEGER      NOT NULL,
                                    status      VARCHAR(32)  NOT NULL,
                                    created_at  TIMESTAMPTZ  NOT NULL DEFAULT now(),
                                    released_at TIMESTAMPTZ,

                                    CONSTRAINT uq_reservation_order_sku UNIQUE (order_id, sku),
                                    CONSTRAINT chk_reservation_qty_positive CHECK (quantity > 0)
);

CREATE INDEX idx_reservations_order_active
    ON stock_reservations (order_id)
    WHERE status = 'RESERVED';