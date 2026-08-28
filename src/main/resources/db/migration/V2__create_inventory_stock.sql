CREATE TABLE inventory_stock (
                                 sku                VARCHAR(64) NOT NULL,
                                 bucket_id          SMALLINT    NOT NULL,
                                 available_quantity INTEGER     NOT NULL,
                                 reserved_quantity  INTEGER     NOT NULL DEFAULT 0,

                                 CONSTRAINT pk_inventory_stock PRIMARY KEY (sku, bucket_id),
                                 CONSTRAINT fk_stock_item FOREIGN KEY (sku)
                                     REFERENCES inventory_items (sku) ON DELETE CASCADE,
                                 CONSTRAINT chk_stock_available_non_negative CHECK (available_quantity >= 0),
                                 CONSTRAINT chk_stock_reserved_non_negative  CHECK (reserved_quantity  >= 0)
);

ALTER TABLE inventory_stock SET (fillfactor = 70);