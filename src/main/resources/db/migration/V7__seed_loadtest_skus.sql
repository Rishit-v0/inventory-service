-- Two SKUs with IDENTICAL total stock, differing ONLY in bucket count.
-- This isolates contention as the single variable under test.

INSERT INTO inventory_items (sku, name, bucket_count) VALUES
                                                          ('LOAD-B01', 'Load Test, 1 bucket',   1),
                                                          ('LOAD-B16', 'Load Test, 16 buckets', 16);

INSERT INTO inventory_stock (sku, bucket_id, available_quantity)
VALUES ('LOAD-B01', 0, 20000);

INSERT INTO inventory_stock (sku, bucket_id, available_quantity)
SELECT 'LOAD-B16', g, 1250
FROM generate_series(0, 15) AS g;