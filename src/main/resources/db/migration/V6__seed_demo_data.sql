INSERT INTO inventory_items (sku, name, bucket_count) VALUES
                                                          ('WIDGET-001', 'Standard Widget', 1),
                                                          ('WIDGET-HOT', 'Flash Sale Widget', 16);

INSERT INTO inventory_stock (sku, bucket_id, available_quantity)
SELECT 'WIDGET-001', 0, 1000;

INSERT INTO inventory_stock (sku, bucket_id, available_quantity)
SELECT 'WIDGET-HOT', g, 625
FROM generate_series(0, 15) AS g;