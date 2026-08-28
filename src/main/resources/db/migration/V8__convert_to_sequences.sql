CREATE SEQUENCE stock_reservations_seq START WITH 1 INCREMENT BY 50;
CREATE SEQUENCE outbox_events_seq START WITH 1 INCREMENT BY 50;

SELECT setval('stock_reservations_seq',
              COALESCE((SELECT MAX(id) FROM stock_reservations), 0) + 1);
SELECT setval('outbox_events_seq',
              COALESCE((SELECT MAX(id) FROM outbox_events), 0) + 1);

ALTER TABLE stock_reservations ALTER COLUMN id DROP DEFAULT;
ALTER TABLE outbox_events      ALTER COLUMN id DROP DEFAULT;