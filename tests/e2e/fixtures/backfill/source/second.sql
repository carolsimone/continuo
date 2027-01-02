-- What the ingestion tool loads between the first and the second run.
-- Payment 2 is corrected, and payment 4 is new. Its amount has four decimals in the
-- source and two in bf_payments.
UPDATE e2e_raw.backfill_payments SET amount = 25, changed_at = timestamp '2026-04-01 10:00:00' WHERE id = 2;
INSERT INTO e2e_raw.backfill_payments VALUES
    (4, 40.0012, 'ES', 1004, timestamp '2026-04-01 09:00:00', timestamp '2026-04-01 09:00:00');

-- Event 4 is late: it happened two years before it was loaded.
INSERT INTO e2e_raw.backfill_events VALUES
    (4, 'order', '14', timestamp '2024-06-01 09:00:00', timestamp '2026-06-01 09:00:00');

-- A visit of today: a normal run of bf_visits loads only this year and the last one.
INSERT INTO e2e_raw.backfill_visits VALUES (3, 'DE', cast(current_timestamp as timestamp(6)));

UPDATE e2e_raw.backfill_rates SET rate = 1.50 WHERE currency = 'USD';

INSERT INTO e2e_raw.backfill_clicks VALUES
    (3, 'home', 13, timestamp '2026-09-01 09:00:00', timestamp '2026-09-01 09:00:00');
INSERT INTO e2e_raw.backfill_new_clicks VALUES
    (3, 'home', 13, timestamp '2026-09-01 09:00:00', timestamp '2026-09-01 09:00:00');

UPDATE e2e_raw.backfill_accounts SET name = 'Bobby' WHERE id = 2;
INSERT INTO e2e_raw.backfill_accounts VALUES (3, 'Cleo', 'FR');
