-- What the ingestion tool loads before the first run. Payments 2 and 3 lie one
-- second apart, at the edge of two years, so at the edge of two slices.
CREATE TABLE e2e_raw.backfill_payments
    (id integer, amount decimal(12,4), country varchar(2), reference bigint, created_at timestamp(6), changed_at timestamp(6));
INSERT INTO e2e_raw.backfill_payments VALUES
    (1, 10, 'IT', 1001, timestamp '2024-03-01 09:00:00', timestamp '2024-03-01 09:00:00'),
    (2, 20, 'DE', 1002, timestamp '2025-12-31 23:59:59', timestamp '2025-12-31 23:59:59'),
    (3, 30, 'FR', 1003, timestamp '2026-01-01 00:00:00', timestamp '2026-01-01 00:00:00');

CREATE TABLE e2e_raw.backfill_events
    (id integer, kind varchar(10), code varchar(10), created_at timestamp(6), loaded_at timestamp(6));
INSERT INTO e2e_raw.backfill_events VALUES
    (1, 'signup', '11', timestamp '2024-05-01 09:00:00', timestamp '2024-05-01 09:00:00'),
    (2, 'login', '12', timestamp '2025-05-01 09:00:00', timestamp '2025-05-01 09:00:00'),
    (3, 'login', '13', timestamp '2026-05-01 09:00:00', timestamp '2026-05-01 09:00:00');

CREATE TABLE e2e_raw.backfill_visits (id integer, country varchar(2), created_at timestamp(6));
INSERT INTO e2e_raw.backfill_visits VALUES
    (1, 'IT', timestamp '2024-07-01 09:00:00'),
    (2, 'DE', timestamp '2025-07-01 09:00:00');

CREATE TABLE e2e_raw.backfill_rates (currency varchar(3), rate decimal(5,2));
INSERT INTO e2e_raw.backfill_rates VALUES ('EUR', 1.00), ('USD', 1.25);

-- All clicks, and the new ones alone.
CREATE TABLE e2e_raw.backfill_clicks
    (id integer, page varchar(20), seconds integer, created_at timestamp(6), loaded_at timestamp(6));
INSERT INTO e2e_raw.backfill_clicks VALUES
    (1, 'home', 5, timestamp '2024-09-01 09:00:00', timestamp '2024-09-01 09:00:00'),
    (2, 'cart', 8, timestamp '2025-09-01 09:00:00', timestamp '2025-09-01 09:00:00');
CREATE TABLE e2e_raw.backfill_new_clicks
    (id integer, page varchar(20), seconds integer, created_at timestamp(6), loaded_at timestamp(6));
INSERT INTO e2e_raw.backfill_new_clicks SELECT id, page, seconds, created_at, loaded_at FROM e2e_raw.backfill_clicks;

CREATE TABLE e2e_raw.backfill_accounts (id integer, name varchar(20), country varchar(2));
INSERT INTO e2e_raw.backfill_accounts VALUES (1, 'Ann', 'IT'), (2, 'Bob', 'DE');
