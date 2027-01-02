-- What the ingestion tool does after each run: bf_clicks has appended the new clicks.
DELETE FROM e2e_raw.backfill_new_clicks;
