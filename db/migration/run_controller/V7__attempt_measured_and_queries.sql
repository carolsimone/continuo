ALTER TABLE attempt_telemetry
    ADD COLUMN main_container_started_at timestamptz,
    ADD COLUMN code_started_at timestamptz,
    ADD COLUMN runtime_exited_at timestamptz,
    ADD COLUMN cpu_time_seconds double precision,
    ADD COLUMN memory_peak_bytes bigint,
    ADD COLUMN runtime_start_seconds double precision,
    ADD COLUMN warehouse_time_seconds double precision,
    ADD COLUMN runtime_work_seconds double precision,
    ADD COLUMN query_totals jsonb,
    ADD COLUMN query_list_stored_at timestamptz,
    ADD COLUMN query_list_deleted boolean DEFAULT false NOT NULL;

COMMENT ON TABLE attempt_telemetry IS 'What run-controller keeps of the node telemetry of an attempt beside the times of task_attempts: when its task was ready, when its Job and its pod came to be, where the pod ran, the moments the pod told, and what the report of its end says its measurements add up to. The attempt''s stages are worked out from both when they are read. One row per attempt run-controller dispatched, deleted with the attempt; an attempt it refused has none';

COMMENT ON COLUMN attempt_telemetry.main_container_started_at IS 'When the attempt''s main container started, as its pod told it, in continuo''s server time; NULL until a report tells it. task_attempts.started_at is the same moment as Kubernetes tells it, in whole seconds';

COMMENT ON COLUMN attempt_telemetry.code_started_at IS 'When the node''s runtime handed over to the node''s code, as the pod told it, in continuo''s server time; NULL until a report tells it';

COMMENT ON COLUMN attempt_telemetry.runtime_exited_at IS 'When the node''s runtime exited, as the pod told it, in continuo''s server time; NULL until a report tells it. task_attempts.finished_at is the end of the main container as Kubernetes tells it, in whole seconds';

COMMENT ON COLUMN attempt_telemetry.cpu_time_seconds IS 'CPU time the attempt''s main container used; NULL when it was not measured';

COMMENT ON COLUMN attempt_telemetry.memory_peak_bytes IS 'The most memory the attempt''s main container used at once; NULL when it was not measured';

COMMENT ON COLUMN attempt_telemetry.runtime_start_seconds IS 'How long the node''s runtime worked before the node''s code started, outside its queries; NULL when nobody told how the runtime''s time splits up';

COMMENT ON COLUMN attempt_telemetry.warehouse_time_seconds IS 'How long the node''s runtime waited for its queries: its own count too, and time that several share counts once; NULL when nobody told how the runtime''s time splits up';

COMMENT ON COLUMN attempt_telemetry.runtime_work_seconds IS 'How long the node''s runtime worked after the node''s code started, outside its queries; NULL when nobody told how the runtime''s time splits up, and NULL alone when the node''s code never started';

COMMENT ON COLUMN attempt_telemetry.query_totals IS 'The attempt''s queries that ended, as its pod told them, added up per kind: a list of objects with kind, count, time_seconds and, when the warehouse reported any, rows. NULL when the attempt has none. It stays when the attempt''s query list is deleted';

COMMENT ON COLUMN attempt_telemetry.query_list_stored_at IS 'When run-controller stored the attempt''s query list in attempt_queries, on its own clock: the list''s age counts from here. NULL when the attempt has no list';

COMMENT ON COLUMN attempt_telemetry.query_list_deleted IS 'True once run-controller deleted the attempt''s query list, because it was older than NODE_TELEMETRY_QUERY_LIST_DAYS';

CREATE INDEX idx_attempt_telemetry_query_list_age ON attempt_telemetry (query_list_stored_at) WHERE query_list_stored_at IS NOT NULL AND NOT query_list_deleted;

COMMENT ON INDEX idx_attempt_telemetry_query_list_age IS 'The attempts that have a query list, oldest list first; run-controller finds the lists to delete in it, without reading the queries.';

CREATE TABLE attempt_queries (
    tenant_id text NOT NULL,
    task_id uuid NOT NULL,
    attempt integer NOT NULL,
    list_index integer NOT NULL,
    position bigint NOT NULL,
    kind text NOT NULL,
    table_name text,
    sent_after_seconds double precision NOT NULL,
    time_seconds double precision NOT NULL,
    row_count bigint,
    before_code_start boolean NOT NULL,
    failed boolean NOT NULL,
    CONSTRAINT attempt_queries_pkey PRIMARY KEY (tenant_id, task_id, attempt, list_index),
    CONSTRAINT attempt_queries_attempt_fkey FOREIGN KEY (tenant_id, task_id, attempt) REFERENCES attempt_telemetry(tenant_id, task_id, attempt) ON DELETE CASCADE
);

COMMENT ON TABLE attempt_queries IS 'The query list of each attempt, one row per query: its queries that ended, as its pod told them, or the slowest ones when they are more than a report lists. It never holds a query''s text. run-controller deletes a list whole once it is older than NODE_TELEMETRY_QUERY_LIST_DAYS; the primary key keeps the rows of one list together, so the delete reads no other';

COMMENT ON COLUMN attempt_queries.tenant_id IS 'Tenant of the attempt; leads the key';

COMMENT ON COLUMN attempt_queries.list_index IS 'Place of the query in the list, from 1, in the order the queries were sent';

COMMENT ON COLUMN attempt_queries.position IS 'Place of the query among all the queries of the attempt, from 1, as the pod told it. It has gaps when the list has only the slowest queries; the pod can tell one twice, so it is no key';

COMMENT ON COLUMN attempt_queries.kind IS 'The query''s first SQL keyword, such as SELECT, or OTHER; one of the kinds pkg/nodetelemetry/spans.yaml lists';

COMMENT ON COLUMN attempt_queries.table_name IS 'The table the query is about; NULL when the node''s runtime does not name one';

COMMENT ON COLUMN attempt_queries.sent_after_seconds IS 'How long after the start of the main container the query was sent';

COMMENT ON COLUMN attempt_queries.time_seconds IS 'How long the node''s runtime then waited for the answer';

COMMENT ON COLUMN attempt_queries.row_count IS 'Rows the warehouse reported; NULL when it reported none';

COMMENT ON COLUMN attempt_queries.before_code_start IS 'True for a query the node''s runtime sent before the node''s code started';

COMMENT ON COLUMN attempt_queries.failed IS 'True for a query that failed, or that still waited for its answer when dbt exited';
