CREATE TABLE attempt_telemetry (
    tenant_id text NOT NULL,
    task_id uuid NOT NULL,
    attempt integer NOT NULL,
    task_ready_at timestamptz,
    job_created_at timestamptz,
    pod_has_machine_at timestamptz,
    pod_name text,
    machine_name text,
    CONSTRAINT attempt_telemetry_pkey PRIMARY KEY (tenant_id, task_id, attempt),
    CONSTRAINT attempt_telemetry_attempt_fkey FOREIGN KEY (tenant_id, task_id, attempt) REFERENCES task_attempts(tenant_id, task_id, attempt) ON DELETE CASCADE
);

COMMENT ON TABLE attempt_telemetry IS 'What run-controller keeps of the node telemetry of an attempt beside the times of task_attempts: when its task was ready, when its Job and its pod came to be, and where the pod ran. The attempt''s stages are worked out from both when they are read. One row per attempt run-controller dispatched, deleted with the attempt; an attempt it refused has none';

COMMENT ON COLUMN attempt_telemetry.tenant_id IS 'Tenant of the attempt; leads the key';

COMMENT ON COLUMN attempt_telemetry.task_ready_at IS 'When the attempt''s task was ready to be dispatched, on run-controller''s clock: when it began to wait for its node''s write lease, or its dispatch when the lease was free. NULL when there was no lease to wait for: on a task that takes none, such as a test, and on every attempt after a task''s first';

COMMENT ON COLUMN attempt_telemetry.job_created_at IS 'When the attempt''s Job was created, in continuo''s server time; NULL until a report tells it';

COMMENT ON COLUMN attempt_telemetry.pod_has_machine_at IS 'When the attempt''s pod got its machine, in continuo''s server time; NULL until a report tells it';

COMMENT ON COLUMN attempt_telemetry.pod_name IS 'Name of the attempt''s pod; NULL until a report tells it';

COMMENT ON COLUMN attempt_telemetry.machine_name IS 'Name of the machine the attempt''s pod runs on; NULL until a report tells it';

COMMENT ON COLUMN tasks.lease_wait_since IS 'When the task began to wait for its node lease, on run-controller''s clock: the moment it was ready. NULL when it is not waiting; its dispatch keeps the time in attempt_telemetry.task_ready_at';
