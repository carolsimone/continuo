ALTER TABLE attempt_telemetry ADD COLUMN memory_limit_bytes bigint;

COMMENT ON COLUMN attempt_telemetry.memory_limit_bytes IS 'The memory limit of the attempt''s main container, as its Job in Kubernetes gave it: Kubernetes kills the container when it uses more. NULL until a report tells it, and for an attempt whose worker told none';

COMMENT ON TABLE attempt_telemetry IS 'What run-controller keeps of the node telemetry of an attempt beside the times of task_attempts: when its task was ready, when its Job and its pod came to be, where the pod ran and how much memory it might use, the moments the pod told, and what the report of its end says its measurements add up to. The attempt''s stages are worked out from both when they are read. One row per attempt run-controller dispatched, deleted with the attempt; an attempt it refused has none';
