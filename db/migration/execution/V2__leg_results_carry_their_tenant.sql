-- A release check leg's deployment is stored under the tenant of the leg
-- request it came from, as an attempt's is under the tenant of its dispatch.
COMMENT ON COLUMN deployments.tenant_id IS
    'Tenant of the task.dispatch:v1 or release check leg request the deployment runs; its reports and leg results are published under it';

-- A leg result row (validation.result:v1, seed.build.completed:v1,
-- compile.completed:v1) stores its body beside the tenant of the leg's
-- deployments, as {"tenant_id": ..., "payload": ...}, and the relay publishes
-- it with an envelope that names that tenant. A row written before this
-- migration that is still waiting to be published stores the body alone and
-- belongs to the default tenant: it is wrapped here, so it publishes with its
-- envelope. A row already wrapped is left as it is, and so is a row already
-- published or given up on, which the relay never renders again.
UPDATE execution_outbox
   SET payload = jsonb_build_object('tenant_id', 'default', 'payload', payload)
 WHERE event_type IN ('validation_node_result', 'validation_completed', 'seed_build_completed', 'compile_completed')
   AND status IN ('pending', 'scheduled')
   AND NOT (payload ? 'tenant_id' AND payload ? 'payload');
