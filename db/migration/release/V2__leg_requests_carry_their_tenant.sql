-- A row that asks execution-controller for a leg of a release check
-- (compile.requested:v1, seed.build.requested:v1, validation.requested:v1)
-- stores its body beside the tenant the leg runs for, as
-- {"tenant_id": ..., "payload": ...}, and the relay publishes it with an
-- envelope that names that tenant. A row written before this migration that
-- is still waiting to be published stores the body alone and belongs to the
-- default tenant: it is wrapped here, so it publishes with its envelope. A row
-- already wrapped is left as it is, and so is a row already published or given
-- up on, which the relay never renders again.
UPDATE release_controller_outbox
   SET payload = jsonb_build_object('tenant_id', 'default', 'payload', payload)
 WHERE stream_name IN ('compile.requested:v1', 'seed.build.requested:v1', 'validation.requested:v1')
   AND status IN ('pending', 'scheduled')
   AND NOT (payload ? 'tenant_id' AND payload ? 'payload');
