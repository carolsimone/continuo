-- An intent is about an attempt of its worker's own tenant. The foreign key
-- from worker_intents to deployments names the tenant as well as the attempt,
-- so the database refuses a Run, Stop or Claim written for one tenant's
-- worker that names another tenant's attempt, whatever the code that writes
-- it does. A StopRun names its attempts in an array, which no foreign key
-- reaches: the repository that writes it checks their tenant instead.
ALTER TABLE deployments ADD CONSTRAINT uq_deployments_id_tenant UNIQUE (id, tenant_id);
ALTER TABLE worker_intents DROP CONSTRAINT worker_intents_deployment_id_fkey;
ALTER TABLE worker_intents ADD CONSTRAINT worker_intents_deployment_tenant_fkey
    FOREIGN KEY (deployment_id, tenant_id) REFERENCES deployments (id, tenant_id) ON DELETE CASCADE;

COMMENT ON CONSTRAINT worker_intents_deployment_tenant_fkey ON worker_intents IS
    'an intent names an attempt of its worker''s own tenant';

-- A release check is its tenant's: two tenants may give their releases the
-- same id. Each leg row is unique per tenant, release, node and leg, the rows
-- of a release check are found by tenant and release, and each leg's result
-- is emitted once per tenant, release and leg. Every sentinel row written
-- before this migration belongs to the tenant default, the only tenant whose
-- release checks ran before it.
DROP INDEX uq_deployments_candidate_release_node_mode;
CREATE UNIQUE INDEX uq_deployments_candidate_release_node_mode ON deployments (tenant_id, release_id, node_id, mode)
    WHERE mode IN ('validation', 'seed_build', 'compile', 'table_check');
DROP INDEX idx_deployments_candidate_release;
CREATE INDEX idx_deployments_candidate_release ON deployments (tenant_id, release_id, mode)
    WHERE mode IN ('validation', 'seed_build', 'compile', 'table_check');

ALTER TABLE validation_aggregates ADD COLUMN tenant_id text NOT NULL DEFAULT 'default';
ALTER TABLE validation_aggregates ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE validation_aggregates DROP CONSTRAINT validation_aggregates_pkey;
ALTER TABLE validation_aggregates ADD CONSTRAINT validation_aggregates_pkey PRIMARY KEY (tenant_id, release_id, mode);

COMMENT ON COLUMN validation_aggregates.tenant_id IS 'the tenant whose release check emitted the leg''s result';
