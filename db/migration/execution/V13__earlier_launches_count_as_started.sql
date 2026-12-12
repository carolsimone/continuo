-- An execution-controller of the previous release created a task's or a
-- release check leg's Job inside the transaction that launched its reserved
-- deployment, before that transaction committed. A launch cut off between the
-- two left the deployment reserved, with no worker, while its Job may run.
-- Each such deployment counts as started here: starting, or terminating and
-- asked to stop at the cancel when run-controller cancelled its run. The
-- claim pass then hands each to its tenant's worker with a Claim, and a Stop
-- after it when terminating: the worker adopts the Job the Claim names, or
-- answers that it holds none, which fails the attempt attempt_lost (retried)
-- or, asked to stop, ends it stopped. This release hands a deployment to its
-- worker in the transaction that launches it, so no Job of a reserved
-- deployment of this release can exist.
UPDATE deployments d
   SET status = CASE WHEN f.cancelled_at IS NULL THEN 'starting' ELSE 'terminating' END,
       facts = CASE WHEN f.cancelled_at IS NULL THEN d.facts
                    ELSE coalesce(d.facts, '{}'::jsonb)
                         || jsonb_build_object('stop_requested_at',
                                               coalesce(d.facts -> 'stop_requested_at', to_jsonb(f.cancelled_at)))
               END,
       state_changed_at = now()
  FROM (SELECT r.id, c.cancelled_at
          FROM deployments r
          LEFT JOIN cancelled_runs c ON c.run_id = r.run_id AND r.mode = 'production'
         WHERE r.status = 'reserved' AND r.worker_id IS NULL
           AND r.mode IN ('production', 'validation', 'seed_build', 'compile')) f
 WHERE d.id = f.id;
