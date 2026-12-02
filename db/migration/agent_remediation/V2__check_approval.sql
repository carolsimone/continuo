-- Check approval: when the install asks a person to approve a fix's release
-- check before it runs (agentRemediation.approveBeforeCheck), a try whose
-- drafts passed every check waits as 'awaiting_approval', and its fix row,
-- also 'awaiting_approval', shows the drafts. The person's answer is recorded
-- once on the fix row and kept there whatever the try becomes: what they
-- answered ('run' or 'reject'), who answered ('' when the ui knows no user)
-- and when.

ALTER TABLE remediation_try DROP CONSTRAINT remediation_try_status_check;
ALTER TABLE remediation_try ADD CONSTRAINT remediation_try_status_check
    CHECK ((status IN ('drafting', 'checking', 'awaiting_approval', 'verifying', 'passed', 'failed')));

ALTER TABLE fix DROP CONSTRAINT fix_status_check;
ALTER TABLE fix ADD CONSTRAINT fix_status_check
    CHECK ((status IN ('generating', 'awaiting_approval', 'verifying', 'proposed', 'skipped', 'failed', 'handed_over')));

ALTER TABLE fix
    ADD COLUMN check_approval text,
    ADD COLUMN check_approval_by text,
    ADD COLUMN check_approval_at timestamptz,
    ADD CONSTRAINT fix_check_approval_check CHECK ((check_approval IN ('run', 'reject'))),
    ADD CONSTRAINT fix_check_approval_whole_check CHECK (
        (check_approval IS NULL AND check_approval_by IS NULL AND check_approval_at IS NULL)
        OR (check_approval IS NOT NULL AND check_approval_by IS NOT NULL AND check_approval_at IS NOT NULL));
