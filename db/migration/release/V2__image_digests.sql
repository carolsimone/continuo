ALTER TABLE release_checks ADD COLUMN image_digests jsonb DEFAULT '{}'::jsonb NOT NULL;

COMMENT ON COLUMN release_checks.image_digests IS 'The image digest (sha256:<64 hex>) of each project of the check that has one, beside its tag in image_tags: the changed project''s as its release named it, every other project''s from its production pointer at activation. A project without a digest is absent, and its Jobs run its image by tag.';

ALTER TABLE production_pointers ADD COLUMN image_digest text DEFAULT '' NOT NULL;

COMMENT ON COLUMN production_pointers.image_digest IS 'The image digest (sha256:<64 hex>) the project''s production release named beside image_tag; empty when it named none, so the project''s Jobs run its image by tag.';
