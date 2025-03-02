-- Deploy guix-build-coordinator:allocated_builds_submit_outputs to sqlite

BEGIN;

ALTER TABLE allocated_builds ADD COLUMN submit_outputs BOOLEAN DEFAULT NULL;

COMMIT;
