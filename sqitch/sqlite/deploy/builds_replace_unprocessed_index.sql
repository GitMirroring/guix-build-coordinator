-- Deploy guix-build-coordinator:builds_replace_unprocessed_index to sqlite

BEGIN;

DROP INDEX builds_unprocessed;

CREATE INDEX builds_live ON builds (id) WHERE processed = 0 AND canceled = 0;

COMMIT;
