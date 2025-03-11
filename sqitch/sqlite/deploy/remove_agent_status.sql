-- Deploy guix-build-coordinator:remove_agent_status to sqlite

BEGIN;

DROP TABLE agent_status;

COMMIT;
