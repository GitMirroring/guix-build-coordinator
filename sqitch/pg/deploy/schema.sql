-- Deploy guix-build-coordinator:schema to pg

BEGIN;

CREATE SCHEMA guix_build_coordinator;

COMMIT;
