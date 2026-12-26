-- Rollback for scripts/migrate_account_balance_snapshots.sql.
-- Deploy rollback order: roll back application code first, then run this script.

BEGIN;
SET LOCAL lock_timeout = '2s';

DROP TABLE IF EXISTS bn.account_balance_snapshots;

COMMIT;
