-- Retire unused, status-blind feature aggregates only. No CASCADE.
-- Six independent transactions: pause scheduling, drain refreshes, remove each
-- policy in its own transaction, then drop the views. Rerun the whole script
-- after any failure.
-- T1: pause scheduling without taking locks on the materialization relations.
BEGIN;
SET LOCAL lock_timeout = '2s';
DO $pause_refresh$
DECLARE
    refresh_job RECORD;
BEGIN
    FOR refresh_job IN
        SELECT j.job_id
        FROM timescaledb_information.continuous_aggregates ca
        JOIN timescaledb_information.jobs j
          ON j.hypertable_schema = ca.materialization_hypertable_schema
         AND j.hypertable_name = ca.materialization_hypertable_name
        WHERE ca.view_schema = 'public'
          AND ca.view_name IN (
              'market_features_5m', 'market_features_1h', 'market_features_1d'
          )
          AND j.proc_name = 'policy_refresh_continuous_aggregate'
        ORDER BY j.job_id
    LOOP
        PERFORM alter_job(refresh_job.job_id, scheduled => FALSE, if_exists => TRUE);
    END LOOP;
END
$pause_refresh$;
COMMIT;

-- T2: only read job metadata while in-flight scheduled refreshes finish.
-- Never hold a materialization/view lock or remove a policy while waiting.
BEGIN;
DO $wait_refresh$
DECLARE
    refresh_jobs INTEGER[];
    busy_jobs INTEGER[];
    database_oid OID := (SELECT oid FROM pg_database WHERE datname = current_database());
    deadline TIMESTAMPTZ := clock_timestamp() + INTERVAL '60 seconds';
BEGIN
    SELECT coalesce(array_agg(j.job_id), ARRAY[]::integer[]) INTO refresh_jobs
    FROM timescaledb_information.continuous_aggregates ca
    JOIN timescaledb_information.jobs j
      ON j.hypertable_schema = ca.materialization_hypertable_schema
     AND j.hypertable_name = ca.materialization_hypertable_name
    WHERE ca.view_schema = 'public'
      AND ca.view_name IN (
          'market_features_5m', 'market_features_1h', 'market_features_1d'
      )
      AND j.proc_name = 'policy_refresh_continuous_aggregate';
    LOOP
        -- job_stats reads pg_stat_activity; discard its cached statistics snapshot.
        PERFORM pg_stat_clear_snapshot();
        SELECT array_agg(job_id ORDER BY job_id) INTO busy_jobs
        FROM (
            SELECT job_id
            FROM timescaledb_information.job_stats
            WHERE job_id = ANY(refresh_jobs) AND job_status = 'Running'
            UNION
            -- TimescaleDB 2.17.2 job.c:516–521 and utils.h:103–104.
            -- Workers take this session lock before setting application_name.
            SELECT classid::integer
            FROM pg_locks
            WHERE locktype = 'advisory' AND granted
              AND database = database_oid
              AND classid = ANY(refresh_jobs::oid[])
              AND objid = 0 AND objsubid = 29749
        ) AS busy(job_id);
        EXIT WHEN busy_jobs IS NULL;
        IF clock_timestamp() >= deadline THEN
            RAISE EXCEPTION USING
                MESSAGE = format(
                    'Timed out after 60 seconds waiting for paused feature refresh jobs %s to finish',
                    busy_jobs),
                HINT = 'Jobs remain paused. ROLLBACK, then rerun scripts/migrate_drop_feature_aggregates.sql.';
        END IF;
        PERFORM pg_sleep(least(0.2, greatest(0,
            extract(epoch FROM deadline - clock_timestamp()))));
    END LOOP;
END
$wait_refresh$;
COMMIT;

-- T3: commit each removal before requesting another job's advisory lock.
-- A prior removal would otherwise retain the shared job statistics table lock.
-- A worker can still start after T2, so roll back and retry transient lock failures.
BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '10s';
CREATE OR REPLACE FUNCTION pg_temp.retire_feature_refresh_policy(target_view TEXT)
RETURNS VOID LANGUAGE plpgsql AS $retire_policy$
DECLARE
    max_attempts CONSTANT INTEGER := 5;
    deadline TIMESTAMPTZ := clock_timestamp() + INTERVAL '8 seconds';
BEGIN
    FOR attempt IN 1..max_attempts LOOP
        BEGIN
            IF EXISTS (
                SELECT 1 FROM timescaledb_information.continuous_aggregates ca
                WHERE ca.view_schema = 'public' AND ca.view_name = target_view
            ) THEN
                PERFORM remove_continuous_aggregate_policy(
                    format('public.%I', target_view)::regclass, if_exists => TRUE);
            END IF;
            RETURN;
        EXCEPTION WHEN deadlock_detected OR lock_not_available THEN
            -- Locks taken by the failed attempt have been released.
            IF attempt < max_attempts THEN
                PERFORM pg_sleep(least(0.2, greatest(0,
                    extract(epoch FROM deadline - clock_timestamp()))));
            END IF;
            IF attempt = max_attempts OR clock_timestamp() >= deadline THEN
                RAISE EXCEPTION USING
                    ERRCODE = SQLSTATE,
                    MESSAGE = format(
                        'Refresh policy removal for public.%I exhausted its retry budget after %s attempts',
                        target_view, attempt),
                    DETAIL = SQLERRM,
                    HINT = 'Remaining jobs stay paused. ROLLBACK, then rerun scripts/migrate_drop_feature_aggregates.sql.';
            END IF;
        END;
    END LOOP;
EXCEPTION WHEN query_canceled THEN
    RAISE EXCEPTION USING
        ERRCODE = SQLSTATE,
        MESSAGE = format('Refresh policy removal for public.%I was canceled', target_view),
        DETAIL = SQLERRM,
        HINT = 'Remaining jobs stay paused. ROLLBACK, then rerun scripts/migrate_drop_feature_aggregates.sql.';
END;
$retire_policy$;
SELECT pg_temp.retire_feature_refresh_policy('market_features_5m');
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '10s';
SELECT pg_temp.retire_feature_refresh_policy('market_features_1h');
COMMIT;

BEGIN;
SET LOCAL lock_timeout = '2s';
SET LOCAL statement_timeout = '10s';
SELECT pg_temp.retire_feature_refresh_policy('market_features_1d');
DROP FUNCTION pg_temp.retire_feature_refresh_policy(TEXT);
COMMIT;

-- T4: policy jobs are removed before DROP takes relation locks.
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP MATERIALIZED VIEW IF EXISTS market_features_5m, market_features_1h, market_features_1d;
COMMIT;
