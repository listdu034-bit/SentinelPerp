-- Retire unused, status-blind feature aggregates only. No CASCADE.
-- Each phase commits independently; after any failure rerun the whole script.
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
    running_jobs INTEGER[];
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
        SELECT array_agg(job_id ORDER BY job_id) INTO running_jobs
        FROM timescaledb_information.job_stats
        WHERE job_id = ANY(refresh_jobs) AND job_status = 'Running';
        EXIT WHEN running_jobs IS NULL;
        IF clock_timestamp() >= deadline THEN
            RAISE EXCEPTION USING
                MESSAGE = format(
                    'Timed out after 60 seconds waiting for paused feature refresh jobs %s to finish',
                    running_jobs),
                HINT = 'Jobs remain paused. ROLLBACK, then rerun scripts/migrate_drop_feature_aggregates.sql.';
        END IF;
        PERFORM pg_sleep(least(0.2, greatest(0,
            extract(epoch FROM deadline - clock_timestamp()))));
    END LOOP;
END
$wait_refresh$;
COMMIT;

-- T3: no scheduled refresh can now race policy removal.
BEGIN;
SET LOCAL lock_timeout = '2s';
DO $retire_policies$
DECLARE
    target_view TEXT;
BEGIN
    FOREACH target_view IN ARRAY ARRAY[
        'market_features_5m', 'market_features_1h', 'market_features_1d'
    ] LOOP
        IF EXISTS (
            SELECT 1 FROM timescaledb_information.continuous_aggregates ca
            WHERE ca.view_schema = 'public' AND ca.view_name = target_view
        ) THEN
            PERFORM remove_continuous_aggregate_policy(
                format('public.%I', target_view)::regclass, if_exists => TRUE);
        END IF;
    END LOOP;
END
$retire_policies$;
COMMIT;

-- T4: policy jobs are removed before DROP takes relation locks.
BEGIN;
SET LOCAL lock_timeout = '2s';
DROP MATERIALIZED VIEW IF EXISTS market_features_5m, market_features_1h, market_features_1d;
COMMIT;
