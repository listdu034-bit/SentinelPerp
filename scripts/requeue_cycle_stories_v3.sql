BEGIN;

-- Serialize with the narrative worker so an in-flight story can finish first.
SELECT pg_advisory_xact_lock(420224);

WITH requeued AS (
    UPDATE library_cycle_analyses a
    SET status='pending', attempts=0, next_at=now(), error=NULL, prompt_version='cycle-v3'
    FROM library_cycles c
    WHERE c.id=a.cycle_id AND c.direction='up' AND c.status='complete'
      AND CASE WHEN a.prompt_version ~ '^cycle-v[0-9]+$'
               THEN substring(a.prompt_version FROM '[0-9]+$')::numeric < 3
               ELSE false END
    RETURNING a.cycle_id
)
SELECT count(*) AS requeued_stories FROM requeued;

COMMIT;
