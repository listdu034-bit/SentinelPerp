"""Cheap queue snapshots shared by integrity history and quality overview."""

import json

QUEUE_QUERIES = {
    "feature": (
        "WITH queues AS (SELECT * FROM feature_invalidations UNION ALL "
        "SELECT * FROM feature_invalidations_recent) "
        "SELECT count(DISTINCT symbol) AS symbols,"
        "coalesce(sum(extract(epoch FROM last_minute-first_minute)/60+1),0)"
        "::bigint AS minutes,min(first_minute) AS oldest_minute,"
        "min(pending_since) AS oldest_pending_since,"
        "(SELECT json_build_object('symbols',count(*),'minutes',"
        "coalesce(sum(extract(epoch FROM last_minute-first_minute)/60+1),0)"
        "::bigint,'oldest_minute',min(first_minute)) "
        "FROM feature_invalidations_recent) AS recent FROM queues"
    ),
    "basis": (
        "SELECT count(*) AS rows,min(time) AS oldest FROM basis_feature_invalidations"
    ),
    "cvd": (
        "SELECT count(*) AS rows,min(day) AS oldest_day FROM feature_cvd_invalidations"
    ),
    "liquidation": (
        "SELECT count(*) AS rows, min(pending_since) AS oldest_pending_since "
        "FROM liquidation_feature_invalidations"
    ),
}


async def queue_snapshot(db):
    result = {}
    for name, sql in QUEUE_QUERIES.items():
        result[name] = dict(await db.fetchrow(sql, timeout=1))
        if name == "feature" and isinstance(result[name].get("recent"), str):
            result[name]["recent"] = json.loads(result[name]["recent"])
    return result
