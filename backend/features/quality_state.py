"""Cheap queue snapshots shared by integrity history and quality overview."""

QUEUE_QUERIES = {
    "feature": (
        "SELECT count(*) AS symbols,"
        "coalesce(sum(extract(epoch FROM last_minute-first_minute)/60+1),0)"
        "::bigint AS minutes,min(first_minute) AS oldest_minute,"
        "min(pending_since) AS oldest_pending_since FROM feature_invalidations"
    ),
    "basis": (
        "SELECT count(*) AS rows,min(time) AS oldest "
        "FROM basis_feature_invalidations"
    ),
    "cvd": (
        "SELECT count(*) AS rows,min(day) AS oldest_day "
        "FROM feature_cvd_invalidations"
    ),
}


async def queue_snapshot(db):
    result = {}
    for name, sql in QUEUE_QUERIES.items():
        result[name] = dict(await db.fetchrow(sql, timeout=1))
    return result
