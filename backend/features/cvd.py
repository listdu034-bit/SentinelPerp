"""One snapshot, exact NUMERIC day prefix; only changed CVD cells are written."""


def refresh_query(rollup):
    """Match calculator float(sum) * float(size), never sum rounded USD deltas.

    The runtime owns the existing global feature-job lock. All full feature
    writes happen after this phase, so no older full-row snapshot can overwrite
    this CVD update. Source ingestion takes no feature lock and stays unblocked.
    """
    if rollup:
        source = (
            "SELECT time,signed_notional AS notional,"
            "trade_count::numeric AS own_count FROM trade_notional_1m "
            "WHERE symbol=$1 AND time >= $2 "
            "AND time < (SELECT stop FROM bounds)"
        )
    else:
        source = (
            "SELECT time_bucket('1 minute',time) AS time,"
            "sum(CASE WHEN side='buy' THEN price*quantity "
            "ELSE -price*quantity END) AS notional,"
            "sum(trade_count)::numeric AS own_count FROM trades "
            "WHERE symbol=$1 AND time >= $2 "
            "AND time < (SELECT stop FROM bounds) GROUP BY 1"
        )
    return (
        "WITH targets AS MATERIALIZED (SELECT time FROM market_features_1m "
        "WHERE symbol=$1 AND time >= $3 AND time < $4), "
        "bounds AS (SELECT max(time)+interval '1 minute' AS stop FROM targets), "
        "source AS MATERIALIZED (" + source + "), "
        "running AS (SELECT coalesce(s.time,t.time) AS time,"
        "coalesce(s.own_count,0) AS own_count,"
        "sum(coalesce(s.notional,0::numeric)) OVER ("
        "ORDER BY coalesce(s.time,t.time) ROWS UNBOUNDED PRECEDING) AS total "
        "FROM source s FULL JOIN targets t ON t.time=s.time), "
        "desired AS (SELECT t.time,CASE WHEN r.own_count>0 OR c.volume=0 "
        "THEN r.total::double precision * $5::double precision ELSE NULL END AS cvd "
        "FROM targets t JOIN running r ON r.time=t.time "
        "LEFT JOIN candles c ON c.symbol=$1 AND c.time=t.time AND c.interval='1m' "
        "AND c.time >= $3 AND c.time < $4), "
        "changed AS (UPDATE market_features_1m f "
        "SET cvd=d.cvd,revision_count=f.revision_count+1 "
        "FROM desired d WHERE f.symbol=$1 AND f.time=d.time "
        "AND f.time >= $3 AND f.time < $4 AND f.cvd IS DISTINCT FROM d.cvd "
        "RETURNING 1) SELECT count(*) FROM changed"
    )
