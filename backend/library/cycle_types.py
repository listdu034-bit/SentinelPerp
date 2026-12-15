"""SQL classification for the whole-pump window of a complete up cycle (alias c)."""

CYCLE_TYPE_SQL = """
CASE
    WHEN (c.profile->'pump'->>'retail_end')::float8
           < (c.profile->'pump'->>'retail_start')::float8
     AND (c.profile->'pump'->>'short_liq_usd')::float8
           > (c.profile->'pump'->>'long_liq_usd')::float8
        THEN 'squeeze'
    WHEN (c.profile->'pump'->>'oi_change_pct')::float8 >= 20 THEN 'new_money'
    ELSE 'other'
END
"""
