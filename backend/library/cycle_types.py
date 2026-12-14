"""SQL classification for the rise phase of a complete up cycle (alias c)."""

CYCLE_TYPE_SQL = """
CASE
    WHEN (c.profile->'rise'->>'retail_end')::float8
           < (c.profile->'rise'->>'retail_start')::float8
     AND (c.profile->'rise'->>'short_liq_usd')::float8
           > (c.profile->'rise'->>'long_liq_usd')::float8
        THEN 'squeeze'
    WHEN (c.profile->'rise'->>'oi_change_pct')::float8 >= 20 THEN 'new_money'
    ELSE 'other'
END
"""
