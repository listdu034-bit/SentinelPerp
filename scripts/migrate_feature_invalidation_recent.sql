-- Additive: deploy before new API/collector writers. History PK stays unchanged.
CREATE TABLE IF NOT EXISTS feature_invalidations_recent
    (LIKE feature_invalidations INCLUDING ALL);
