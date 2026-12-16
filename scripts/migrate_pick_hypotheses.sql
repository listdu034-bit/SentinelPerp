-- Pick shadow hypotheses (2026-12-16): key coin_picks by rules_version so r1 and
-- hypothesis tracks can pick the same coin independently without colliding.
BEGIN;
SET LOCAL lock_timeout = '2s';

ALTER TABLE coin_picks
    DROP CONSTRAINT IF EXISTS coin_picks_symbol_direction_picked_at_key;
ALTER TABLE coin_picks
    DROP CONSTRAINT IF EXISTS coin_picks_symbol_direction_rules_version_picked_at_key;
ALTER TABLE coin_picks
    ADD CONSTRAINT coin_picks_symbol_direction_rules_version_picked_at_key
    UNIQUE (symbol, direction, rules_version, picked_at);

CREATE INDEX IF NOT EXISTS idx_coin_picks_track_picked
    ON coin_picks (rules_version, picked_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_coin_picks_sym_dir_track_picked
    ON coin_picks (symbol, direction, rules_version, picked_at DESC);

COMMIT;
