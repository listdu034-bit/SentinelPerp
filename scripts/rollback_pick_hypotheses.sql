-- Roll back pick shadow hypotheses unique key and track indexes.
BEGIN;
SET LOCAL lock_timeout = '2s';

DELETE FROM coin_picks WHERE rules_version <> 'r1';
DROP INDEX IF EXISTS idx_coin_picks_sym_dir_track_picked;
DROP INDEX IF EXISTS idx_coin_picks_track_picked;
ALTER TABLE coin_picks
    DROP CONSTRAINT IF EXISTS coin_picks_symbol_direction_rules_version_picked_at_key;
ALTER TABLE coin_picks
    DROP CONSTRAINT IF EXISTS coin_picks_symbol_direction_picked_at_key;
ALTER TABLE coin_picks
    ADD CONSTRAINT coin_picks_symbol_direction_picked_at_key
    UNIQUE (symbol, direction, picked_at);

COMMIT;
