# Separate trade shards

`TRADE_PROCESS=inline` is the default. With
`TRADE_PROCESS=separate`, `TRADE_INGEST_MODE=batch` is required. Each
`python -m backend.collector.trades` process must have a distinct
`TRADE_SHARD_INDEX` from zero through `TRADE_SHARDS - 1`.
`TRADE_SHARDS` defaults to 2 and accepts 1–8. Compose supplies services
for indices 0 and 1. Deploy one service per index if using another count.

Main publishes the current instrument universe at `collector:symbols`.
Each shard subscribes only to trades for symbols where
`zlib.crc32(symbol.encode()) % TRADE_SHARDS == TRADE_SHARD_INDEX`.
The wrapper polls collection modes and excludes reference-mode symbols
using the same switch as inline. Each shard seeds its own recent-ID cache,
commits through the batch writer, then publishes latest trades from its
post-commit consumer. It runs trade quality checks for its own subscriptions.

Across 52 burst minutes with at least 60,000 fills from November 20–27,
2026, excluding BTC and ETH, the busiest of two CRC32 shards carried 57%
of trades at the median, 61% at p90 and 66% at worst. With three shards
the shares were 39%, 43% and 49%. A volume-balanced static assignment
gave median shares of 54% and 44% and would require coordination.

A Redis lease at `collector:trades:owner:{index}` gates subscription.
Standbys wait for release or expiry. A shard stops its feed after losing
the lease. If duplicate trades arrive during a handoff, the trade primary
key and rollup based on inserted rows returned by PostgreSQL protect
durable data. Double ingest still wastes CPU.

Main keeps funding, open interest, liquidations, candles, discovery,
mark/index, long/short, completeness and the configured book mode.
Trade repair still runs from the database and REST in main. Live inserts
and repair serialize on the same PostgreSQL transaction-scoped
symbol/minute lock. Live inserts check the repair marker under that lock.
Main reads trade collection floors from the database and retries missing
floors on the next repair check. Known floors are refreshed periodically
to account for a delayed older insert.

Main caches shard pressure in one Redis read at most once per second.
A shard heartbeat older than 120 seconds is ignored. Background work
pauses when local pressure or any fresh shard pressure reaches the pause
threshold, and resumes when every contributing queue reaches its resume
threshold. Thresholds use each queue's own capacity. The pause count
increments once per transition into pause.

## Rollout

Use one restart window with the new images available.

1. Set `TRADE_PROCESS=separate` and `TRADE_SHARDS=2` in `.env`.
   Ensure `TRADE_INGEST_MODE=batch` is already set.
2. Run `docker compose up -d --no-deps backend`. Main stops live trades.
3. Run `docker compose --profile trades up -d trades-0 trades-1`.
   Completeness can repair short minutes above the collection floor during
   the restart gap, subject to the existing repair lookback and limits.

## Rollback

1. Run `docker compose --profile trades stop trades-0 trades-1`.
2. Remove `TRADE_PROCESS` and `TRADE_SHARDS` from `.env`.
3. Recreate backend with `docker compose up -d --no-deps backend`.

## Monitoring

Each owner publishes `collector:trades:{index}:status` every five seconds
with a 120-second TTL and logs `trade_shard_status`. The status page shows
heartbeat, CPU and loop delay, symbol count, queue and pending writes,
pause count, below-maximum IDs that were inserted, and latest trade age.
Check lease ownership and symbol-list freshness if a shard is quiet.
Compare per-shard queue pressure and loop lag during bursts and check
main's pause and repair counters. Inspect trade quality metrics under
`quality:trade:` and the shard's inserted and duplicate row counters.
