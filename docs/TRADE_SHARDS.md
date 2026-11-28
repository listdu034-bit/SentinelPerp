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
Standbys wait for release or expiry. A Redis timeout leaves the shard
running through its last confirmed lease deadline. The shard stops when
that deadline passes or Redis rejects renewal. If duplicate trades arrive during a handoff, the trade primary
key and rollup based on inserted rows returned by PostgreSQL protect
durable data. Double ingest still wastes CPU.

Main keeps funding, open interest, liquidations, candles, discovery,
mark/index, long/short, completeness and the configured book mode.
Trade repair still runs from the database and REST in main. Live inserts
and repair serialize on the same PostgreSQL transaction-scoped
symbol/minute lock. Live inserts check the repair marker under that lock.
Main reads trade collection floors from the database and retries missing
floors on the next repair check. Main caches found floors for the life of
the process.

Main caches shard pressure in one Redis read at most once per second.
A shard heartbeat older than 15 seconds is ignored for pressure. The
status page still marks the heartbeat stale after 120 seconds. Background work
pauses when local pressure or any fresh shard pressure reaches the pause
threshold, and resumes when every contributing queue reaches its resume
threshold. Thresholds use each queue's own capacity. The pause count
increments once per transition into pause.

Each trade shard starts with one database connection and defaults to a
pool cap of three. Set `TRADE_SHARD_DB_POOL_SIZE` to override that cap.
The shard does not run the feature scheduler, so Compose disables it
and allows pool caps as low as one.

A shard can use one connection for its live writer, one for the startup
dedup seed, and one for a collection-mode read. The seed and mode read
normally run in sequence, but cleanup of a timed-out seed can overlap
later work. Quality logs use the same live writer. The book writer waits on
an empty queue in a trade-only shard.

Production PostgreSQL sets `max_connections=50`. With separate books and
two trade shards, the configured pool caps add up to 50, including seven
connections opened at startup. The caps leave no headroom if every pool
reaches its maximum.

| Service | Minimum | Maximum |
| --- | ---: | ---: |
| backend | 2 | 20 |
| api | 2 | 20 |
| books | 1 | 4 |
| trades-0 | 1 | 3 |
| trades-1 | 1 | 3 |
| **Total** | **7** | **50** |

Backend and API pool sizes come from `.env`. Adjust the total if those
settings differ from the defaults.

Main and trade shards use `COLLECTOR_EVENT_LOOP`. It defaults to
`asyncio` and accepts `uvloop`. The separate books process uses asyncio.
Both trade shards and books batch their Redis quality-cache writes at the
`QUALITY_CACHE_SECONDS` cadence.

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
heartbeat, event-loop type, CPU and loop delay, symbol count, queue
and pending writes, pause count, below-maximum IDs that were inserted, and
latest trade age.
Check lease ownership and symbol-list freshness if a shard is quiet.
Compare per-shard queue pressure and loop lag during bursts and check
main's pause and repair counters. Inspect trade quality metrics under
`quality:trade:` and the shard's inserted and duplicate row counters.
