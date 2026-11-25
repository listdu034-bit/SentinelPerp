# REST orderbook process

`BOOK_SAMPLER_PROCESS=inline` is the default. The main collector owns REST orderbook sampling and its quality checks. In `separate` mode, the main collector keeps its other streams and publishes its full symbol list, including BTC and ETH in reference mode. The `books` service consumes that list and runs sampling, ranking, and orderbook quality checks with its own database pool. It requires `ORDERBOOK_REST_ENABLED=true`. With inline mode, setting that flag to false selects WebSocket L2 books.

| Redis key | Lifetime and use |
| --- | --- |
| `collector:books:owner` | The sampler obtains this lease with SET NX and a 30-second TTL. The holder renews every 10 seconds and releases it on clean shutdown. A waiting sampler checks every five seconds. Both operations verify the owner identity atomically. |
| `collector:books:close:{epoch_second}` | A 120-second claim created atomically with the owner check before each sweep. A sweep already in progress can finish after lease loss. A replacement skips that close. |
| `collector:symbols` | Main collector writes after subscription changes and at each heartbeat. TTL 300 seconds. Books reads every five seconds, waits for its first list, and keeps the last list on expiry. |
| `collector:books:status` | Separate sampler heartbeat every five seconds with a 120-second TTL. Includes ownership, symbol freshness, sweep diagnostics, and its event-loop measurements. |
| `collector:status` | Main collector heartbeat with the configured mode and main event-loop measurements. An explicit inline heartbeat takes precedence over a leftover books heartbeat. |
| `quality:orderbook:{symbol}` | Separate orderbook quality counters. The existing `quality:{symbol}` counters remain on the main collector. |

## First deploy from the pre-lease image

After the US close, with the new images ready and a rollback tag for the current image (`043baaa`):

1. Set `BOOK_SAMPLER_PROCESS=separate` in the deployment's `.env`.
2. Recreate the main collector once with the new image using `docker compose up -d backend`. Compose stops the old inline collector first. The upgraded collector in separate mode leaves sampling to the books service.
3. Immediately run `docker compose --profile books up -d books`. The profile keeps books out of a plain `docker compose up -d`.

The old process has stopped before books starts, so there is no overlap. Any missed sweeps are limited to the restart and startup window. Deploy the updated API and frontend, then confirm books reports ownership and fresh symbols and check sweep coverage and deadline misses.

## Switch between upgraded images

To move from upgraded inline to separate, set `BOOK_SAMPLER_PROCESS=separate` and start `docker compose --profile books up -d books` while the upgraded inline collector still holds the lease. Recreate the main collector with `docker compose up -d backend`. Books takes over on its next five-second check after release or after the 30-second lease expires following an unclean stop. The per-close claim prevents a repeat sweep during the handoff.

## Roll back

- **Upgraded inline image.** Set `BOOK_SAMPLER_PROCESS=inline`, stop books with `docker compose --profile books stop books`, then recreate the main collector with `docker compose up -d backend`. Inline sampling resumes once the collector acquires the lease.
- **Pre-change rollback tag.** Stop books first with `docker compose --profile books stop books` because the old image ignores the lease. Then recreate `backend` from the rollback tag with `BOOK_SAMPLER_PROCESS` unset or set to `inline`.
