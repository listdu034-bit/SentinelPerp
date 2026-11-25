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

## Deploy after the US close

1. Build and deploy the updated main collector first with `BOOK_SAMPLER_PROCESS=inline`. Confirm its heartbeat reports ownership before staging the books service. The pre-change image cannot participate in the lease.
2. Set `BOOK_SAMPLER_PROCESS=separate` in the deployment's `.env`, then start only the new service with `docker compose --profile books up -d books`. The profile leaves it out of a plain `docker compose up -d`. While the upgraded inline collector owns the lease, books reports the holder and waits.
3. Recreate the main collector with `docker compose up -d backend`. It releases ownership on shutdown. Books takes over on its next five-second check, or after the 30-second lease expires following an unclean stop. A handoff can skip one sweep.
4. Deploy the updated API and frontend. Check that the books heartbeat reports ownership and a fresh symbol list, and that sweep coverage and deadline misses match expectations.

## Roll back

Set `BOOK_SAMPLER_PROCESS=inline` and stop the separate service with `docker compose --profile books stop books`. Recreate the main collector with `docker compose up -d backend`. It resumes once it owns the lease. The updated API reads the inline heartbeat immediately after it is published and the 30-second response cache refreshes. Keep the upgraded inline image through the handoff before any image rollback.
