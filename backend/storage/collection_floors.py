"""Cached source start times, read through symbol/time indexes rather than scans."""

import asyncio
from time import monotonic


class CollectionFloors:
    def __init__(self, missing_ttl_seconds=300, found_ttl_seconds=None):
        self.values = {"trades": {}, "market_features_1m": {}}
        self.retry_at = {}
        self.missing_ttl_seconds = missing_ttl_seconds
        self.found_ttl_seconds = found_ttl_seconds
        self.lock = asyncio.Lock()

    def observe(self, table, symbol, timestamp):
        old = self.values[table].get(symbol)
        self.values[table][symbol] = min(old, timestamp) if old else timestamp

    async def load(self, connection, table, symbols):
        if table not in self.values:
            raise ValueError("Unsupported collection floor")
        async with self.lock:
            now = monotonic()
            values = self.values[table]
            needed = [
                s
                for s in sorted(symbols)
                if s not in values
                or (
                    (values[s] is None or self.found_ttl_seconds is not None)
                    and now >= self.retry_at.get((table, s), 0)
                )
            ]
            if needed:
                exchange = "AND exchange='OKX' " if table == "trades" else ""
                rows = await connection.fetch(
                    "SELECT s.symbol, first.time FROM unnest($1::text[]) s(symbol) "
                    "LEFT JOIN LATERAL (SELECT time FROM "
                    + table
                    + " WHERE symbol=s.symbol "
                    + exchange
                    + "ORDER BY time LIMIT 1) first ON true",
                    needed,
                )
                for row in rows:
                    symbol = row["symbol"]
                    if row["time"] is not None:
                        self.observe(table, symbol, row["time"])
                    else:
                        values.setdefault(symbol, None)
                    ttl = (
                        self.missing_ttl_seconds
                        if values[symbol] is None
                        else self.found_ttl_seconds
                    )
                    if ttl is not None:
                        self.retry_at[(table, symbol)] = now + ttl
            return {s: values[s] for s in symbols if values.get(s) is not None}
