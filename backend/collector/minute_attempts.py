"""Seven-day byte counters: memory depends on symbols, never missing-row count."""

from datetime import datetime, timezone


class MinuteAttempts:
    def __init__(self, days=7):
        self.width = days * 1440 + 1
        self.start = int(datetime.now(timezone.utc).timestamp() // 60) - self.width + 1
        self.symbols = {}

    def retain_symbols(self, symbols):
        self.symbols = {s: c for s, c in self.symbols.items() if s in symbols}

    def _advance(self):
        start = int(datetime.now(timezone.utc).timestamp() // 60) - self.width + 1
        delta = start - self.start
        if delta > 0:
            for counts in self.symbols.values():
                if delta >= self.width:
                    counts[:] = bytes(self.width)
                else:
                    del counts[:delta]
                    counts.extend(bytes(delta))
            self.start = start

    def get(self, key, default=0):
        self._advance()
        symbol, minute = key
        index = int(minute.timestamp() // 60) - self.start
        counts = self.symbols.get(symbol)
        return (
            counts[index] if counts is not None and 0 <= index < self.width else default
        )

    def increment(self, symbol, minute):
        self._advance()
        index = int(minute.timestamp() // 60) - self.start
        if not 0 <= index < self.width:
            return 3
        counts = self.symbols.get(symbol)
        if counts is None:
            counts = self.symbols[symbol] = bytearray(self.width)
        counts[index] = min(3, counts[index] + 1)
        return counts[index]

    def exhausted(self, symbol, start, end):
        """Return only exhausted slots, without probing every minute in Python."""
        self._advance()
        counts = self.symbols.get(symbol)
        if counts is None:
            return []
        first = max(0, int(start.timestamp() // 60) - self.start)
        stop = min(self.width, int(end.timestamp() // 60) - self.start)
        if stop <= first:
            return []
        return [
            datetime.fromtimestamp((self.start + first + i) * 60, timezone.utc)
            for i, count in enumerate(counts[first:stop])
            if count >= 3
        ]
