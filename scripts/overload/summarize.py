"""Summarize raw replay JSONL without confusing sample rows with rows/second."""

import json
import sys
from pathlib import Path
from statistics import median


def summarize(path):
    rows, summary = [], None
    for line in Path(path).read_text().splitlines():
        try:
            item = json.loads(line)
        except ValueError:
            continue
        if "second" in item:
            rows.append(item)
        if item.get("summary"):
            summary = item
    if not rows:
        return {"file": path, "error": "no samples"}
    rates = []
    for previous, current in zip(rows, rows[1:]):
        elapsed = current["second"] - previous["second"]
        if elapsed > 0 and 10 <= current["second"] <= 180:
            rates.append(current["rows_s"] / elapsed)
    result = dict(
        file=path,
        samples=len(rows),
        seconds=rows[-1]["second"],
        median_burst_rows_s=median(rates) if rates else None,
        mean_burst_rows_s=sum(rates) / len(rates) if rates else None,
    )
    for key in [
        "queue",
        "pending",
        "rss_mb",
        "lag_p99",
        "dedup_pending",
        "publish_queue",
        "publish_dropped",
        "redis_batch_tasks",
        "redis_pending",
        "trade_tails",
    ]:
        result["max_" + key] = max((r.get(key) or 0) for r in rows)
    result["book_wall_fraction"] = rows[-1]["book_seconds"] / rows[-1]["second"]
    result["summary"] = summary
    return result


if __name__ == "__main__":
    for path in sys.argv[1:]:
        print(json.dumps(summarize(path), ensure_ascii=False))
