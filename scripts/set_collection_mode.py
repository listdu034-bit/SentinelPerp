"""Set one symbol's collection mode. Dry-run unless --apply is set.

Importing this module does not open a database connection.
"""

import argparse
import asyncio
import os
import re
import sys

from backend.storage.collection_modes import MODES, switch

SYMBOL = re.compile(r"^[A-Z0-9]+-USDT-SWAP$")


class _DryRun(Exception):
    """Raised so the outer transaction rolls the switch back."""


def parse_args(argv):
    parser = argparse.ArgumentParser(description="Set a collection mode.")
    parser.add_argument("symbol")
    parser.add_argument("mode", choices=MODES)
    parser.add_argument("--note", default=None)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Commit the switch. Without this flag the change is rolled back.",
    )
    parser.add_argument("--database-url", default=os.environ.get("DATABASE_URL"))
    return parser.parse_args(argv)


def validate(symbol, mode):
    if not SYMBOL.fullmatch(symbol):
        raise ValueError(f"symbol must match {SYMBOL.pattern}")
    if mode not in MODES:
        raise ValueError("mode must be full, reference, or candles_only")


async def apply_switch(connection, symbol, mode, note, apply):
    try:
        async with connection.transaction():
            result = await switch(connection, symbol, mode, note)
            print(
                f"{result['symbol']} {result['mode']} "
                f"effective {result['effective_minute'].isoformat()} "
                f"changed={result['changed']}"
            )
            if not apply:
                raise _DryRun()
    except _DryRun:
        print("dry-run; pass --apply to commit")
        return 0
    return 0


async def main(argv=None):
    args = parse_args(sys.argv[1:] if argv is None else argv)
    try:
        validate(args.symbol, args.mode)
    except ValueError as exc:
        print(exc, file=sys.stderr)
        return 1
    if not args.database_url:
        print("DATABASE_URL is required", file=sys.stderr)
        return 1
    import asyncpg

    connection = await asyncpg.connect(args.database_url)
    try:
        try:
            return await apply_switch(
                connection, args.symbol, args.mode, args.note, args.apply
            )
        except ValueError as exc:
            print(exc, file=sys.stderr)
            return 1
    finally:
        await connection.close()


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
