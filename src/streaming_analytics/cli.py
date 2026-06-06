"""CLI: ``stream run`` processes a simulated stream and prints results."""

from __future__ import annotations

import argparse


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="stream", description="Event-time windowed stream analytics (watermark + late data)"
    )
    sub = parser.add_subparsers(dest="command", required=True)
    run_parser = sub.add_parser("run", help="process a simulated stream into DuckDB")
    run_parser.add_argument("-n", type=int, default=500, help="number of events")
    run_parser.add_argument("--window", type=int, default=None, help="window size (seconds)")
    run_parser.add_argument("--lateness", type=int, default=None, help="allowed lateness (seconds)")

    args = parser.parse_args(argv)

    if args.command == "run":
        import duckdb

        from .config import settings
        from .pipeline import run

        stats = run(n=args.n, window_seconds=args.window, allowed_lateness_seconds=args.lateness)
        print(stats)
        con = duckdb.connect(str(settings.db_path))
        print("\ntop windows by event_count:")
        print(
            con.sql(
                "select window_start, key, event_count, round(total_value, 2) as total_value "
                "from window_aggregates order by event_count desc limit 5"
            )
        )
        con.close()


if __name__ == "__main__":
    main()
