"""Persist finalized window aggregates to DuckDB."""

from __future__ import annotations

from pathlib import Path

import duckdb

from .windows import WindowResult


class DuckDBSink:
    def __init__(self, db_path: Path | str) -> None:
        if str(db_path) != ":memory:":
            Path(db_path).parent.mkdir(parents=True, exist_ok=True)
        self.con = duckdb.connect(str(db_path))
        self.con.execute(
            """
            create table if not exists window_aggregates (
                window_start timestamp,
                window_end   timestamp,
                key          varchar,
                event_count  bigint,
                total_value  double
            )
            """
        )

    def write(self, results: list[WindowResult]) -> int:
        if not results:
            return 0
        self.con.executemany(
            "insert into window_aggregates values (?, ?, ?, ?, ?)",
            [
                (
                    # store as naive UTC so DuckDB's tz-less TIMESTAMP shows UTC wall time
                    r.window_start.replace(tzinfo=None),
                    r.window_end.replace(tzinfo=None),
                    r.key,
                    r.event_count,
                    r.total_value,
                )
                for r in results
            ],
        )
        return len(results)

    def count(self) -> int:
        return self.con.execute("select count(*) from window_aggregates").fetchone()[0]

    def close(self) -> None:
        self.con.close()
