import duckdb

from streaming_analytics.pipeline import run


def test_pipeline_persists_windows_and_conserves_events(tmp_path):
    db = tmp_path / "stream.duckdb"
    stats = run(db_path=db, n=300, seed=1)

    assert stats["processed_events"] == 300
    assert stats["windows_written"] > 0

    con = duckdb.connect(str(db))
    try:
        total_in_windows = con.execute(
            "select coalesce(sum(event_count), 0) from window_aggregates"
        ).fetchone()[0]
        rows = con.execute("select count(*) from window_aggregates").fetchone()[0]
        min_count = con.execute("select min(event_count) from window_aggregates").fetchone()[0]
    finally:
        con.close()

    # conservation: every event is either counted in a window or dropped as late
    assert total_in_windows + stats["late_events_dropped"] == 300
    assert rows == stats["windows_written"]
    assert min_count >= 1  # no empty windows are emitted


def test_run_is_deterministic(tmp_path):
    a = run(db_path=tmp_path / "a.duckdb", n=200, seed=5)
    b = run(db_path=tmp_path / "b.duckdb", n=200, seed=5)
    assert a == b
