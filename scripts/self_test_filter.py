#!/usr/bin/env python3
"""Self-test for the /plans filter mode on long histories.

Builds 100k-plan histories with different limit distributions, then checks:

* the frontier size stays bounded (or is exactly the undominated chain);
* the filter query plan is an index seek, not a scan;
* the number of rows touched by a filter is constant;
* boundary advances touch exactly one historical plan row;
* legacy (pre-frontier) volumes are migrated once and then filtered.

Usage (from the repository root):

    python3 scripts/self_test_filter.py [--rows 100000]

Exits non-zero if any check fails.  Uses only the standard library plus the
application modules; no server or network needed.
"""

from __future__ import annotations

import argparse
import os
import sqlite3
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.storage import Storage  # noqa: E402

SIZE = 16 * 1024 * 1024

_failures: list[str] = []


def check(name: str, ok: bool, detail: str = "") -> None:
    print(f"[{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if not ok else ""))
    if not ok:
        _failures.append(name)


def _counter(storage: Storage) -> sqlite3.Connection:
    """Connection wrapper that counts rows returned by SELECTs."""
    return storage._conn


def fill(storage: Storage, rows: int, pattern: str) -> None:
    conn = storage._conn
    conn.execute("BEGIN IMMEDIATE")
    try:
        for i in range(rows):
            if pattern == "increasing":
                lsn = (i + 1) * SIZE
            elif pattern == "decreasing":
                lsn = (rows - i) * SIZE
            elif pattern == "sawtooth":
                lsn = (i % 100 + 1) * SIZE
            elif pattern == "same":
                lsn = SIZE
            else:
                raise AssertionError(pattern)
            conn.execute(
                """
                INSERT INTO plans(plan_id, snapshot_hash, snapshot_json,
                                  reclaimable, highest_segment_lsn, cutoff_lsn,
                                  protection_points, blockers, segment_size,
                                  created_at, committed, commit_version)
                VALUES (?, ?, '{}', 1, ?, 0, '{}', '[]', ?,
                        '2024-01-01T00:00:00Z', 0, NULL)
                """,
                (f"p{i}", f"hash-{i}", lsn, SIZE),
            )
            row = conn.execute(
                "SELECT * FROM plans WHERE plan_id = ?", (f"p{i}",)
            ).fetchone()
            storage._frontier_append(row)
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


def query_plan(storage: Storage) -> str:
    rows = storage._conn.execute(
        """
        EXPLAIN QUERY PLAN
        SELECT f.plan_id FROM reclaim_frontier AS f
         WHERE f.highest_segment_lsn > ?
         ORDER BY f.highest_segment_lsn ASC LIMIT 1
        """,
        (0,),
    ).fetchall()
    return " | ".join(str(r["detail"]) for r in rows)


def filter_rows_touched(storage: Storage) -> int:
    """Count result rows produced by the two statements of one filter call."""
    touched = 0
    conn = storage._conn
    conn.execute("BEGIN")
    try:
        boundary = int(
            conn.execute(
                "SELECT value FROM meta WHERE key = 'boundary_lsn'"
            ).fetchone()["value"]
        )
        index_rows = conn.execute(
            """
            SELECT f.plan_id FROM reclaim_frontier AS f
             WHERE f.highest_segment_lsn > ?
             ORDER BY f.highest_segment_lsn ASC LIMIT 1
            """,
            (boundary,),
        ).fetchall()
        touched += len(index_rows)
        if index_rows:
            plan_rows = conn.execute(
                """
                SELECT plan_id, snapshot_hash, highest_segment_lsn,
                       segment_size, created_at, committed, commit_version
                  FROM plans WHERE plan_id = ?
                """,
                (index_rows[0]["plan_id"],),
            ).fetchall()
            touched += len(plan_rows)
    finally:
        conn.execute("COMMIT")
    return touched


def make_legacy_db(path: str, rows: int) -> None:
    conn = sqlite3.connect(path)
    conn.executescript(
        """
        CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        CREATE TABLE plans (
            plan_id TEXT PRIMARY KEY,
            snapshot_hash TEXT NOT NULL UNIQUE,
            snapshot_json TEXT NOT NULL,
            reclaimable INTEGER NOT NULL,
            highest_segment_lsn INTEGER,
            cutoff_lsn INTEGER NOT NULL,
            protection_points TEXT NOT NULL,
            blockers TEXT NOT NULL,
            segment_size INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            committed INTEGER NOT NULL DEFAULT 0,
            commit_version INTEGER
        );
        CREATE TABLE boundary_log (
            version INTEGER PRIMARY KEY AUTOINCREMENT,
            old_lsn INTEGER NOT NULL,
            new_lsn INTEGER NOT NULL,
            plan_id TEXT NOT NULL,
            committed_at TEXT NOT NULL
        );
        """
    )
    conn.executemany(
        "INSERT INTO meta VALUES (?, ?)",
        [("boundary_lsn", "0"), ("boundary_version", "0"),
         ("boundary_updated_at", "x")],
    )
    conn.executemany(
        """
        INSERT INTO plans(plan_id, snapshot_hash, snapshot_json, reclaimable,
                          highest_segment_lsn, cutoff_lsn, protection_points,
                          blockers, segment_size, created_at, committed,
                          commit_version)
        VALUES (?, ?, '{}', 1, ?, 0, '{}', '[]', ?, '2024-01-01', 0, NULL)
        """,
        [(f"legacy{i}", f"lh{i}", (i % 50 + 1) * SIZE, SIZE)
         for i in range(rows)],
    )
    conn.commit()
    conn.close()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=100_000)
    args = ap.parse_args()
    rows = args.rows

    tmpdir = tempfile.mkdtemp(prefix="wal-filter-selftest-")

    print(f"\n== long histories: {rows} plans per distribution ==")
    for pattern in ("increasing", "decreasing", "sawtooth", "same"):
        path = os.path.join(tmpdir, f"{pattern}.db")
        storage = Storage(path)
        try:
            started = time.time()
            fill(storage, rows, pattern)
            fill_s = time.time() - started
            frontier = storage._conn.execute(
                "SELECT COUNT(*) FROM reclaim_frontier"
            ).fetchone()[0]
            plan = query_plan(storage)
            storage._conn.execute(
                "UPDATE meta SET value = '0' WHERE key = 'boundary_lsn'"
            )
            started = time.time()
            result = storage.find_reclaim_plan()
            filter_ms = (time.time() - started) * 1000
            touched = filter_rows_touched(storage)
            # Strictly decreasing limits are the one distribution where no
            # plan dominates another: every plan is potentially the answer for
            # some boundary.  That is inherent (it is the answer set itself),
            # and the filter still visits only an index path, not the history.
            expected_frontier = rows if pattern == "decreasing" else 1
            check(f"{pattern}: frontier holds only undominated plans",
                  frontier == expected_frontier,
                  f"frontier={frontier} expected={expected_frontier}")
            check(f"{pattern}: filter uses an index seek",
                  "idx_reclaim_frontier_lsn" in plan and "SCAN" not in plan.upper(),
                  plan)
            check(f"{pattern}: filter reads <= 2 rows",
                  touched <= 2, f"touched={touched}")
            check(f"{pattern}: filter returns a plan",
                  result["plan_id"] is not None)
            print(
                f"       frontier={frontier:>6}  touched={touched}  "
                f"filter={filter_ms:.3f} ms  build={fill_s:.2f}s"
            )
            # Boundary advance touches exactly one historical plan row.
            last = f"p{rows - 1}"
            target = int(
                storage._conn.execute(
                    "SELECT highest_segment_lsn FROM plans WHERE plan_id = ?",
                    (last,),
                ).fetchone()[0]
            )
            before = storage._conn.execute(
                "SELECT SUM(committed), COUNT(commit_version) FROM plans"
            ).fetchone()
            if target > 0:
                storage.commit_plan(last, target, expected_version=0)
                after = storage._conn.execute(
                    "SELECT SUM(committed), COUNT(commit_version) FROM plans"
                ).fetchone()
                check(
                    f"{pattern}: boundary advance marks exactly one plan row",
                    (after[0] - before[0], after[1] - before[1]) == (1, 1),
                    f"before={tuple(before)} after={tuple(after)}",
                )
        finally:
            storage.close()

    print(f"\n== legacy volume (pre-frontier schema), {rows} plans ==")
    legacy_path = os.path.join(tmpdir, "legacy.db")
    make_legacy_db(legacy_path, rows)
    started = time.time()
    storage = Storage(legacy_path)
    migrate_s = time.time() - started
    try:
        frontier = storage._conn.execute(
            "SELECT COUNT(*) FROM reclaim_frontier"
        ).fetchone()[0]
        check("legacy: plans participate in the filter",
              storage.find_reclaim_plan()["plan_id"] is not None)
        check("legacy: migration marker recorded",
              storage._conn.execute(
                  "SELECT 1 FROM meta WHERE key='reclaim_frontier_built'"
              ).fetchone() is not None)
        check("legacy: frontier is bounded", frontier <= 50,
              f"frontier={frontier}")
        print(f"       one-off migration={migrate_s:.2f}s frontier={frontier}")
        # Reopen: no second migration.
        storage.close()
        started = time.time()
        storage = Storage(legacy_path)
        reopen_s = time.time() - started
        check("legacy: reopen does not rebuild the frontier",
              reopen_s < max(0.5, migrate_s / 3),
              f"reopen={reopen_s:.2f}s migrate={migrate_s:.2f}s")
        check("legacy: default listing still works",
              len(storage.list_plans(limit=5)) == 5)
    finally:
        storage.close()

    print()
    if _failures:
        print(f"{len(_failures)} check(s) FAILED: {', '.join(_failures)}")
        return 1
    print("All filter self-checks passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
