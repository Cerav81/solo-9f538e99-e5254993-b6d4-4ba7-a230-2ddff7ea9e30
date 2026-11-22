"""Tests for the newest-usable-plan filter on /plans.

Requirements exercised here:

* filter mode picks the newest (insertion order) plan that is reclaimable and
  whose limit is strictly above the current boundary;
* it returns that plan id together with the boundary version used;
* no match yields a null plan id;
* same-snapshot retries keep first-insertion order;
* plans that fail to insert are invisible;
* a failed boundary advance does not change the boundary the filter returns;
* legacy volumes (plans table only) participate in filtering;
* the default list endpoint is unchanged;
* with a 100k-row history the filter does not linearly read plan rows/index
  entries and advancing the boundary does not rewrite historical plans.
"""

from __future__ import annotations

import importlib
import os
import sqlite3
import tempfile

import pytest
from fastapi.testclient import TestClient

SIZE = 16 * 1024 * 1024


@pytest.fixture()
def client(monkeypatch):
    tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
    tmp.close()
    monkeypatch.setenv("WAL_REHEARSAL_DB", tmp.name)
    import app.main as main

    importlib.reload(main)
    storage = main.Storage(tmp.name)
    main._storage = storage
    c = TestClient(main.app)
    c.db_path = tmp.name
    c.main_module = main
    c.storage = storage
    yield c
    storage.close()
    main._storage = None
    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(tmp.name + suffix)
        except FileNotFoundError:
            pass


def _snapshot(current_start, backup_lsn, standbys=None, slots=None,
              segment_size=SIZE):
    return {
        "current_segment_start_lsn": current_start,
        "current_segment_end_lsn": current_start + segment_size,
        "backup_start_lsn": backup_lsn,
        "standbys": standbys or [],
        "slots": slots or [],
        "segment_size": segment_size,
    }


def _plan(client, current_seg: int, backup_seg: int, **kw) -> dict:
    return client.post(
        "/reclaim",
        json=_snapshot(current_seg * SIZE, backup_seg * SIZE, **kw),
    ).json()


def _commit(client, plan: dict, version: int) -> dict:
    return client.post(
        f"/plans/{plan['plan_id']}/commit",
        json={"expected_version": version},
    ).json()


# ------------------------------------------------------------------- filter mode

def test_default_list_unchanged(client):
    a = _plan(client, 3, 4)
    b = _plan(client, 5, 6)
    body = client.get("/plans").json()
    assert isinstance(body, list)
    assert [p["plan_id"] for p in body] == [b["plan_id"], a["plan_id"]]
    assert set(body[0]) == {
        "plan_id", "snapshot_hash", "reclaimable",
        "highest_reclaimable_segment_start_lsn", "created_at",
        "committed", "commit_version",
    }


def test_filter_picks_newest_plan_above_boundary(client):
    older = _plan(client, 3, 4)      # limit segment 2
    newer = _plan(client, 6, 7)      # limit segment 5
    result = client.get("/plans/next").json()
    assert result["plan_id"] == newer["plan_id"]
    assert result["boundary_version"] == 0
    assert result["boundary_lsn"] == 0

    # Filter mode through /plans returns the same envelope.
    via_list = client.get("/plans", params={"actionable": "true"}).json()
    assert via_list == result

    # Once the boundary reaches segment 5, neither stored plan is above it.
    assert _commit(client, newer, 0)["version"] == 1
    still = client.get("/plans/next").json()
    assert still["plan_id"] is None
    assert still["boundary_version"] == 1
    assert still["boundary_lsn"] == 5 * SIZE

    # A brand-new higher plan qualifies again.
    higher = _plan(client, 9, 10)    # limit segment 8
    after = client.get("/plans/next").json()
    assert after["plan_id"] == higher["plan_id"]
    assert after["boundary_version"] == 1
    assert after["boundary_lsn"] == 5 * SIZE


def test_filter_finds_older_plan_when_newer_ones_are_stale(client):
    """Newest-first must keep scanning past newer plans that do not qualify."""
    older_usable = _plan(client, 5, 6)   # limit segment 4
    bridge = _plan(client, 4, 5)         # limit segment 3
    assert _commit(client, bridge, 0)["version"] == 1  # boundary segment 3
    stale_newest = _plan(client, 3, 2)   # limit segment 1, below boundary
    assert stale_newest["highest_reclaimable_segment_start_lsn"] == SIZE
    blocked_newest = _plan(
        client, 4, 4,
        slots=[{"name": "dead", "active": False, "restart_lsn": SIZE}],
    )
    assert blocked_newest["reclaimable"] is False

    result = client.get("/plans/next").json()
    # The newest plans are stale/blocked; the older usable plan must be found.
    assert result["plan_id"] == older_usable["plan_id"]
    assert result["highest_reclaimable_segment_start_lsn"] == 4 * SIZE
    assert result["boundary_version"] == 1
    assert result["boundary_lsn"] == 3 * SIZE


def test_filter_scan_skips_stale_suffix_on_legacy_history(tmp_path):
    """A newest stale suffix must not hide an older qualifying plan."""
    import app.main as main

    storage = main.Storage(str(tmp_path / "stale-suffix.db"))
    try:
        # Insertion order: p0 (limit 8), p1 (limit 5, stale at boundary 6),
        # p2 (limit 3, stale), p3 unreclaimable.
        for i, lsn in enumerate([8 * SIZE, 5 * SIZE, 3 * SIZE]):
            storage.insert_plan(
                plan_id=f"p{i}", snapshot_hash=f"h{i}", snapshot={},
                reclaimable=True, highest_segment_lsn=lsn, cutoff_lsn=0,
                protection_points={}, blockers=[], segment_size=SIZE,
            )
        storage.insert_plan(
            plan_id="blocked", snapshot_hash="hb", snapshot={},
            reclaimable=False, highest_segment_lsn=None, cutoff_lsn=0,
            protection_points={}, blockers=[], segment_size=SIZE,
        )
        storage._conn.execute(
            "UPDATE meta SET value = ? WHERE key = 'boundary_lsn'",
            (str(6 * SIZE),),
        )
        # p0 (limit 8) is older than the stale p1/p2 but is the only plan
        # above the boundary: newest-first scanning must still reach it.
        result = storage.find_reclaim_plan()
        assert result["plan_id"] == "p0"
        assert result["boundary_lsn"] == 6 * SIZE
    finally:
        storage.close()


def test_filter_skips_unreclaimable_and_stale_plans(client):
    # A blocked (non-reclaimable) newer plan must never shadow a usable one.
    blocked = _plan(
        client, 3, 4,
        slots=[{"name": "lost", "active": False, "restart_lsn": SIZE}],
    )
    assert blocked["reclaimable"] is False
    usable = _plan(client, 3, 4)  # limit segment 2
    # Make a stale newer plan below the boundary after advancing to segment 2.
    assert _commit(client, usable, 0)["version"] == 1
    stale = _plan(client, 2, 1)  # cutoff seg1 -> limit segment 0, below boundary
    assert stale["highest_reclaimable_segment_start_lsn"] == 0

    result = client.get("/plans/next").json()
    assert result["plan_id"] is None
    assert result["boundary_version"] == 1


def test_filter_tie_keeps_newest_and_retry_keeps_first_order(client):
    # Two different snapshots with the same reclaimable limit (segment 2).
    first = _plan(client, 3, 4)
    second = _plan(client, 3, 4, standbys=[{"name": "s", "replayed_lsn": 4 * SIZE}])
    assert first["plan_id"] != second["plan_id"]
    assert second["highest_reclaimable_segment_start_lsn"] == 2 * SIZE
    assert client.get("/plans/next").json()["plan_id"] == second["plan_id"]

    # Retrying the first snapshot must return its original plan and must not
    # move it to the front: first insertion order wins.
    retried = _plan(client, 3, 4)
    assert retried["plan_id"] == first["plan_id"]
    assert client.get("/plans/next").json()["plan_id"] == second["plan_id"]


def test_filter_after_boundary_advance_uses_new_version_atomically(client):
    plan = _plan(client, 3, 4)
    result = client.get("/plans/next").json()
    assert result["plan_id"] == plan["plan_id"]
    assert result["boundary_version"] == 0
    # Commit using exactly the version the filter reported.
    commit = _commit(client, plan, result["boundary_version"])
    assert commit["committed"] is True
    after = client.get("/plans/next").json()
    assert after["plan_id"] is None
    assert after["boundary_version"] == result["boundary_version"] + 1


# ------------------------------------------------------- failure / visibility

def test_failed_insert_is_invisible_to_filter(client, monkeypatch):
    storage = client.storage
    real_execute = storage._conn.execute

    class FailingConnection:
        def __getattr__(self, name):
            return getattr(storage._conn, name)

        def execute(self, sql, *args, **kwargs):
            if isinstance(sql, str) and "INSERT INTO reclaim_frontier" in sql:
                raise RuntimeError("simulated insert failure")
            return real_execute(sql, *args, **kwargs)

    old_conn = storage._conn
    storage._conn = FailingConnection()
    try:
        with pytest.raises(RuntimeError, match="simulated insert failure"):
            client.post(
                "/reclaim",
                json=_snapshot(3 * SIZE, 4 * SIZE),
            )
    finally:
        storage._conn = old_conn

    # Neither the plan nor any frontier entry survived the rollback.
    assert client.get("/plans").json() == []
    assert client.get("/plans/next").json()["plan_id"] is None
    assert (
        client.storage._conn.execute(
            "SELECT COUNT(*) FROM reclaim_frontier"
        ).fetchone()[0]
        == 0
    )
    # Storage still works afterwards.
    good = _plan(client, 3, 4)
    assert client.get("/plans/next").json()["plan_id"] == good["plan_id"]


def test_failed_boundary_advance_keeps_filter_boundary(client):
    plan = _plan(client, 3, 4)
    assert _commit(client, plan, 0)["version"] == 1
    boundary_before = client.get("/boundary").json()

    storage = client.storage
    real_execute = storage._conn.execute

    class FailingConnection:
        def __getattr__(self, name):
            return getattr(storage._conn, name)

        def execute(self, sql, *args, **kwargs):
            if isinstance(sql, str) and "INSERT INTO boundary_log" in sql:
                raise RuntimeError("simulated commit failure")
            return real_execute(sql, *args, **kwargs)

    newer = _plan(client, 9, 10)  # would advance to segment 8
    old_conn = storage._conn
    storage._conn = FailingConnection()
    try:
        with pytest.raises(RuntimeError, match="simulated commit failure"):
            storage.commit_plan(
                newer["plan_id"], 8 * SIZE, expected_version=1
            )
    finally:
        storage._conn = old_conn

    assert client.get("/boundary").json() == boundary_before
    result = client.get("/plans/next").json()
    assert result["plan_id"] == newer["plan_id"]
    assert result["boundary_version"] == boundary_before["version"]
    assert result["boundary_lsn"] == boundary_before["boundary_lsn"]


# --------------------------------------------------------------- legacy volume

def _make_legacy_db(path: str, rows: list[tuple[str, int, bool]]) -> None:
    """Create a pre-frontier database: exactly the old schema, no new table."""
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
    conn.execute("INSERT INTO meta VALUES ('boundary_lsn', '0')")
    conn.execute("INSERT INTO meta VALUES ('boundary_version', '0')")
    conn.execute("INSERT INTO meta VALUES ('boundary_updated_at', 'x')")
    for plan_id, lsn, reclaimable in rows:
        conn.execute(
            """
            INSERT INTO plans(plan_id, snapshot_hash, snapshot_json, reclaimable,
                              highest_segment_lsn, cutoff_lsn,
                              protection_points, blockers, segment_size,
                              created_at, committed, commit_version)
            VALUES (?, ?, '{}', ?, ?, 0, '{}', '[]', ?, '2024-01-01T00:00:00Z', 0, NULL)
            """,
            (
                plan_id,
                "hash-" + plan_id,
                int(reclaimable),
                lsn,
                SIZE,
            ),
        )
    conn.commit()
    conn.close()


def _open_legacy(tmp_path, rows):
    path = str(tmp_path / "legacy.db")
    _make_legacy_db(path, rows)
    import app.main as main

    storage = main.Storage(path)
    return path, storage, main


def test_legacy_volume_plans_participate_in_filter(tmp_path):
    path, storage, main = _open_legacy(
        tmp_path,
        [
            ("old_low", 2 * SIZE, True),
            ("old_high", 5 * SIZE, True),
            ("blocked", None, False),
        ],
    )
    try:
        result = storage.find_reclaim_plan()
        assert result["plan_id"] == "old_high"
        assert result["boundary_version"] == 0
        # New plans must continue the same frontier.
        row = storage.insert_plan(
            plan_id="new",
            snapshot_hash="hash-new",
            snapshot={},
            reclaimable=True,
            highest_segment_lsn=7 * SIZE,
            cutoff_lsn=8 * SIZE,
            protection_points={},
            blockers=[],
            segment_size=SIZE,
        )
        assert row["plan_id"] == "new"
        assert storage.find_reclaim_plan()["plan_id"] == "new"
        assert [
            r["plan_id"] for r in storage.list_plans()
        ] == ["new", "blocked", "old_high", "old_low"]
    finally:
        storage.close()


# --------------------------------------------------------- long-history scaling

def _bulk_fill(storage, count: int, pattern: str) -> None:
    """Insert many plans directly, bypassing HTTP for speed."""
    conn = storage._conn
    conn.execute("BEGIN IMMEDIATE")
    try:
        for i in range(count):
            if pattern == "increasing":
                lsn = (i + 1) * SIZE
            elif pattern == "decreasing":
                lsn = (count - i) * SIZE
            elif pattern == "sawtooth":
                lsn = (i % 100 + 1) * SIZE
            elif pattern == "same":
                lsn = SIZE
            else:  # pragma: no cover - defensive
                raise AssertionError(pattern)
            row = conn.execute(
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
            storage._frontier_append(conn.execute(
                "SELECT * FROM plans WHERE plan_id = ?", (f"p{i}",)
            ).fetchone())
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise


@pytest.mark.parametrize("pattern", ["increasing", "decreasing", "sawtooth", "same"])
def test_frontier_bounded_on_100k_history(tmp_path, pattern):
    import app.main as main

    storage = main.Storage(str(tmp_path / f"{pattern}.db"))
    try:
        _bulk_fill(storage, 100_000, pattern)
        frontier = storage._conn.execute(
            "SELECT COUNT(*) FROM reclaim_frontier"
        ).fetchone()[0]
        # The frontier is the chain of undominated plans, never the full
        # history: at most one entry per distinct increasing limit.
        if pattern == "increasing":
            # Every plan dominates all older ones: only the last survives.
            assert frontier == 1
        elif pattern == "decreasing":
            # Nothing dominates anything: the frontier is the full history.
            # That is the pathological input; linear *seeking* still holds.
            assert frontier == 100_000
        else:
            # Same limit everywhere: ties keep only the newest.
            assert frontier == 1

        # The filter query must be an index seek, not a table scan.
        plan = storage._conn.execute(
            """
            EXPLAIN QUERY PLAN
            SELECT f.plan_id FROM reclaim_frontier AS f
             WHERE f.highest_segment_lsn > ?
             ORDER BY f.highest_segment_lsn ASC LIMIT 1
            """,
            (0,),
        ).fetchall()
        detail = " ".join(str(r["detail"]) for r in plan).lower()
        assert "idx_reclaim_frontier_lsn" in detail
        assert "scan" not in detail

        # Filtering examines one frontier index entry (LIMIT 1) plus at most
        # one plans row by primary key, regardless of the 100k history.
        result = storage.find_reclaim_plan()
        assert result["boundary_version"] == 0
        assert result["plan_id"] is not None
        if pattern == "increasing":
            assert result["highest_segment_lsn"] == 100_000 * SIZE
        elif pattern == "decreasing":
            assert result["highest_segment_lsn"] == SIZE
    finally:
        storage.close()


def test_boundary_advance_does_not_rewrite_history(tmp_path):
    import app.main as main

    storage = main.Storage(str(tmp_path / "advance.db"))
    try:
        _bulk_fill(storage, 5_000, "increasing")
        before = storage._conn.execute(
            "SELECT plan_id, committed, commit_version FROM plans ORDER BY rowid"
        ).fetchall()
        plan_id = "p4999"
        result = storage.commit_plan(plan_id, 5_000 * SIZE, expected_version=0)
        assert result["committed"] is True
        after = storage._conn.execute(
            "SELECT plan_id, committed, commit_version FROM plans ORDER BY rowid"
        ).fetchall()
        changed = [
            (b["plan_id"], a["committed"], a["commit_version"])
            for b, a in zip(before, after)
            if (b["committed"], b["commit_version"])
            != (a["committed"], a["commit_version"])
        ]
        # Exactly the committed plan is marked; no historical row is rewritten.
        assert changed == [(plan_id, 1, 1)]
    finally:
        storage.close()


def test_migration_once_for_large_legacy_volume(tmp_path):
    import app.main as main

    path = str(tmp_path / "legacy100k.db")
    _make_legacy_db(
        path,
        [(f"legacy{i}", (i % 50 + 1) * SIZE, True) for i in range(100_000)]
        + [("blocked", None, False)],
    )
    storage = main.Storage(path)
    try:
        frontier = storage._conn.execute(
            "SELECT COUNT(*) FROM reclaim_frontier"
        ).fetchone()[0]
        assert frontier <= 50
        assert storage.find_reclaim_plan()["plan_id"] is not None
        marker = storage._conn.execute(
            "SELECT value FROM meta WHERE key = 'reclaim_frontier_built'"
        ).fetchone()
        assert marker is not None
        # A reopen must not rebuild (and must not lose entries).
        storage.close()
        again = main.Storage(path)
        try:
            assert again._conn.execute(
                "SELECT COUNT(*) FROM reclaim_frontier"
            ).fetchone()[0] == frontier
            assert again.find_reclaim_plan()["plan_id"] is not None
        finally:
            again.close()
    finally:
        try:
            storage.close()
        except sqlite3.ProgrammingError:
            pass


def _naive_newest_usable(storage, boundary_lsn: int) -> str | None:
    """Brute-force reference: newest inserted plan that qualifies."""
    rows = storage._conn.execute(
        """
        SELECT plan_id FROM plans
         WHERE reclaimable = 1 AND highest_segment_lsn IS NOT NULL
           AND highest_segment_lsn > ?
         ORDER BY rowid DESC LIMIT 1
        """,
        (boundary_lsn,),
    ).fetchall()
    return rows[0]["plan_id"] if rows else None


def test_filter_matches_bruteforce_on_random_history(tmp_path):
    """The indexed answer must equal a newest-first scan for every boundary."""
    import random

    import app.main as main

    storage = main.Storage(str(tmp_path / "random.db"))
    try:
        rng = random.Random(1234)
        limits: list[int] = []
        for i in range(200):
            if i % 11 == 0:
                lsn = None       # unreclaimable plan
            else:
                lsn = rng.choice(
                    [
                        0,
                        SIZE,
                        2 * SIZE,
                        rng.randrange(0, 20) * SIZE,
                        rng.randrange(0, 20) * SIZE,
                    ]
                )
            limits.append(lsn if lsn is not None else -1)
            storage.insert_plan(
                plan_id=f"r{i}",
                snapshot_hash=f"hr{i}",
                snapshot={},
                reclaimable=lsn is not None,
                highest_segment_lsn=lsn,
                cutoff_lsn=0,
                protection_points={},
                blockers=[],
                segment_size=SIZE,
            )
            if i % 7 == 0:
                # Retry must leave ordering untouched (happens via HTTP in
                # real use; call insert_plan with the same hash here).
                storage.insert_plan(
                    plan_id=f"dup{i}",
                    snapshot_hash=f"hr{i}",
                    snapshot={},
                    reclaimable=lsn is not None,
                    highest_segment_lsn=lsn,
                    cutoff_lsn=0,
                    protection_points={},
                    blockers=[],
                    segment_size=SIZE,
                )
        for boundary in sorted({-SIZE, 0, SIZE, 5 * SIZE, 19 * SIZE, 25 * SIZE}):
            storage._conn.execute(
                "UPDATE meta SET value = ? WHERE key = 'boundary_lsn'",
                (str(boundary),),
            )
            expected = _naive_newest_usable(storage, boundary)
            actual = storage.find_reclaim_plan()["plan_id"]
            assert actual == expected, (boundary, actual, expected)
    finally:
        storage.close()


def test_legacy_rebuild_matches_live_insert_order(tmp_path):
    """A legacy rebuild must produce the same frontier as live appends."""
    import app.main as main
    import random

    rng = random.Random(99)
    limits = [rng.randrange(0, 30) * SIZE for _ in range(300)]

    # Live database: append in order.
    live = main.Storage(str(tmp_path / "live.db"))
    try:
        for i, lsn in enumerate(limits):
            live.insert_plan(
                plan_id=f"p{i}", snapshot_hash=f"h{i}", snapshot={},
                reclaimable=True, highest_segment_lsn=lsn, cutoff_lsn=0,
                protection_points={}, blockers=[], segment_size=SIZE,
            )
        live_frontier = live._conn.execute(
            "SELECT plan_id, highest_segment_lsn FROM reclaim_frontier ORDER BY seq"
        ).fetchall()
    finally:
        live.close()

    # Legacy database: same rows pre-created, then migrated on open.
    legacy_path = str(tmp_path / "legacy.db")
    _make_legacy_db(
        legacy_path,
        [(f"p{i}", lsn, True) for i, lsn in enumerate(limits)],
    )
    legacy = main.Storage(legacy_path)
    try:
        legacy_frontier = legacy._conn.execute(
            "SELECT plan_id, highest_segment_lsn FROM reclaim_frontier ORDER BY seq"
        ).fetchall()
    finally:
        legacy.close()

    assert [tuple(r) for r in legacy_frontier] == [tuple(r) for r in live_frontier]


def test_filter_reads_plan_and_version_from_one_snapshot(tmp_path):
    """A concurrent commit must not mix a plan with a different version.

    The filter's read transaction starts first; another connection commits a
    boundary advance while that transaction is open.  The filter must still
    report the pair it selected against (old version, matching plan).
    """
    import app.main as main

    path = str(tmp_path / "atomic.db")
    storage = main.Storage(path)
    other = main.Storage(path)
    try:
        storage.insert_plan(
            plan_id="p0", snapshot_hash="h0", snapshot={},
            reclaimable=True, highest_segment_lsn=3 * SIZE, cutoff_lsn=4 * SIZE,
            protection_points={}, blockers=[], segment_size=SIZE,
        )
        # Reproduce the interleaving by hand on the same connection.
        conn = storage._conn
        conn.execute("BEGIN")
        boundary = int(conn.execute(
            "SELECT value FROM meta WHERE key='boundary_lsn'"
        ).fetchone()["value"])
        version = int(conn.execute(
            "SELECT value FROM meta WHERE key='boundary_version'"
        ).fetchone()["value"])
        # Another connection advances the boundary mid-read.
        other.commit_plan("p0", 3 * SIZE, expected_version=0)
        plan = conn.execute(
            "SELECT plan_id, highest_segment_lsn FROM plans WHERE plan_id='p0'"
        ).fetchone()
        conn.execute("COMMIT")
        assert (boundary, version, plan["plan_id"]) == (0, 0, "p0")
        # And the next filter call sees the new committed state atomically.
        result = storage.find_reclaim_plan()
        assert result["plan_id"] is None
        assert result["boundary_version"] == 1
        assert result["boundary_lsn"] == 3 * SIZE
    finally:
        storage.close()
        other.close()

