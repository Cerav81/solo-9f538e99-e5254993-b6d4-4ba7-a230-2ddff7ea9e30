"""SQLite-backed storage for plans and the durable committed boundary.

Concurrency model
-----------------
SQLite access is wrapped in a process-wide re-entrant lock so the FastAPI
threadpool cannot interleave transactions.  Each commit runs inside a single
``BEGIN IMMEDIATE`` transaction: the expected-version check, the monotonic
boundary check and the update commit together, so a stale commit can never
advance the boundary and a failed write leaves the old boundary untouched.
"""

from __future__ import annotations

import json
import os
import sqlite3
import threading
from datetime import datetime, timezone
from typing import Any

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS plans (
    plan_id              TEXT PRIMARY KEY,
    snapshot_hash        TEXT NOT NULL UNIQUE,
    snapshot_json        TEXT NOT NULL,
    reclaimable          INTEGER NOT NULL,
    highest_segment_lsn  INTEGER,
    cutoff_lsn           INTEGER NOT NULL,
    protection_points    TEXT NOT NULL,
    blockers             TEXT NOT NULL,
    segment_size         INTEGER NOT NULL,
    created_at           TEXT NOT NULL,
    committed            INTEGER NOT NULL DEFAULT 0,
    commit_version       INTEGER
);

CREATE TABLE IF NOT EXISTS boundary_log (
    version      INTEGER PRIMARY KEY AUTOINCREMENT,
    old_lsn      INTEGER NOT NULL,
    new_lsn      INTEGER NOT NULL,
    plan_id      TEXT NOT NULL,
    committed_at TEXT NOT NULL
);

-- Reclaim frontier: reclaimable plans that are not dominated by a *newer*
-- reclaimable plan with an equal-or-higher reclaimable limit.  Only these can
-- ever be the newest actionable plan for some boundary, so the filter never
-- has to look at the (arbitrarily long) history of stale plans.
--
-- Invariant: ordered by ``seq`` ascending, ``highest_segment_lsn`` is strictly
-- decreasing.  Appending a plan with limit L therefore pops the suffix whose
-- limit is <= L (each row is popped at most once over its lifetime), and the
-- answer for a boundary B is the row with the smallest limit > B.
CREATE TABLE IF NOT EXISTS reclaim_frontier (
    seq                 INTEGER PRIMARY KEY AUTOINCREMENT,
    plan_id             TEXT NOT NULL,
    snapshot_hash       TEXT NOT NULL,
    highest_segment_lsn INTEGER NOT NULL,
    segment_size        INTEGER NOT NULL,
    created_at          TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_reclaim_frontier_lsn
    ON reclaim_frontier(highest_segment_lsn);
"""


def _utcnow() -> str:
    return datetime.now(timezone.utc).isoformat()


class StaleVersionError(Exception):
    """The expected_version no longer matches the current boundary version."""


class BoundaryRegressionError(Exception):
    """A commit tried to move the boundary below its current value."""


class PlanNotFoundError(Exception):
    pass


class Storage:
    def __init__(self, db_path: str):
        self.db_path = db_path
        self._lock = threading.RLock()
        if db_path != ":memory:":
            os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
        self._conn = sqlite3.connect(
            db_path,
            check_same_thread=False,
            isolation_level=None,  # explicit transaction control
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.executescript(_SCHEMA)
        self._bootstrap_boundary()
        self._ensure_reclaim_frontier()

    def _bootstrap_boundary(self) -> None:
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM meta WHERE key = 'boundary_lsn'"
            ).fetchone()
            if row is None:
                self._conn.execute(
                    "INSERT INTO meta(key, value) VALUES ('boundary_lsn', '0')"
                )
            row = self._conn.execute(
                "SELECT value FROM meta WHERE key = 'boundary_version'"
            ).fetchone()
            if row is None:
                self._conn.execute(
                    "INSERT INTO meta(key, value) VALUES ('boundary_version', '0')"
                )
            row = self._conn.execute(
                "SELECT value FROM meta WHERE key = 'boundary_updated_at'"
            ).fetchone()
            if row is None:
                self._conn.execute(
                    "INSERT INTO meta(key, value) VALUES (?, ?)",
                    ("boundary_updated_at", _utcnow()),
                )

    # ------------------------------------------------------------------ plans

    # --------------------------------------------------------- reclaim frontier

    def _ensure_reclaim_frontier(self) -> None:
        """Populate the frontier index for a brand-new or legacy database.

        Legacy volumes predate ``reclaim_frontier`` and may already hold an
        arbitrary history (including 100k+ plans), so this is a one-off
        migration at startup – never part of serving a filter request.  A
        ``meta`` marker makes it run at most once per database.

        The rebuild replays exactly the same append rule used live, in rowid
        (= first-insertion) order, using a monotonic stack.  That makes legacy
        plans indistinguishable from plans indexed live: same tie-breaking
        (newest wins), same invariant (strictly decreasing limits).  Time and
        memory are O(number of plans) for the one-time migration.
        """
        with self._lock:
            if self._conn.execute(
                "SELECT 1 FROM meta WHERE key = 'reclaim_frontier_built'"
            ).fetchone():
                return
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                # Re-check inside the write transaction: another process may
                # have completed the migration while we waited for the lock.
                if self._conn.execute(
                    "SELECT 1 FROM meta WHERE key = 'reclaim_frontier_built'"
                ).fetchone():
                    self._conn.execute("COMMIT")
                    return
                rows = self._conn.execute(
                    """
                    SELECT plan_id, snapshot_hash, highest_segment_lsn,
                           segment_size, created_at
                      FROM plans
                     WHERE reclaimable = 1 AND highest_segment_lsn IS NOT NULL
                     ORDER BY rowid ASC
                    """
                ).fetchall()
                # Suffix-maxima stack, in insertion order, strictly decreasing.
                stack: list[tuple] = []
                for row in rows:
                    lsn = row["highest_segment_lsn"]
                    while stack and stack[-1][2] <= lsn:
                        stack.pop()
                    stack.append(
                        (
                            row["plan_id"],
                            row["snapshot_hash"],
                            lsn,
                            row["segment_size"],
                            row["created_at"],
                        )
                    )
                self._conn.execute("DELETE FROM reclaim_frontier")
                self._conn.executemany(
                    """
                    INSERT INTO reclaim_frontier(plan_id, snapshot_hash,
                                                 highest_segment_lsn,
                                                 segment_size, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    stack,
                )
                self._conn.execute(
                    "INSERT INTO meta(key, value) VALUES (?, ?)",
                    ("reclaim_frontier_built", _utcnow()),
                )
                self._conn.execute("COMMIT")
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def _frontier_append(self, row: sqlite3.Row) -> None:
        """Index one newly inserted, reclaimable plan.

        Rows are ordered by ``seq`` with a strictly decreasing limit.  The new
        row supersedes every *older* row whose limit is <= its own; those are
        deleted in one range operation, so the work per insert is proportional
        to the rows it actually removes (each row is removed at most once).
        Ties keep the newer plan, matching "newest first".
        """
        lsn = row["highest_segment_lsn"]
        self._conn.execute(
            "DELETE FROM reclaim_frontier WHERE highest_segment_lsn <= ?", (lsn,)
        )
        self._conn.execute(
            """
            INSERT INTO reclaim_frontier(plan_id, snapshot_hash,
                                         highest_segment_lsn, segment_size,
                                         created_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                row["plan_id"],
                row["snapshot_hash"],
                lsn,
                row["segment_size"],
                row["created_at"],
            ),
        )

    def find_reclaim_plan(self) -> dict[str, Any]:
        """Newest reclaimable plan whose limit is above the current boundary.

        Returns a dictionary that always carries ``plan_id`` (``None`` when no
        plan qualifies), the ``boundary_lsn`` and ``boundary_version`` the
        filter ran against, and – when a plan matched – its summary fields.
        Boundary and plan are read inside one read transaction, so a plan id
        and a boundary version can never come from different committed states
        (e.g. a plan selected with an old boundary but reported with a newer
        version, or vice versa).

        Only plans durably inserted by ``insert_plan`` are candidates: a plan
        that failed to insert is in neither ``plans`` nor ``reclaim_frontier``.

        Cost is independent of total history: one B-tree seek on
        ``idx_reclaim_frontier_lsn`` (depth, i.e. logarithmic in index size,
        not a scan) plus at most one plan lookup by primary key.  The frontier
        holds only undominated plans, so it never carries the long run of
        stale plans that a newer plan has already made useless.
        """
        with self._lock:
            self._conn.execute("BEGIN")
            try:
                boundary_lsn = int(
                    self._conn.execute(
                        "SELECT value FROM meta WHERE key = 'boundary_lsn'"
                    ).fetchone()["value"]
                )
                version = self._read_version()
                row = self._conn.execute(
                    """
                    SELECT f.plan_id
                      FROM reclaim_frontier AS f
                     WHERE f.highest_segment_lsn > ?
                     ORDER BY f.highest_segment_lsn ASC
                     LIMIT 1
                    """,
                    (boundary_lsn,),
                ).fetchone()
                plan = None
                if row is not None:
                    # Re-read the plan row so the filter can never return an
                    # id that is not fully persisted.  Only the summary
                    # columns are read, never the large snapshot payload.
                    plan = self._conn.execute(
                        """
                        SELECT plan_id, snapshot_hash, highest_segment_lsn,
                               segment_size, created_at, committed,
                               commit_version
                          FROM plans WHERE plan_id = ?
                        """,
                        (row["plan_id"],),
                    ).fetchone()
                result: dict[str, Any] = {
                    "plan_id": None,
                    "boundary_lsn": boundary_lsn,
                    "boundary_version": version,
                }
                if plan is not None:
                    result.update(
                        plan_id=plan["plan_id"],
                        snapshot_hash=plan["snapshot_hash"],
                        reclaimable=True,
                        highest_segment_lsn=plan["highest_segment_lsn"],
                        segment_size=plan["segment_size"],
                        created_at=plan["created_at"],
                        committed=bool(plan["committed"]),
                        commit_version=plan["commit_version"],
                    )
                self._conn.execute("COMMIT")
                return result
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def _read_version(self) -> int:
        return int(
            self._conn.execute(
                "SELECT value FROM meta WHERE key = 'boundary_version'"
            ).fetchone()["value"]
        )

    def get_plan_by_hash(self, snapshot_hash: str) -> sqlite3.Row | None:
        with self._lock:
            return self._conn.execute(
                "SELECT * FROM plans WHERE snapshot_hash = ?", (snapshot_hash,)
            ).fetchone()

    def get_plan(self, plan_id: str) -> sqlite3.Row:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM plans WHERE plan_id = ?", (plan_id,)
            ).fetchone()
            if row is None:
                raise PlanNotFoundError(plan_id)
            return row

    def insert_plan(
        self,
        plan_id: str,
        snapshot_hash: str,
        snapshot: dict[str, Any],
        reclaimable: bool,
        highest_segment_lsn: int | None,
        cutoff_lsn: int,
        protection_points: dict[str, str],
        blockers: list[dict[str, str]],
        segment_size: int,
    ) -> sqlite3.Row:
        """Persist a new plan; if the snapshot was seen before, return the old one.

        The UNIQUE constraint on snapshot_hash makes same-snapshot retries
        idempotent even under concurrent requests.  A retry returns the
        originally inserted row untouched: it neither creates a duplicate plan
        nor refreshes the plan's position in the reclaim frontier (first
        insert wins, both for the plan id and for ordering).

        Plan row and frontier entry are written in one transaction, so an
        insert that fails for any reason leaves neither behind: a plan that
        failed to persist is never visible to the filter.
        """
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                existing = self.get_plan_by_hash(snapshot_hash)
                if existing is not None:
                    # Same canonical snapshot: first insert wins unchanged.
                    self._conn.execute("COMMIT")
                    return existing
                try:
                    cursor = self._conn.execute(
                        """
                        INSERT INTO plans(plan_id, snapshot_hash, snapshot_json,
                                          reclaimable, highest_segment_lsn, cutoff_lsn,
                                          protection_points, blockers, segment_size,
                                          created_at, committed, commit_version)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, NULL)
                        """,
                        (
                            plan_id,
                            snapshot_hash,
                            json.dumps(snapshot, sort_keys=True),
                            int(reclaimable),
                            highest_segment_lsn,
                            cutoff_lsn,
                            json.dumps(protection_points, sort_keys=True),
                            json.dumps(blockers),
                            segment_size,
                            _utcnow(),
                        ),
                    )
                except sqlite3.IntegrityError:
                    # A concurrent writer stored this snapshot first (another
                    # process, e.g. two containers on the same volume).  Its
                    # plan and its frontier position win, exactly like a
                    # same-process retry.
                    self._conn.execute("ROLLBACK")
                    return self.get_plan_by_hash(snapshot_hash)  # type: ignore[return-value]
                if cursor.rowcount == 1:
                    row = self.get_plan(plan_id)
                    if reclaimable and highest_segment_lsn is not None:
                        self._frontier_append(row)
                    self._conn.execute("COMMIT")
                    return row
                # Defensive: treat a missed insert like a lost race.
                existing = self.get_plan_by_hash(snapshot_hash)
                self._conn.execute("COMMIT")
                return existing  # type: ignore[return-value]
            except Exception:
                self._conn.execute("ROLLBACK")
                raise

    def list_plans(self, limit: int = 100) -> list[sqlite3.Row]:
        with self._lock:
            return list(
                self._conn.execute(
                    "SELECT * FROM plans ORDER BY rowid DESC LIMIT ?", (limit,)
                ).fetchall()
            )

    # --------------------------------------------------------------- boundary

    def get_boundary(self) -> dict[str, Any]:
        with self._lock:
            lsn = int(
                self._conn.execute(
                    "SELECT value FROM meta WHERE key = 'boundary_lsn'"
                ).fetchone()["value"]
            )
            version = int(
                self._conn.execute(
                    "SELECT value FROM meta WHERE key = 'boundary_version'"
                ).fetchone()["value"]
            )
            updated_at = self._conn.execute(
                "SELECT value FROM meta WHERE key = 'boundary_updated_at'"
            ).fetchone()["value"]
            return {
                "boundary_lsn": lsn,
                "version": version,
                "updated_at": updated_at,
            }

    def commit_plan(
        self,
        plan_id: str,
        proposed_lsn: int | None,
        expected_version: int,
    ) -> dict[str, Any]:
        """Atomically advance the boundary according to a computed plan.

        Returns the resulting boundary state.  Raises StaleVersionError when
        the caller's expected_version is out of date, BoundaryRegressionError
        when the plan would move the boundary backwards.  Any SQLite failure
        rolls the transaction back and the previous boundary survives.
        """
        with self._lock:
            plan = self.get_plan(plan_id)
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                state = self.get_boundary()
                current_lsn = state["boundary_lsn"]
                current_version = state["version"]

                if expected_version != current_version:
                    raise StaleVersionError(
                        f"expected_version={expected_version} != "
                        f"current_version={current_version}"
                    )

                # Nothing reclaimable in this snapshot, or the proposal does
                # not pass the current boundary: keep the old boundary.
                if proposed_lsn is None or proposed_lsn <= current_lsn:
                    self._conn.execute("COMMIT")
                    return {
                        "committed": False,
                        "no_op": True,
                        "version": current_version,
                        "boundary_lsn": current_lsn,
                        "reason": (
                            "plan proposes no boundary advance "
                            "(no reclaimable segment or boundary cannot regress)"
                        ),
                    }

                new_version = current_version + 1
                now = _utcnow()
                self._conn.execute(
                    "UPDATE meta SET value = ? WHERE key = 'boundary_lsn'",
                    (str(proposed_lsn),),
                )
                self._conn.execute(
                    "UPDATE meta SET value = ? WHERE key = 'boundary_version'",
                    (str(new_version),),
                )
                self._conn.execute(
                    "UPDATE meta SET value = ? WHERE key = 'boundary_updated_at'",
                    (now,),
                )
                self._conn.execute(
                    """
                    INSERT INTO boundary_log(version, old_lsn, new_lsn,
                                             plan_id, committed_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (new_version, current_lsn, proposed_lsn, plan_id, now),
                )
                self._conn.execute(
                    "UPDATE plans SET committed = 1, commit_version = ? "
                    "WHERE plan_id = ?",
                    (new_version, plan_id),
                )
                self._conn.execute("COMMIT")
                return {
                    "committed": True,
                    "no_op": False,
                    "version": new_version,
                    "boundary_lsn": proposed_lsn,
                    "reason": None,
                }
            except StaleVersionError:
                self._conn.execute("ROLLBACK")
                raise
            except BoundaryRegressionError:
                self._conn.execute("ROLLBACK")
                raise
            except Exception:
                # Any write failure: roll back so the old boundary is retained.
                self._conn.execute("ROLLBACK")
                raise

    def boundary_log(self, limit: int = 50) -> list[sqlite3.Row]:
        with self._lock:
            return list(
                self._conn.execute(
                    "SELECT * FROM boundary_log ORDER BY version DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            )

    def close(self) -> None:
        with self._lock:
            self._conn.close()
