"""SQLite storage and replay/export engine for the cold-store replica drill.

The whole application is deliberately single-writer: one process, one SQLite
connection, one re-entrant lock.  Replay, ingest, export creation and export
pagination all take the same lock, so every transaction is serialised while
still being short (an export page is a keyset query, never a materialised
copy).  A replay therefore never waits for an export "session" to finish.
"""

from __future__ import annotations

import os
import sqlite3
import threading
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS oplog (
    seq          INTEGER PRIMARY KEY AUTOINCREMENT,
    op           TEXT NOT NULL CHECK (op IN ('insert', 'delete')),
    reading_id   INTEGER NOT NULL,
    point        TEXT,
    value        REAL,
    committed_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS readings (
    id           INTEGER PRIMARY KEY,
    point        TEXT NOT NULL,
    value        REAL NOT NULL,
    status       TEXT NOT NULL CHECK (status IN ('active', 'deleted')),
    inserted_seq INTEGER NOT NULL,
    last_seq     INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_readings_point  ON readings(point, id);
CREATE INDEX IF NOT EXISTS idx_readings_status ON readings(status);

CREATE TABLE IF NOT EXISTS exports (
    id             TEXT PRIMARY KEY,
    point          TEXT NOT NULL,
    created_seq    INTEGER NOT NULL UNIQUE,
    created_at     TEXT NOT NULL,
    as_of_seq      INTEGER NOT NULL,
    status         TEXT NOT NULL CHECK (status IN ('active', 'revoked')),
    revoked_at     TEXT,
    revoked_reason TEXT
);

CREATE TABLE IF NOT EXISTS export_pins (
    export_id  TEXT NOT NULL REFERENCES exports(id) ON DELETE CASCADE,
    reading_id INTEGER NOT NULL REFERENCES readings(id),
    PRIMARY KEY (export_id, reading_id)
);
CREATE INDEX IF NOT EXISTS idx_pins_reading ON export_pins(reading_id);

-- Two-phase leadership switch: /leadership/prepare stages the new primary's
-- term, the last seq both logs share (0 when they share nothing) and the new
-- primary's log tail.  /leadership/commit either promotes it atomically or
-- rolls the whole attempt back.
CREATE TABLE IF NOT EXISTS leadership_stage (
    id         INTEGER PRIMARY KEY CHECK (id = 1),
    term       INTEGER NOT NULL,
    common_seq INTEGER NOT NULL,
    staged_at  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS leadership_stage_ops (
    seq        INTEGER PRIMARY KEY AUTOINCREMENT,
    op         TEXT NOT NULL CHECK (op IN ('insert', 'delete')),
    reading_id INTEGER NOT NULL,
    point      TEXT,
    value      REAL
);
"""


class StoreError(Exception):
    """Base class for expected engine errors."""


class IngestValidationError(StoreError):
    pass


class StaleTermError(StoreError):
    """An ingest whose term does not match the replica's current term."""

    def __init__(self, submitted: int, current: int) -> None:
        super().__init__(
            f"term {submitted} does not match the current term {current}; "
            "only the current term is accepted"
        )
        self.submitted_term = submitted
        self.current_term = current


class LeadershipConflict(StoreError):
    """A leadership commit that fails one of the guarded preconditions."""

    def __init__(self, code: str, message: str) -> None:
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message


class ReplayFailure(StoreError):
    def __init__(self, seq: int, message: str) -> None:
        super().__init__(f"replay failed at seq {seq}: {message}")
        self.seq = seq
        self.message = message


class ExportNotFound(StoreError):
    pass


class ExportRevoked(StoreError):
    def __init__(self, export_id: str, revoked_at: str | None, reason: str | None) -> None:
        super().__init__(f"export {export_id} was revoked")
        self.export_id = export_id
        self.revoked_at = revoked_at
        self.reason = reason


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


class Store:
    """Replica state, replay log, and export snapshot bookkeeping."""

    def __init__(self, db_path: str | os.PathLike[str], retention_limit: int = 2) -> None:
        if retention_limit < 0:
            raise ValueError("retention_limit must be >= 0")
        self.db_path = str(db_path)
        self.retention_limit = int(retention_limit)
        if self.db_path != ":memory:":
            Path(self.db_path).expanduser().resolve().parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self.conn = sqlite3.connect(
            self.db_path,
            isolation_level=None,          # explicit BEGIN/COMMIT
            check_same_thread=False,
            timeout=5.0,
        )
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA foreign_keys = ON")
        self.conn.execute("PRAGMA busy_timeout = 5000")
        if self.db_path != ":memory:":
            self.conn.execute("PRAGMA journal_mode = WAL")
            self.conn.execute("PRAGMA synchronous = NORMAL")
        with self._lock:
            self.conn.executescript(SCHEMA)
            self.conn.execute("INSERT OR IGNORE INTO meta(key, value) VALUES('applied_seq', '0')")
            self.conn.execute("INSERT OR IGNORE INTO meta(key, value) VALUES('term', '0')")

    # ------------------------------------------------------------------ utils

    def close(self) -> None:
        with self._lock:
            self.conn.close()

    @contextmanager
    def _tx(self):
        with self._lock:
            self.conn.execute("BEGIN IMMEDIATE")
            cur = self.conn.cursor()
            try:
                yield cur
            except BaseException:
                self.conn.execute("ROLLBACK")
                raise
            else:
                self.conn.execute("COMMIT")
            finally:
                cur.close()

    def _applied_seq(self, cur: sqlite3.Cursor) -> int:
        row = cur.execute("SELECT value FROM meta WHERE key = 'applied_seq'").fetchone()
        return int(row["value"]) if row else 0

    def _current_term(self, cur: sqlite3.Cursor) -> int:
        row = cur.execute("SELECT value FROM meta WHERE key = 'term'").fetchone()
        return int(row["value"]) if row else 0

    def _set_meta(self, cur: sqlite3.Cursor, key: str, value: Any) -> None:
        cur.execute(
            "INSERT INTO meta(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, str(value)),
        )

    def _gc_deleted(self, cur: sqlite3.Cursor) -> None:
        """Drop deleted readings that no active export still needs."""
        cur.execute(
            "DELETE FROM readings "
            "WHERE status = 'deleted' "
            "  AND NOT EXISTS (SELECT 1 FROM export_pins p WHERE p.reading_id = readings.id)"
        )

    # ----------------------------------------------------------------- ingest

    @staticmethod
    def _validate_op(op: dict[str, Any], index: int) -> tuple[str, int, str | None, float | None]:
        """Validate one commit op; returns the normalised (kind, id, point, value)."""
        kind = op.get("op")
        reading_id = op.get("id")
        if kind not in ("insert", "delete"):
            raise IngestValidationError(f"op[{index}]: op must be insert or delete")
        if not isinstance(reading_id, int) or isinstance(reading_id, bool) or reading_id <= 0:
            raise IngestValidationError(f"op[{index}]: id must be a positive integer")
        point = op.get("point")
        value = op.get("value")
        if kind == "insert":
            if not isinstance(point, str) or not point.strip():
                raise IngestValidationError(f"op[{index}]: insert requires a point")
            if not isinstance(value, (int, float)) or isinstance(value, bool):
                raise IngestValidationError(f"op[{index}]: insert requires a numeric value")
        else:
            point = None
            value = None
        return kind, reading_id, point, value

    def ingest(self, ops: Iterable[dict[str, Any]], term: int = 0) -> list[int]:
        """Append primary commits to the replica's replay log, in commit order.

        Ingest does not change the visible state; the replica only moves
        forward when replay applies these rows.  Only the replica's current
        term is accepted: any other term (older late commits, or a term from a
        different primary) is rejected, including after restart, because the
        term is persisted in ``meta``.
        """
        ops = list(ops)
        if not ops:
            raise IngestValidationError("at least one op is required")
        normalised = [self._validate_op(op, index) for index, op in enumerate(ops)]
        now = _now()
        seqs: list[int] = []
        with self._tx() as cur:
            current_term = self._current_term(cur)
            if term != current_term:
                raise StaleTermError(term, current_term)
            for kind, reading_id, point, value in normalised:
                cur.execute(
                    "INSERT INTO oplog(op, reading_id, point, value, committed_at) "
                    "VALUES(?, ?, ?, ?, ?)",
                    (kind, reading_id, point, value, now),
                )
                seqs.append(int(cur.lastrowid))
        return seqs

    # ----------------------------------------------------------------- replay

    def pending_ops(self) -> int:
        with self._lock:
            applied = int(
                self.conn.execute("SELECT value FROM meta WHERE key = 'applied_seq'").fetchone()["value"]
            )
            row = self.conn.execute(
                "SELECT COUNT(*) AS n FROM oplog WHERE seq > ?", (applied,)
            ).fetchone()
            return int(row["n"])

    def replay(self, limit: int | None = None, fail_at_seq: int | None = None) -> dict[str, Any]:
        """Apply committed ops in seq (commit) order inside one transaction.

        A simulated failure at ``fail_at_seq`` (or any invalid op) rolls the
        whole attempt back: visible readings, export snapshots, pins and the
        applied watermark stay exactly as they were before the call.
        """
        with self._tx() as cur:
            applied = self._applied_seq(cur)
            rows = cur.execute(
                "SELECT * FROM oplog WHERE seq > ? ORDER BY seq ASC", (applied,)
            ).fetchall()
            if limit is not None:
                rows = rows[:limit]
            if not rows:
                return {
                    "applied": 0,
                    "applied_seq": applied,
                    "revoked_exports": [],
                }

            revoked: list[dict[str, Any]] = []
            for row in rows:
                if fail_at_seq is not None and row["seq"] >= fail_at_seq:
                    raise ReplayFailure(int(row["seq"]), "simulated failure (fail_at_seq)")
                self._apply_op(cur, row)
                revoked.extend(self._enforce_retention(cur))

            new_applied = int(rows[-1]["seq"])
            self._set_meta(cur, "applied_seq", new_applied)
            self._gc_deleted(cur)

            deduped: dict[str, dict[str, Any]] = {item["export_id"]: item for item in revoked}
            return {
                "applied": len(rows),
                "applied_seq": new_applied,
                "revoked_exports": list(deduped.values()),
            }

    def _apply_op(self, cur: sqlite3.Cursor, row: sqlite3.Row) -> None:
        reading_id = int(row["reading_id"])
        if row["op"] == "insert":
            existing = cur.execute(
                "SELECT status FROM readings WHERE id = ?", (reading_id,)
            ).fetchone()
            if existing is not None:
                raise ReplayFailure(
                    int(row["seq"]), f"insert of reading {reading_id} conflicts with existing row"
                )
            cur.execute(
                "INSERT INTO readings(id, point, value, status, inserted_seq, last_seq) "
                "VALUES(?, ?, ?, 'active', ?, ?)",
                (reading_id, row["point"], float(row["value"]), row["seq"], row["seq"]),
            )
            return

        current = cur.execute(
            "SELECT status FROM readings WHERE id = ?", (reading_id,)
        ).fetchone()
        if current is None:
            raise ReplayFailure(
                int(row["seq"]), f"delete of unknown reading {reading_id}"
            )
        if current["status"] == "deleted":
            # Already retained for exports; a repeated delete is a no-op.
            cur.execute(
                "UPDATE readings SET last_seq = MAX(last_seq, ?) WHERE id = ?",
                (row["seq"], reading_id),
            )
            return

        pinned = cur.execute(
            "SELECT 1 FROM export_pins WHERE reading_id = ? LIMIT 1", (reading_id,)
        ).fetchone()
        if pinned is not None:
            # Still needed by at least one active export: keep a tombstone row
            # so those exports can keep paging their original snapshot.
            cur.execute(
                "UPDATE readings SET status = 'deleted', last_seq = ? WHERE id = ?",
                (row["seq"], reading_id),
            )
        else:
            # No export needs it: delete immediately, no retention pressure.
            cur.execute("DELETE FROM readings WHERE id = ?", (reading_id,))

    def _enforce_retention(self, cur: sqlite3.Cursor) -> list[dict[str, Any]]:
        """Keep at most ``retention_limit`` distinct deleted readings.

        Count is over distinct reading ids, so a deleted reading shared by
        several exports costs one slot.  While over the cap, revoke the
        earliest-created active export that still pins a retained deleted
        reading, repeat until back under the cap (or nothing left to revoke).
        """
        revoked: list[dict[str, Any]] = []
        tried: set[str] = set()
        while True:
            self._gc_deleted(cur)
            retained = int(
                cur.execute(
                    "SELECT COUNT(*) AS n FROM readings WHERE status = 'deleted'"
                ).fetchone()["n"]
            )
            if retained <= self.retention_limit:
                break
            placeholders = ",".join("?" for _ in tried) or "''"
            victim = cur.execute(
                "SELECT e.id, e.point, e.created_seq "
                "FROM exports e "
                "JOIN export_pins p ON p.export_id = e.id "
                "JOIN readings r ON r.id = p.reading_id AND r.status = 'deleted' "
                "WHERE e.status = 'active' AND e.id NOT IN (" + placeholders + ") "
                "GROUP BY e.id "
                "ORDER BY e.created_seq ASC "
                "LIMIT 1",
                tuple(tried),
            ).fetchone()
            if victim is None:
                break
            tried.add(victim["id"])
            info = self._revoke(cur, victim["id"], "retention_limit")
            info["point"] = victim["point"]
            info["created_seq"] = int(victim["created_seq"])
            revoked.append(info)
        return revoked

    def _revoke(self, cur: sqlite3.Cursor, export_id: str, reason: str) -> dict[str, Any]:
        revoked_at = _now()
        cur.execute(
            "UPDATE exports SET status = 'revoked', revoked_at = ?, revoked_reason = ? "
            "WHERE id = ?",
            (revoked_at, reason, export_id),
        )
        cur.execute("DELETE FROM export_pins WHERE export_id = ?", (export_id,))
        self._gc_deleted(cur)
        return {"export_id": export_id, "revoked_at": revoked_at, "reason": reason}

    # --------------------------------------------------- leadership switching

    def prepare_switch(self, term: int, common_seq: int, ops: list[dict[str, Any]]) -> dict[str, Any]:
        """Stage (but do not apply) a leadership-switch proposal.

        Preparation never touches the live log, readings, exports or term: the
        old primary's commits keep being ingested and replayed while the new
        primary's log tail is being prepared.  A newer preparation simply
        replaces the previously staged one.
        """
        if not isinstance(term, int) or isinstance(term, bool) or term < 0:
            raise IngestValidationError("term must be a non-negative integer")
        if not isinstance(common_seq, int) or isinstance(common_seq, bool) or common_seq < 0:
            raise IngestValidationError("common_seq must be a non-negative integer (0 = no shared commit)")
        normalised = [self._validate_op(op, index) for index, op in enumerate(ops)]
        staged_at = _now()
        with self._tx() as cur:
            cur.execute("DELETE FROM leadership_stage_ops")
            cur.execute("DELETE FROM leadership_stage")
            cur.execute(
                "INSERT INTO leadership_stage(id, term, common_seq, staged_at) VALUES(1, ?, ?, ?)",
                (term, common_seq, staged_at),
            )
            for kind, reading_id, point, value in normalised:
                cur.execute(
                    "INSERT INTO leadership_stage_ops(op, reading_id, point, value) "
                    "VALUES(?, ?, ?, ?)",
                    (kind, reading_id, point, value),
                )
            tail_count = len(normalised)
        return {
            "staged": True,
            "term": term,
            "common_seq": common_seq,
            "new_ops": tail_count,
            "staged_at": staged_at,
        }

    def commit_switch(self, term: int) -> dict[str, Any]:
        """Promote the staged proposal, or raise :class:`LeadershipConflict`.

        Conflict cases (the whole attempt rolls back, so log, readings and term
        stay exactly as they were before the call):

        * ``term_changed``       – no proposal staged, or the echoed term no
          longer matches the staged/current term (another preparation or a
          previous successful switch happened first);
        * ``common_seq_not_found`` – a non-zero common seq does not exist in
          the local log (``common_seq = 0`` is always valid);
        * ``watermark_past_common`` – the replay watermark already moved past
          the common seq, so truncating would undo applied commits.
        """
        with self._tx() as cur:
            current_term = self._current_term(cur)
            staged = cur.execute("SELECT * FROM leadership_stage WHERE id = 1").fetchone()
            if staged is None or int(staged["term"]) != term or term != current_term:
                raise LeadershipConflict(
                    "term_changed",
                    f"term changed: submitted {term}, staged "
                    f"{int(staged['term']) if staged is not None else 'none'}, current {current_term}",
                )

            common_seq = int(staged["common_seq"])
            if common_seq != 0:
                exists = cur.execute(
                    "SELECT 1 FROM oplog WHERE seq = ?", (common_seq,)
                ).fetchone()
                if exists is None:
                    raise LeadershipConflict(
                        "common_seq_not_found",
                        f"non-zero common_seq {common_seq} does not exist in the local log",
                    )

            applied = self._applied_seq(cur)
            if applied > common_seq:
                raise LeadershipConflict(
                    "watermark_past_common",
                    f"applied watermark {applied} is already past common_seq {common_seq}",
                )

            old_max = cur.execute("SELECT COALESCE(MAX(seq), 0) AS n FROM oplog").fetchone()["n"]
            # 1. keep the shared prefix (common commit and everything before it)
            cur.execute("DELETE FROM oplog WHERE seq > ?", (common_seq,))
            # 2. reset the AUTOINCREMENT counter to the common seq *before*
            #    inserting the new tail, so its rows are numbered common_seq+1,
            #    common_seq+2, ... and later /ingest rows continue after them.
            #    sqlite_sequence has no PRIMARY KEY constraint, so upsert syntax
            #    is unavailable; rewrite the row directly (and the table itself
            #    only exists once an AUTOINCREMENT table has received a row).
            has_seq_table = cur.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_sequence'"
            ).fetchone()
            if has_seq_table is not None:
                cur.execute("DELETE FROM sqlite_sequence WHERE name = 'oplog'")
                if common_seq:
                    cur.execute(
                        "INSERT INTO sqlite_sequence(name, seq) VALUES('oplog', ?)",
                        (common_seq,),
                    )
            # 3. replace the tail with the new primary's log, numbered contiguously
            now = _now()
            tail_rows = cur.execute(
                "SELECT op, reading_id, point, value FROM leadership_stage_ops ORDER BY seq ASC"
            ).fetchall()
            new_seqs: list[int] = []
            for row in tail_rows:
                cur.execute(
                    "INSERT INTO oplog(op, reading_id, point, value, committed_at) "
                    "VALUES(?, ?, ?, ?, ?)",
                    (row["op"], row["reading_id"], row["point"], row["value"], now),
                )
                new_seqs.append(int(cur.lastrowid))
            new_max = common_seq + len(tail_rows)
            # 4. bump the term and discard the staged proposal
            new_term = current_term + 1
            self._set_meta(cur, "term", new_term)
            cur.execute("DELETE FROM leadership_stage_ops")
            cur.execute("DELETE FROM leadership_stage")

        return {
            "switched": True,
            "previous_term": current_term,
            "term": new_term,
            "common_seq": common_seq,
            "replaced_ops": int(old_max) - common_seq,
            "new_ops": len(tail_rows),
            "new_seqs": new_seqs,
            "next_seq": new_max + 1,
        }

    # ------------------------------------------------------------------- read

    def point_readings(self, point: str, after: int = 0, limit: int = 50) -> dict[str, Any]:
        """Current (post-replay) view for one point; keyset by reading id."""
        with self._lock:
            applied = int(
                self.conn.execute("SELECT value FROM meta WHERE key = 'applied_seq'").fetchone()["value"]
            )
            rows = self.conn.execute(
                "SELECT id, point, value FROM readings "
                "WHERE point = ? AND status = 'active' AND id > ? "
                "ORDER BY id ASC LIMIT ?",
                (point, after, limit + 1),
            ).fetchall()
        has_more = len(rows) > limit
        items = [dict(r) for r in rows[:limit]]
        return {
            "point": point,
            "as_of_seq": applied,
            "items": items,
            "next_after": items[-1]["id"] if has_more else None,
            "has_more": has_more,
        }

    # ---------------------------------------------------------------- exports

    def open_export(self, point: str) -> dict[str, Any]:
        """Pin the ids visible for ``point`` at the applied watermark.

        Only ids are pinned; no reading values are copied.  Pages later join
        back to the retained rows, so a reading deleted afterwards remains
        readable for this export until it is revoked.
        """
        export_id = "exp_" + uuid.uuid4().hex[:12]
        with self._tx() as cur:
            applied = self._applied_seq(cur)
            next_seq = int(
                cur.execute("SELECT COALESCE(MAX(created_seq), 0) + 1 AS n FROM exports").fetchone()["n"]
            )
            created_at = _now()
            cur.execute(
                "INSERT INTO exports(id, point, created_seq, created_at, as_of_seq, status) "
                "VALUES(?, ?, ?, ?, ?, 'active')",
                (export_id, point, next_seq, created_at, applied),
            )
            cur.execute(
                "INSERT INTO export_pins(export_id, reading_id) "
                "SELECT ?, id FROM readings "
                "WHERE point = ? AND status = 'active' AND inserted_seq <= ?",
                (export_id, point, applied),
            )
            pinned = int(
                cur.execute(
                    "SELECT COUNT(*) AS n FROM export_pins WHERE export_id = ?", (export_id,)
                ).fetchone()["n"]
            )
        return {
            "export_id": export_id,
            "point": point,
            "status": "active",
            "as_of_seq": applied,
            "created_at": created_at,
            "created_seq": next_seq,
            "pinned_readings": pinned,
        }

    def _export_row(self, cur: sqlite3.Cursor, export_id: str) -> sqlite3.Row:
        row = cur.execute("SELECT * FROM exports WHERE id = ?", (export_id,)).fetchone()
        if row is None:
            raise ExportNotFound(export_id)
        return row

    def export_meta(self, export_id: str) -> dict[str, Any]:
        with self._lock:
            cur = self.conn.cursor()
            try:
                row = self._export_row(cur, export_id)
                counts = cur.execute(
                    "SELECT COUNT(*) AS total, "
                    "       COALESCE(SUM(CASE WHEN r.status = 'deleted' THEN 1 ELSE 0 END), 0) AS deleted "
                    "FROM export_pins p JOIN readings r ON r.id = p.reading_id "
                    "WHERE p.export_id = ?",
                    (export_id,),
                ).fetchone()
            finally:
                cur.close()
        return {
            "export_id": row["id"],
            "point": row["point"],
            "status": row["status"],
            "as_of_seq": int(row["as_of_seq"]),
            "created_at": row["created_at"],
            "created_seq": int(row["created_seq"]),
            "revoked_at": row["revoked_at"],
            "revoked_reason": row["revoked_reason"],
            "pinned_readings": int(counts["total"]),
            "pinned_deleted_readings": int(counts["deleted"]),
        }

    def export_page(self, export_id: str, after: int = 0, limit: int = 50) -> dict[str, Any]:
        with self._lock:
            cur = self.conn.cursor()
            try:
                row = self._export_row(cur, export_id)
                if row["status"] != "active":
                    raise ExportRevoked(export_id, row["revoked_at"], row["revoked_reason"])
                rows = cur.execute(
                    "SELECT r.id, r.point, r.value, r.status "
                    "FROM export_pins p JOIN readings r ON r.id = p.reading_id "
                    "WHERE p.export_id = ? AND r.id > ? "
                    "ORDER BY r.id ASC LIMIT ?",
                    (export_id, after, limit + 1),
                ).fetchall()
            finally:
                cur.close()

        has_more = len(rows) > limit
        page = rows[:limit]
        items = [
            {
                "id": int(r["id"]),
                "point": r["point"],
                "value": float(r["value"]),
                "presently_deleted": r["status"] == "deleted",
            }
            for r in page
        ]
        return {
            "export_id": export_id,
            "point": row["point"],
            "status": "active",
            "as_of_seq": int(row["as_of_seq"]),
            "items": items,
            "next_after": items[-1]["id"] if has_more else None,
            "has_more": has_more,
        }

    # ------------------------------------------------------------------ state

    def state(self) -> dict[str, Any]:
        with self._lock:
            applied = int(
                self.conn.execute("SELECT value FROM meta WHERE key = 'applied_seq'").fetchone()["value"]
            )
            pending = int(
                self.conn.execute("SELECT COUNT(*) AS n FROM oplog WHERE seq > ?", (applied,)).fetchone()["n"]
            )
            deleted = self.conn.execute(
                "SELECT id, point, value FROM readings WHERE status = 'deleted' ORDER BY id"
            ).fetchall()
            retained = []
            for d in deleted:
                pins = self.conn.execute(
                    "SELECT export_id FROM export_pins WHERE reading_id = ? ORDER BY export_id",
                    (d["id"],),
                ).fetchall()
                retained.append(
                    {
                        "id": int(d["id"]),
                        "point": d["point"],
                        "value": float(d["value"]),
                        "pinned_by": [p["export_id"] for p in pins],
                    }
                )
            exports = [
                dict(r)
                for r in self.conn.execute(
                    "SELECT id, point, status, created_seq, created_at, as_of_seq, "
                    "       revoked_at, revoked_reason FROM exports ORDER BY created_seq"
                ).fetchall()
            ]
            term = int(
                self.conn.execute("SELECT value FROM meta WHERE key = 'term'").fetchone()["value"]
            )
            staged = self.conn.execute("SELECT * FROM leadership_stage WHERE id = 1").fetchone()
            if staged is not None:
                pending_switch = {
                    "term": int(staged["term"]),
                    "common_seq": int(staged["common_seq"]),
                    "new_ops": int(
                        self.conn.execute(
                            "SELECT COUNT(*) AS n FROM leadership_stage_ops"
                        ).fetchone()["n"]
                    ),
                    "staged_at": staged["staged_at"],
                }
            else:
                pending_switch = None
        return {
            "term": term,
            "applied_seq": applied,
            "pending_ops": pending,
            "pending_switch": pending_switch,
            "retention_limit": self.retention_limit,
            "retained_deleted_readings": retained,
            "retained_deleted_count": len(retained),
            "exports": exports,
        }
