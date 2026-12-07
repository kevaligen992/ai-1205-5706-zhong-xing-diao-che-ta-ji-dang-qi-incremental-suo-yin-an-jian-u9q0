"""SQLite WAL rollback registry: publication provenance, posting adjudication, alert idempotency."""

from __future__ import annotations

import json
from pathlib import Path
import time
from typing import Any, Iterable

from crane_yard_index.boom_fleet_ingest.contracts import ResolvedScheduleSlice, ScheduleWindow
from crane_yard_index.core.yard_wal import open_wal_connection, resolve_writable_dir

from .contracts import DECISION_WITHDRAWN, PublicationRecord, PostingDecision

ALERT_STATUS_PENDING = "PENDING"
ALERT_STATUS_DONE = "DONE"


class WalRollbackRegistry:
    """Durable registry for publication provenance, withdrawal decisions, and alert idempotency.

    All tables live in a single SQLite WAL database so that adjudication results,
    fault-window groundings, and processed-alert markers survive process restarts.
    """

    def __init__(self, state_dir: str | Path | None = None) -> None:
        resolution = resolve_writable_dir(state_dir, namespace="crane_yard_index")
        self._state_dir = Path(resolution.resolved_dir)
        self._db_path = self._state_dir / "rollback_registry.sqlite3"
        self._init_schema()

    @property
    def db_path(self) -> Path:
        return self._db_path

    def _init_schema(self) -> None:
        with open_wal_connection(self._db_path) as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS publications (
                        crane_id TEXT NOT NULL,
                        event_id TEXT NOT NULL,
                        batch_id TEXT NOT NULL,
                        epoch_id INTEGER NOT NULL,
                        window_start INTEGER NOT NULL,
                        window_end INTEGER NOT NULL,
                        event_ts INTEGER NOT NULL,
                        lmi_cert_expiry_ts INTEGER NOT NULL,
                        recorded_ts INTEGER NOT NULL,
                        PRIMARY KEY (crane_id, event_id, window_start, window_end)
                    );
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS posting_decisions (
                        alert_id TEXT NOT NULL,
                        crane_id TEXT NOT NULL,
                        event_id TEXT NOT NULL,
                        window_start INTEGER NOT NULL,
                        window_end INTEGER NOT NULL,
                        published_epoch INTEGER NOT NULL,
                        source_batch TEXT NOT NULL,
                        event_ts INTEGER NOT NULL,
                        decision TEXT NOT NULL,
                        reason_code TEXT NOT NULL,
                        decided_epoch INTEGER NOT NULL,
                        decided_ts INTEGER NOT NULL,
                        PRIMARY KEY (alert_id, crane_id, event_id, window_start, window_end)
                    );
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS fault_groundings (
                        crane_id TEXT NOT NULL,
                        alert_id TEXT NOT NULL,
                        ground_start INTEGER NOT NULL,
                        ground_end INTEGER NOT NULL,
                        reason_code TEXT NOT NULL,
                        rule_json TEXT NOT NULL,
                        created_ts INTEGER NOT NULL,
                        PRIMARY KEY (crane_id, alert_id)
                    );
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS processed_alerts (
                        alert_id TEXT PRIMARY KEY,
                        status TEXT NOT NULL,
                        alert_json TEXT NOT NULL,
                        trigger_reason TEXT NOT NULL,
                        manifest_json TEXT,
                        receipt_hash TEXT,
                        created_ts INTEGER NOT NULL,
                        completed_ts INTEGER
                    );
                    """
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    # ------------------------------------------------------------------
    # Publication provenance ledger
    # ------------------------------------------------------------------
    def replace_publications(
        self,
        epoch_id: int,
        batch_id: str,
        resolved_slices: Iterable[ResolvedScheduleSlice],
        recorded_ts: int = 0,
    ) -> int:
        """Replace published AVAILABLE postings per crane, mirroring ingest replacement semantics."""
        ts_val = recorded_ts or int(time.time())
        slices = list(resolved_slices)
        touched_cranes = sorted({sl.crane_id for sl in slices})
        available = [sl for sl in slices if sl.status == "AVAILABLE"]

        with open_wal_connection(self._db_path) as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                for crane_id in touched_cranes:
                    conn.execute("DELETE FROM publications WHERE crane_id = ?;", (crane_id,))
                for sl in available:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO publications (
                            crane_id, event_id, batch_id, epoch_id,
                            window_start, window_end, event_ts, lmi_cert_expiry_ts, recorded_ts
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                        """,
                        (
                            sl.crane_id,
                            sl.winning_event_id,
                            batch_id,
                            epoch_id,
                            sl.window.start_ts,
                            sl.window.end_ts,
                            sl.crane_snapshot.event_ts,
                            sl.crane_snapshot.lmi_cert_expiry_ts,
                            ts_val,
                        ),
                    )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
        return len(available)

    def list_publications(self) -> list[PublicationRecord]:
        """Return all currently published postings with provenance, in deterministic order."""
        with open_wal_connection(self._db_path) as conn:
            rows = conn.execute(
                """
                SELECT crane_id, event_id, batch_id, epoch_id,
                       window_start, window_end, event_ts, lmi_cert_expiry_ts
                FROM publications
                ORDER BY crane_id ASC, window_start ASC, event_id ASC;
                """
            ).fetchall()
            return [
                PublicationRecord(
                    crane_id=str(r["crane_id"]),
                    event_id=str(r["event_id"]),
                    batch_id=str(r["batch_id"]),
                    epoch_id=int(r["epoch_id"]),
                    window=ScheduleWindow(int(r["window_start"]), int(r["window_end"])),
                    event_ts=int(r["event_ts"]),
                    lmi_cert_expiry_ts=int(r["lmi_cert_expiry_ts"]),
                )
                for r in rows
            ]

    # ------------------------------------------------------------------
    # Alert idempotency state machine (PENDING -> DONE)
    # ------------------------------------------------------------------
    def begin_pending_alert(
        self,
        alert_id: str,
        alert_json: dict[str, Any],
        trigger_reason: str,
        created_ts: int,
    ) -> None:
        """Anchor an alert as PENDING before the epoch switch, enabling crash recovery."""
        with open_wal_connection(self._db_path) as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    INSERT OR IGNORE INTO processed_alerts (
                        alert_id, status, alert_json, trigger_reason, created_ts
                    ) VALUES (?, ?, ?, ?, ?);
                    """,
                    (
                        alert_id,
                        ALERT_STATUS_PENDING,
                        json.dumps(alert_json, sort_keys=True, ensure_ascii=False),
                        trigger_reason,
                        created_ts,
                    ),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    def get_processed_alert(self, alert_id: str) -> dict[str, Any] | None:
        """Fetch the processed-alert row for idempotent replay checks."""
        with open_wal_connection(self._db_path) as conn:
            row = conn.execute(
                """
                SELECT alert_id, status, alert_json, trigger_reason,
                       manifest_json, receipt_hash, created_ts, completed_ts
                FROM processed_alerts WHERE alert_id = ?;
                """,
                (alert_id,),
            ).fetchone()
            return None if row is None else dict(row)

    def list_pending_alerts(self) -> list[dict[str, Any]]:
        """List alerts whose rollback was interrupted before completion."""
        with open_wal_connection(self._db_path) as conn:
            rows = conn.execute(
                """
                SELECT alert_id, status, alert_json, trigger_reason,
                       manifest_json, receipt_hash, created_ts, completed_ts
                FROM processed_alerts
                WHERE status = ?
                ORDER BY created_ts ASC, alert_id ASC;
                """,
                (ALERT_STATUS_PENDING,),
            ).fetchall()
            return [dict(r) for r in rows]

    def complete_alert(
        self,
        alert_id: str,
        manifest_json: dict[str, Any],
        decisions: Iterable[PostingDecision],
        grounding_rules: Iterable[dict[str, Any]],
        decided_epoch: int,
        completed_ts: int = 0,
    ) -> None:
        """Atomically persist adjudication decisions, fault groundings, and DONE marker."""
        ts_val = completed_ts or int(time.time())
        decision_list = list(decisions)
        rule_list = list(grounding_rules)

        with open_wal_connection(self._db_path) as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                for d in decision_list:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO posting_decisions (
                            alert_id, crane_id, event_id, window_start, window_end,
                            published_epoch, source_batch, event_ts,
                            decision, reason_code, decided_epoch, decided_ts
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                        """,
                        (
                            alert_id,
                            d.crane_id,
                            d.event_id,
                            d.window.start_ts,
                            d.window.end_ts,
                            d.published_epoch,
                            d.source_batch,
                            d.event_ts,
                            d.decision,
                            d.reason_code,
                            decided_epoch,
                            ts_val,
                        ),
                    )
                for rule in rule_list:
                    conn.execute(
                        """
                        INSERT OR REPLACE INTO fault_groundings (
                            crane_id, alert_id, ground_start, ground_end,
                            reason_code, rule_json, created_ts
                        ) VALUES (?, ?, ?, ?, ?, ?, ?);
                        """,
                        (
                            str(rule["crane_id"]),
                            alert_id,
                            int(rule["ground_start_ts"]),
                            int(rule["ground_end_ts"]),
                            str(rule.get("reason_code", "LMI_FAULT")),
                            json.dumps(rule, sort_keys=True, ensure_ascii=False),
                            ts_val,
                        ),
                    )
                cur = conn.execute(
                    """
                    UPDATE processed_alerts
                    SET status = ?, manifest_json = ?, completed_ts = ?
                    WHERE alert_id = ?;
                    """,
                    (
                        ALERT_STATUS_DONE,
                        json.dumps(manifest_json, sort_keys=True, ensure_ascii=False),
                        ts_val,
                        alert_id,
                    ),
                )
                if cur.rowcount == 0:
                    conn.execute("ROLLBACK;")
                    raise RuntimeError(f"cannot complete unknown pending alert: {alert_id}")
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    def fail_pending_alert(self, alert_id: str) -> None:
        """Drop a PENDING marker after a cleanly rejected epoch switch (e.g. StaleEpochError)."""
        with open_wal_connection(self._db_path) as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    "DELETE FROM processed_alerts WHERE alert_id = ? AND status = ?;",
                    (alert_id, ALERT_STATUS_PENDING),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    def attach_receipt_hash(self, alert_id: str, receipt_hash: str) -> None:
        """Bind the ledger receipt hash to a completed alert for replay receipts."""
        with open_wal_connection(self._db_path) as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    "UPDATE processed_alerts SET receipt_hash = ? WHERE alert_id = ?;",
                    (receipt_hash, alert_id),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    # ------------------------------------------------------------------
    # Withdrawal and grounding queries
    # ------------------------------------------------------------------
    def list_withdrawn_postings(self) -> list[tuple[str, int, int]]:
        """Return withdrawn (crane_id, window_start, window_end) postings across all alerts."""
        with open_wal_connection(self._db_path) as conn:
            rows = conn.execute(
                """
                SELECT DISTINCT crane_id, window_start, window_end
                FROM posting_decisions
                WHERE decision = ?
                ORDER BY crane_id ASC, window_start ASC, window_end ASC;
                """,
                (DECISION_WITHDRAWN,),
            ).fetchall()
            return [
                (str(r["crane_id"]), int(r["window_start"]), int(r["window_end"]))
                for r in rows
            ]

    def list_grounding_rules(self) -> list[dict[str, Any]]:
        """Return all persisted fault-window grounding rules in deterministic order."""
        with open_wal_connection(self._db_path) as conn:
            rows = conn.execute(
                """
                SELECT rule_json FROM fault_groundings
                ORDER BY crane_id ASC, alert_id ASC;
                """
            ).fetchall()
            return [json.loads(r["rule_json"]) for r in rows]
