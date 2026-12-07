"""Data contracts for load-moment indicator (LMI) fault detection and dispatch rollback."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from crane_yard_index.boom_fleet_ingest.contracts import ScheduleWindow

# Adjudication outcomes for a single published dispatch posting.
DECISION_WITHDRAWN = "WITHDRAWN"
DECISION_RETAINED = "RETAINED"

# Adjudication reason codes (deterministic, auditable).
REASON_FAULT_WINDOW_OVERLAP = "FAULT_WINDOW_OVERLAP"
REASON_TAINTED_PROVENANCE = "TAINTED_PROVENANCE"
REASON_CLEAN_PROVENANCE = "CLEAN_PROVENANCE"
REASON_UNAFFECTED_CRANE = "UNAFFECTED_CRANE"


@dataclass(frozen=True)
class LmiFaultAlert:
    """LMI sensor drift, calibration expiry, or overload trip alert."""

    alert_id: str
    detected_ts: int
    reason_code: str
    crane_ids: tuple[str, ...]
    fault_window: ScheduleWindow
    target_revert_epoch: int
    severity: str = "CRITICAL"


@dataclass(frozen=True)
class PublicationRecord:
    """Provenance of one currently published AVAILABLE dispatch posting."""

    crane_id: str
    event_id: str
    batch_id: str
    epoch_id: int
    window: ScheduleWindow
    event_ts: int
    lmi_cert_expiry_ts: int


@dataclass(frozen=True)
class PostingDecision:
    """System adjudication of a single dispatch posting: withdrawn or retained."""

    crane_id: str
    event_id: str
    window: ScheduleWindow
    published_epoch: int
    source_batch: str
    event_ts: int
    decision: str
    reason_code: str


@dataclass(frozen=True)
class CraneRollbackItem:
    """Single crane withdrawal and safety grounding item inside a rollback manifest."""

    crane_id: str
    fault_window: ScheduleWindow
    reason_code: str
    action: str
    generated_safety_rule: dict[str, Any]


@dataclass(frozen=True)
class RollbackManifest:
    """Deterministic crane withdrawal and rollback plan generated from an LMI alert."""

    manifest_id: str
    alert_id: str
    from_epoch: int
    target_safe_epoch: int
    new_epoch_id: int
    config_hash: str
    items: tuple[CraneRollbackItem, ...]
    created_ts: int
    posting_decisions: tuple[PostingDecision, ...] = ()


@dataclass(frozen=True)
class RollbackExecutionResult:
    """Outcome of executing an LMI fault rollback against the WAL epoch switcher."""

    executed: bool
    manifest: RollbackManifest | None
    propagation_targets: tuple[str, ...] = field(default_factory=tuple)
    reason: str = "OK"
    replayed: bool = False
    receipt_hash: str | None = None
