"""Public service facade for dispatch generation and rollback receipt recording."""

from __future__ import annotations

from pathlib import Path

from crane_yard_index.moment_fault_rollback.contracts import DECISION_WITHDRAWN, RollbackManifest
from crane_yard_index.yard_epoch_switcher.contracts import EpochSwitchOutcome

from .contracts import LedgerAuditSummary, ReceiptEntry
from .dispatch_ledger import WalDispatchLedger


class CraneEpochReceiptService:
    """Records and audits epoch switches, downstream propagations, and rollback manifests."""

    def __init__(self, state_dir: str | Path | None = None) -> None:
        self._ledger = WalDispatchLedger(state_dir=state_dir)

    @property
    def json_ledger_path(self) -> Path:
        return self._ledger.json_path

    def record_epoch_switch(
        self,
        outcome: EpochSwitchOutcome,
        manifest: RollbackManifest | None = None,
    ) -> ReceiptEntry:
        """Append a verified receipt from an EpochSwitchOutcome and optional RollbackManifest."""
        withdrawn = (
            tuple(item.crane_id for item in manifest.items)
            if manifest is not None
            else ()
        )
        withdrawn_postings = (
            tuple(
                (d.crane_id, d.window.start_ts, d.window.end_ts)
                for d in manifest.posting_decisions
                if d.decision == DECISION_WITHDRAWN
            )
            if manifest is not None
            else ()
        )
        return self._ledger.append_receipt(
            epoch_id=outcome.new_state.epoch_id,
            previous_epoch_id=outcome.previous_epoch,
            config_hash=outcome.new_state.config_hash,
            action=outcome.new_state.action,
            source_batch=outcome.new_state.source_batch,
            propagated_modules=outcome.propagation_targets,
            manifest_id=(None if manifest is None else manifest.manifest_id),
            withdrawn_cranes=withdrawn,
            recorded_ts=outcome.new_state.updated_ts,
            withdrawn_postings=withdrawn_postings,
        )

    def list_receipts(self) -> list[ReceiptEntry]:
        """List all persisted receipts."""
        return self._ledger.list_receipts()

    def audit_ledger(self) -> LedgerAuditSummary:
        """Verify ledger hash-chain integrity and generation monotonicity."""
        return self._ledger.audit()
