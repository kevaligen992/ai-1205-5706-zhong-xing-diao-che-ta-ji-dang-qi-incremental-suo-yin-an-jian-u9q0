"""Public service facade for LMI fault withdrawal and optimistic epoch rollback."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterable

from crane_yard_index.boom_fleet_ingest.contracts import ResolvedScheduleSlice
from crane_yard_index.yard_epoch_switcher.contracts import EpochSwitchOutcome, StaleEpochError
from crane_yard_index.yard_epoch_switcher.epoch_router import PROPAGATION_MODULES
from crane_yard_index.yard_epoch_switcher.service import EpochSwitcherService

from .contracts import LmiFaultAlert, RollbackExecutionResult, RollbackManifest
from .fault_reverter import (
    adjudicate_postings,
    build_rollback_manifest,
    manifest_from_dict,
    manifest_to_dict,
    parse_lmi_fault_alert,
    persist_rollback_manifest,
    should_trigger_rollback,
)
from .rollback_registry import ALERT_STATUS_DONE, WalRollbackRegistry


class MomentFaultRollbackService:
    """Executes crane LMI fault rollbacks guarded by optimistic generation locks.

    The service is idempotent per ``alert_id``: a completed alert replays its original
    manifest, effective epoch, and receipt without re-switching the epoch, and an
    interrupted (PENDING) alert is completed exactly once during recovery.
    """

    def __init__(
        self,
        epoch_service: EpochSwitcherService,
        burst_threshold: int = 2,
        state_dir: str | Path | None = None,
    ) -> None:
        self._epoch_service = epoch_service
        self._burst_threshold = burst_threshold
        self._state_dir = state_dir or epoch_service.state_dir
        self._registry = WalRollbackRegistry(state_dir=self._state_dir)
        self._manifests: list[RollbackManifest] = []

    @property
    def registry(self) -> WalRollbackRegistry:
        """Expose the durable rollback registry (publication ledger and decisions)."""
        return self._registry

    # ------------------------------------------------------------------
    # Publication provenance feed
    # ------------------------------------------------------------------
    def record_publication(
        self,
        epoch_id: int,
        batch_id: str,
        resolved_slices: Iterable[ResolvedScheduleSlice],
    ) -> int:
        """Record currently published AVAILABLE postings with provenance for adjudication."""
        return self._registry.replace_publications(
            epoch_id=epoch_id,
            batch_id=batch_id,
            resolved_slices=resolved_slices,
        )

    # ------------------------------------------------------------------
    # Rollback execution (idempotent per alert_id)
    # ------------------------------------------------------------------
    def execute_fault_rollback(
        self,
        raw_alert: dict[str, Any],
        expected_epoch: int,
        config_payload: dict[str, Any],
    ) -> RollbackExecutionResult:
        """Evaluate an LMI fault alert, adjudicate postings, switch epoch, and persist the manifest.

        Retrying an already completed alert replays the original manifest, effective
        epoch, and receipt hash without re-withdrawing or re-switching the epoch.
        """
        alert = parse_lmi_fault_alert(raw_alert)

        # 1. Idempotent replay: a completed alert reuses its original receipt and version.
        existing = self._registry.get_processed_alert(alert.alert_id)
        if existing is not None and existing["status"] == ALERT_STATUS_DONE:
            manifest = manifest_from_dict(json.loads(existing["manifest_json"]))
            return RollbackExecutionResult(
                executed=True,
                manifest=manifest,
                propagation_targets=(),
                reason=str(existing["trigger_reason"]),
                replayed=True,
                receipt_hash=(
                    None if existing["receipt_hash"] is None else str(existing["receipt_hash"])
                ),
            )

        triggered, trigger_reason = should_trigger_rollback(alert, self._burst_threshold)
        if not triggered:
            return RollbackExecutionResult(
                executed=False,
                manifest=None,
                propagation_targets=(),
                reason=trigger_reason,
            )

        # 2. Anchor the alert as PENDING so an interrupted rollback can be recovered.
        self._registry.begin_pending_alert(
            alert_id=alert.alert_id,
            alert_json=raw_alert,
            trigger_reason=trigger_reason,
            created_ts=alert.detected_ts,
        )

        # 3. Switch the epoch exactly once per alert: adopt the previously committed
        #    rollback epoch when recovering from an interruption, otherwise switch now.
        outcome = self._adopt_or_switch_epoch(alert, expected_epoch, config_payload)

        # 4. System adjudication: decide per posting which dispatch slots stay.
        decisions = adjudicate_postings(alert, self._registry.list_publications())

        # 5. Build the manifest and atomically persist decisions, groundings, and DONE.
        manifest = build_rollback_manifest(
            alert=alert,
            from_epoch=outcome.previous_epoch,
            new_epoch_id=outcome.new_state.epoch_id,
            config_hash=outcome.new_state.config_hash,
            posting_decisions=decisions,
        )
        self._registry.complete_alert(
            alert_id=alert.alert_id,
            manifest_json=manifest_to_dict(manifest),
            decisions=decisions,
            grounding_rules=[item.generated_safety_rule for item in manifest.items],
            decided_epoch=outcome.new_state.epoch_id,
        )
        persist_rollback_manifest(manifest, state_dir=self._state_dir)
        self._manifests.append(manifest)
        return RollbackExecutionResult(
            executed=True,
            manifest=manifest,
            propagation_targets=outcome.propagation_targets,
            reason=trigger_reason,
        )

    def _adopt_or_switch_epoch(
        self,
        alert: LmiFaultAlert,
        expected_epoch: int,
        config_payload: dict[str, Any],
    ) -> EpochSwitchOutcome:
        """Adopt an already committed rollback epoch for this alert, or switch a new one."""
        prior = self._epoch_service.find_rollback_epoch(alert.alert_id)
        if prior is not None:
            return EpochSwitchOutcome(
                previous_epoch=prior.parent_epoch_id,
                new_state=prior,
                propagation_targets=PROPAGATION_MODULES,
            )

        enriched_cfg = dict(config_payload)
        enriched_cfg["rollback_alert_id"] = alert.alert_id
        enriched_cfg["grounded_cranes"] = list(alert.crane_ids)
        try:
            return self._epoch_service.revert_epoch(
                expected_epoch=expected_epoch,
                target_safe_epoch=alert.target_revert_epoch,
                config_payload=enriched_cfg,
                source_batch=f"rollback:{alert.alert_id}",
                timestamp_ts=alert.detected_ts,
            )
        except StaleEpochError:
            # A clean rejection is not a crash: drop the PENDING anchor so the alert
            # can be retried against the corrected expected epoch.
            self._registry.fail_pending_alert(alert.alert_id)
            raise

    # ------------------------------------------------------------------
    # Recovery, filtering, and grounding replay
    # ------------------------------------------------------------------
    def recover_interrupted_rollbacks(
        self,
        config_payload: dict[str, Any] | None = None,
    ) -> list[RollbackManifest]:
        """Complete PENDING rollbacks after an interruption, exactly once per alert."""
        recovered: list[RollbackManifest] = []
        for pending in self._registry.list_pending_alerts():
            raw_alert = json.loads(pending["alert_json"])
            result = self.execute_fault_rollback(
                raw_alert=raw_alert,
                expected_epoch=self._epoch_service.current_epoch().epoch_id,
                config_payload=config_payload or {},
            )
            if result.executed and result.manifest is not None:
                recovered.append(result.manifest)
        return recovered

    def filter_dispatchable_slices(
        self,
        slices: Iterable[ResolvedScheduleSlice],
    ) -> list[ResolvedScheduleSlice]:
        """Exclude withdrawn postings so they never reappear in dispatch results."""
        withdrawn = set(self._registry.list_withdrawn_postings())
        if not withdrawn:
            return list(slices)
        return [
            sl
            for sl in slices
            if (sl.crane_id, sl.window.start_ts, sl.window.end_ts) not in withdrawn
        ]

    def load_active_grounding_rules(self) -> list[dict[str, Any]]:
        """Return persisted fault-window grounding rules for tombstone replay on restart."""
        return self._registry.list_grounding_rules()

    def attach_receipt(self, alert_id: str, receipt_hash: str) -> None:
        """Bind the hash-chained ledger receipt to a completed alert."""
        self._registry.attach_receipt_hash(alert_id, receipt_hash)

    def list_manifests(self) -> list[RollbackManifest]:
        """Return all generated rollback manifests in creation order."""
        return list(self._manifests)
