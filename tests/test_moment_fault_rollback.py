"""Unit tests for moment_fault_rollback covering LMI withdrawal and ."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from crane_yard_index.boom_fleet_ingest.contracts import (
    CraneEvent,
    ResolvedScheduleSlice,
    ScheduleWindow,
)
from crane_yard_index.moment_fault_rollback import MomentFaultRollbackService
from crane_yard_index.pipeline import CraneYardPipeline
from crane_yard_index.yard_epoch_switcher import EpochSwitcherService, StaleEpochError


def _make_slice(
    crane_id: str,
    event_id: str,
    start: int,
    end: int,
    event_ts: int,
    cert_ts: int = 9_999_999_999,
    status: str = "AVAILABLE",
) -> ResolvedScheduleSlice:
    """Build a resolved AVAILABLE schedule slice with controllable provenance."""
    event = CraneEvent(
        event_id=event_id,
        seq_id=1,
        crane_id=crane_id,
        crane_type="all_terrain",
        city_code="SH",
        yard_lat=31.2,
        yard_lon=121.4,
        rated_tonnage_t=500.0,
        main_boom_m=60.0,
        luffing_jib_m=12.0,
        load_chart=((10.0, 500.0), (20.0, 300.0)),
        attachments="盾构吊装扁担",
        window=ScheduleWindow(start, end),
        status=status,  # type: ignore[arg-type]
        priority=10,
        event_ts=event_ts,
        lmi_cert_expiry_ts=cert_ts,
        max_wind_grade=9,
    )
    return ResolvedScheduleSlice(
        crane_id=crane_id,
        window=ScheduleWindow(start, end),
        status=status,  # type: ignore[arg-type]
        winning_event_id=event_id,
        winning_priority=10,
        crane_snapshot=event,
    )


def _raw_event(
    event_id: str,
    crane_id: str,
    start: int,
    end: int,
    event_ts: int,
    seq_id: int = 1,
    cert_ts: int = 9_999_999_999,
) -> dict:
    """Build a raw ingest event dict for pipeline-level tests."""
    return {
        "event_id": event_id,
        "seq_id": seq_id,
        "crane_id": crane_id,
        "crane_type": "all_terrain",
        "city_code": "SH",
        "yard_lat": 31.2,
        "yard_lon": 121.4,
        "rated_tonnage_t": 500.0,
        "main_boom_m": 60.0,
        "luffing_jib_m": 12.0,
        "load_chart": [[10.0, 500.0], [20.0, 300.0]],
        "attachments": "盾构吊装扁担",
        "window": {"start_ts": start, "end_ts": end},
        "status": "AVAILABLE",
        "priority": 10,
        "event_ts": event_ts,
        "lmi_cert_expiry_ts": cert_ts,
        "max_wind_grade": 9,
    }


def _alert(
    alert_id: str,
    cranes: list[str],
    win_start: int,
    win_end: int,
    detected: int,
    target: int = 1,
    severity: str = "CRITICAL",
) -> dict:
    return {
        "alert_id": alert_id,
        "detected_ts": detected,
        "reason_code": "LMI_SENSOR_DRIFT",
        "crane_ids": list(cranes),
        "fault_window": {"start_ts": win_start, "end_ts": win_end},
        "target_revert_epoch": target,
        "severity": severity,
    }


def _query(query_id: str, start: int, end: int) -> dict:
    return {
        "query_id": query_id,
        "target_city": "SH",
        "target_lat": 31.2,
        "target_lon": 121.4,
        "required_tonnage_t": 100.0,
        "lift_radius_m": 10.0,
        "min_reach_m": 50.0,
        "req_start_ts": start,
        "req_end_ts": end,
        "forecast_wind_grade": 3,
        "attachment_query": "",
        "top_k": 5,
        "relevant_crane_ids": [],
    }


def _candidate_ids(query_response: dict) -> list[str]:
    return [c["crane_id"] for c in query_response["candidates"]]



class TestMomentFaultRollback(unittest.TestCase):
    """Independent tests for LMI fault withdrawal manifests and optimistic rollback."""

    def test_critical_lmi_alert_executes_rollback_and_persists_manifest(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            epoch_svc.advance_epoch(expected_epoch=0, config_payload={"step": 1}, source_batch="b1")
            epoch_svc.advance_epoch(expected_epoch=1, config_payload={"step": 2}, source_batch="b2")

            rb_svc = MomentFaultRollbackService(epoch_svc, burst_threshold=2, state_dir=tmpdir)
            res = rb_svc.execute_fault_rollback(
                raw_alert={
                    "alert_id": "LMI-ERR-01",
                    "detected_ts": 1765012000,
                    "reason_code": "LMI_CALIBRATION_EXPIRED",
                    "crane_ids": ["QAY-350-CD05", "XCA-1200-SH01"],
                    "fault_window": {"start_ts": 1765010000, "end_ts": 1765065000},
                    "target_revert_epoch": 1,
                    "severity": "CRITICAL",
                },
                expected_epoch=2,
                config_payload={"base": 1},
            )
            self.assertTrue(res.executed)
            self.assertIsNotNone(res.manifest)
            assert res.manifest is not None
            self.assertEqual(res.manifest.from_epoch, 2)
            self.assertEqual(res.manifest.target_safe_epoch, 1)
            self.assertEqual(res.manifest.new_epoch_id, 3)
            self.assertEqual(len(res.manifest.items), 2)

            manifest_file = Path(tmpdir) / f"{res.manifest.manifest_id}.json"
            self.assertTrue(manifest_file.is_file())
            loaded = json.loads(manifest_file.read_text(encoding="utf-8"))
            self.assertEqual(loaded["alert_id"], "LMI-ERR-01")

    def test_below_threshold_non_critical_alert_skips_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            epoch_svc.advance_epoch(expected_epoch=0, config_payload={"step": 1}, source_batch="b1")
            rb_svc = MomentFaultRollbackService(epoch_svc, burst_threshold=3, state_dir=tmpdir)
            res = rb_svc.execute_fault_rollback(
                raw_alert={
                    "alert_id": "LMI-WARN-01",
                    "detected_ts": 1765012000,
                    "reason_code": "MINOR_DRIFT",
                    "crane_ids": ["QAY-350-CD05"],
                    "fault_window": {"start_ts": 1765010000, "end_ts": 1765020000},
                    "target_revert_epoch": 0,
                    "severity": "WARNING",
                },
                expected_epoch=1,
                config_payload={},
            )
            self.assertFalse(res.executed)
            self.assertEqual(res.reason, "BELOW_ROLLBACK_THRESHOLD")
            self.assertEqual(epoch_svc.current_epoch().epoch_id, 1)

    def test_stale_expected_epoch_rejected_during_rollback(self) -> None:
        # rollback commit with stale expected_epoch must be rejected
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            epoch_svc.advance_epoch(expected_epoch=0, config_payload={"step": 1}, source_batch="b1")
            epoch_svc.advance_epoch(expected_epoch=1, config_payload={"step": 2}, source_batch="b2")
            rb_svc = MomentFaultRollbackService(epoch_svc, burst_threshold=1, state_dir=tmpdir)
            with self.assertRaises(StaleEpochError):
                rb_svc.execute_fault_rollback(
                    raw_alert={
                        "alert_id": "LMI-STALE",
                        "detected_ts": 1765012000,
                        "reason_code": "LMI_DRIFT",
                        "crane_ids": ["C1"],
                        "fault_window": {"start_ts": 1000, "end_ts": 2000},
                        "target_revert_epoch": 1,
                        "severity": "CRITICAL",
                    },
                    expected_epoch=1,
                    config_payload={},
                )

    def test_burst_threshold_triggers_rollback_even_if_warning(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            epoch_svc.advance_epoch(expected_epoch=0, config_payload={}, source_batch="b1")
            rb_svc = MomentFaultRollbackService(epoch_svc, burst_threshold=2, state_dir=tmpdir)
            res = rb_svc.execute_fault_rollback(
                raw_alert={
                    "alert_id": "LMI-BURST",
                    "detected_ts": 1765012000,
                    "reason_code": "SENSOR_BATCH_FAIL",
                    "crane_ids": ["C1", "C2"],
                    "fault_window": {"start_ts": 1000, "end_ts": 2000},
                    "target_revert_epoch": 0,
                    "severity": "WARNING",
                },
                expected_epoch=1,
                config_payload={},
            )
            self.assertTrue(res.executed)
            self.assertEqual(res.reason, "FAULT_BURST_THRESHOLD_REACHED")

    def test_malformed_fault_window_raises_value_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            rb_svc = MomentFaultRollbackService(epoch_svc, state_dir=tmpdir)
            with self.assertRaises(ValueError):
                rb_svc.execute_fault_rollback(
                    raw_alert={
                        "alert_id": "LMI-BAD-WIN",
                        "crane_ids": ["C1"],
                        "fault_window": {"start_ts": 2000, "end_ts": 2000},
                    },
                    expected_epoch=0,
                    config_payload={},
                )

    def test_generated_safety_rule_covers_withdrawn_cranes(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            epoch_svc.advance_epoch(expected_epoch=0, config_payload={}, source_batch="b1")
            rb_svc = MomentFaultRollbackService(epoch_svc, state_dir=tmpdir)
            res = rb_svc.execute_fault_rollback(
                raw_alert={
                    "alert_id": "LMI-RULE-CHECK",
                    "detected_ts": 100,
                    "reason_code": "LMI_FAULT",
                    "crane_ids": ["C-Z", "C-A"],
                    "fault_window": {"start_ts": 500, "end_ts": 900},
                    "target_revert_epoch": 0,
                    "severity": "CRITICAL",
                },
                expected_epoch=1,
                config_payload={},
            )
            assert res.manifest is not None
            self.assertEqual([i.crane_id for i in res.manifest.items], ["C-A", "C-Z"])
            self.assertEqual(res.manifest.items[0].generated_safety_rule["ground_end_ts"], 900)
            self.assertEqual(len(rb_svc.list_manifests()), 1)


class TestPostingAdjudication(unittest.TestCase):
    """System adjudication deciding which dispatch postings stay and which are withdrawn."""

    def test_adjudication_keeps_clean_postings_and_withdraws_tainted_ones(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            epoch_svc.advance_epoch(expected_epoch=0, config_payload={"step": 1}, source_batch="b1")
            rb_svc = MomentFaultRollbackService(epoch_svc, burst_threshold=2, state_dir=tmpdir)
            rb_svc.record_publication(
                epoch_id=1,
                batch_id="b1",
                resolved_slices=[
                    _make_slice("C-F", "E-F", 1000, 5000, 900),      # overlaps fault window
                    _make_slice("C-N", "E-N", 1000, 5000, 900),      # healthy crane
                    _make_slice("C-PRE", "E-PRE", 3500, 4500, 1500),  # reported before fault
                    _make_slice("C-TNT", "E-TNT", 3500, 4500, 2500),  # reported inside fault window
                ],
            )
            res = rb_svc.execute_fault_rollback(
                raw_alert=_alert("ALERT-ADJ", ["C-F", "C-PRE", "C-TNT"], 2000, 3000, 2100),
                expected_epoch=1,
                config_payload={},
            )
            self.assertTrue(res.executed)
            assert res.manifest is not None
            decisions = {d.crane_id: d for d in res.manifest.posting_decisions}
            # healthy crane's later-published posting is retained (no blanket safe-epoch revert)
            self.assertEqual(decisions["C-N"].decision, "RETAINED")
            self.assertEqual(decisions["C-N"].reason_code, "UNAFFECTED_CRANE")
            # faulty crane posting overlapping the fault window is withdrawn
            self.assertEqual(decisions["C-F"].decision, "WITHDRAWN")
            self.assertEqual(decisions["C-F"].reason_code, "FAULT_WINDOW_OVERLAP")
            # clean provenance (reported before the fault window) is retained
            self.assertEqual(decisions["C-PRE"].decision, "RETAINED")
            self.assertEqual(decisions["C-PRE"].reason_code, "CLEAN_PROVENANCE")
            # tainted provenance (reported inside the fault window) is withdrawn
            self.assertEqual(decisions["C-TNT"].decision, "WITHDRAWN")
            self.assertEqual(decisions["C-TNT"].reason_code, "TAINTED_PROVENANCE")
            # decisions are persisted for restart-safe filtering
            self.assertEqual(
                set(rb_svc.registry.list_withdrawn_postings()),
                {("C-F", 1000, 5000), ("C-TNT", 3500, 4500)},
            )

    def test_retry_same_alert_replays_original_manifest_and_epoch(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            epoch_svc.advance_epoch(expected_epoch=0, config_payload={"step": 1}, source_batch="b1")
            rb_svc = MomentFaultRollbackService(epoch_svc, burst_threshold=2, state_dir=tmpdir)
            rb_svc.record_publication(
                epoch_id=1,
                batch_id="b1",
                resolved_slices=[_make_slice("C-F", "E-F", 1000, 5000, 900)],
            )
            first = rb_svc.execute_fault_rollback(
                raw_alert=_alert("ALERT-IDEM", ["C-F"], 2000, 3000, 2100),
                expected_epoch=1,
                config_payload={},
            )
            self.assertTrue(first.executed)
            self.assertFalse(first.replayed)
            assert first.manifest is not None
            rb_svc.attach_receipt("ALERT-IDEM", "receipt-hash-xyz")

            second = rb_svc.execute_fault_rollback(
                raw_alert=_alert("ALERT-IDEM", ["C-F"], 2000, 3000, 2100),
                expected_epoch=2,
                config_payload={},
            )
            self.assertTrue(second.executed)
            self.assertTrue(second.replayed)
            assert second.manifest is not None
            self.assertEqual(second.manifest.manifest_id, first.manifest.manifest_id)
            self.assertEqual(second.manifest.new_epoch_id, first.manifest.new_epoch_id)
            self.assertEqual(second.manifest.config_hash, first.manifest.config_hash)
            self.assertEqual(second.receipt_hash, "receipt-hash-xyz")
            # no repeated withdrawal: epoch untouched and manifest not duplicated
            self.assertEqual(epoch_svc.current_epoch().epoch_id, 2)
            self.assertEqual(len(rb_svc.list_manifests()), 1)

    def test_withdrawn_postings_and_groundings_survive_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            epoch_svc.advance_epoch(expected_epoch=0, config_payload={"step": 1}, source_batch="b1")
            rb_svc = MomentFaultRollbackService(epoch_svc, burst_threshold=2, state_dir=tmpdir)
            rb_svc.record_publication(
                epoch_id=1,
                batch_id="b1",
                resolved_slices=[
                    _make_slice("C-F", "E-F", 1000, 5000, 900),
                    _make_slice("C-N", "E-N", 1000, 5000, 900),
                ],
            )
            rb_svc.execute_fault_rollback(
                raw_alert=_alert("ALERT-DUR", ["C-F"], 2000, 3000, 2100),
                expected_epoch=1,
                config_payload={},
            )

            # simulate process restart with fresh service instances on the same state dir
            epoch_svc2 = EpochSwitcherService(state_dir=tmpdir)
            rb_svc2 = MomentFaultRollbackService(epoch_svc2, burst_threshold=2, state_dir=tmpdir)
            remaining = rb_svc2.filter_dispatchable_slices(
                [
                    _make_slice("C-F", "E-F", 1000, 5000, 900),
                    _make_slice("C-N", "E-N", 1000, 5000, 900),
                ]
            )
            self.assertEqual([sl.crane_id for sl in remaining], ["C-N"])
            rules = rb_svc2.load_active_grounding_rules()
            self.assertEqual(len(rules), 1)
            self.assertEqual(rules[0]["crane_id"], "C-F")
            self.assertEqual(rules[0]["ground_start_ts"], 2000)
            self.assertEqual(rules[0]["ground_end_ts"], 3000)


class TestInterruptedRollbackRecovery(unittest.TestCase):
    """Interrupted rollback recovery must complete exactly once without a double switch."""

    def test_recovery_after_epoch_switch_adopts_committed_epoch(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            epoch_svc.advance_epoch(expected_epoch=0, config_payload={"step": 1}, source_batch="b1")
            rb_svc = MomentFaultRollbackService(epoch_svc, burst_threshold=2, state_dir=tmpdir)
            rb_svc.record_publication(
                epoch_id=1,
                batch_id="b1",
                resolved_slices=[_make_slice("C-F", "E-F", 1000, 5000, 900)],
            )
            raw = _alert("ALERT-CRASH", ["C-F"], 2000, 3000, 2100)
            # simulate crash: PENDING anchored and epoch switched, completion never persisted
            rb_svc.registry.begin_pending_alert("ALERT-CRASH", raw, "CRITICAL_LMI_FAULT", 2100)
            epoch_svc.revert_epoch(
                expected_epoch=1,
                target_safe_epoch=1,
                config_payload={"rollback_alert_id": "ALERT-CRASH"},
                source_batch="rollback:ALERT-CRASH",
            )
            self.assertEqual(epoch_svc.current_epoch().epoch_id, 2)

            rb_svc2 = MomentFaultRollbackService(epoch_svc, burst_threshold=2, state_dir=tmpdir)
            recovered = rb_svc2.recover_interrupted_rollbacks()
            self.assertEqual(len(recovered), 1)
            # the already committed epoch is adopted, not switched again
            self.assertEqual(recovered[0].new_epoch_id, 2)
            self.assertEqual(epoch_svc.current_epoch().epoch_id, 2)
            self.assertEqual(rb_svc2.registry.list_withdrawn_postings(), [("C-F", 1000, 5000)])

            replay = rb_svc2.execute_fault_rollback(raw_alert=raw, expected_epoch=2, config_payload={})
            self.assertTrue(replay.replayed)
            assert replay.manifest is not None
            self.assertEqual(replay.manifest.manifest_id, recovered[0].manifest_id)

    def test_recovery_before_epoch_switch_completes_exactly_once(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            epoch_svc = EpochSwitcherService(state_dir=tmpdir)
            epoch_svc.advance_epoch(expected_epoch=0, config_payload={"step": 1}, source_batch="b1")
            rb_svc = MomentFaultRollbackService(epoch_svc, burst_threshold=2, state_dir=tmpdir)
            rb_svc.record_publication(
                epoch_id=1,
                batch_id="b1",
                resolved_slices=[_make_slice("C-F", "E-F", 1000, 5000, 900)],
            )
            raw = _alert("ALERT-PENDING", ["C-F"], 2000, 3000, 2100)
            # simulate crash right after the PENDING anchor, before the epoch switch
            rb_svc.registry.begin_pending_alert("ALERT-PENDING", raw, "CRITICAL_LMI_FAULT", 2100)

            rb_svc2 = MomentFaultRollbackService(epoch_svc, burst_threshold=2, state_dir=tmpdir)
            recovered = rb_svc2.recover_interrupted_rollbacks()
            self.assertEqual(len(recovered), 1)
            self.assertEqual(recovered[0].new_epoch_id, 2)
            self.assertEqual(epoch_svc.current_epoch().epoch_id, 2)
            # recovery is a no-op once nothing is pending anymore
            self.assertEqual(rb_svc2.recover_interrupted_rollbacks(), [])

    def test_pipeline_restart_recovers_interrupted_rollback(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            pipe = CraneYardPipeline(state_dir=tmpdir)
            pipe.ingest_and_publish(
                "batch-1",
                [
                    _raw_event("E-F1", "C-F", 1000, 5000, 900),
                    _raw_event("E-N1", "C-N", 1000, 5000, 900),
                ],
            )
            raw = _alert("ALERT-RESTART", ["C-F"], 2000, 3000, 2100)
            # simulate interruption: PENDING anchored but rollback never completed
            pipe.rollback_svc.registry.begin_pending_alert(
                "ALERT-RESTART", raw, "CRITICAL_LMI_FAULT", 2100
            )

            pipe2 = CraneYardPipeline(state_dir=tmpdir)
            # recovery completed the rollback and logged its receipt during startup
            self.assertEqual(pipe2.epoch_svc.current_epoch().epoch_id, 2)
            out = pipe2.trigger_lmi_rollback(raw)
            self.assertTrue(out["executed"])
            self.assertTrue(out["replayed"])
            self.assertEqual(out["new_epoch_id"], 2)
            self.assertEqual([p["crane_id"] for p in out["withdrawn_postings"]], ["C-F"])
            self.assertTrue(out["receipt_hash"])
            self.assertTrue(pipe2.receipt_svc.audit_ledger().hash_chain_valid)


class TestRollbackReceiptAndDispatchGating(unittest.TestCase):
    """End-to-end receipt contents, idempotent retry, and fault-window dispatch gating."""

    def test_receipt_lists_withdrawal_and_effective_version_and_retry_reuses_it(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            pipe = CraneYardPipeline(state_dir=tmpdir)
            pipe.ingest_and_publish(
                "batch-1",
                [
                    _raw_event("E-F1", "C-F", 1000, 5000, 900),
                    _raw_event("E-N1", "C-N", 1000, 5000, 900),
                ],
            )
            out = pipe.trigger_lmi_rollback(_alert("ALERT-MIX", ["C-F"], 2000, 3000, 2100))
            self.assertTrue(out["executed"])
            self.assertFalse(out["replayed"])
            # effective version
            self.assertEqual(out["new_epoch_id"], 2)
            self.assertTrue(out["config_hash"])
            self.assertTrue(out["receipt_hash"])
            # withdrawal list at posting granularity + adjudicated retention list
            self.assertEqual(out["withdrawn_cranes"], ["C-F"])
            self.assertEqual(len(out["withdrawn_postings"]), 1)
            self.assertEqual(out["withdrawn_postings"][0]["crane_id"], "C-F")
            self.assertEqual(out["withdrawn_postings"][0]["window"], [1000, 5000])
            self.assertEqual(out["withdrawn_postings"][0]["reason_code"], "FAULT_WINDOW_OVERLAP")
            self.assertEqual([p["crane_id"] for p in out["retained_postings"]], ["C-N"])
            self.assertEqual(out["retained_postings"][0]["reason_code"], "UNAFFECTED_CRANE")

            # the hash-chained ledger receipt carries the posting-level withdrawal list
            receipts = pipe.receipt_svc.list_receipts()
            self.assertEqual(len(receipts), 2)
            rb_receipt = receipts[-1]
            self.assertEqual(rb_receipt.action, "ROLLBACK")
            self.assertEqual(rb_receipt.epoch_id, 2)
            self.assertEqual(rb_receipt.withdrawn_postings, (("C-F", 1000, 5000),))
            self.assertTrue(pipe.receipt_svc.audit_ledger().hash_chain_valid)

            # retrying the same alert reuses the original receipt and version
            again = pipe.trigger_lmi_rollback(_alert("ALERT-MIX", ["C-F"], 2000, 3000, 2100))
            self.assertTrue(again["executed"])
            self.assertTrue(again["replayed"])
            self.assertEqual(again["manifest_id"], out["manifest_id"])
            self.assertEqual(again["new_epoch_id"], out["new_epoch_id"])
            self.assertEqual(again["config_hash"], out["config_hash"])
            self.assertEqual(again["receipt_hash"], out["receipt_hash"])
            self.assertEqual(again["withdrawn_postings"], out["withdrawn_postings"])
            self.assertEqual(pipe.epoch_svc.current_epoch().epoch_id, 2)
            self.assertEqual(len(pipe.receipt_svc.list_receipts()), 2)

    def test_fault_window_rereport_blocked_and_withdrawn_not_revived_after_restart(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            pipe = CraneYardPipeline(state_dir=tmpdir)
            pipe.ingest_and_publish(
                "batch-1",
                [
                    _raw_event("E-F1", "C-F", 1000, 5000, 900),
                    _raw_event("E-N1", "C-N", 1000, 5000, 900),
                ],
            )
            pipe.trigger_lmi_rollback(_alert("ALERT-GATE", ["C-F"], 2000, 3000, 2100))

            # the faulty crane re-reports a fresh slot from inside the fault window
            pipe.ingest_and_publish(
                "batch-2",
                [_raw_event("E-F2", "C-F", 2500, 4500, 2600, seq_id=2)],
            )

            # inside the fault window the re-reported crane cannot be selected
            in_fault = pipe.run_queries([_query("Q-IN", 2600, 2900)])["queries"][0]
            self.assertNotIn("C-F", _candidate_ids(in_fault))
            self.assertIn("C-F", in_fault["blocked_cranes"])
            self.assertIn("C-N", _candidate_ids(in_fault))

            # after the fault window closes, the re-reported slot is dispatchable again
            post_fault = pipe.run_queries([_query("Q-POST", 3500, 4000)])["queries"][0]
            self.assertIn("C-F", _candidate_ids(post_fault))

            # restart: a fresh pipeline on the same state dir must not revive withdrawn slots
            pipe2 = CraneYardPipeline(state_dir=tmpdir)
            pipe2.ingest_and_publish(
                "batch-1",
                [
                    _raw_event("E-F1", "C-F", 1000, 5000, 900),
                    _raw_event("E-N1", "C-N", 1000, 5000, 900),
                ],
            )
            pre_fault = pipe2.run_queries([_query("Q-PRE", 1500, 1800)])["queries"][0]
            self.assertNotIn("C-F", _candidate_ids(pre_fault))
            self.assertIn("C-N", _candidate_ids(pre_fault))

            # and the fault-window re-report is still grounded after the restart
            pipe2.ingest_and_publish(
                "batch-2",
                [_raw_event("E-F2", "C-F", 2500, 4500, 2600, seq_id=2)],
            )
            in_fault2 = pipe2.run_queries([_query("Q-IN2", 2600, 2900)])["queries"][0]
            self.assertNotIn("C-F", _candidate_ids(in_fault2))
            self.assertIn("C-F", in_fault2["blocked_cranes"])


if __name__ == "__main__":
    unittest.main()
