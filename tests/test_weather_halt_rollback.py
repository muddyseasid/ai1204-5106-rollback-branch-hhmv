"""Unit tests for M5 weather_halt_rollback."""

from __future__ import annotations

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from freight_lane_index.core.lane_wal_repo import GenerationConflictError, LaneWalRepository
from freight_lane_index.corridor_dual_index.contracts import CorridorIndexPolicy
from freight_lane_index.corridor_dual_index.service import CorridorDualIndexService
from freight_lane_index.lane_version_ring.service import LaneVersionRingService
from freight_lane_index.orphan_route_pruner.service import OrphanRoutePrunerService
from freight_lane_index.waybill_stream_buf.contracts import ShiftRecord
from freight_lane_index.weather_halt_rollback.contracts import WeatherClosureNotice
from freight_lane_index.weather_halt_rollback.service import WeatherHaltRollbackService


def _shift(sid: str, origin: str, dest: str, corridor: str, depart: int, arrive: int, tons: float = 10.0) -> ShiftRecord:
    return ShiftRecord(
        shift_id=sid,
        revision_seq=1,
        origin_city=origin,
        dest_city=dest,
        hub_city=origin,
        corridor_code=corridor,
        vehicle_bay=f"BAY-{sid}",
        depart_epoch_min=depart,
        arrive_epoch_min=arrive,
        capacity_tons=24.0,
        remaining_tons=tons,
        capacity_cbm=72.0,
        remaining_cbm=30.0,
        on_time_rate=0.95,
        rate_per_ton=380.0,
        service_tier="trunk_direct",
        cold_chain=False,
        hazmat_certified=False,
        status="ACTIVE",
        source_event_id=f"evt-{sid}",
    )


class TestWeatherHaltRollback(unittest.TestCase):
    """Tests for emergency weather halt impact assessment, rollback switching, and HMAC receipts."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.repo = LaneWalRepository(Path(self._tmp.name) / "wx.db")
        self.policy = CorridorIndexPolicy()
        self.ring = LaneVersionRingService(self.repo)
        self.index = CorridorDualIndexService(self.repo, self.policy)
        self.pruner = OrphanRoutePrunerService(self.repo)
        self.svc = WeatherHaltRollbackService(
            repo=self.repo,
            ring_service=self.ring,
            index_service=self.index,
            pruner_service=self.pruner,
            signing_key="unit-test-hmac-secret",
        )
        self.base_shifts = [
            _shift("G1-A", "BJS", "HRB", "G1-JINGHA", 450, 1380, tons=14.0),
            _shift("G1-B", "BJS", "HRB", "G1-JINGHA", 780, 1680, tons=12.0),
            _shift("G2-A", "SHG", "BJS", "G2-JINGHU", 480, 1320, tons=11.0),
            _shift("G42-A", "WUH", "CTU", "G42-HURONG", 510, 1350, tons=9.5),
        ]
        self.ring.publish_with_cas(0, self.base_shifts, self.policy.policy_digest(), "seed-g1")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_assess_impact_identifies_affected_corridor_and_tonnage(self) -> None:
        notice = WeatherClosureNotice(
            alert_id="wx-1",
            corridor_code="G1-JINGHA",
            origin_city="BJS",
            dest_city="HRB",
            weather_type="BLIZZARD",
            severity="RED",
            issued_by="ne-ctrl",
            effective_from_min=400,
            effective_until_min=1900,
            reason="blizzard closure",
        )
        impact = self.svc.assess_impact(notice)
        self.assertEqual(impact.affected_shift_ids, ["G1-A", "G1-B"])
        self.assertAlmostEqual(impact.cancelled_tons, 26.0, places=4)
        self.assertEqual(impact.recommended_action, "TARGETED_CORRIDOR_HALT")

    def test_targeted_corridor_halt_advances_generation_and_registers_tombstones(self) -> None:
        notice = WeatherClosureNotice(
            alert_id="wx-2",
            corridor_code="G1-JINGHA",
            origin_city="BJS",
            dest_city="HRB",
            weather_type="BLIZZARD",
            severity="RED",
            issued_by="ne-ctrl",
            effective_from_min=400,
            effective_until_min=1900,
            reason="highway snowpack",
        )
        receipt = self.svc.execute_halt_or_rollback(notice)
        self.assertEqual(receipt.action_mode, "TARGETED_CORRIDOR_HALT")
        self.assertEqual(receipt.from_generation, 1)
        self.assertEqual(receipt.to_generation, 2)
        self.assertEqual(receipt.cancelled_shift_ids, ["G1-A", "G1-B"])
        self.assertEqual(receipt.surviving_shift_count, 2)
        self.assertTrue(self.svc.verify_receipt(receipt))
        self.assertEqual(self.pruner.get_tombstoned_shift_ids(2), {"G1-A", "G1-B"})

    def test_forced_full_generation_rollback_mints_immutable_branch(self) -> None:
        # Publish gen 2 with extra faulty shifts
        extra = self.base_shifts + [_shift("G1-FAULT", "BJS", "HRB", "G1-JINGHA", 600, 1400, tons=8.0)]
        self.ring.publish_with_cas(1, extra, self.policy.policy_digest(), "bad-g2")
        notice = WeatherClosureNotice(
            alert_id="wx-rb",
            corridor_code="G1-JINGHA",
            origin_city="BJS",
            dest_city="HRB",
            weather_type="ICE_STORM",
            severity="BLACK",
            issued_by="hq-dispatch",
            effective_from_min=400,
            effective_until_min=1900,
            reason="corridor emergency rollback",
            force_full_rollback=True,
            rollback_target_generation=1,
        )

        # Historical gen-1 tombstone set must be empty and stay untouched.
        self.assertEqual(self.pruner.get_tombstoned_shift_ids(1), set())
        gen1_before = self.repo.get_generation(1)
        self.assertEqual(gen1_before["tombstone_count"], 0)

        receipt = self.svc.execute_halt_or_rollback(notice)
        self.assertEqual(receipt.action_mode, "FULL_GENERATION_ROLLBACK")
        self.assertEqual(receipt.from_generation, 2)
        # The rollback lands on a freshly minted branch generation, not on gen 1.
        self.assertEqual(receipt.to_generation, 3)
        self.assertEqual(receipt.details["rollback_target_generation"], 1)
        self.assertTrue(receipt.details["history_immutable"])
        self.assertEqual(self.ring.get_active_pointer().active_generation, 3)
        self.assertTrue(self.svc.verify_receipt(receipt))

        # The old generation and its tombstone ledger are never rewritten in place.
        gen1_after = self.repo.get_generation(1)
        self.assertEqual(gen1_after["tombstone_count"], 0)
        self.assertEqual(gen1_after["segment_checksum"], gen1_before["segment_checksum"])
        self.assertEqual(self.pruner.get_tombstoned_shift_ids(1), set())
        self.assertIsNone(self.repo.load_index_segment(1, self.policy.policy_digest()))

        # The branch carries the restored healthy content plus the closure tombs.
        self.assertEqual(
            self.pruner.get_tombstoned_shift_ids(3),
            {"G1-A", "G1-B", "G1-FAULT"},
        )
        active_gen, active_shifts = self.ring.get_active_shifts()
        self.assertEqual(active_gen, 3)
        self.assertEqual({s.shift_id for s in active_shifts}, {"G2-A", "G42-A"})

    def test_full_rollback_branch_keeps_old_segment_bytes_recoverable(self) -> None:
        """A persisted old inverted segment must survive a branch rollback unchanged."""
        self.index.materialize_segment(
            generation_id=1,
            shifts=self.base_shifts,
            tombstoned_shift_ids=set(),
            persist=True,
        )
        # Advance to a faulty generation 2 so the rollback target gen 1 is historical.
        self.ring.publish_with_cas(
            1,
            self.base_shifts + [_shift("G1-FAULT", "BJS", "HRB", "G1-JINGHA", 600, 1400, tons=8.0)],
            self.policy.policy_digest(),
            "bad-g2-seg",
        )
        seg_before = self.repo.load_index_segment(1, self.policy.policy_digest())
        self.assertIsNotNone(seg_before)
        checksum_before = seg_before["segment_checksum"]

        notice = WeatherClosureNotice(
            alert_id="wx-rb-seg",
            corridor_code="G1-JINGHA",
            origin_city="BJS",
            dest_city="HRB",
            weather_type="BLIZZARD",
            severity="RED",
            issued_by="hq-dispatch",
            effective_from_min=400,
            effective_until_min=1900,
            reason="rollback segment immutability",
            force_full_rollback=True,
            rollback_target_generation=1,
        )
        receipt = self.svc.execute_halt_or_rollback(notice)
        self.assertEqual(receipt.action_mode, "FULL_GENERATION_ROLLBACK")
        self.assertEqual(receipt.from_generation, 2)
        self.assertEqual(receipt.to_generation, 3)

        seg_after = self.repo.load_index_segment(1, self.policy.policy_digest())
        self.assertIsNotNone(seg_after)
        self.assertEqual(seg_after["segment_checksum"], checksum_before)
        # The new branch owns its own segment row under the new generation id.
        branch_seg = self.repo.load_index_segment(3, self.policy.policy_digest())
        self.assertIsNotNone(branch_seg)
        self.assertNotEqual(branch_seg["segment_checksum"], checksum_before)

    def test_tampered_receipt_fails_hmac_verification(self) -> None:
        notice = WeatherClosureNotice(
            alert_id="wx-sign",
            corridor_code="G2-JINGHU",
            origin_city="SHG",
            dest_city="BJS",
            weather_type="FOG",
            severity="ORANGE",
            issued_by="east-ctrl",
            effective_from_min=400,
            effective_until_min=1500,
            reason="dense fog",
        )
        receipt = self.svc.execute_halt_or_rollback(notice)
        self.assertTrue(self.svc.verify_receipt(receipt))
        tampered = replace(receipt, cancelled_tons=999.0)
        self.assertFalse(self.svc.verify_receipt(tampered))

    def test_non_overlapping_weather_window_is_no_op(self) -> None:
        notice = WeatherClosureNotice(
            alert_id="wx-late",
            corridor_code="G2-JINGHU",
            origin_city="SHG",
            dest_city="BJS",
            weather_type="FOG",
            severity="YELLOW",
            issued_by="east-ctrl",
            effective_from_min=1320,
            effective_until_min=1800,
            reason="post-arrival fog",
        )
        receipt = self.svc.execute_halt_or_rollback(notice)
        self.assertEqual(receipt.action_mode, "NO_OP_UNMATCHED")
        self.assertEqual(receipt.cancelled_shift_ids, [])
        self.assertEqual(receipt.to_generation, 1)

    def test_halt_with_stale_expected_generation_raises_cas_conflict(self) -> None:
        notice = WeatherClosureNotice(
            alert_id="wx-cas",
            corridor_code="G2-JINGHU",
            origin_city="SHG",
            dest_city="BJS",
            weather_type="BLIZZARD",
            severity="RED",
            issued_by="east-ctrl",
            effective_from_min=400,
            effective_until_min=1500,
            reason="cas check",
        )
        with self.assertRaises(GenerationConflictError):
            self.svc.execute_halt_or_rollback(notice, expected_generation=0)

    def test_invalid_severity_rejected(self) -> None:
        notice = WeatherClosureNotice(
            alert_id="wx-bad",
            corridor_code="G2-JINGHU",
            origin_city="SHG",
            dest_city="BJS",
            weather_type="WIND",
            severity="PURPLE",
            issued_by="east-ctrl",
            effective_from_min=400,
            effective_until_min=1500,
            reason="invalid level",
        )
        with self.assertRaises(ValueError):
            self.svc.assess_impact(notice)


if __name__ == "__main__":
    unittest.main()
