"""Unit tests for M3 lane_version_ring (TRAP-26)."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from freight_lane_index.core.lane_wal_repo import GenerationConflictError, LaneWalRepository
from freight_lane_index.lane_version_ring.service import LaneVersionRingService
from freight_lane_index.waybill_stream_buf.contracts import ShiftRecord


def _shift(sid: str, rem_tons: float = 10.0) -> ShiftRecord:
    return ShiftRecord(
        shift_id=sid,
        revision_seq=1,
        origin_city="SHG",
        dest_city="BJS",
        hub_city="NKG",
        corridor_code="G2-JINGHU",
        vehicle_bay=f"BAY-{sid}",
        depart_epoch_min=480,
        arrive_epoch_min=1320,
        capacity_tons=24.0,
        remaining_tons=rem_tons,
        capacity_cbm=78.0,
        remaining_cbm=40.0,
        on_time_rate=0.95,
        rate_per_ton=390.0,
        service_tier="trunk_direct",
        cold_chain=False,
        hazmat_certified=False,
        status="ACTIVE",
        source_event_id=f"evt-{sid}",
    )


class TestLaneVersionRing(unittest.TestCase):
    """Tests for SQLite WAL pointer ring, optimistic CAS switch, and rollback (TRAP-26)."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.repo = LaneWalRepository(Path(self._tmp.name) / "ring.db")
        self.svc = LaneVersionRingService(repo=self.repo, max_ring_generations=8)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_wal_journal_mode_enabled_and_bootstrap_pointer_zero(self) -> None:
        self.assertEqual(self.svc.wal_journal_mode(), "wal")
        ptr = self.svc.get_active_pointer()
        self.assertEqual(ptr.active_generation, 0)
        self.assertEqual(ptr.previous_generation, 0)

    def test_publish_with_cas_advances_generation_pointer(self) -> None:
        res1 = self.svc.publish_with_cas(
            expected_generation=0,
            shifts=[_shift("S1"), _shift("S2")],
            policy_digest="dig-1",
            reason="initial publish",
        )
        self.assertEqual(res1.generation_id, 1)
        self.assertEqual(res1.previous_generation, 0)
        gen, shifts = self.svc.get_active_shifts()
        self.assertEqual(gen, 1)
        self.assertEqual([s.shift_id for s in shifts], ["S1", "S2"])

    def test_trap26_stale_expected_generation_raises_conflict_without_overwriting(self) -> None:
        """TRAP-26: Concurrent publish with stale expected_generation must fail CAS and preserve active pointer."""
        c1 = self.svc.publish_with_cas(0, [_shift("S1")], "dig-1", "gen1")
        c2 = self.svc.publish_with_cas(c1.generation_id, [_shift("S1"), _shift("S2")], "dig-1", "gen2")
        self.assertEqual(c2.generation_id, 2)

        with self.assertRaises(GenerationConflictError) as ctx:
            self.svc.publish_with_cas(
                expected_generation=1,
                shifts=[_shift("S-CORRUPT")],
                policy_digest="dig-bad",
                reason="stale concurrent writer",
            )
        self.assertEqual(ctx.exception.expected_generation, 1)
        self.assertEqual(ctx.exception.actual_generation, 2)
        gen, active_shifts = self.svc.get_active_shifts()
        self.assertEqual(gen, 2)
        self.assertEqual([s.shift_id for s in active_shifts], ["S1", "S2"])

    def test_trap26_rollback_restores_verified_prior_generation_atomically(self) -> None:
        """TRAP-26: Atomic CAS rollback switches pointer back to verified gen 1 without data loss."""
        c1 = self.svc.publish_with_cas(0, [_shift("S1", 12.0)], "dig-1", "healthy-gen1")
        c2 = self.svc.publish_with_cas(c1.generation_id, [_shift("S1", 1.0), _shift("S2", 2.0)], "dig-1", "bad-gen2")
        rb = self.svc.rollback_to_generation(
            expected_generation=c2.generation_id,
            target_generation=c1.generation_id,
            reason="emergency rollback",
        )
        self.assertEqual(rb.from_generation, 2)
        self.assertEqual(rb.to_generation, 1)
        self.assertEqual(rb.restored_shift_count, 1)
        active_gen, shifts = self.svc.get_active_shifts()
        self.assertEqual(active_gen, 1)
        self.assertEqual(shifts[0].remaining_tons, 12.0)

    def test_trap26_rollback_rejects_stale_expected_generation(self) -> None:
        """TRAP-26: Rollback with wrong expected_generation raises GenerationConflictError."""
        c1 = self.svc.publish_with_cas(0, [_shift("S1")], "dig-1", "gen1")
        c2 = self.svc.publish_with_cas(c1.generation_id, [_shift("S1"), _shift("S2")], "dig-1", "gen2")
        with self.assertRaises(GenerationConflictError):
            self.svc.rollback_to_generation(expected_generation=0, target_generation=1, reason="stale")
        self.assertEqual(self.svc.get_active_pointer().active_generation, c2.generation_id)

    def test_find_rollback_candidate_returns_latest_healthy_prior(self) -> None:
        c1 = self.svc.publish_with_cas(0, [_shift("S1")], "dig-1", "gen1")
        c2 = self.svc.publish_with_cas(c1.generation_id, [_shift("S1"), _shift("S2")], "dig-1", "gen2")
        cand = self.svc.find_rollback_candidate(c2.generation_id)
        self.assertIsNotNone(cand)
        assert cand is not None
        self.assertEqual(cand.generation_id, c1.generation_id)

    def test_protected_generations_include_active_and_previous(self) -> None:
        c1 = self.svc.publish_with_cas(0, [_shift("S1")], "dig-1", "gen1")
        c2 = self.svc.publish_with_cas(c1.generation_id, [_shift("S2")], "dig-1", "gen2")
        protected = self.svc.get_protected_generations()
        self.assertIn(0, protected)
        self.assertIn(c1.generation_id, protected)
        self.assertIn(c2.generation_id, protected)


if __name__ == "__main__":
    unittest.main()
