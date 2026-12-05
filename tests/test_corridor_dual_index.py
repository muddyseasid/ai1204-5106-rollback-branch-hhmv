"""Unit tests for M2 corridor_dual_index (TRAP-54)."""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

from freight_lane_index.core.lane_wal_repo import LaneWalRepository
from freight_lane_index.corridor_dual_index.contracts import CorridorIndexPolicy
from freight_lane_index.corridor_dual_index.service import CorridorDualIndexService
from freight_lane_index.waybill_stream_buf.contracts import ShiftRecord


def _sample_shifts() -> list[ShiftRecord]:
    return [
        ShiftRecord(
            shift_id="SHG-BJS-0800-A1",
            revision_seq=1,
            origin_city="SHG",
            dest_city="BJS",
            hub_city="NKG",
            corridor_code="G2-JINGHU",
            vehicle_bay="BAY-1",
            depart_epoch_min=480,
            arrive_epoch_min=1320,
            capacity_tons=24.0,
            remaining_tons=12.0,
            capacity_cbm=78.0,
            remaining_cbm=40.0,
            on_time_rate=0.96,
            rate_per_ton=380.0,
            service_tier="trunk_direct",
            cold_chain=False,
            hazmat_certified=False,
            status="ACTIVE",
            source_event_id="e1",
        ),
        ShiftRecord(
            shift_id="SHG-BJS-1030-A2",
            revision_seq=1,
            origin_city="SHG",
            dest_city="BJS",
            hub_city="JNA",
            corridor_code="G2-JINGHU",
            vehicle_bay="BAY-2",
            depart_epoch_min=630,
            arrive_epoch_min=1410,
            capacity_tons=20.0,
            remaining_tons=16.0,
            capacity_cbm=66.0,
            remaining_cbm=50.0,
            on_time_rate=0.99,
            rate_per_ton=420.0,
            service_tier="express_trunk",
            cold_chain=True,
            hazmat_certified=False,
            status="ACTIVE",
            source_event_id="e2",
        ),
    ]


class TestCorridorDualIndex(unittest.TestCase):
    """Tests for dual-mode OD postings, dense timeliness vectors, and config-digest cache (TRAP-54)."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.repo = LaneWalRepository(Path(self._tmp.name) / "idx.db")
        self.policy = CorridorIndexPolicy()
        self.svc = CorridorDualIndexService(repo=self.repo, default_policy=self.policy)
        self.shifts = _sample_shifts()

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_dual_mode_segment_builds_postings_and_unit_vectors(self) -> None:
        seg = self.svc.materialize_segment(generation_id=1, shifts=self.shifts, persist=True)
        self.assertEqual(seg.od_postings["SHG->BJS"], ["SHG-BJS-0800-A1", "SHG-BJS-1030-A2"])
        self.assertEqual(seg.total_active_shifts, 2)
        for vec in seg.route_vectors.values():
            self.assertEqual(len(vec), 6)
            norm = math.sqrt(sum(v * v for v in vec))
            self.assertAlmostEqual(norm, 1.0, places=5)

    def test_cache_hits_on_identical_generation_and_policy_digest(self) -> None:
        seg1 = self.svc.materialize_segment(generation_id=1, shifts=self.shifts, persist=True)
        seg2 = self.svc.materialize_segment(generation_id=1, shifts=self.shifts, persist=True)
        self.assertEqual(seg1.segment_checksum, seg2.segment_checksum)
        stats = self.svc.cache_stats()
        self.assertEqual(stats.misses, 1)
        self.assertEqual(stats.hits, 1)
        self.assertEqual(stats.policy_invalidations, 0)

    def test_trap54_policy_scale_change_invalidates_cached_segment(self) -> None:
        """TRAP-54: Changing policy vector_scales changes policy_digest and forces cache invalidation/rebuild."""
        seg_v1 = self.svc.materialize_segment(generation_id=1, shifts=self.shifts, policy=self.policy)
        modified_policy = CorridorIndexPolicy.from_dict({
            **self.policy.to_dict(),
            "vector_scales": {
                **self.policy.vector_scales,
                "on_time_rate_norm": 3.5,
                "rate_competitiveness_norm": 0.2,
            },
        })
        self.assertNotEqual(self.policy.policy_digest(), modified_policy.policy_digest())
        seg_v2 = self.svc.materialize_segment(generation_id=1, shifts=self.shifts, policy=modified_policy)

        self.assertNotEqual(seg_v1.policy_digest, seg_v2.policy_digest)
        self.assertNotEqual(seg_v1.segment_checksum, seg_v2.segment_checksum)
        self.assertNotEqual(seg_v1.route_vectors["SHG-BJS-0800-A1"], seg_v2.route_vectors["SHG-BJS-0800-A1"])
        stats = self.svc.cache_stats()
        self.assertGreaterEqual(stats.policy_invalidations, 1)

    def test_trap54_tombstone_set_change_does_not_serve_stale_segment(self) -> None:
        """TRAP-54: Changing tombstoned shift IDs under same generation must bypass cached segment."""
        seg_full = self.svc.materialize_segment(generation_id=1, shifts=self.shifts, tombstoned_shift_ids=set())
        seg_halted = self.svc.materialize_segment(
            generation_id=1,
            shifts=self.shifts,
            tombstoned_shift_ids={"SHG-BJS-1030-A2"},
        )
        self.assertEqual(seg_full.total_active_shifts, 2)
        self.assertEqual(seg_halted.total_active_shifts, 1)
        self.assertNotIn("SHG-BJS-1030-A2", seg_halted.od_postings["SHG->BJS"])
        self.assertEqual(seg_halted.dead_shift_ids, ["SHG-BJS-1030-A2"])

    def test_wal_persisted_segment_reloads_on_fresh_service(self) -> None:
        seg_orig = self.svc.materialize_segment(generation_id=1, shifts=self.shifts, persist=True)
        fresh_svc = CorridorDualIndexService(repo=self.repo, default_policy=self.policy)
        seg_reloaded = fresh_svc.materialize_segment(generation_id=1, shifts=[], persist=False)
        self.assertEqual(seg_reloaded.segment_checksum, seg_orig.segment_checksum)
        self.assertEqual(seg_reloaded.total_active_shifts, 2)

    def test_policy_digest_is_deterministic_across_key_order(self) -> None:
        p1 = CorridorIndexPolicy.from_dict({
            "channel_weights": {"sla_reliability": 0.22, "corridor_lexical": 0.42, "timeliness_vector": 0.36},
            "softmax_temperature": 0.85,
        })
        p2 = CorridorIndexPolicy.from_dict({
            "softmax_temperature": 0.85,
            "channel_weights": {"corridor_lexical": 0.42, "timeliness_vector": 0.36, "sla_reliability": 0.22},
        })
        self.assertEqual(p1.policy_digest(), p2.policy_digest())

    def test_evict_generation_cache_removes_cached_entries(self) -> None:
        self.svc.materialize_segment(generation_id=1, shifts=self.shifts, persist=False)
        evicted = self.svc.invalidate_generation_cache(1)
        self.assertEqual(evicted, 1)
        self.assertEqual(self.svc.cache_stats().cached_entries, 0)


if __name__ == "__main__":
    unittest.main()
