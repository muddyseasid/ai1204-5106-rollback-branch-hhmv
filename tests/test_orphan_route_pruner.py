"""Unit tests for M6 orphan_route_pruner."""

from __future__ import annotations

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from freight_lane_index.core.lane_wal_repo import LaneWalRepository
from freight_lane_index.corridor_dual_index.contracts import CorridorIndexPolicy
from freight_lane_index.corridor_dual_index.service import CorridorDualIndexService
from freight_lane_index.orphan_route_pruner.service import OrphanRoutePrunerService
from freight_lane_index.waybill_stream_buf.contracts import ShiftRecord


def _mk_shift(sid: str, arrive: int = 1200) -> ShiftRecord:
    return ShiftRecord(
        shift_id=sid,
        revision_seq=1,
        origin_city="SHG",
        dest_city="BJS",
        hub_city="NKG",
        corridor_code="G2-JINGHU",
        vehicle_bay=f"BAY-{sid}",
        depart_epoch_min=480,
        arrive_epoch_min=arrive,
        capacity_tons=24.0,
        remaining_tons=12.0,
        capacity_cbm=72.0,
        remaining_cbm=36.0,
        on_time_rate=0.95,
        rate_per_ton=380.0,
        service_tier="trunk_direct",
        cold_chain=False,
        hazmat_certified=False,
        status="ACTIVE",
        source_event_id=f"e-{sid}",
    )


class TestOrphanRoutePruner(unittest.TestCase):
    """Tests for tombstone registration, dangling shift detection, and obsolete segment compaction."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.repo = LaneWalRepository(Path(self._tmp.name) / "prune.db")
        self.policy = CorridorIndexPolicy()
        self.index = CorridorDualIndexService(self.repo, self.policy)
        self.pruner = OrphanRoutePrunerService(self.repo, compaction_dead_ratio=0.25)
        self.shifts = [_mk_shift("S1", arrive=900), _mk_shift("S2", arrive=1400), _mk_shift("S3", arrive=1600)]

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_register_and_query_tombstones_in_wal(self) -> None:
        tombs = self.pruner.register_tombstones(
            generation_id=1,
            shift_ids=["S2", "S1", "S2"],
            corridor_code="G2-JINGHU",
            reason="snow halt",
            alert_id="wx-1",
        )
        self.assertEqual(len(tombs), 2)
        self.assertEqual(self.pruner.get_tombstoned_shift_ids(1), {"S1", "S2"})

    def test_scan_orphans_detects_tombstoned_shift_still_in_postings(self) -> None:
        seg = self.index.materialize_segment(generation_id=1, shifts=self.shifts, persist=True)
        self.pruner.register_tombstones(1, ["S2"], "G2-JINGHU", "fog halt", "wx-2")
        scan = self.pruner.scan_orphans(seg)
        self.assertEqual(scan.tombstoned_in_postings, ["S2"])
        self.assertEqual(scan.dangling_vector_ids, ["S2"])
        self.assertTrue(scan.compaction_recommended)

    def test_scan_orphans_detects_catalog_missing_dangling_posting(self) -> None:
        seg = self.index.materialize_segment(generation_id=1, shifts=self.shifts, persist=True)
        corrupted = replace(
            seg,
            od_postings={"SHG->BJS": ["S1", "S2", "S3", "GHOST-999"]},
        )
        scan = self.pruner.scan_orphans(corrupted)
        self.assertEqual(scan.missing_from_catalog, ["GHOST-999"])
        self.assertEqual(scan.total_orphans, 1)

    def test_scan_orphans_detects_expired_shifts_past_arrival_cutoff(self) -> None:
        seg = self.index.materialize_segment(generation_id=1, shifts=self.shifts, persist=True)
        scan = self.pruner.scan_orphans(seg, now_epoch_min=1000)
        self.assertEqual(scan.expired_shift_ids, ["S1"])

    def test_prune_and_compact_removes_tombstones_and_expired_shifts(self) -> None:
        seg = self.index.materialize_segment(generation_id=1, shifts=self.shifts, persist=True)
        self.pruner.register_tombstones(1, ["S2"], "G2-JINGHU", "blizzard", "wx-3")
        compacted, report = self.pruner.prune_and_compact(
            segment=seg,
            protected_generations={0, 1},
            now_epoch_min=1000,
        )
        self.assertEqual(report.pruned_shift_ids, ["S1", "S2"])
        self.assertEqual(compacted.total_active_shifts, 1)
        self.assertEqual(list(compacted.shift_catalog.keys()), ["S3"])
        self.assertEqual(compacted.od_postings["SHG->BJS"], ["S3"])
        self.assertEqual(report.dead_ratio_after, 0.0)
        self.assertEqual(report.compacted_tombstones, 1)

    def test_prune_and_compact_deletes_unprotected_obsolete_wal_segments(self) -> None:
        for gen in (1, 2, 3, 4):
            self.index.materialize_segment(generation_id=gen, shifts=self.shifts, persist=True)
        seg4 = self.index.materialize_segment(generation_id=4, shifts=self.shifts, persist=True)
        _, report = self.pruner.prune_and_compact(
            segment=seg4,
            protected_generations={0, 3, 4},
        )
        self.assertEqual(report.deleted_obsolete_segments, 2)
        self.assertIsNone(self.repo.load_index_segment(1, self.policy.policy_digest()))
        self.assertIsNone(self.repo.load_index_segment(2, self.policy.policy_digest()))
        self.assertIsNotNone(self.repo.load_index_segment(3, self.policy.policy_digest()))
        self.assertIsNotNone(self.repo.load_index_segment(4, self.policy.policy_digest()))

    def test_compacted_segment_recomputes_idf_and_checksum(self) -> None:
        seg = self.index.materialize_segment(generation_id=1, shifts=self.shifts, persist=True)
        self.pruner.register_tombstones(1, ["S1"], "G2-JINGHU", "halt", "wx-4")
        compacted, _ = self.pruner.prune_and_compact(seg, protected_generations={0, 1})
        self.assertNotEqual(compacted.segment_checksum, seg.segment_checksum)
        self.assertNotEqual(compacted.corridor_idf["G2-JINGHU"], seg.corridor_idf["G2-JINGHU"])


if __name__ == "__main__":
    unittest.main()
