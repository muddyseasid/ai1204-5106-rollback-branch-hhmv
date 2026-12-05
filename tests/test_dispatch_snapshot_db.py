"""Unit tests for M7 dispatch_snapshot_db."""

from __future__ import annotations

import hashlib
import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from freight_lane_index import FreightLanePlatform
from freight_lane_index.dispatch_snapshot_db.conservation_auditor import (
    audit_zero_ghost_routes,
    verify_generation_conservation,
)
from freight_lane_index.dispatch_snapshot_db.contracts import ReplayLedgerTotals
from freight_lane_index.weather_halt_rollback.contracts import WeatherClosureNotice


def _events() -> list[dict[str, object]]:
    return [
        {
            "event_id": "e1",
            "shift_id": "SHG-BJS-01",
            "revision_seq": 1,
            "origin_city": "SHG",
            "dest_city": "BJS",
            "hub_city": "NKG",
            "corridor_code": "G2-JINGHU",
            "vehicle_bay": "BAY-1",
            "depart_epoch_min": 480,
            "arrive_epoch_min": 1320,
            "capacity_tons": 24.0,
            "remaining_tons": 12.0,
            "capacity_cbm": 78.0,
            "remaining_cbm": 38.0,
            "on_time_rate": 0.96,
            "rate_per_ton": 380.0,
            "service_tier": "trunk_direct",
            "cold_chain": False,
            "hazmat_certified": False,
            "status": "ACTIVE",
        },
        {
            "event_id": "e2",
            "shift_id": "BJS-HRB-01",
            "revision_seq": 1,
            "origin_city": "BJS",
            "dest_city": "HRB",
            "hub_city": "SYX",
            "corridor_code": "G1-JINGHA",
            "vehicle_bay": "BAY-2",
            "depart_epoch_min": 450,
            "arrive_epoch_min": 1380,
            "capacity_tons": 25.0,
            "remaining_tons": 15.0,
            "capacity_cbm": 80.0,
            "remaining_cbm": 50.0,
            "on_time_rate": 0.92,
            "rate_per_ton": 400.0,
            "service_tier": "trunk_direct",
            "cold_chain": False,
            "hazmat_certified": False,
            "status": "ACTIVE",
        },
    ]


class TestDispatchSnapshotDb(unittest.TestCase):
    """Tests for replay conservation audit, zero-ghost route probe, and atomic JSON snapshot export."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.platform = FreightLanePlatform(db_path=self.root / "audit.db")
        self.platform.publish_delta_batch("b-init", _events())

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def test_conservation_and_zero_ghosts_pass_after_normal_publish(self) -> None:
        ledger = ReplayLedgerTotals(
            total_events_received=2,
            accepted_delta_count=2,
            rejected_event_count=0,
            unique_baseline_plus_accepted=2,
            expected_halted_count=0,
        )
        record = self.platform.run_audit(ledger=ledger)
        self.assertTrue(record.conservation_ok)
        self.assertEqual(record.ghost_count, 0)
        self.assertEqual(record.conservation.wal_shift_count, 2)
        self.assertAlmostEqual(record.conservation.wal_remaining_tons, 27.0, places=4)

    def test_conservation_and_zero_ghosts_pass_after_weather_halt(self) -> None:
        notice = WeatherClosureNotice(
            alert_id="wx-g1",
            corridor_code="G1-JINGHA",
            origin_city="BJS",
            dest_city="HRB",
            weather_type="BLIZZARD",
            severity="RED",
            issued_by="ctrl",
            effective_from_min=400,
            effective_until_min=1600,
            reason="blizzard closure",
        )
        self.platform.halt_corridor(notice)
        ledger = ReplayLedgerTotals(
            total_events_received=2,
            accepted_delta_count=2,
            rejected_event_count=0,
            unique_baseline_plus_accepted=2,
            expected_halted_count=1,
        )
        record = self.platform.run_audit(ledger=ledger, extra_probe_pairs=[("BJS", "HRB")])
        self.assertTrue(record.conservation_ok)
        self.assertEqual(record.ghost_count, 0)
        self.assertIn("BJS-HRB-01", record.ghost_audit.checked_tombstone_ids)
        self.assertEqual(record.conservation.wal_shift_count, 1)

    def test_atomic_json_export_matches_manifest_sha256(self) -> None:
        export_file = self.root / "exports" / "snapshot.json"
        record = self.platform.run_audit(export_path=export_file)
        self.assertTrue(export_file.is_file())
        raw = export_file.read_bytes()
        self.assertEqual(hashlib.sha256(raw).hexdigest(), record.manifest_sha256)
        loaded = json.loads(raw.decode("utf-8"))
        self.assertEqual(loaded["audit_id"], record.audit_id)
        self.assertEqual(len(loaded["active_shifts"]), 2)
        # Ensure no lingering temp files in export dir
        tmp_leftovers = [p for p in export_file.parent.iterdir() if p.name.endswith(".tmp")]
        self.assertEqual(tmp_leftovers, [])

    def test_conservation_detects_missing_shift_in_corrupted_segment(self) -> None:
        active_gen, wal_shifts = self.platform.version_ring.get_active_shifts()
        seg = self.platform.dual_index.materialize_segment(active_gen, wal_shifts)
        broken_seg = replace(
            seg,
            shift_catalog={k: v for k, v in seg.shift_catalog.items() if k != "BJS-HRB-01"},
        )
        check = verify_generation_conservation(active_gen, wal_shifts, broken_seg, set())
        self.assertFalse(check.conservation_ok)
        self.assertFalse(check.index_parity_ok)
        self.assertTrue(check.discrepancies)

    def test_ghost_audit_detects_leaked_tombstone_in_segment(self) -> None:
        active_gen, wal_shifts = self.platform.version_ring.get_active_shifts()
        seg = self.platform.dual_index.materialize_segment(active_gen, wal_shifts)
        ghost_res = audit_zero_ghost_routes(
            generation_id=active_gen,
            segment=seg,
            tombstone_ids={"BJS-HRB-01"},
            matcher_service=self.platform.route_matcher,
            probe_od_pairs=[("BJS", "HRB")],
        )
        self.assertFalse(ghost_res.zero_ghosts_ok)
        self.assertEqual(ghost_res.segment_ghost_ids, ["BJS-HRB-01"])
        self.assertGreaterEqual(ghost_res.ghost_count, 1)

    def test_conservation_detects_ledger_shift_count_mismatch(self) -> None:
        active_gen, wal_shifts = self.platform.version_ring.get_active_shifts()
        seg = self.platform.dual_index.materialize_segment(active_gen, wal_shifts)
        bad_ledger = ReplayLedgerTotals(
            total_events_received=5,
            accepted_delta_count=5,
            rejected_event_count=0,
            unique_baseline_plus_accepted=5,
            expected_halted_count=0,
        )
        check = verify_generation_conservation(active_gen, wal_shifts, seg, set(), ledger=bad_ledger)
        self.assertFalse(check.event_accounting_ok)
        self.assertFalse(check.conservation_ok)

    def test_audit_history_persisted_in_sqlite_wal(self) -> None:
        rec1 = self.platform.run_audit()
        rec2 = self.platform.run_audit()
        history = self.platform.snapshot_db.list_audit_history(limit=10)
        ids = {item["audit_id"] for item in history}
        self.assertIn(rec1.audit_id, ids)
        self.assertIn(rec2.audit_id, ids)


if __name__ == "__main__":
    unittest.main()
