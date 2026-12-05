"""Unit tests for M1 waybill_stream_buf (TRAP-23, TRAP-25)."""

from __future__ import annotations

import unittest
from typing import Any

from freight_lane_index.waybill_stream_buf.service import WaybillStreamBufferService


def _make_event(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "event_id": "evt-100",
        "shift_id": "SHG-BJS-0800-A1",
        "revision_seq": 1,
        "origin_city": "SHG",
        "dest_city": "BJS",
        "hub_city": "NKG",
        "corridor_code": "G2-JINGHU",
        "vehicle_bay": "BAY-SHG-01",
        "depart_epoch_min": 480,
        "arrive_epoch_min": 1200,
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
    }
    base.update(overrides)
    return base


class TestWaybillStreamBuffer(unittest.TestCase):
    """Tests covering stream sanitization, half-open window overlap (TRAP-23), and watermarks (TRAP-25)."""

    def test_trap23_adjacent_half_open_windows_do_not_conflict(self) -> None:
        """TRAP-23: [480, 600) and [600, 780) on the same bay share only boundary 600 and must both pass."""
        svc = WaybillStreamBufferService()
        self.assertFalse(svc.check_bay_window_conflict(480, 600, 600, 780))
        self.assertFalse(svc.check_bay_window_conflict(600, 780, 480, 600))
        report = svc.ingest_delta_stream(
            batch_id="b-adj",
            raw_events=[
                _make_event(event_id="e1", shift_id="S1", depart_epoch_min=480, arrive_epoch_min=600),
                _make_event(event_id="e2", shift_id="S2", depart_epoch_min=600, arrive_epoch_min=780),
            ],
        )
        self.assertEqual(report.accepted_count, 2)
        self.assertEqual(len(report.schedule_conflicts), 0)

    def test_trap23_overlapping_same_bay_windows_quarantined(self) -> None:
        """TRAP-23: True overlap [480, 605) vs [600, 780) on the same vehicle bay must be quarantined."""
        svc = WaybillStreamBufferService()
        self.assertTrue(svc.check_bay_window_conflict(480, 605, 600, 780))
        report = svc.ingest_delta_stream(
            batch_id="b-ovl",
            raw_events=[
                _make_event(event_id="e1", shift_id="S1", depart_epoch_min=480, arrive_epoch_min=605),
                _make_event(event_id="e2", shift_id="S2", depart_epoch_min=600, arrive_epoch_min=780),
            ],
        )
        self.assertEqual(report.accepted_count, 1)
        self.assertEqual(len(report.schedule_conflicts), 1)
        self.assertEqual(report.rejected_events[0].reason_code, "VEHICLE_BAY_WINDOW_OVERLAP")

    def test_trap23_zero_length_and_inverted_windows_rejected(self) -> None:
        """TRAP-23: Half-open window requires depart < arrive; equal or inverted windows are rejected."""
        svc = WaybillStreamBufferService()
        report = svc.ingest_delta_stream(
            batch_id="b-inv",
            raw_events=[
                _make_event(event_id="e-zero", shift_id="S-Z", depart_epoch_min=600, arrive_epoch_min=600),
                _make_event(event_id="e-back", shift_id="S-B", depart_epoch_min=900, arrive_epoch_min=850),
            ],
        )
        self.assertEqual(report.accepted_count, 0)
        self.assertEqual([r.reason_code for r in report.rejected_events], [
            "NON_HALF_OPEN_WINDOW",
            "NON_HALF_OPEN_WINDOW",
        ])

    def test_trap25_duplicate_event_id_idempotent_drop(self) -> None:
        """TRAP-25: Replayed duplicate event_id must be dropped idempotently without duplicating state."""
        svc = WaybillStreamBufferService()
        first = _make_event(event_id="dup-evt-1", shift_id="S1", revision_seq=1, remaining_tons=10.0)
        replay = _make_event(event_id="dup-evt-1", shift_id="S1", revision_seq=2, remaining_tons=5.0)
        report = svc.ingest_delta_stream("b-dup", [first, replay])
        self.assertEqual(report.accepted_count, 1)
        self.assertEqual(report.duplicate_event_ids, ["dup-evt-1"])
        self.assertEqual(report.accepted_records[0].remaining_tons, 10.0)

    def test_trap25_stale_revision_never_regresses_fresher_capacity(self) -> None:
        """TRAP-25: Out-of-order lower revision_seq must not overwrite fresher remaining tonnage."""
        svc = WaybillStreamBufferService()
        newer = _make_event(event_id="e-rev3", shift_id="S1", revision_seq=3, remaining_tons=7.5)
        stale = _make_event(event_id="e-rev2", shift_id="S1", revision_seq=2, remaining_tons=18.0)
        report = svc.ingest_delta_stream("b-ooo", [newer, stale])
        self.assertEqual(report.accepted_count, 1)
        self.assertEqual(report.stale_revision_events, ["e-rev2"])
        self.assertEqual(report.accepted_records[0].revision_seq, 3)
        self.assertEqual(report.accepted_records[0].remaining_tons, 7.5)

    def test_trap25_nan_inf_and_negative_capacity_quarantined(self) -> None:
        """TRAP-25: Dirty telemetry with NaN, Inf, negative tons, or exceeding capacity must be quarantined."""
        svc = WaybillStreamBufferService()
        dirty_batch = [
            _make_event(event_id="d1", shift_id="S-NAN", remaining_tons="NaN"),
            _make_event(event_id="d2", shift_id="S-INF", rate_per_ton=float("inf")),
            _make_event(event_id="d3", shift_id="S-NEG", remaining_tons=-1.0),
            _make_event(event_id="d4", shift_id="S-OVER", capacity_tons=10.0, remaining_tons=12.0),
            _make_event(event_id="d5", shift_id="S-SAME-CITY", origin_city="SHG", dest_city="SHG"),
        ]
        report = svc.ingest_delta_stream("b-dirty", dirty_batch)
        self.assertEqual(report.accepted_count, 0)
        self.assertEqual(report.rejected_count, 5)
        codes = {r.reason_code for r in report.rejected_events}
        self.assertIn("NON_FINITE_NUMERIC", codes)
        self.assertIn("INVALID_TONNAGE_BOUNDS", codes)
        self.assertIn("INVALID_CITY_PAIR", codes)

    def test_merge_into_snapshot_drops_cancelled_and_updates_active(self) -> None:
        """Merging accepted deltas updates active shifts and removes HALTED/CANCELLED shifts."""
        svc = WaybillStreamBufferService()
        base_rep = svc.ingest_delta_stream(
            "b1",
            [
                _make_event(event_id="e1", shift_id="S1", vehicle_bay="B1", revision_seq=1, remaining_tons=15.0),
                _make_event(event_id="e2", shift_id="S2", vehicle_bay="B2", revision_seq=1, remaining_tons=12.0),
            ],
        )
        delta_rep = svc.ingest_delta_stream(
            "b2",
            [
                _make_event(event_id="e3", shift_id="S1", vehicle_bay="B1", revision_seq=2, remaining_tons=9.0),
                _make_event(event_id="e4", shift_id="S2", vehicle_bay="B2", revision_seq=2, status="CANCELLED"),
            ],
            baseline_shifts=base_rep.accepted_records,
        )
        merged = svc.merge_into_snapshot(base_rep.accepted_records, delta_rep.accepted_records)
        self.assertEqual([r.shift_id for r in merged], ["S1"])
        self.assertEqual(merged[0].remaining_tons, 9.0)


if __name__ == "__main__":
    unittest.main()
