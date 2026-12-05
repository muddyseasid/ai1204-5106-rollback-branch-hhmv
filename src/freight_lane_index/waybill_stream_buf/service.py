"""Public service facade for M1 waybill_stream_buf."""

from __future__ import annotations

from typing import Any

from freight_lane_index.waybill_stream_buf.contracts import (
    BatchIngestReport,
    ShiftRecord,
)
from freight_lane_index.waybill_stream_buf.stream_validator import (
    StreamValidationEngine,
    half_open_windows_overlap,
)


class WaybillStreamBufferService:
    """Service coordinating trunk shift capacity delta ingestion, deduplication, and merging."""

    def __init__(self) -> None:
        self._engine = StreamValidationEngine()

    def ingest_delta_stream(
        self,
        batch_id: str,
        raw_events: list[dict[str, Any]],
        baseline_shifts: list[ShiftRecord] | None = None,
        history_shifts: list[ShiftRecord] | None = None,
        fence_generation: int | None = None,
    ) -> BatchIngestReport:
        """Validate a batch of shift capacity change events against baseline schedules."""
        return self._engine.process_batch(
            batch_id=batch_id,
            raw_events=raw_events,
            baseline_shifts=baseline_shifts,
            history_shifts=history_shifts,
            fence_generation=fence_generation,
        )

    def merge_into_snapshot(
        self,
        baseline_shifts: list[ShiftRecord],
        accepted_deltas: list[ShiftRecord],
    ) -> list[ShiftRecord]:
        """Apply accepted shift deltas onto baseline records and drop non-active shifts."""
        merged: dict[str, ShiftRecord] = {rec.shift_id: rec for rec in baseline_shifts}
        for delta in accepted_deltas:
            if delta.status == "ACTIVE":
                merged[delta.shift_id] = delta
            else:
                merged.pop(delta.shift_id, None)
        return [merged[key] for key in sorted(merged)]

    def check_bay_window_conflict(
        self,
        start_a: int,
        end_a: int,
        start_b: int,
        end_b: int,
    ) -> bool:
        """Expose half-open window overlap predicate for external callers and diagnostics."""
        return half_open_windows_overlap(start_a, end_a, start_b, end_b)

    def reset_watermarks(self) -> None:
        """Reset in-memory event deduplication and revision high-water marks."""
        self._engine = StreamValidationEngine()
