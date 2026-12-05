"""Core stream sanitization, half-open window overlap checks, and monotonic watermark engine."""

from __future__ import annotations

import math
from typing import Any

from freight_lane_index.waybill_stream_buf.contracts import (
    BatchIngestReport,
    RejectedShiftEvent,
    ShiftRecord,
    VALID_SERVICE_TIERS,
    VALID_SHIFT_STATUSES,
)

REQUIRED_TEXT_FIELDS = (
    "event_id",
    "shift_id",
    "origin_city",
    "dest_city",
    "corridor_code",
    "vehicle_bay",
)


def half_open_windows_overlap(start_a: int, end_a: int, start_b: int, end_b: int) -> bool:
    """Check whether two half-open time windows [start_a, end_a) and [start_b, end_b) overlap.

    Adjacent windows such as [480, 600) and [600, 780) share only the boundary point 600
    and strictly do NOT overlap under half-open interval semantics.
    """
    if start_a >= end_a or start_b >= end_b:
        return False
    return start_a < end_b and start_b < end_a


def parse_finite_float(value: Any, field_name: str) -> tuple[float | None, str | None]:
    """Parse a value into a finite float, rejecting booleans, NaN, and Inf."""
    if isinstance(value, bool) or value is None:
        return None, f"{field_name} must be a finite numeric value"
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None, f"{field_name} is not numeric: {value!r}"
    if not math.isfinite(parsed):
        return None, f"{field_name} is non-finite: {value!r}"
    return parsed, None


def parse_strict_int(value: Any, field_name: str) -> tuple[int | None, str | None]:
    """Parse a value into an integer, rejecting booleans, floats with fractional parts, and strings."""
    if isinstance(value, bool) or value is None:
        return None, f"{field_name} must be an integer"
    if isinstance(value, int):
        return value, None
    if isinstance(value, float):
        if math.isfinite(value) and value.is_integer():
            return int(value), None
        return None, f"{field_name} must be an exact integer: {value!r}"
    if isinstance(value, str):
        stripped = value.strip()
        if stripped and (stripped.isdigit() or (stripped[0] == "-" and stripped[1:].isdigit())):
            return int(stripped), None
    return None, f"{field_name} is not a valid integer: {value!r}"


def normalize_city_code(raw: Any) -> str:
    """Normalize a 3-letter city hub code to uppercase ASCII."""
    if not isinstance(raw, str):
        return ""
    return raw.strip().upper()


def validate_raw_shift_event(raw: dict[str, Any]) -> tuple[ShiftRecord | None, RejectedShiftEvent | None]:
    """Validate a raw shift event payload into a canonical ShiftRecord or a quarantine entry."""
    event_id = str(raw.get("event_id", "")).strip()
    shift_id = str(raw.get("shift_id", "")).strip()

    for key in REQUIRED_TEXT_FIELDS:
        val = raw.get(key)
        if not isinstance(val, str) or not val.strip():
            return None, RejectedShiftEvent(
                event_id=event_id or "missing-event-id",
                shift_id=shift_id or "missing-shift-id",
                reason_code="MISSING_REQUIRED_FIELD",
                detail=f"Required text field '{key}' is blank or missing",
            )

    origin = normalize_city_code(raw.get("origin_city"))
    dest = normalize_city_code(raw.get("dest_city"))
    hub = normalize_city_code(raw.get("hub_city") or origin)
    if len(origin) < 2 or len(dest) < 2 or origin == dest:
        return None, RejectedShiftEvent(
            event_id=event_id,
            shift_id=shift_id,
            reason_code="INVALID_CITY_PAIR",
            detail=f"Origin '{origin}' and destination '{dest}' must be distinct valid city codes",
        )

    rev, err = parse_strict_int(raw.get("revision_seq"), "revision_seq")
    if err or rev is None or rev < 1:
        return None, RejectedShiftEvent(
            event_id=event_id,
            shift_id=shift_id,
            reason_code="INVALID_REVISION_SEQ",
            detail=err or f"revision_seq must be >= 1, got {rev}",
            raw_revision_seq=rev,
        )

    depart_min, dep_err = parse_strict_int(raw.get("depart_epoch_min"), "depart_epoch_min")
    arrive_min, arr_err = parse_strict_int(raw.get("arrive_epoch_min"), "arrive_epoch_min")
    if dep_err or arr_err or depart_min is None or arrive_min is None:
        return None, RejectedShiftEvent(
            event_id=event_id,
            shift_id=shift_id,
            reason_code="INVALID_TIME_WINDOW",
            detail=dep_err or arr_err or "departure/arrival timestamps invalid",
            raw_revision_seq=rev,
        )
    if depart_min < 0 or arrive_min <= depart_min:
        return None, RejectedShiftEvent(
            event_id=event_id,
            shift_id=shift_id,
            reason_code="NON_HALF_OPEN_WINDOW",
            detail=f"Half-open window requires 0 <= depart < arrive, got [{depart_min}, {arrive_min})",
            raw_revision_seq=rev,
        )

    cap_tons, e1 = parse_finite_float(raw.get("capacity_tons"), "capacity_tons")
    rem_tons, e2 = parse_finite_float(raw.get("remaining_tons"), "remaining_tons")
    cap_cbm, e3 = parse_finite_float(raw.get("capacity_cbm"), "capacity_cbm")
    rem_cbm, e4 = parse_finite_float(raw.get("remaining_cbm"), "remaining_cbm")
    on_time, e5 = parse_finite_float(raw.get("on_time_rate"), "on_time_rate")
    rate, e6 = parse_finite_float(raw.get("rate_per_ton"), "rate_per_ton")
    first_num_err = e1 or e2 or e3 or e4 or e5 or e6
    if first_num_err is not None:
        return None, RejectedShiftEvent(
            event_id=event_id,
            shift_id=shift_id,
            reason_code="NON_FINITE_NUMERIC",
            detail=first_num_err,
            raw_revision_seq=rev,
        )

    assert cap_tons is not None and rem_tons is not None
    assert cap_cbm is not None and rem_cbm is not None
    assert on_time is not None and rate is not None

    if cap_tons <= 0.0 or rem_tons < 0.0 or rem_tons > cap_tons:
        return None, RejectedShiftEvent(
            event_id=event_id,
            shift_id=shift_id,
            reason_code="INVALID_TONNAGE_BOUNDS",
            detail=f"Tonnage out of bounds: remaining={rem_tons}, capacity={cap_tons}",
            raw_revision_seq=rev,
        )
    if cap_cbm <= 0.0 or rem_cbm < 0.0 or rem_cbm > cap_cbm:
        return None, RejectedShiftEvent(
            event_id=event_id,
            shift_id=shift_id,
            reason_code="INVALID_VOLUME_BOUNDS",
            detail=f"Volume out of bounds: remaining={rem_cbm}, capacity={cap_cbm}",
            raw_revision_seq=rev,
        )
    if not (0.0 <= on_time <= 1.0) or rate <= 0.0:
        return None, RejectedShiftEvent(
            event_id=event_id,
            shift_id=shift_id,
            reason_code="INVALID_SLA_OR_RATE",
            detail=f"on_time_rate={on_time} must be in [0,1] and rate_per_ton={rate} > 0",
            raw_revision_seq=rev,
        )

    tier = str(raw.get("service_tier", "")).strip()
    if tier not in VALID_SERVICE_TIERS:
        return None, RejectedShiftEvent(
            event_id=event_id,
            shift_id=shift_id,
            reason_code="UNSUPPORTED_SERVICE_TIER",
            detail=f"Unsupported service_tier '{tier}'",
            raw_revision_seq=rev,
        )

    status = str(raw.get("status", "ACTIVE")).strip().upper()
    if status not in VALID_SHIFT_STATUSES:
        return None, RejectedShiftEvent(
            event_id=event_id,
            shift_id=shift_id,
            reason_code="UNSUPPORTED_SHIFT_STATUS",
            detail=f"Unsupported status '{status}'",
            raw_revision_seq=rev,
        )

    record = ShiftRecord(
        shift_id=shift_id,
        revision_seq=rev,
        origin_city=origin,
        dest_city=dest,
        hub_city=hub,
        corridor_code=str(raw["corridor_code"]).strip().upper(),
        vehicle_bay=str(raw["vehicle_bay"]).strip().upper(),
        depart_epoch_min=depart_min,
        arrive_epoch_min=arrive_min,
        capacity_tons=round(cap_tons, 4),
        remaining_tons=round(rem_tons, 4),
        capacity_cbm=round(cap_cbm, 4),
        remaining_cbm=round(rem_cbm, 4),
        on_time_rate=round(on_time, 6),
        rate_per_ton=round(rate, 4),
        service_tier=tier,
        cold_chain=bool(raw.get("cold_chain", False)),
        hazmat_certified=bool(raw.get("hazmat_certified", False)),
        status=status,
        source_event_id=event_id,
    )
    return record, None


class StreamValidationEngine:
    """Stateful validator enforcing idempotent event dedup, monotonic revisions, and bay overlap checks."""

    def __init__(self) -> None:
        self._seen_event_ids: set[str] = set()
        self._high_water_revisions: dict[str, int] = {}

    def seed_existing_shifts(self, existing: list[ShiftRecord]) -> None:
        """Seed high-water revision marks from the active generation's existing shifts."""
        for rec in existing:
            prev = self._high_water_revisions.get(rec.shift_id, 0)
            if rec.revision_seq > prev:
                self._high_water_revisions[rec.shift_id] = rec.revision_seq

    def seed_committed_history(self, records: list[ShiftRecord]) -> None:
        """Seed idempotency keys and revision watermarks from every committed generation.

        Unlike :meth:`seed_existing_shifts` (active snapshot only), this makes a
        fresh writer process aware of events/revisions that were already committed
        in superseded generations. After a pointer rollback a late old-generation
        event that reuses the same stable ``shift_id`` (and an already-seen event
        id or revision) is therefore quarantined instead of overwriting the
        restored current state.
        """
        for rec in records:
            if rec.source_event_id:
                self._seen_event_ids.add(rec.source_event_id)
            prev = self._high_water_revisions.get(rec.shift_id, 0)
            if rec.revision_seq > prev:
                self._high_water_revisions[rec.shift_id] = rec.revision_seq

    @staticmethod
    def _event_generation_marker(raw: dict[str, Any]) -> int | None:
        """Extract an optional producer generation fence from a raw event payload."""
        for key in ("generation_id", "fence_generation", "source_generation", "base_generation"):
            if key not in raw or raw[key] is None:
                continue
            value = raw[key]
            if isinstance(value, bool):
                continue
            if isinstance(value, int):
                return value
            if isinstance(value, str) and value.strip().lstrip("-").isdigit():
                return int(value.strip())
            if isinstance(value, float) and math.isfinite(value) and value.is_integer():
                return int(value)
        return None

    def process_batch(
        self,
        batch_id: str,
        raw_events: list[dict[str, Any]],
        baseline_shifts: list[ShiftRecord] | None = None,
        history_shifts: list[ShiftRecord] | None = None,
        fence_generation: int | None = None,
    ) -> BatchIngestReport:
        """Sanitize, deduplicate, watermark-filter, and check bay half-open overlaps."""
        if history_shifts:
            self.seed_committed_history(history_shifts)
        if baseline_shifts:
            self.seed_existing_shifts(baseline_shifts)

        accepted_by_shift: dict[str, ShiftRecord] = {}
        rejected: list[RejectedShiftEvent] = []
        dup_ids: list[str] = []
        stale_ids: list[str] = []
        conflicts: list[dict[str, Any]] = []

        # Map vehicle_bay -> list of active ShiftRecords already committed in baseline
        bay_occupancy: dict[str, dict[str, ShiftRecord]] = {}
        for rec in baseline_shifts or []:
            if rec.status == "ACTIVE":
                bay_occupancy.setdefault(rec.vehicle_bay, {})[rec.shift_id] = rec

        for raw in raw_events:
            if not isinstance(raw, dict):
                rejected.append(
                    RejectedShiftEvent(
                        event_id="malformed-non-object",
                        shift_id="unknown",
                        reason_code="MALFORMED_PAYLOAD",
                        detail="Event entry is not a JSON object",
                    )
                )
                continue

            event_id = str(raw.get("event_id", "")).strip()
            shift_id = str(raw.get("shift_id", "")).strip()

            # Generation fence (TRAP-55): an event explicitly tagged with a
            # superseded/old generation must never be applied to the active
            # pointer after a rollback, even when it reuses the same shift code.
            marker_gen = self._event_generation_marker(raw)
            if fence_generation is not None and marker_gen is not None and marker_gen != int(fence_generation):
                rejected.append(
                    RejectedShiftEvent(
                        event_id=event_id or "missing-event-id",
                        shift_id=shift_id or "missing-shift-id",
                        reason_code="STALE_GENERATION_FENCE",
                        detail=(
                            f"Event fenced to generation {marker_gen} but active "
                            f"generation is {int(fence_generation)}; late old-generation "
                            f"write is quarantined and must not take effect"
                        ),
                    )
                )
                stale_ids.append(event_id or shift_id or "unknown")
                continue

            if event_id and event_id in self._seen_event_ids:
                dup_ids.append(event_id)
                rejected.append(
                    RejectedShiftEvent(
                        event_id=event_id,
                        shift_id=str(raw.get("shift_id", "")).strip() or "unknown",
                        reason_code="DUPLICATE_EVENT_ID",
                        detail=f"Event '{event_id}' already processed idempotently",
                    )
                )
                continue

            record, err = validate_raw_shift_event(raw)
            if err is not None or record is None:
                rejected.append(err if err is not None else RejectedShiftEvent(
                    event_id=event_id or "unknown",
                    shift_id="unknown",
                    reason_code="VALIDATION_FAILED",
                    detail="Unknown validation error",
                ))
                continue

            # Register seen event_id only after syntactic identity is established
            self._seen_event_ids.add(record.source_event_id)

            hwm = self._high_water_revisions.get(record.shift_id, 0)
            if record.revision_seq <= hwm:
                stale_ids.append(record.source_event_id)
                rejected.append(
                    RejectedShiftEvent(
                        event_id=record.source_event_id,
                        shift_id=record.shift_id,
                        reason_code="STALE_REVISION_REGRESSION",
                        detail=(
                            f"Rejected stale revision_seq={record.revision_seq} "
                            f"<= high-water mark {hwm} for shift {record.shift_id}"
                        ),
                        raw_revision_seq=record.revision_seq,
                    )
                )
                continue

            # Check half-open schedule window overlap on the same vehicle bay (TRAP-23)
            bay_map = bay_occupancy.setdefault(record.vehicle_bay, {})
            overlap_peer: ShiftRecord | None = None
            if record.status == "ACTIVE":
                for peer_id, peer in bay_map.items():
                    if peer_id == record.shift_id:
                        continue
                    if half_open_windows_overlap(
                        record.depart_epoch_min,
                        record.arrive_epoch_min,
                        peer.depart_epoch_min,
                        peer.arrive_epoch_min,
                    ):
                        overlap_peer = peer
                        break

            if overlap_peer is not None:
                conflicts.append({
                    "event_id": record.source_event_id,
                    "shift_id": record.shift_id,
                    "vehicle_bay": record.vehicle_bay,
                    "window": [record.depart_epoch_min, record.arrive_epoch_min],
                    "conflicting_shift_id": overlap_peer.shift_id,
                    "conflicting_window": [overlap_peer.depart_epoch_min, overlap_peer.arrive_epoch_min],
                })
                rejected.append(
                    RejectedShiftEvent(
                        event_id=record.source_event_id,
                        shift_id=record.shift_id,
                        reason_code="VEHICLE_BAY_WINDOW_OVERLAP",
                        detail=(
                            f"Bay {record.vehicle_bay} window [{record.depart_epoch_min}, {record.arrive_epoch_min}) "
                            f"overlaps shift {overlap_peer.shift_id} "
                            f"[{overlap_peer.depart_epoch_min}, {overlap_peer.arrive_epoch_min})"
                        ),
                        raw_revision_seq=record.revision_seq,
                    )
                )
                continue

            self._high_water_revisions[record.shift_id] = record.revision_seq
            accepted_by_shift[record.shift_id] = record
            if record.status == "ACTIVE":
                bay_map[record.shift_id] = record
            else:
                bay_map.pop(record.shift_id, None)

        ordered_accepted = [accepted_by_shift[k] for k in sorted(accepted_by_shift)]
        return BatchIngestReport(
            batch_id=batch_id,
            total_received=len(raw_events),
            accepted_records=ordered_accepted,
            rejected_events=rejected,
            duplicate_event_ids=dup_ids,
            stale_revision_events=stale_ids,
            schedule_conflicts=conflicts,
        )
