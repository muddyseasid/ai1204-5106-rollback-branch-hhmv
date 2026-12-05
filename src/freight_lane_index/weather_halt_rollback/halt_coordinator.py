"""Core weather halt impact analyzer, rollback coordinator, and HMAC receipt signer."""

from __future__ import annotations

import hashlib
import hmac
import json
from typing import Any

from freight_lane_index.waybill_stream_buf.contracts import ShiftRecord
from freight_lane_index.weather_halt_rollback.contracts import (
    HaltImpactAssessment,
    HaltRollbackReceipt,
    VALID_SEVERITIES,
    WeatherClosureNotice,
)


def shift_matches_closure(shift: ShiftRecord, notice: WeatherClosureNotice) -> bool:
    """Check whether a shift falls within a closure alert's corridor/OD and half-open window."""
    if notice.effective_until_min <= notice.effective_from_min:
        return False
    # Half-open time intersection between shift [depart, arrive) and closure [from, until)
    time_intersects = (
        shift.depart_epoch_min < notice.effective_until_min
        and notice.effective_from_min < shift.arrive_epoch_min
    )
    if not time_intersects:
        return False

    corridor_hit = bool(notice.corridor_code) and shift.corridor_code == notice.corridor_code
    od_hit = (
        bool(notice.origin_city)
        and bool(notice.dest_city)
        and shift.origin_city == notice.origin_city
        and shift.dest_city == notice.dest_city
    )
    hub_hit = (
        bool(notice.origin_city)
        and not notice.dest_city
        and not notice.corridor_code
        and (shift.origin_city == notice.origin_city or shift.hub_city == notice.origin_city)
    )
    return corridor_hit or od_hit or hub_hit


def assess_closure_impact(
    active_generation: int,
    active_shifts: list[ShiftRecord],
    notice: WeatherClosureNotice,
    full_rollback_affected_ratio: float = 0.65,
) -> tuple[HaltImpactAssessment, list[ShiftRecord], list[ShiftRecord]]:
    """Classify active shifts into affected vs surviving and decide rollback strategy."""
    if notice.severity not in VALID_SEVERITIES:
        raise ValueError(f"Unsupported weather closure severity: {notice.severity!r}")

    affected: list[ShiftRecord] = []
    surviving: list[ShiftRecord] = []
    for rec in sorted(active_shifts, key=lambda item: item.shift_id):
        if shift_matches_closure(rec, notice):
            affected.append(rec)
        else:
            surviving.append(rec)

    total = len(active_shifts)
    ratio = round(len(affected) / total, 6) if total > 0 else 0.0
    cancelled_tons = round(sum(rec.remaining_tons for rec in affected), 4)
    cancelled_cbm = round(sum(rec.remaining_cbm for rec in affected), 4)
    affected_corridors = sorted({rec.corridor_code for rec in affected})

    if not affected and not notice.force_full_rollback:
        recommended = "NO_OP_UNMATCHED"
    elif notice.force_full_rollback or (ratio >= full_rollback_affected_ratio and active_generation > 1):
        recommended = "FULL_GENERATION_ROLLBACK"
    else:
        recommended = "TARGETED_CORRIDOR_HALT"

    assessment = HaltImpactAssessment(
        alert_id=notice.alert_id,
        active_generation=active_generation,
        total_active_shifts=total,
        affected_shift_ids=[rec.shift_id for rec in affected],
        affected_corridors=affected_corridors,
        cancelled_tons=cancelled_tons,
        cancelled_cbm=cancelled_cbm,
        affected_ratio=ratio,
        recommended_action=recommended,
    )
    return assessment, affected, surviving


def sign_halt_payload(payload: dict[str, Any], signing_key: str) -> str:
    """Compute a deterministic HMAC-SHA256 hex digest over canonical receipt fields."""
    canonical = {k: v for k, v in payload.items() if k != "signature_hex"}
    encoded = json.dumps(canonical, sort_keys=True, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return hmac.new(signing_key.encode("utf-8"), encoded, hashlib.sha256).hexdigest()


def verify_halt_receipt_signature(receipt: HaltRollbackReceipt, signing_key: str) -> bool:
    """Verify HMAC-SHA256 signature on a HaltRollbackReceipt in constant time."""
    expected = sign_halt_payload(receipt.to_dict(), signing_key)
    return hmac.compare_digest(expected, receipt.signature_hex)
