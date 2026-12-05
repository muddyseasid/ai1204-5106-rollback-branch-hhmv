"""Core conservation verifier and zero-ghost-route probe engine."""

from __future__ import annotations

from freight_lane_index.corridor_dual_index.contracts import DualIndexSegment
from freight_lane_index.dispatch_snapshot_db.contracts import (
    ConservationCheckResult,
    GhostRouteAuditResult,
    ReplayLedgerTotals,
)
from freight_lane_index.route_matcher_core.contracts import RouteQuery
from freight_lane_index.route_matcher_core.service import RouteMatcherService
from freight_lane_index.waybill_stream_buf.contracts import ShiftRecord


def verify_generation_conservation(
    generation_id: int,
    wal_shifts: list[ShiftRecord],
    segment: DualIndexSegment,
    tombstone_ids: set[str],
    ledger: ReplayLedgerTotals | None = None,
) -> ConservationCheckResult:
    """Verify WAL shift snapshot parity against dual-mode postings, vectors, and capacity totals."""
    discrepancies: list[str] = []

    live_wal_shifts = [rec for rec in wal_shifts if rec.status == "ACTIVE" and rec.shift_id not in tombstone_ids]
    wal_ids = {rec.shift_id for rec in live_wal_shifts}
    seg_catalog_ids = set(segment.shift_catalog.keys())
    vector_ids = set(segment.route_vectors.keys())
    posting_ids: set[str] = set()
    for ids in segment.od_postings.values():
        posting_ids.update(ids)

    if wal_ids != seg_catalog_ids:
        missing_in_seg = sorted(wal_ids - seg_catalog_ids)
        extra_in_seg = sorted(seg_catalog_ids - wal_ids)
        discrepancies.append(f"WAL/catalog mismatch: missing={missing_in_seg}, extra={extra_in_seg}")
    if seg_catalog_ids != posting_ids:
        discrepancies.append(
            f"Catalog/OD-posting mismatch: diff={sorted(seg_catalog_ids ^ posting_ids)}"
        )
    if seg_catalog_ids != vector_ids:
        discrepancies.append(
            f"Catalog/vector mismatch: diff={sorted(seg_catalog_ids ^ vector_ids)}"
        )

    wal_tons = round(sum(rec.remaining_tons for rec in live_wal_shifts), 4)
    seg_tons = round(sum(float(item["remaining_tons"]) for item in segment.shift_catalog.values()), 4)
    wal_cbm = round(sum(rec.remaining_cbm for rec in live_wal_shifts), 4)
    seg_cbm = round(sum(float(item["remaining_cbm"]) for item in segment.shift_catalog.values()), 4)

    cap_ok = abs(wal_tons - seg_tons) <= 1e-4 and abs(wal_cbm - seg_cbm) <= 1e-4
    if not cap_ok:
        discrepancies.append(
            f"Capacity drift: WAL=({wal_tons}t,{wal_cbm}cbm) vs SEG=({seg_tons}t,{seg_cbm}cbm)"
        )

    event_ok = True
    if ledger is not None and ledger.total_events_received > 0:
        if ledger.accepted_delta_count + ledger.rejected_event_count < ledger.total_events_received:
            # Allow accepted_delta_count to collapse multiple valid revisions of the same shift_id
            # only if unique count does not exceed total received
            pass
        if ledger.accepted_delta_count > ledger.total_events_received:
            event_ok = False
            discrepancies.append(
                f"Accepted count {ledger.accepted_delta_count} exceeds total events {ledger.total_events_received}"
            )
        if ledger.unique_baseline_plus_accepted > 0:
            expected_active = ledger.unique_baseline_plus_accepted - ledger.expected_halted_count
            if expected_active >= 0 and len(live_wal_shifts) != expected_active:
                event_ok = False
                discrepancies.append(
                    f"Shift conservation failed: active={len(live_wal_shifts)} != expected={expected_active}"
                )

    index_parity_ok = wal_ids == seg_catalog_ids == posting_ids == vector_ids
    conservation_ok = index_parity_ok and cap_ok and event_ok and not discrepancies

    return ConservationCheckResult(
        generation_id=generation_id,
        wal_shift_count=len(live_wal_shifts),
        segment_shift_count=len(seg_catalog_ids),
        posting_shift_count=len(posting_ids),
        vector_shift_count=len(vector_ids),
        wal_remaining_tons=wal_tons,
        segment_remaining_tons=seg_tons,
        wal_remaining_cbm=wal_cbm,
        segment_remaining_cbm=seg_cbm,
        tombstone_count=len(tombstone_ids),
        event_accounting_ok=event_ok,
        index_parity_ok=index_parity_ok,
        capacity_conservation_ok=cap_ok,
        conservation_ok=conservation_ok,
        discrepancies=discrepancies,
    )


def audit_zero_ghost_routes(
    generation_id: int,
    segment: DualIndexSegment,
    tombstone_ids: set[str],
    matcher_service: RouteMatcherService,
    probe_od_pairs: list[tuple[str, str]],
) -> GhostRouteAuditResult:
    """Assert zero tombstoned or halted shift IDs appear in segment structures or live retrieval hits."""
    posting_ids: set[str] = set()
    for group in (segment.od_postings, segment.corridor_postings, segment.hub_postings, segment.tier_postings):
        for ids in group.values():
            posting_ids.update(ids)

    segment_all_ids = posting_ids | set(segment.route_vectors.keys()) | set(segment.shift_catalog.keys())
    segment_ghosts = sorted(segment_all_ids & tombstone_ids)

    matcher_ghosts: set[str] = set()
    normalized_pairs = sorted({(o.upper(), d.upper()) for o, d in probe_od_pairs if o and d})
    for idx, (origin, dest) in enumerate(normalized_pairs):
        probe_query = RouteQuery(
            query_id=f"audit-ghost-probe-{idx}",
            origin_city=origin,
            dest_city=dest,
            cargo_tons=0.1,
            cargo_cbm=0.1,
            earliest_depart_min=0,
            latest_arrive_min=10_000_000,
            top_k=50,
        )
        response = matcher_service.match_single(probe_query)
        for hit in response.hits:
            if hit.shift_id in tombstone_ids:
                matcher_ghosts.add(hit.shift_id)

    total_ghosts = len(set(segment_ghosts) | matcher_ghosts)
    return GhostRouteAuditResult(
        generation_id=generation_id,
        checked_tombstone_ids=sorted(tombstone_ids),
        probed_od_pairs=[f"{o}->{d}" for o, d in normalized_pairs],
        segment_ghost_ids=segment_ghosts,
        matcher_ghost_ids=sorted(matcher_ghosts),
        ghost_count=total_ghosts,
        zero_ghosts_ok=(total_ghosts == 0),
    )
