"""Core tombstone scanner, dangling posting pruner, and segment compactor."""

from __future__ import annotations

import math

from freight_lane_index.core.lane_wal_repo import canonical_sha256
from freight_lane_index.corridor_dual_index.contracts import DualIndexSegment
from freight_lane_index.orphan_route_pruner.contracts import OrphanScanResult


def scan_segment_orphans(
    segment: DualIndexSegment,
    tombstoned_ids: set[str],
    now_epoch_min: int | None = None,
    compaction_dead_ratio: float = 0.25,
) -> OrphanScanResult:
    """Detect tombstoned, catalog-missing, expired, or vector-dangling shift IDs in a segment."""
    posting_ids: set[str] = set()
    for group in (
        segment.od_postings,
        segment.corridor_postings,
        segment.hub_postings,
        segment.tier_postings,
    ):
        for ids in group.values():
            posting_ids.update(ids)

    catalog_ids = set(segment.shift_catalog.keys())
    vector_ids = set(segment.route_vectors.keys())

    tombstoned_in_postings = sorted(posting_ids & tombstoned_ids)
    missing_from_catalog = sorted((posting_ids | vector_ids) - catalog_ids)
    dangling_vector_ids = sorted((vector_ids & tombstoned_ids) | (vector_ids - catalog_ids))

    expired_ids: list[str] = []
    if now_epoch_min is not None:
        for sid, shift_data in sorted(segment.shift_catalog.items()):
            arrive_min = int(shift_data.get("arrive_epoch_min", 0))
            if arrive_min <= now_epoch_min:
                expired_ids.append(sid)

    dead_union = set(segment.dead_shift_ids) | set(tombstoned_in_postings) | set(missing_from_catalog) | set(expired_ids)
    denom = max(1, len(catalog_ids) + len(dead_union))
    dead_ratio = round(len(dead_union) / denom, 6)

    return OrphanScanResult(
        generation_id=segment.generation_id,
        tombstoned_in_postings=tombstoned_in_postings,
        missing_from_catalog=missing_from_catalog,
        expired_shift_ids=expired_ids,
        dangling_vector_ids=dangling_vector_ids,
        dead_ratio=dead_ratio,
        compaction_recommended=(dead_ratio >= compaction_dead_ratio or bool(tombstoned_in_postings or missing_from_catalog)),
    )


def _filter_posting_map(postings: dict[str, list[str]], drop_ids: set[str]) -> dict[str, list[str]]:
    cleaned: dict[str, list[str]] = {}
    for key, ids in sorted(postings.items()):
        kept = sorted(sid for sid in ids if sid not in drop_ids)
        if kept:
            cleaned[key] = kept
    return cleaned


def compact_segment_without_orphans(
    segment: DualIndexSegment,
    drop_shift_ids: set[str],
    tombstoned_ids: set[str],
) -> tuple[DualIndexSegment, list[str]]:
    """Return a clean DualIndexSegment with all tombstoned/orphan/expired shifts removed."""
    all_existing = set(segment.shift_catalog.keys()) | set(segment.route_vectors.keys())
    for group in (segment.od_postings, segment.corridor_postings, segment.hub_postings, segment.tier_postings):
        for ids in group.values():
            all_existing.update(ids)

    effective_drop = set(drop_shift_ids) | set(tombstoned_ids)
    actually_pruned = sorted(all_existing & effective_drop)

    clean_catalog = {
        sid: dict(payload)
        for sid, payload in sorted(segment.shift_catalog.items())
        if sid not in effective_drop
    }
    valid_ids = set(clean_catalog.keys())
    full_drop = effective_drop | (all_existing - valid_ids)

    clean_od = _filter_posting_map(segment.od_postings, full_drop)
    clean_corridor = _filter_posting_map(segment.corridor_postings, full_drop)
    clean_hub = _filter_posting_map(segment.hub_postings, full_drop)
    clean_tier = _filter_posting_map(segment.tier_postings, full_drop)
    clean_buckets = _filter_posting_map(segment.vector_buckets, full_drop)
    clean_vectors = {
        sid: list(vec)
        for sid, vec in sorted(segment.route_vectors.items())
        if sid in valid_ids
    }

    active_total = len(clean_catalog)
    corridor_idf = {
        code: round(math.log((active_total + 1.0) / (len(ids) + 0.5)) + 1.0, 8)
        for code, ids in sorted(clean_corridor.items())
    }
    tier_idf = {
        tier: round(math.log((active_total + 1.0) / (len(ids) + 0.5)) + 1.0, 8)
        for tier, ids in sorted(clean_tier.items())
    }

    tomb_digest = canonical_sha256(sorted(tombstoned_ids))
    checksum = canonical_sha256({
        "generation_id": segment.generation_id,
        "policy_digest": segment.policy_digest,
        "tombstone_digest": tomb_digest,
        "od_postings": clean_od,
        "route_vectors": clean_vectors,
        "dead_shift_ids": [],
    })

    compacted = DualIndexSegment(
        generation_id=segment.generation_id,
        policy_digest=segment.policy_digest,
        tombstone_digest=tomb_digest,
        segment_checksum=checksum,
        od_postings=clean_od,
        corridor_postings=clean_corridor,
        hub_postings=clean_hub,
        tier_postings=clean_tier,
        route_vectors=clean_vectors,
        vector_buckets=clean_buckets,
        shift_catalog=clean_catalog,
        corridor_idf=corridor_idf,
        tier_idf=tier_idf,
        dead_shift_ids=[],
        total_active_shifts=active_total,
    )
    return compacted, actually_pruned
