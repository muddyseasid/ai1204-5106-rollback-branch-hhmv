"""Core dual-mode index segment builder and config-digest cache invalidation engine."""

from __future__ import annotations

import math
from typing import Any

from freight_lane_index.core.lane_wal_repo import canonical_sha256
from freight_lane_index.corridor_dual_index.contracts import (
    CorridorIndexPolicy,
    DualIndexSegment,
    SegmentCacheStats,
)
from freight_lane_index.waybill_stream_buf.contracts import ShiftRecord

FEATURE_KEYS = (
    "transit_speed_norm",
    "weight_slack_norm",
    "volume_slack_norm",
    "on_time_rate_norm",
    "special_cargo_norm",
    "rate_competitiveness_norm",
)


def encode_shift_feature_vector(shift: ShiftRecord, policy: CorridorIndexPolicy) -> list[float]:
    """Encode a trunk shift into a scaled L2-normalized 6-dim timeliness/capacity vector."""
    transit_hours = max(0.5, shift.transit_minutes / 60.0)
    cap_hours = max(1.0, policy.max_transit_hours_cap)
    speed_norm = max(0.05, min(1.0, 1.0 - (transit_hours / cap_hours)))
    weight_slack = shift.weight_slack_ratio
    volume_slack = shift.volume_slack_ratio
    sla_norm = max(0.0, min(1.0, shift.on_time_rate))
    special_cargo = 0.25 + (0.45 if shift.cold_chain else 0.0) + (0.30 if shift.hazmat_certified else 0.0)
    ref_rate = max(1.0, policy.reference_rate_per_ton)
    rate_comp = max(0.05, min(1.0, ref_rate / max(ref_rate * 0.5, shift.rate_per_ton)))

    raw_features = (
        speed_norm,
        weight_slack,
        volume_slack,
        sla_norm,
        special_cargo,
        rate_comp,
    )
    scaled = [
        val * max(0.0, float(policy.vector_scales.get(key, 1.0)))
        for val, key in zip(raw_features, FEATURE_KEYS)
    ]
    norm = math.sqrt(sum(v * v for v in scaled))
    if norm <= 1e-12:
        return [0.0 for _ in scaled]
    return [round(v / norm, 8) for v in scaled]


def quantize_vector_bucket(vector: list[float], bucket_bits: int) -> str:
    """Compute a deterministic coarse sign/threshold quantization bucket key for ANN narrowing."""
    bits = max(2, min(len(vector), bucket_bits))
    mean_val = sum(vector[:bits]) / bits if bits > 0 else 0.0
    code = "".join("1" if val >= mean_val else "0" for val in vector[:bits])
    return f"vb{bits}:{code}"


def build_dual_mode_segment(
    generation_id: int,
    shifts: list[ShiftRecord],
    policy: CorridorIndexPolicy,
    tombstoned_shift_ids: set[str] | None = None,
) -> DualIndexSegment:
    """Build deterministic OD inverted postings + dense timeliness vectors for a generation."""
    tomb_set = set(tombstoned_shift_ids or set())
    policy_digest = policy.policy_digest()
    tombstone_digest = canonical_sha256(sorted(tomb_set))

    od_postings: dict[str, list[str]] = {}
    corridor_postings: dict[str, list[str]] = {}
    hub_postings: dict[str, list[str]] = {}
    tier_postings: dict[str, list[str]] = {}
    route_vectors: dict[str, list[float]] = {}
    vector_buckets: dict[str, list[str]] = {}
    shift_catalog: dict[str, dict[str, Any]] = {}
    dead_shift_ids: list[str] = []

    ordered_shifts = sorted(shifts, key=lambda rec: rec.shift_id)
    for rec in ordered_shifts:
        if rec.shift_id in tomb_set or rec.status != "ACTIVE":
            dead_shift_ids.append(rec.shift_id)
            continue

        od_key = f"{rec.origin_city}->{rec.dest_city}"
        od_postings.setdefault(od_key, []).append(rec.shift_id)
        corridor_postings.setdefault(rec.corridor_code, []).append(rec.shift_id)
        hub_postings.setdefault(rec.hub_city, []).append(rec.shift_id)
        tier_postings.setdefault(rec.service_tier, []).append(rec.shift_id)

        vec = encode_shift_feature_vector(rec, policy)
        route_vectors[rec.shift_id] = vec
        bucket_key = quantize_vector_bucket(vec, policy.vector_bucket_bits)
        vector_buckets.setdefault(bucket_key, []).append(rec.shift_id)
        shift_catalog[rec.shift_id] = rec.to_dict()

    active_total = len(shift_catalog)
    corridor_idf: dict[str, float] = {}
    for code, posting in sorted(corridor_postings.items()):
        df = len(posting)
        corridor_idf[code] = round(math.log((active_total + 1.0) / (df + 0.5)) + 1.0, 8)

    tier_idf: dict[str, float] = {}
    for tier, posting in sorted(tier_postings.items()):
        df = len(posting)
        tier_idf[tier] = round(math.log((active_total + 1.0) / (df + 0.5)) + 1.0, 8)

    checksum_payload = {
        "generation_id": generation_id,
        "policy_digest": policy_digest,
        "tombstone_digest": tombstone_digest,
        "od_postings": od_postings,
        "route_vectors": route_vectors,
        "dead_shift_ids": sorted(dead_shift_ids),
    }
    segment_checksum = canonical_sha256(checksum_payload)

    return DualIndexSegment(
        generation_id=generation_id,
        policy_digest=policy_digest,
        tombstone_digest=tombstone_digest,
        segment_checksum=segment_checksum,
        od_postings={k: sorted(v) for k, v in sorted(od_postings.items())},
        corridor_postings={k: sorted(v) for k, v in sorted(corridor_postings.items())},
        hub_postings={k: sorted(v) for k, v in sorted(hub_postings.items())},
        tier_postings={k: sorted(v) for k, v in sorted(tier_postings.items())},
        route_vectors=route_vectors,
        vector_buckets={k: sorted(v) for k, v in sorted(vector_buckets.items())},
        shift_catalog=shift_catalog,
        corridor_idf=corridor_idf,
        tier_idf=tier_idf,
        dead_shift_ids=sorted(set(dead_shift_ids)),
        total_active_shifts=active_total,
    )


class ConfigDigestSegmentCache:
    """In-memory segment cache keyed strictly by (generation_id, policy_digest, tombstone_digest)."""

    def __init__(self, max_entries: int = 32) -> None:
        self._max_entries = max(4, max_entries)
        self._entries: dict[tuple[int, str, str], DualIndexSegment] = {}
        self._gen_last_policy: dict[int, str] = {}
        self._hits = 0
        self._misses = 0
        self._policy_invalidations = 0
        self._last_policy_digest = ""

    def get(
        self,
        generation_id: int,
        policy_digest: str,
        tombstone_digest: str,
    ) -> DualIndexSegment | None:
        key = (generation_id, policy_digest, tombstone_digest)
        prior_policy = self._gen_last_policy.get(generation_id)
        if prior_policy is not None and prior_policy != policy_digest:
            # Explicit policy change invalidates stale cached segments for this generation (TRAP-54)
            stale_keys = [k for k in self._entries if k[0] == generation_id and k[1] != policy_digest]
            if stale_keys:
                for sk in stale_keys:
                    self._entries.pop(sk, None)
                self._policy_invalidations += 1

        seg = self._entries.get(key)
        if seg is not None:
            self._hits += 1
            self._last_policy_digest = policy_digest
            return seg
        self._misses += 1
        return None

    def put(self, segment: DualIndexSegment) -> None:
        key = (segment.generation_id, segment.policy_digest, segment.tombstone_digest)
        if len(self._entries) >= self._max_entries and key not in self._entries:
            oldest_key = next(iter(self._entries))
            self._entries.pop(oldest_key, None)
        self._entries[key] = segment
        self._gen_last_policy[segment.generation_id] = segment.policy_digest
        self._last_policy_digest = segment.policy_digest

    def evict_generation(self, generation_id: int) -> int:
        keys = [k for k in self._entries if k[0] == generation_id]
        for k in keys:
            self._entries.pop(k, None)
        self._gen_last_policy.pop(generation_id, None)
        return len(keys)

    def stats(self) -> SegmentCacheStats:
        return SegmentCacheStats(
            hits=self._hits,
            misses=self._misses,
            policy_invalidations=self._policy_invalidations,
            cached_entries=len(self._entries),
            last_policy_digest=self._last_policy_digest,
        )
