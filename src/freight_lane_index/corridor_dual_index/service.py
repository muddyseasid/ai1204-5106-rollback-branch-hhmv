"""Public service facade for M2 corridor_dual_index."""

from __future__ import annotations

from freight_lane_index.core.lane_wal_repo import LaneWalRepository, canonical_sha256
from freight_lane_index.corridor_dual_index.contracts import (
    CorridorIndexPolicy,
    DualIndexSegment,
    SegmentCacheStats,
)
from freight_lane_index.corridor_dual_index.dual_segment_builder import (
    ConfigDigestSegmentCache,
    build_dual_mode_segment,
    encode_shift_feature_vector,
)
from freight_lane_index.waybill_stream_buf.contracts import ShiftRecord


class CorridorDualIndexService:
    """Service managing dual-mode segment materialization, WAL persistence, and policy-digest caching."""

    def __init__(self, repo: LaneWalRepository, default_policy: CorridorIndexPolicy | None = None) -> None:
        self._repo = repo
        self._policy = default_policy or CorridorIndexPolicy()
        self._cache = ConfigDigestSegmentCache()

    @property
    def policy(self) -> CorridorIndexPolicy:
        return self._policy

    def update_policy(self, new_policy: CorridorIndexPolicy) -> str:
        """Replace active index policy and return its new SHA-256 digest."""
        self._policy = new_policy
        return new_policy.policy_digest()

    def materialize_segment(
        self,
        generation_id: int,
        shifts: list[ShiftRecord],
        policy: CorridorIndexPolicy | None = None,
        tombstoned_shift_ids: set[str] | None = None,
        persist: bool = True,
    ) -> DualIndexSegment:
        """Build or fetch a cached dual-mode segment keyed by (generation_id, policy_digest, tombstone_digest)."""
        active_policy = policy or self._policy
        policy_digest = active_policy.policy_digest()
        tomb_set = set(tombstoned_shift_ids or set())
        tomb_digest = canonical_sha256(sorted(tomb_set))

        cached = self._cache.get(generation_id, policy_digest, tomb_digest)
        if cached is not None:
            return cached

        # Check WAL persisted segment if both policy_digest and tombstone_digest match
        persisted = self._repo.load_index_segment(generation_id, policy_digest)
        if persisted is not None:
            loaded_seg = DualIndexSegment.from_dict(persisted["segment"])
            if loaded_seg.tombstone_digest == tomb_digest and loaded_seg.policy_digest == policy_digest:
                self._cache.put(loaded_seg)
                return loaded_seg

        segment = build_dual_mode_segment(
            generation_id=generation_id,
            shifts=shifts,
            policy=active_policy,
            tombstoned_shift_ids=tomb_set,
        )
        if persist:
            posting_count = sum(len(v) for v in segment.od_postings.values())
            self._repo.save_index_segment(
                generation_id=generation_id,
                policy_digest=segment.policy_digest,
                segment_checksum=segment.segment_checksum,
                posting_count=posting_count,
                vector_count=len(segment.route_vectors),
                dead_count=len(segment.dead_shift_ids),
                segment_payload=segment.to_dict(),
            )
        self._cache.put(segment)
        return segment

    def encode_shift_vector(
        self,
        shift: ShiftRecord,
        policy: CorridorIndexPolicy | None = None,
    ) -> list[float]:
        """Compute normalized 6-dim vector for a shift under the given or current policy."""
        return encode_shift_feature_vector(shift, policy or self._policy)

    def invalidate_generation_cache(self, generation_id: int) -> int:
        return self._cache.evict_generation(generation_id)

    def cache_stats(self) -> SegmentCacheStats:
        return self._cache.stats()
