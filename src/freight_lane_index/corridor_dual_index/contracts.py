"""Public contracts for M2 corridor_dual_index."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from freight_lane_index.core.lane_wal_repo import canonical_sha256


@dataclass(frozen=True)
class CorridorIndexPolicy:
    """Configuration governing dual-mode index feature scaling, weights, and lifecycle thresholds."""

    policy_version: str = "2026.12-v1"
    channel_weights: dict[str, float] = field(default_factory=lambda: {
        "corridor_lexical": 0.42,
        "timeliness_vector": 0.36,
        "sla_reliability": 0.22,
    })
    vector_scales: dict[str, float] = field(default_factory=lambda: {
        "transit_speed_norm": 1.0,
        "weight_slack_norm": 1.2,
        "volume_slack_norm": 1.1,
        "on_time_rate_norm": 1.35,
        "special_cargo_norm": 0.9,
        "rate_competitiveness_norm": 1.05,
    })
    softmax_temperature: float = 0.85
    hub_relay_penalty: float = 0.14
    max_ring_generations: int = 16
    compaction_dead_ratio: float = 0.25
    full_rollback_affected_ratio: float = 0.65
    min_depart_lead_minutes: int = 15
    vector_bucket_bits: int = 4
    max_transit_hours_cap: float = 72.0
    reference_rate_per_ton: float = 420.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def policy_digest(self) -> str:
        """Compute canonical SHA-256 digest over every parameter affecting index or ranking."""
        return canonical_sha256(self.to_dict())

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> CorridorIndexPolicy:
        defaults = cls()
        return cls(
            policy_version=str(data.get("policy_version", defaults.policy_version)),
            channel_weights={
                str(k): float(v)
                for k, v in (data.get("channel_weights") or defaults.channel_weights).items()
            },
            vector_scales={
                str(k): float(v)
                for k, v in (data.get("vector_scales") or defaults.vector_scales).items()
            },
            softmax_temperature=float(data.get("softmax_temperature", defaults.softmax_temperature)),
            hub_relay_penalty=float(data.get("hub_relay_penalty", defaults.hub_relay_penalty)),
            max_ring_generations=int(data.get("max_ring_generations", defaults.max_ring_generations)),
            compaction_dead_ratio=float(data.get("compaction_dead_ratio", defaults.compaction_dead_ratio)),
            full_rollback_affected_ratio=float(
                data.get("full_rollback_affected_ratio", defaults.full_rollback_affected_ratio)
            ),
            min_depart_lead_minutes=int(data.get("min_depart_lead_minutes", defaults.min_depart_lead_minutes)),
            vector_bucket_bits=int(data.get("vector_bucket_bits", defaults.vector_bucket_bits)),
            max_transit_hours_cap=float(data.get("max_transit_hours_cap", defaults.max_transit_hours_cap)),
            reference_rate_per_ton=float(data.get("reference_rate_per_ton", defaults.reference_rate_per_ton)),
        )

    @classmethod
    def load_json(cls, path: str | Path) -> CorridorIndexPolicy:
        with open(path, "r", encoding="utf-8") as handle:
            data = json.load(handle)
        return cls.from_dict(data)


@dataclass(frozen=True)
class DualIndexSegment:
    """Materialized dual-mode segment combining OD inverted postings and timeliness dense vectors."""

    generation_id: int
    policy_digest: str
    tombstone_digest: str
    segment_checksum: str
    od_postings: dict[str, list[str]]
    corridor_postings: dict[str, list[str]]
    hub_postings: dict[str, list[str]]
    tier_postings: dict[str, list[str]]
    route_vectors: dict[str, list[float]]
    vector_buckets: dict[str, list[str]]
    shift_catalog: dict[str, dict[str, Any]]
    corridor_idf: dict[str, float]
    tier_idf: dict[str, float]
    dead_shift_ids: list[str]
    total_active_shifts: int

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> DualIndexSegment:
        return cls(
            generation_id=int(data["generation_id"]),
            policy_digest=str(data["policy_digest"]),
            tombstone_digest=str(data.get("tombstone_digest", "")),
            segment_checksum=str(data["segment_checksum"]),
            od_postings={str(k): list(v) for k, v in data["od_postings"].items()},
            corridor_postings={str(k): list(v) for k, v in data["corridor_postings"].items()},
            hub_postings={str(k): list(v) for k, v in data["hub_postings"].items()},
            tier_postings={str(k): list(v) for k, v in data["tier_postings"].items()},
            route_vectors={str(k): [float(x) for x in v] for k, v in data["route_vectors"].items()},
            vector_buckets={str(k): list(v) for k, v in data["vector_buckets"].items()},
            shift_catalog={str(k): dict(v) for k, v in data["shift_catalog"].items()},
            corridor_idf={str(k): float(v) for k, v in data["corridor_idf"].items()},
            tier_idf={str(k): float(v) for k, v in data["tier_idf"].items()},
            dead_shift_ids=list(data.get("dead_shift_ids", [])),
            total_active_shifts=int(data["total_active_shifts"]),
        )


@dataclass(frozen=True)
class SegmentCacheStats:
    """Telemetry snapshot of config-digest-aware dual-mode index cache."""

    hits: int
    misses: int
    policy_invalidations: int
    cached_entries: int
    last_policy_digest: str

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)
