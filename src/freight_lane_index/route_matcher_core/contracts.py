"""Public contracts for M4 route_matcher_core."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from typing import Any


@dataclass(frozen=True)
class RouteQuery:
    """Dispatcher route lookup request for a waybill or consolidated LTL shipment."""

    query_id: str
    origin_city: str
    dest_city: str
    cargo_tons: float
    cargo_cbm: float
    earliest_depart_min: int = 0
    latest_arrive_min: int = 10_000_000
    require_cold_chain: bool = False
    require_hazmat: bool = False
    preferred_tier: str = "trunk_direct"
    top_k: int = 5
    score_logit_bias: float = 0.0

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> RouteQuery:
        return cls(
            query_id=str(data.get("query_id", "qry-adhoc")).strip(),
            origin_city=str(data["origin_city"]).strip().upper(),
            dest_city=str(data["dest_city"]).strip().upper(),
            cargo_tons=float(data.get("cargo_tons", 0.0)),
            cargo_cbm=float(data.get("cargo_cbm", 0.0)),
            earliest_depart_min=int(data.get("earliest_depart_min", 0)),
            latest_arrive_min=int(data.get("latest_arrive_min", 10_000_000)),
            require_cold_chain=bool(data.get("require_cold_chain", False)),
            require_hazmat=bool(data.get("require_hazmat", False)),
            preferred_tier=str(data.get("preferred_tier", "trunk_direct")).strip(),
            top_k=max(1, int(data.get("top_k", 5))),
            score_logit_bias=float(data.get("score_logit_bias", 0.0)),
        )


@dataclass(frozen=True)
class MatchHit:
    """Single ranked trunk-line shift candidate with decomposed channel scores."""

    rank: int
    shift_id: str
    corridor_code: str
    origin_city: str
    dest_city: str
    hub_city: str
    service_tier: str
    depart_epoch_min: int
    arrive_epoch_min: int
    remaining_tons: float
    remaining_cbm: float
    rate_per_ton: float
    lexical_score: float
    vector_score: float
    sla_score: float
    fused_score: float
    calibrated_prob: float

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


@dataclass(frozen=True)
class MatchResponse:
    """Structured response for a single route query against the active generation."""

    query_id: str
    active_generation: int
    policy_digest: str
    candidate_count: int
    hits: list[MatchHit] = field(default_factory=list)
    calibrated_entropy: float = 0.0
    empty_reason: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_id": self.query_id,
            "active_generation": self.active_generation,
            "policy_digest": self.policy_digest,
            "candidate_count": self.candidate_count,
            "hits": [hit.to_dict() for hit in self.hits],
            "calibrated_entropy": self.calibrated_entropy,
            "empty_reason": self.empty_reason,
        }


@dataclass(frozen=True)
class BatchMatchResponse:
    """Batch response preserving per-query invariance against the same generation snapshot."""

    active_generation: int
    policy_digest: str
    query_count: int
    results: list[MatchResponse] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_generation": self.active_generation,
            "policy_digest": self.policy_digest,
            "query_count": self.query_count,
            "results": [res.to_dict() for res in self.results],
        }
