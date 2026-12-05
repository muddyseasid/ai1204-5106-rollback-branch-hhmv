"""Core numerically stable multi-channel ranker, softmax calibrator, and deterministic tie-breaker."""

from __future__ import annotations

import math
from typing import Any

from freight_lane_index.corridor_dual_index.contracts import (
    CorridorIndexPolicy,
    DualIndexSegment,
)
from freight_lane_index.route_matcher_core.contracts import (
    MatchHit,
    MatchResponse,
    RouteQuery,
)

QUERY_FEATURE_KEYS = (
    "transit_speed_norm",
    "weight_slack_norm",
    "volume_slack_norm",
    "on_time_rate_norm",
    "special_cargo_norm",
    "rate_competitiveness_norm",
)


def stable_log_sum_exp(logits: list[float]) -> float:
    """Compute log(sum(exp(x))) stably via max-shifting to prevent overflow/underflow (TRAP-31)."""
    if not logits:
        return float("-inf")
    finite = [x for x in logits if math.isfinite(x)]
    if not finite:
        return 0.0
    max_val = max(finite)
    acc = sum(math.exp(x - max_val) for x in finite)
    return max_val + math.log(acc) if acc > 0.0 else max_val


def stable_softmax_probabilities(logits: list[float], temperature: float = 1.0) -> list[float]:
    """Compute numerically stable softmax probabilities for arbitrary finite logits (TRAP-31, TRAP-43)."""
    if not logits:
        return []
    temp = max(1e-6, float(temperature)) if math.isfinite(temperature) else 1.0
    sanitized = [
        (x / temp) if math.isfinite(x) else -1e6
        for x in logits
    ]
    max_logit = max(sanitized)
    shifted_exp = [math.exp(max(-700.0, x - max_logit)) for x in sanitized]
    total = sum(shifted_exp)
    if total <= 0.0 or not math.isfinite(total):
        uniform = 1.0 / len(logits)
        return [round(uniform, 8) for _ in logits]
    return [val / total for val in shifted_exp]


def normalized_entropy(probs: list[float]) -> float:
    """Compute Shannon entropy of calibrated probabilities safely for empty or singleton hits."""
    if len(probs) <= 1:
        return 0.0
    ent = 0.0
    for p in probs:
        if p > 1e-12:
            ent -= p * math.log(p)
    return round(ent, 8)


def encode_query_vector(query: RouteQuery, policy: CorridorIndexPolicy) -> list[float]:
    """Encode a waybill route query into the same L2-normalized 6-dim space as shift vectors."""
    window_hours = max(1.0, (query.latest_arrive_min - query.earliest_depart_min) / 60.0)
    urgency_pref = max(0.2, min(1.0, 1.0 - min(window_hours, policy.max_transit_hours_cap) / (policy.max_transit_hours_cap * 1.5)))
    weight_need = min(1.0, max(0.15, query.cargo_tons / 24.0))
    volume_need = min(1.0, max(0.15, query.cargo_cbm / 78.0))
    sla_pref = 0.98 if query.preferred_tier == "express_trunk" else 0.92
    special_pref = 0.25 + (0.45 if query.require_cold_chain else 0.0) + (0.30 if query.require_hazmat else 0.0)
    rate_pref = 0.72 if query.preferred_tier == "express_trunk" else 0.92

    raw = (urgency_pref, weight_need, volume_need, sla_pref, special_pref, rate_pref)
    scaled = [
        val * max(0.0, float(policy.vector_scales.get(key, 1.0)))
        for val, key in zip(raw, QUERY_FEATURE_KEYS)
    ]
    norm = math.sqrt(sum(v * v for v in scaled))
    if norm <= 1e-12:
        return [0.0 for _ in scaled]
    return [v / norm for v in scaled]


def cosine_similarity(vec_a: list[float], vec_b: list[float]) -> float:
    """Compute bounded cosine similarity between two equal-length dense vectors."""
    if not vec_a or len(vec_a) != len(vec_b):
        return 0.0
    dot = sum(a * b for a, b in zip(vec_a, vec_b))
    na = math.sqrt(sum(a * a for a in vec_a))
    nb = math.sqrt(sum(b * b for b in vec_b))
    if na <= 1e-12 or nb <= 1e-12:
        return 0.0
    return max(-1.0, min(1.0, dot / (na * nb)))


def score_and_rank_query(
    query: RouteQuery,
    segment: DualIndexSegment,
    policy: CorridorIndexPolicy,
    tombstoned_ids: set[str] | None = None,
) -> MatchResponse:
    """Score a single query solely against the immutable active segment (TRAP-31/43/50/53)."""
    tomb_set = set(tombstoned_ids or set())
    od_key = f"{query.origin_city}->{query.dest_city}"
    posting_ids = segment.od_postings.get(od_key, [])
    if not posting_ids:
        return MatchResponse(
            query_id=query.query_id,
            active_generation=segment.generation_id,
            policy_digest=segment.policy_digest,
            candidate_count=0,
            hits=[],
            calibrated_entropy=0.0,
            empty_reason="corridor_unserved_or_halted",
        )

    query_vec = encode_query_vector(query, policy)
    w_lex = float(policy.channel_weights.get("corridor_lexical", 0.42))
    w_vec = float(policy.channel_weights.get("timeliness_vector", 0.36))
    w_sla = float(policy.channel_weights.get("sla_reliability", 0.22))

    scored_rows: list[dict[str, Any]] = []
    for sid in posting_ids:
        if sid in tomb_set:
            continue
        shift = segment.shift_catalog.get(sid)
        if shift is None or shift.get("status") != "ACTIVE":
            continue
        if float(shift["remaining_tons"]) < query.cargo_tons:
            continue
        if float(shift["remaining_cbm"]) < query.cargo_cbm:
            continue
        if int(shift["depart_epoch_min"]) < query.earliest_depart_min:
            continue
        if int(shift["arrive_epoch_min"]) > query.latest_arrive_min:
            continue
        if query.require_cold_chain and not bool(shift["cold_chain"]):
            continue
        if query.require_hazmat and not bool(shift["hazmat_certified"]):
            continue

        corridor_idf = float(segment.corridor_idf.get(shift["corridor_code"], 1.0))
        tier_idf = float(segment.tier_idf.get(shift["service_tier"], 1.0))
        tier_bonus = 0.28 if shift["service_tier"] == query.preferred_tier else 0.0
        relay_penalty = policy.hub_relay_penalty if shift["service_tier"] == "hub_relay" else 0.0
        lexical_score = round(0.55 * corridor_idf + 0.25 * tier_idf + tier_bonus - relay_penalty, 10)

        shift_vec = segment.route_vectors.get(sid, [])
        vector_score = round(cosine_similarity(query_vec, shift_vec), 10)

        cap_tons = max(1e-6, float(shift["capacity_tons"]))
        slack_margin = min(1.0, (float(shift["remaining_tons"]) - query.cargo_tons) / cap_tons)
        sla_score = round(0.78 * float(shift["on_time_rate"]) + 0.22 * max(0.0, slack_margin), 10)

        fused = w_lex * lexical_score + w_vec * vector_score + w_sla * sla_score + query.score_logit_bias
        if not math.isfinite(fused):
            fused = 0.0

        scored_rows.append({
            "shift": shift,
            "lexical_score": lexical_score,
            "vector_score": vector_score,
            "sla_score": sla_score,
            "fused_score": fused,
        })

    if not scored_rows:
        return MatchResponse(
            query_id=query.query_id,
            active_generation=segment.generation_id,
            policy_digest=segment.policy_digest,
            candidate_count=0,
            hits=[],
            calibrated_entropy=0.0,
            empty_reason="no_shift_meets_capacity_or_window_constraints",
        )

    # Deterministic total-order tie-breaker (TRAP-53): score desc, depart asc, rate asc, shift_id asc
    scored_rows.sort(
        key=lambda row: (
            -round(row["fused_score"], 12),
            int(row["shift"]["depart_epoch_min"]),
            round(float(row["shift"]["rate_per_ton"]), 6),
            str(row["shift"]["shift_id"]),
        )
    )

    logits = [row["fused_score"] for row in scored_rows]
    probs = stable_softmax_probabilities(logits, temperature=policy.softmax_temperature)
    ent = normalized_entropy(probs)

    top_rows = scored_rows[: query.top_k]
    top_probs = probs[: query.top_k]
    hits = [
        MatchHit(
            rank=idx,
            shift_id=str(row["shift"]["shift_id"]),
            corridor_code=str(row["shift"]["corridor_code"]),
            origin_city=str(row["shift"]["origin_city"]),
            dest_city=str(row["shift"]["dest_city"]),
            hub_city=str(row["shift"]["hub_city"]),
            service_tier=str(row["shift"]["service_tier"]),
            depart_epoch_min=int(row["shift"]["depart_epoch_min"]),
            arrive_epoch_min=int(row["shift"]["arrive_epoch_min"]),
            remaining_tons=float(row["shift"]["remaining_tons"]),
            remaining_cbm=float(row["shift"]["remaining_cbm"]),
            rate_per_ton=float(row["shift"]["rate_per_ton"]),
            lexical_score=round(row["lexical_score"], 6),
            vector_score=round(row["vector_score"], 6),
            sla_score=round(row["sla_score"], 6),
            fused_score=round(row["fused_score"], 6),
            calibrated_prob=round(prob, 8),
        )
        for idx, (row, prob) in enumerate(zip(top_rows, top_probs), start=1)
    ]

    return MatchResponse(
        query_id=query.query_id,
        active_generation=segment.generation_id,
        policy_digest=segment.policy_digest,
        candidate_count=len(scored_rows),
        hits=hits,
        calibrated_entropy=ent,
        empty_reason="",
    )
