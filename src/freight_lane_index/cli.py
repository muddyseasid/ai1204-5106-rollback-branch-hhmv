"""Command-line interface for LTL trunk-line shift index publishing, matching, and halt rollback."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from pathlib import Path
from typing import Any

from freight_lane_index import FreightLanePlatform
from freight_lane_index.core.lane_wal_repo import GenerationConflictError
from freight_lane_index.corridor_dual_index.contracts import CorridorIndexPolicy
from freight_lane_index.dispatch_snapshot_db.contracts import ReplayLedgerTotals
from freight_lane_index.route_matcher_core.contracts import RouteQuery
from freight_lane_index.weather_halt_rollback.contracts import WeatherClosureNotice


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _default_policy_path() -> Path:
    env_path = os.environ.get("FREIGHT_INDEX_POLICY_PATH")
    if env_path and Path(env_path).is_file():
        return Path(env_path)
    return _repo_root() / "configs" / "corridor_index_policy.json"


def _load_policy(policy_path: str | None) -> CorridorIndexPolicy:
    candidate = Path(policy_path) if policy_path else _default_policy_path()
    if candidate.is_file():
        return CorridorIndexPolicy.load_json(candidate)
    return CorridorIndexPolicy()


def _load_json_file(path: Path) -> dict[str, Any]:
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def run_demo_scenario(policy_path: str | None = None) -> dict[str, Any]:
    """Execute end-to-end normal LTL index publish, match, weather halt, compact, and audit flow."""
    root = _repo_root()
    policy = _load_policy(policy_path)
    normal_data = _load_json_file(root / "sample_data" / "trunk_departures_normal.json")
    queries_data = _load_json_file(root / "sample_data" / "corridor_queries.json")
    notices_data = _load_json_file(root / "sample_data" / "weather_closure_notices.json")

    with tempfile.TemporaryDirectory(prefix="freight_lane_demo_") as tmp_dir:
        tmp_root = Path(tmp_dir)
        platform = FreightLanePlatform(db_path=tmp_root / "demo.db", policy=policy)
        publish_out = platform.publish_delta_batch(
            batch_id=normal_data["batch_id"],
            raw_events=normal_data["events"],
        )

        queries = [RouteQuery.from_dict(q) for q in queries_data["queries"]]
        single_res = platform.route_matcher.match_single(queries[0])
        batch_res = platform.route_matcher.match_batch(queries)
        invariance_ok = single_res.to_dict() == batch_res.results[0].to_dict()

        blizzard_notice = WeatherClosureNotice.from_dict(notices_data["notices"][0])
        halt_out = platform.halt_corridor(blizzard_notice)
        post_halt_storm_query = platform.route_matcher.match_single(queries[1])

        active_gen, active_shifts = platform.version_ring.get_active_shifts()
        tomb_ids = platform.orphan_pruner.get_tombstoned_shift_ids(active_gen)
        active_seg = platform.dual_index.materialize_segment(
            generation_id=active_gen,
            shifts=active_shifts,
            tombstoned_shift_ids=tomb_ids,
            persist=True,
        )
        _, compact_report = platform.orphan_pruner.prune_and_compact(
            segment=active_seg,
            protected_generations=platform.version_ring.get_protected_generations(),
        )

        ledger = ReplayLedgerTotals(
            total_events_received=publish_out["ingest"]["total_received"],
            accepted_delta_count=publish_out["ingest"]["accepted_count"],
            rejected_event_count=publish_out["ingest"]["rejected_count"],
            unique_baseline_plus_accepted=publish_out["ingest"]["accepted_count"],
            expected_halted_count=len(halt_out["receipt"]["cancelled_shift_ids"]),
        )
        export_file = tmp_root / "dispatch_snapshot_demo.json"
        audit_record = platform.run_audit(
            export_path=export_file,
            ledger=ledger,
            extra_probe_pairs=[("BJS", "HRB")],
        )

        return {
            "scenario": "demo",
            "wal_mode": platform.version_ring.wal_journal_mode(),
            "publish": publish_out,
            "single_vs_batch_invariant": invariance_ok,
            "pre_halt_query_hits": len(batch_res.results[1].hits),
            "weather_halt": halt_out,
            "post_halt_halted_corridor_hits": len(post_halt_storm_query.hits),
            "post_halt_empty_reason": post_halt_storm_query.empty_reason,
            "compaction": compact_report.to_dict(),
            "audit": {
                "audit_id": audit_record.audit_id,
                "generation_id": audit_record.generation_id,
                "conservation_ok": audit_record.conservation_ok,
                "ghost_count": audit_record.ghost_count,
                "manifest_sha256": audit_record.manifest_sha256,
                "export_written": export_file.is_file(),
            },
        }


def run_degraded_scenario(policy_path: str | None = None) -> dict[str, Any]:
    """Execute dirty-stream resilience, CAS conflict, extreme-logit stability, and rollback audit."""
    root = _repo_root()
    policy = _load_policy(policy_path)
    normal_data = _load_json_file(root / "sample_data" / "trunk_departures_normal.json")
    degraded_data = _load_json_file(root / "sample_data" / "trunk_departures_degraded.json")
    notices_data = _load_json_file(root / "sample_data" / "weather_closure_notices.json")

    with tempfile.TemporaryDirectory(prefix="freight_lane_degraded_") as tmp_dir:
        tmp_root = Path(tmp_dir)
        platform = FreightLanePlatform(db_path=tmp_root / "degraded.db", policy=policy)
        gen1 = platform.publish_delta_batch(
            batch_id=normal_data["batch_id"],
            raw_events=normal_data["events"],
        )
        gen2 = platform.publish_delta_batch(
            batch_id=degraded_data["batch_id"],
            raw_events=degraded_data["events"],
        )

        cas_conflict_detected = False
        try:
            platform.publish_delta_batch(
                batch_id="stale-cas-probe",
                raw_events=[],
                expected_generation=gen1["commit"]["generation_id"],
            )
        except GenerationConflictError:
            cas_conflict_detected = True

        extreme_query = RouteQuery(
            query_id="qry-extreme-logits",
            origin_city="SHG",
            dest_city="BJS",
            cargo_tons=3.0,
            cargo_cbm=10.0,
            earliest_depart_min=400,
            latest_arrive_min=2300,
            top_k=5,
            score_logit_bias=920.0,
        )
        extreme_match = platform.route_matcher.match_single(extreme_query)
        empty_match = platform.route_matcher.match_single(
            RouteQuery(
                query_id="qry-empty-safe",
                origin_city="LHW",
                dest_city="SYX",
                cargo_tons=2.0,
                cargo_cbm=5.0,
            )
        )

        forced_notice = WeatherClosureNotice.from_dict({
            **notices_data["notices"][0],
            "force_full_rollback": True,
            "rollback_target_generation": gen1["commit"]["generation_id"],
        })
        rollback_out = platform.halt_corridor(forced_notice)
        audit_record = platform.run_audit(
            export_path=tmp_root / "dispatch_snapshot_degraded.json",
            extra_probe_pairs=[("BJS", "HRB")],
        )

        return {
            "scenario": "degraded",
            "baseline_generation": gen1["commit"]["generation_id"],
            "degraded_publish": {
                "generation_id": gen2["commit"]["generation_id"],
                "accepted_count": gen2["ingest"]["accepted_count"],
                "rejected_count": gen2["ingest"]["rejected_count"],
                "duplicate_count": gen2["ingest"]["duplicate_count"],
                "stale_revision_count": gen2["ingest"]["stale_revision_count"],
                "schedule_conflict_count": gen2["ingest"]["schedule_conflict_count"],
                "rejection_codes": sorted({r["reason_code"] for r in gen2["ingest"]["rejected_events"]}),
            },
            "cas_conflict_detected": cas_conflict_detected,
            "extreme_logit_stable": {
                "hit_count": len(extreme_match.hits),
                "prob_sum": round(sum(h.calibrated_prob for h in extreme_match.hits), 6),
            },
            "empty_hit_safe": {
                "hit_count": len(empty_match.hits),
                "empty_reason": empty_match.empty_reason,
            },
            "forced_rollback": {
                "action_mode": rollback_out["receipt"]["action_mode"],
                "from_generation": rollback_out["receipt"]["from_generation"],
                "to_generation": rollback_out["receipt"]["to_generation"],
                "signature_valid": rollback_out["signature_valid"],
            },
            "audit": {
                "generation_id": audit_record.generation_id,
                "conservation_ok": audit_record.conservation_ok,
                "ghost_count": audit_record.ghost_count,
            },
        }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="freight-lane-index",
        description="LTL trunk-line shift incremental dual-mode index and weather-halt rollback CLI",
    )
    parser.add_argument("--policy", default=None, help="Path to corridor index policy JSON")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("demo", help="Run normal end-to-end publish, match, halt, compact, and audit demo")
    sub.add_parser("degraded", help="Run dirty-stream, CAS conflict, extreme-logit, and rollback scenario")

    pub = sub.add_parser("publish", help="Validate and publish a shift delta JSON batch")
    pub.add_argument("--db", required=True, help="SQLite WAL database path")
    pub.add_argument("--input", required=True, help="Path to JSON shift events file")
    pub.add_argument("--batch-id", default=None, help="Override batch identifier")
    pub.add_argument("--expected-gen", type=int, default=None, help="Expected active generation for CAS")

    halt = sub.add_parser("halt-corridor", help="Halt affected corridors or trigger generation rollback")
    halt.add_argument("--db", required=True, help="SQLite WAL database path")
    halt.add_argument("--notice", default=None, help="Path to WeatherClosureNotice JSON file")
    halt.add_argument("--alert-id", default="wx-cli-alert")
    halt.add_argument("--corridor", default="")
    halt.add_argument("--origin", default="")
    halt.add_argument("--dest", default="")
    halt.add_argument("--reason", default="highway weather closure")
    halt.add_argument("--force-rollback", action="store_true")
    halt.add_argument("--target-gen", type=int, default=None)

    match_cmd = sub.add_parser("match", help="Query active generation for trunk-line shifts")
    match_cmd.add_argument("--db", required=True, help="SQLite WAL database path")
    match_cmd.add_argument("--origin", default="")
    match_cmd.add_argument("--dest", default="")
    match_cmd.add_argument("--tons", type=float, default=2.0)
    match_cmd.add_argument("--cbm", type=float, default=6.0)
    match_cmd.add_argument("--top-k", type=int, default=5)
    match_cmd.add_argument("--tier", default="trunk_direct")
    match_cmd.add_argument("--batch-file", default=None, help="JSON file with queries array")

    audit_cmd = sub.add_parser("audit", help="Run conservation and zero-ghost audit with JSON export")
    audit_cmd.add_argument("--db", required=True, help="SQLite WAL database path")
    audit_cmd.add_argument("--export", default=None, help="Optional atomic JSON export path")

    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    if args.command == "demo":
        result = run_demo_scenario(policy_path=args.policy)
    elif args.command == "degraded":
        result = run_degraded_scenario(policy_path=args.policy)
    elif args.command == "publish":
        policy = _load_policy(args.policy)
        platform = FreightLanePlatform(db_path=args.db, policy=policy)
        payload = _load_json_file(Path(args.input))
        events = payload["events"] if isinstance(payload, dict) and "events" in payload else payload
        batch_id = args.batch_id or (payload.get("batch_id", "cli-batch") if isinstance(payload, dict) else "cli-batch")
        result = platform.publish_delta_batch(
            batch_id=batch_id,
            raw_events=events,
            expected_generation=args.expected_gen,
        )
    elif args.command == "halt-corridor":
        policy = _load_policy(args.policy)
        platform = FreightLanePlatform(db_path=args.db, policy=policy)
        if args.notice:
            raw_notice = _load_json_file(Path(args.notice))
            if "notices" in raw_notice:
                raw_notice = raw_notice["notices"][0]
            notice = WeatherClosureNotice.from_dict(raw_notice)
        else:
            notice = WeatherClosureNotice(
                alert_id=args.alert_id,
                corridor_code=args.corridor.upper(),
                origin_city=args.origin.upper(),
                dest_city=args.dest.upper(),
                weather_type="SEVERE_WEATHER_CLOSURE",
                severity="RED",
                issued_by="cli-dispatch",
                effective_from_min=0,
                effective_until_min=10_000_000,
                reason=args.reason,
                force_full_rollback=args.force_rollback,
                rollback_target_generation=args.target_gen,
            )
        result = platform.halt_corridor(notice)
    elif args.command == "match":
        policy = _load_policy(args.policy)
        platform = FreightLanePlatform(db_path=args.db, policy=policy)
        if args.batch_file:
            raw_q = _load_json_file(Path(args.batch_file))
            q_list = [RouteQuery.from_dict(item) for item in raw_q.get("queries", [])]
            result = platform.route_matcher.match_batch(q_list).to_dict()
        else:
            query = RouteQuery(
                query_id="cli-match",
                origin_city=args.origin.upper(),
                dest_city=args.dest.upper(),
                cargo_tons=args.tons,
                cargo_cbm=args.cbm,
                preferred_tier=args.tier,
                top_k=args.top_k,
            )
            result = platform.route_matcher.match_single(query).to_dict()
    elif args.command == "audit":
        policy = _load_policy(args.policy)
        platform = FreightLanePlatform(db_path=args.db, policy=policy)
        record = platform.run_audit(export_path=args.export)
        result = record.to_dict()
    else:
        parser.error(f"Unknown command: {args.command}")
        return 2

    sys.stdout.write(json.dumps(result, ensure_ascii=False, indent=2) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
