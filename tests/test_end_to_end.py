"""End-to-end integration tests: CLI, HTTP server, WAL propagation, degraded streams, and counterexamples."""

from __future__ import annotations

import json
import math
import os
import subprocess
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any

from freight_lane_index import FreightLanePlatform
from freight_lane_index.core.lane_wal_repo import GenerationConflictError
from freight_lane_index.corridor_dual_index.contracts import CorridorIndexPolicy
from freight_lane_index.route_matcher_core.contracts import RouteQuery
from freight_lane_index.server import create_http_server
from freight_lane_index.weather_halt_rollback.contracts import WeatherClosureNotice

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _http_json(url: str, method: str = "GET", payload: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    if data is not None:
        req.add_header("Content-Type", "application/json")
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


class TestEndToEndPlatform(unittest.TestCase):
    """End-to-end verification across CLI, ThreadingHTTPServer, WAL state propagation, and anti-naive proofs."""

    def test_cli_demo_returns_valid_json_and_zero_ghosts(self) -> None:
        env = {**os.environ, "PYTHONPATH": str(PROJECT_ROOT / "src")}
        proc = subprocess.run(
            [sys.executable, "-m", "freight_lane_index.cli", "demo"],
            cwd=str(PROJECT_ROOT),
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        payload = json.loads(proc.stdout)
        self.assertEqual(payload["scenario"], "demo")
        self.assertEqual(payload["wal_mode"], "wal")
        self.assertTrue(payload["single_vs_batch_invariant"])
        self.assertEqual(payload["post_halt_halted_corridor_hits"], 0)
        self.assertTrue(payload["weather_halt"]["signature_valid"])
        self.assertTrue(payload["audit"]["conservation_ok"])
        self.assertEqual(payload["audit"]["ghost_count"], 0)

    def test_cli_degraded_returns_valid_json_with_quarantine_and_rollback(self) -> None:
        env = {**os.environ, "PYTHONPATH": str(PROJECT_ROOT / "src")}
        proc = subprocess.run(
            [sys.executable, "-m", "freight_lane_index.cli", "degraded"],
            cwd=str(PROJECT_ROOT),
            env=env,
            capture_output=True,
            text=True,
            check=True,
        )
        payload = json.loads(proc.stdout)
        self.assertEqual(payload["scenario"], "degraded")
        self.assertTrue(payload["cas_conflict_detected"])
        self.assertGreaterEqual(payload["degraded_publish"]["rejected_count"], 5)
        self.assertAlmostEqual(payload["extreme_logit_stable"]["prob_sum"], 1.0, places=4)
        self.assertEqual(payload["empty_hit_safe"]["hit_count"], 0)
        self.assertEqual(payload["forced_rollback"]["action_mode"], "FULL_GENERATION_ROLLBACK")
        self.assertTrue(payload["audit"]["conservation_ok"])
        self.assertEqual(payload["audit"]["ghost_count"], 0)

    def test_http_server_full_lifecycle_on_ephemeral_port(self) -> None:
        with tempfile.TemporaryDirectory() as tmp_dir:
            tmp_path = Path(tmp_dir)
            policy = CorridorIndexPolicy.load_json(PROJECT_ROOT / "configs" / "corridor_index_policy.json")
            platform = FreightLanePlatform(db_path=tmp_path / "http.db", policy=policy)
            server = create_http_server("127.0.0.1", 0, platform, export_dir=tmp_path / "exports")
            port = server.server_address[1]
            base = f"http://127.0.0.1:{port}"
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                st, health = _http_json(f"{base}/healthz")
                self.assertEqual(st, 200)
                self.assertEqual(health["status"], "ok")
                self.assertEqual(health["wal_mode"], "wal")

                st_r, routes = _http_json(f"{base}/routes")
                self.assertEqual(st_r, 200)
                self.assertGreaterEqual(len(routes["routes"]), 10)

                normal_data = json.loads((PROJECT_ROOT / "sample_data" / "trunk_departures_normal.json").read_text("utf-8"))
                st_p, pub = _http_json(f"{base}/api/stream/publish", "POST", normal_data)
                self.assertEqual(st_p, 200)
                self.assertEqual(pub["commit"]["generation_id"], 1)

                # Stale expected_generation returns HTTP 409 Conflict (TRAP-26)
                st_c, conflict = _http_json(
                    f"{base}/api/stream/publish",
                    "POST",
                    {"batch_id": "stale", "events": [], "expected_generation": 0},
                )
                self.assertEqual(st_c, 409)
                self.assertEqual(conflict["actual_generation"], 1)

                # Single vs Batch match invariance over HTTP (TRAP-50)
                queries_data = json.loads((PROJECT_ROOT / "sample_data" / "corridor_queries.json").read_text("utf-8"))
                st_m1, m_single = _http_json(f"{base}/api/match", "POST", queries_data["queries"][0])
                st_mb, m_batch = _http_json(f"{base}/api/match/batch", "POST", queries_data)
                self.assertEqual(st_m1, 200)
                self.assertEqual(st_mb, 200)
                self.assertEqual(m_single, m_batch["results"][0])

                # Weather halt over HTTP -> generation 2 -> halted corridor returns 0 hits
                notices_data = json.loads((PROJECT_ROOT / "sample_data" / "weather_closure_notices.json").read_text("utf-8"))
                st_h, halt = _http_json(f"{base}/api/weather/halt", "POST", notices_data["notices"][0])
                self.assertEqual(st_h, 200)
                self.assertTrue(halt["signature_valid"])
                self.assertEqual(halt["receipt"]["to_generation"], 2)

                st_m2, storm_res = _http_json(f"{base}/api/match", "POST", queries_data["queries"][1])
                self.assertEqual(st_m2, 200)
                self.assertEqual(storm_res["hits"], [])

                # Compact and audit snapshot export
                st_cp, compact = _http_json(f"{base}/api/pruner/compact", "POST", {})
                self.assertEqual(st_cp, 200)
                self.assertEqual(compact["dead_ratio_after"], 0.0)

                st_au, audit = _http_json(
                    f"{base}/api/audit/snapshot",
                    "POST",
                    {"export_filename": "http_snapshot.json", "probe_pairs": [["BJS", "HRB"]]},
                )
                self.assertEqual(st_au, 200)
                self.assertTrue(audit["conservation_ok"])
                self.assertEqual(audit["ghost_count"], 0)
                self.assertTrue((tmp_path / "exports" / "http_snapshot.json").is_file())
            finally:
                server.shutdown()
                server.server_close()
                thread.join(timeout=5)

    def test_cross_module_wal_propagation_across_separate_instances(self) -> None:
        """WAL writes from writer instance immediately propagate to independent reader instance."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            db_path = Path(tmp_dir) / "shared_wal.db"
            policy = CorridorIndexPolicy.load_json(PROJECT_ROOT / "configs" / "corridor_index_policy.json")
            writer = FreightLanePlatform(db_path=db_path, policy=policy)
            reader = FreightLanePlatform(db_path=db_path, policy=policy)

            normal_data = json.loads((PROJECT_ROOT / "sample_data" / "trunk_departures_normal.json").read_text("utf-8"))
            writer.publish_delta_batch(normal_data["batch_id"], normal_data["events"])

            q_bjs_hrb = RouteQuery(query_id="q-cross", origin_city="BJS", dest_city="HRB", cargo_tons=2.0, cargo_cbm=6.0)
            pre_hits = reader.route_matcher.match_single(q_bjs_hrb)
            self.assertEqual(pre_hits.active_generation, 1)
            self.assertEqual(len(pre_hits.hits), 2)

            notices = json.loads((PROJECT_ROOT / "sample_data" / "weather_closure_notices.json").read_text("utf-8"))
            writer.halt_corridor(WeatherClosureNotice.from_dict(notices["notices"][0]))

            post_hits = reader.route_matcher.match_single(q_bjs_hrb)
            self.assertEqual(post_hits.active_generation, 2)
            self.assertEqual(post_hits.hits, [])

    def test_anti_naive_counterexample_softmax_overflow_vs_stable_calibration(self) -> None:
        """Anti-naive proof (TRAP-31): naive math.exp(900) overflows while RouteMatcherService succeeds."""
        with self.assertRaises(OverflowError):
            _ = [math.exp(x) for x in [900.0, 899.0]]
        with tempfile.TemporaryDirectory() as tmp_dir:
            platform = FreightLanePlatform(db_path=Path(tmp_dir) / "anti_naive.db")
            probs = platform.route_matcher.calibrate_logits([900.0, 899.0], temperature=1.0)
            self.assertAlmostEqual(sum(probs), 1.0, places=6)
            self.assertGreater(probs[0], probs[1])

    def test_anti_naive_counterexample_policy_digest_cache_invalidation(self) -> None:
        """Anti-naive proof (TRAP-54): changing vector scales forces segment rebuild instead of stale cache hit."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            platform = FreightLanePlatform(db_path=Path(tmp_dir) / "policy_inv.db")
            normal_data = json.loads((PROJECT_ROOT / "sample_data" / "trunk_departures_normal.json").read_text("utf-8"))
            platform.publish_delta_batch(normal_data["batch_id"], normal_data["events"])

            q = RouteQuery(query_id="q-pol", origin_city="SHG", dest_city="BJS", cargo_tons=4.0, cargo_cbm=12.0)
            res_before = platform.route_matcher.match_single(q)

            new_policy = CorridorIndexPolicy.from_dict({
                **platform.dual_index.policy.to_dict(),
                "vector_scales": {
                    **platform.dual_index.policy.vector_scales,
                    "rate_competitiveness_norm": 4.0,
                    "on_time_rate_norm": 0.1,
                },
            })
            platform.dual_index.update_policy(new_policy)
            res_after = platform.route_matcher.match_single(q)

            self.assertNotEqual(res_before.policy_digest, res_after.policy_digest)
            self.assertGreaterEqual(platform.dual_index.cache_stats().policy_invalidations, 1)

    def test_degraded_stream_preserves_higher_revision_and_adjacent_bay_shift(self) -> None:
        """Dirty stream keeps rev=3 over stale rev=2 (TRAP-25) and accepts adjacent [1320, 2100) (TRAP-23)."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            platform = FreightLanePlatform(db_path=Path(tmp_dir) / "deg.db")
            normal_data = json.loads((PROJECT_ROOT / "sample_data" / "trunk_departures_normal.json").read_text("utf-8"))
            degraded_data = json.loads((PROJECT_ROOT / "sample_data" / "trunk_departures_degraded.json").read_text("utf-8"))
            platform.publish_delta_batch(normal_data["batch_id"], normal_data["events"])
            res = platform.publish_delta_batch(degraded_data["batch_id"], degraded_data["events"])

            self.assertGreaterEqual(res["ingest"]["duplicate_count"], 1)
            self.assertGreaterEqual(res["ingest"]["stale_revision_count"], 1)
            self.assertGreaterEqual(res["ingest"]["schedule_conflict_count"], 1)

            _, active_shifts = platform.version_ring.get_active_shifts()
            by_id = {s.shift_id: s for s in active_shifts}
            self.assertEqual(by_id["SHG-BJS-0800-A1"].revision_seq, 3)
            self.assertEqual(by_id["SHG-BJS-0800-A1"].remaining_tons, 8.0)
            self.assertNotIn("SHG-BJS-OVERLAP-BAY", by_id)
            self.assertNotIn("GZU-SZX-NAN-TONS", by_id)

    def test_rollback_after_weather_halt_maintains_conservation_and_zero_ghosts(self) -> None:
        """Multi-generation publish -> weather halt -> CAS conflict guard -> audit conservation invariant."""
        with tempfile.TemporaryDirectory() as tmp_dir:
            platform = FreightLanePlatform(db_path=Path(tmp_dir) / "inv.db")
            normal_data = json.loads((PROJECT_ROOT / "sample_data" / "trunk_departures_normal.json").read_text("utf-8"))
            platform.publish_delta_batch(normal_data["batch_id"], normal_data["events"])

            notices = json.loads((PROJECT_ROOT / "sample_data" / "weather_closure_notices.json").read_text("utf-8"))
            h1 = platform.halt_corridor(WeatherClosureNotice.from_dict(notices["notices"][0]))
            h2 = platform.halt_corridor(WeatherClosureNotice.from_dict(notices["notices"][1]))
            self.assertEqual(h1["receipt"]["to_generation"], 2)
            self.assertEqual(h2["receipt"]["to_generation"], 3)

            with self.assertRaises(GenerationConflictError):
                platform.version_ring.rollback_to_generation(expected_generation=2, target_generation=1, reason="stale")

            audit = platform.run_audit(
                export_path=Path(tmp_dir) / "final_audit.json",
                extra_probe_pairs=[("BJS", "HRB"), ("ZGO", "XIY")],
            )
            self.assertTrue(audit.conservation_ok)
            self.assertEqual(audit.ghost_count, 0)
            self.assertEqual(audit.conservation.wal_shift_count, 7)


if __name__ == "__main__":
    unittest.main()
