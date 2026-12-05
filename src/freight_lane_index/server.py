"""Pure stdlib ThreadingHTTPServer exposing LTL shift index publishing, matching, and halt APIs."""

from __future__ import annotations

import argparse
import json
import os
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from freight_lane_index import FreightLanePlatform
from freight_lane_index.core.lane_wal_repo import GenerationConflictError
from freight_lane_index.corridor_dual_index.contracts import CorridorIndexPolicy
from freight_lane_index.route_matcher_core.contracts import RouteQuery
from freight_lane_index.weather_halt_rollback.contracts import WeatherClosureNotice

ROUTE_CATALOG: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "module": "core", "description": "Service and SQLite WAL liveness"},
    {"method": "GET", "path": "/routes", "module": "core", "description": "Endpoint catalog"},
    {"method": "GET", "path": "/api/generations", "module": "lane_version_ring", "description": "Active pointer and ring history"},
    {"method": "POST", "path": "/api/stream/publish", "module": "waybill_stream_buf", "description": "Validate delta stream and publish generation"},
    {"method": "POST", "path": "/api/index/policy", "module": "corridor_dual_index", "description": "Update policy and trigger digest-keyed rebuild"},
    {"method": "GET", "path": "/api/index/cache", "module": "corridor_dual_index", "description": "Segment cache hit/miss/invalidation stats"},
    {"method": "POST", "path": "/api/match", "module": "route_matcher_core", "description": "Single waybill route retrieval"},
    {"method": "POST", "path": "/api/match/batch", "module": "route_matcher_core", "description": "Batch-invariant route retrieval"},
    {"method": "POST", "path": "/api/weather/halt", "module": "weather_halt_rollback", "description": "Emergency weather corridor halt or rollback"},
    {"method": "GET", "path": "/api/weather/receipts", "module": "weather_halt_rollback", "description": "Signed halt rollback receipts"},
    {"method": "POST", "path": "/api/pruner/compact", "module": "orphan_route_pruner", "description": "Scan orphans and compact tombstones"},
    {"method": "POST", "path": "/api/audit/snapshot", "module": "dispatch_snapshot_db", "description": "Conservation & zero-ghost audit snapshot"},
]


class FreightIndexHttpServer(ThreadingHTTPServer):
    """ThreadingHTTPServer bound to a FreightLanePlatform instance."""

    allow_reuse_address = True

    def __init__(
        self,
        server_address: tuple[str, int],
        platform: FreightLanePlatform,
        export_dir: Path | None = None,
    ) -> None:
        self.platform = platform
        self.export_dir = export_dir
        super().__init__(server_address, FreightIndexRequestHandler)


class FreightIndexRequestHandler(BaseHTTPRequestHandler):
    """JSON REST request handler for all seven trunk-line index domain services."""

    server: FreightIndexHttpServer

    def log_message(self, format: str, *args: Any) -> None:
        # Suppress default stderr noise during embedded testing unless verbose env is set
        if os.environ.get("FREIGHT_INDEX_VERBOSE_HTTP") == "1":
            super().log_message(format, *args)

    def _send_json(self, status: int, payload: dict[str, Any]) -> None:
        raw = (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_json_body(self) -> dict[str, Any]:
        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0:
            return {}
        raw = self.rfile.read(length)
        parsed = json.loads(raw.decode("utf-8"))
        if not isinstance(parsed, dict):
            raise ValueError("Request body must be a JSON object")
        return parsed

    def do_GET(self) -> None:
        path = urlparse(self.path).path.rstrip("/") or "/"
        platform = self.server.platform
        try:
            if path == "/healthz":
                ptr = platform.version_ring.get_active_pointer()
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "status": "ok",
                        "wal_mode": platform.version_ring.wal_journal_mode(),
                        "active_generation": ptr.active_generation,
                        "policy_digest": platform.dual_index.policy.policy_digest(),
                    },
                )
                return
            if path == "/routes":
                self._send_json(HTTPStatus.OK, {"routes": ROUTE_CATALOG})
                return
            if path == "/api/generations":
                ptr = platform.version_ring.get_active_pointer()
                history = [m.to_dict() for m in platform.version_ring.list_history()]
                self._send_json(HTTPStatus.OK, {"pointer": ptr.to_dict(), "history": history})
                return
            if path == "/api/index/cache":
                self._send_json(HTTPStatus.OK, platform.dual_index.cache_stats().to_dict())
                return
            if path == "/api/weather/receipts":
                receipts = [r.to_dict() for r in platform.weather_halt.list_receipts()]
                self._send_json(HTTPStatus.OK, {"receipts": receipts})
                return
            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {path}"})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})

    def do_POST(self) -> None:
        path = urlparse(self.path).path.rstrip("/") or "/"
        platform = self.server.platform
        try:
            body = self._read_json_body()
            if path == "/api/stream/publish":
                events = body.get("events")
                if not isinstance(events, list):
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "'events' must be a list"})
                    return
                result = platform.publish_delta_batch(
                    batch_id=str(body.get("batch_id", "api-batch")),
                    raw_events=events,
                    expected_generation=body.get("expected_generation"),
                    reason=body.get("reason"),
                )
                self._send_json(HTTPStatus.OK, result)
                return

            if path == "/api/index/policy":
                new_policy = CorridorIndexPolicy.from_dict(body)
                digest = platform.dual_index.update_policy(new_policy)
                active_gen, shifts = platform.version_ring.get_active_shifts()
                tomb_ids = platform.orphan_pruner.get_tombstoned_shift_ids(active_gen)
                seg = platform.dual_index.materialize_segment(
                    generation_id=active_gen,
                    shifts=shifts,
                    policy=new_policy,
                    tombstoned_shift_ids=tomb_ids,
                    persist=True,
                )
                self._send_json(
                    HTTPStatus.OK,
                    {
                        "policy_digest": digest,
                        "segment_checksum": seg.segment_checksum,
                        "cache_stats": platform.dual_index.cache_stats().to_dict(),
                    },
                )
                return

            if path == "/api/match":
                query = RouteQuery.from_dict(body)
                res = platform.route_matcher.match_single(query)
                self._send_json(HTTPStatus.OK, res.to_dict())
                return

            if path == "/api/match/batch":
                raw_queries = body.get("queries")
                if not isinstance(raw_queries, list):
                    self._send_json(HTTPStatus.BAD_REQUEST, {"error": "'queries' must be a list"})
                    return
                queries = [RouteQuery.from_dict(q) for q in raw_queries]
                res = platform.route_matcher.match_batch(queries)
                self._send_json(HTTPStatus.OK, res.to_dict())
                return

            if path == "/api/weather/halt":
                notice = WeatherClosureNotice.from_dict(body)
                out = platform.halt_corridor(
                    notice=notice,
                    expected_generation=body.get("expected_generation"),
                )
                self._send_json(HTTPStatus.OK, out)
                return

            if path == "/api/pruner/compact":
                active_gen, shifts = platform.version_ring.get_active_shifts()
                tomb_ids = platform.orphan_pruner.get_tombstoned_shift_ids(active_gen)
                seg = platform.dual_index.materialize_segment(
                    generation_id=active_gen,
                    shifts=shifts,
                    tombstoned_shift_ids=tomb_ids,
                    persist=True,
                )
                now_min = body.get("now_epoch_min")
                _, report = platform.orphan_pruner.prune_and_compact(
                    segment=seg,
                    protected_generations=platform.version_ring.get_protected_generations(),
                    now_epoch_min=int(now_min) if now_min is not None else None,
                )
                self._send_json(HTTPStatus.OK, report.to_dict())
                return

            if path == "/api/audit/snapshot":
                export_name = body.get("export_filename")
                export_path: Path | None = None
                if export_name and self.server.export_dir is not None:
                    export_path = self.server.export_dir / Path(str(export_name)).name
                probe_raw = body.get("probe_pairs") or []
                probe_pairs = [(str(p[0]), str(p[1])) for p in probe_raw if isinstance(p, list) and len(p) == 2]
                record = platform.run_audit(export_path=export_path, extra_probe_pairs=probe_pairs)
                self._send_json(HTTPStatus.OK, record.to_dict())
                return

            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown route: {path}"})
        except GenerationConflictError as exc:
            self._send_json(
                HTTPStatus.CONFLICT,
                {
                    "error": str(exc),
                    "expected_generation": exc.expected_generation,
                    "actual_generation": exc.actual_generation,
                },
            )
        except (ValueError, KeyError, json.JSONDecodeError) as exc:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(exc)})
        except Exception as exc:
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})


def create_http_server(
    host: str,
    port: int,
    platform: FreightLanePlatform,
    export_dir: Path | None = None,
) -> FreightIndexHttpServer:
    """Create a configured ThreadingHTTPServer bound to host:port (port=0 picks ephemeral port)."""
    return FreightIndexHttpServer((host, port), platform=platform, export_dir=export_dir)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Run LTL trunk-line index HTTP service")
    parser.add_argument("--host", default=os.environ.get("FREIGHT_INDEX_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("FREIGHT_INDEX_PORT", "8000")))
    parser.add_argument(
        "--db",
        default=os.environ.get("FREIGHT_INDEX_DB_PATH", "/tmp/freight_lane_index.db"),
    )
    parser.add_argument(
        "--policy",
        default=os.environ.get(
            "FREIGHT_INDEX_POLICY_PATH",
            str(Path(__file__).resolve().parents[2] / "configs" / "corridor_index_policy.json"),
        ),
    )
    parser.add_argument(
        "--export-dir",
        default=os.environ.get("FREIGHT_INDEX_EXPORT_DIR", "/tmp/freight_lane_exports"),
    )
    args = parser.parse_args(argv)

    policy_file = Path(args.policy)
    policy = CorridorIndexPolicy.load_json(policy_file) if policy_file.is_file() else CorridorIndexPolicy()
    signing_key = os.environ.get("FREIGHT_INDEX_SIGNING_KEY", "ltl-trunk-dispatch-hmac-key")
    platform = FreightLanePlatform(db_path=args.db, policy=policy, signing_key=signing_key)
    server = create_http_server(args.host, args.port, platform, export_dir=Path(args.export_dir))
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
