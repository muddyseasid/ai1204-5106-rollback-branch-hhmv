"""LTL trunk-line incremental dual-mode index publishing and weather-halt rollback package."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from freight_lane_index.core.lane_wal_repo import LaneWalRepository
from freight_lane_index.corridor_dual_index.contracts import CorridorIndexPolicy
from freight_lane_index.corridor_dual_index.service import CorridorDualIndexService
from freight_lane_index.dispatch_snapshot_db.contracts import (
    AuditSnapshotRecord,
    ReplayLedgerTotals,
)
from freight_lane_index.dispatch_snapshot_db.service import DispatchSnapshotDbService
from freight_lane_index.lane_version_ring.service import LaneVersionRingService
from freight_lane_index.orphan_route_pruner.service import OrphanRoutePrunerService
from freight_lane_index.route_matcher_core.service import RouteMatcherService
from freight_lane_index.waybill_stream_buf.service import WaybillStreamBufferService
from freight_lane_index.weather_halt_rollback.contracts import WeatherClosureNotice
from freight_lane_index.weather_halt_rollback.service import WeatherHaltRollbackService


class FreightLanePlatform:
    """Facade wiring all seven isolated domain services over a shared SQLite WAL ledger."""

    def __init__(
        self,
        db_path: str | Path,
        policy: CorridorIndexPolicy | None = None,
        signing_key: str = "ltl-trunk-dispatch-hmac-key",
    ) -> None:
        self.policy = policy or CorridorIndexPolicy()
        self.signing_key = signing_key
        self.repo = LaneWalRepository(db_path=db_path)
        self.stream_buf = WaybillStreamBufferService()
        self.version_ring = LaneVersionRingService(
            repo=self.repo,
            max_ring_generations=self.policy.max_ring_generations,
        )
        self.dual_index = CorridorDualIndexService(
            repo=self.repo,
            default_policy=self.policy,
        )
        self.orphan_pruner = OrphanRoutePrunerService(
            repo=self.repo,
            compaction_dead_ratio=self.policy.compaction_dead_ratio,
        )
        self.weather_halt = WeatherHaltRollbackService(
            repo=self.repo,
            ring_service=self.version_ring,
            index_service=self.dual_index,
            pruner_service=self.orphan_pruner,
            signing_key=signing_key,
        )
        self.route_matcher = RouteMatcherService(
            ring_service=self.version_ring,
            index_service=self.dual_index,
            pruner_service=self.orphan_pruner,
        )
        self.snapshot_db = DispatchSnapshotDbService(
            repo=self.repo,
            ring_service=self.version_ring,
            index_service=self.dual_index,
            matcher_service=self.route_matcher,
            pruner_service=self.orphan_pruner,
            receipt_verifier=self.weather_halt.verify_receipt_payload,
        )

    def publish_delta_batch(
        self,
        batch_id: str,
        raw_events: list[dict[str, Any]],
        expected_generation: int | None = None,
        reason: str | None = None,
    ) -> dict[str, Any]:
        """Validate delta events (M1), publish new WAL generation via CAS (M3), and build segment (M2)."""
        active_gen, baseline_shifts = self.version_ring.get_active_shifts()
        expected = active_gen if expected_generation is None else expected_generation
        # Ring-wide committed history fences late writes stranded in superseded
        # generations: replay of an old event id/revision cannot overwrite the
        # state restored by a rollback just because shift_id is reused.
        history_shifts = self.version_ring.load_all_committed_shifts()
        ingest_report = self.stream_buf.ingest_delta_stream(
            batch_id=batch_id,
            raw_events=raw_events,
            baseline_shifts=baseline_shifts,
            history_shifts=history_shifts,
            fence_generation=active_gen,
        )
        merged_shifts = self.stream_buf.merge_into_snapshot(
            baseline_shifts=baseline_shifts,
            accepted_deltas=ingest_report.accepted_records,
        )
        existing_tombs = [t.to_dict() for t in self.orphan_pruner.get_tombstones(active_gen)]
        tomb_ids = {t["shift_id"] for t in existing_tombs}
        live_merged = [rec for rec in merged_shifts if rec.shift_id not in tomb_ids]

        commit = self.version_ring.publish_with_cas(
            expected_generation=expected,
            shifts=live_merged,
            policy_digest=self.dual_index.policy.policy_digest(),
            reason=reason or f"publish_batch:{batch_id}",
            tombstones=existing_tombs,
        )
        segment = self.dual_index.materialize_segment(
            generation_id=commit.generation_id,
            shifts=live_merged,
            tombstoned_shift_ids=tomb_ids,
            persist=True,
        )
        return {
            "ingest": ingest_report.to_summary_dict(),
            "commit": commit.to_dict(),
            "segment": {
                "generation_id": segment.generation_id,
                "policy_digest": segment.policy_digest,
                "segment_checksum": segment.segment_checksum,
                "total_active_shifts": segment.total_active_shifts,
                "od_pair_count": len(segment.od_postings),
                "vector_count": len(segment.route_vectors),
            },
        }

    def halt_corridor(
        self,
        notice: WeatherClosureNotice,
        expected_generation: int | None = None,
    ) -> dict[str, Any]:
        """Execute an emergency weather halt or generation rollback and return signed receipt."""
        receipt = self.weather_halt.execute_halt_or_rollback(
            notice=notice,
            expected_generation=expected_generation,
        )
        return {
            "receipt": receipt.to_dict(),
            "signature_valid": self.weather_halt.verify_receipt(receipt),
        }

    def run_audit(
        self,
        export_path: str | Path | None = None,
        ledger: ReplayLedgerTotals | None = None,
        extra_probe_pairs: list[tuple[str, str]] | None = None,
    ) -> AuditSnapshotRecord:
        return self.snapshot_db.audit_and_export(
            export_path=export_path,
            ledger=ledger,
            extra_probe_pairs=extra_probe_pairs,
        )


__all__ = ["FreightLanePlatform"]
