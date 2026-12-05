"""M6: Tombstone registry, dangling shift pruning, and obsolete index segment compaction."""

from freight_lane_index.orphan_route_pruner.contracts import (
    CompactionReport,
    OrphanScanResult,
    ShiftTombstone,
)
from freight_lane_index.orphan_route_pruner.service import OrphanRoutePrunerService

__all__ = [
    "CompactionReport",
    "OrphanRoutePrunerService",
    "OrphanScanResult",
    "ShiftTombstone",
]
