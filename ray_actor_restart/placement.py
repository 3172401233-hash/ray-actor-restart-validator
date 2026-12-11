"""Placement group generations and bounded placement history."""

from __future__ import annotations

from typing import Any

from .bounded import BoundedMap
from .limits import ResourceLimits
from .model import PlacementBundle, PlacementGroup


class PlacementManager:
    def __init__(self, limits: ResourceLimits) -> None:
        self.limits = limits
        self.groups = BoundedMap(
            "placement_groups",
            max(64, limits.actor_records_max_entries),
            max(512_000, limits.actor_records_max_bytes * 2),
            entry_overhead=224,
        )
        self.current_key: dict[str, str] = {}
        self.nodes: dict[str, dict[str, Any]] = {}

    def register_node(self, node_id: str, *, address: str = "", resources: dict[str, float] | None = None) -> None:
        self.nodes[node_id] = {
            "node_id": node_id,
            "address": address or f"10.0.0.{abs(hash(node_id)) % 250 + 2}",
            "state": "ALIVE",
            "resources": resources or {"CPU": 8.0, "memory": 64.0},
        }

    def mark_node_state(self, node_id: str, state: str, now_ms: int) -> None:
        if node_id in self.nodes:
            self.nodes[node_id]["state"] = state
            self.nodes[node_id]["updated_at_ms"] = now_ms

    @staticmethod
    def _key(pg_id: str, generation: int) -> str:
        return f"{pg_id}:g{generation}"

    def create_group(
        self,
        pg_id: str,
        bundles: dict[str, str | PlacementBundle],
        *,
        now_ms: int,
        job_id: str = "default-job",
        generation: int = 1,
        state: str = "ACTIVE",
    ) -> PlacementGroup:
        normalized: dict[str, PlacementBundle] = {}
        for bundle_id, placement in bundles.items():
            if isinstance(placement, PlacementBundle):
                normalized[bundle_id] = placement
            else:
                normalized[bundle_id] = PlacementBundle(bundle_id, placement)
        group = PlacementGroup(
            pg_id=pg_id,
            generation=generation,
            state=state,
            bundles=normalized,
            updated_at_ms=now_ms,
            job_id=job_id,
        )
        self.groups.put(self._key(pg_id, generation), group)
        self.current_key[pg_id] = self._key(pg_id, generation)
        return group

    def reconfigure(
        self,
        pg_id: str,
        bundles: dict[str, str | PlacementBundle],
        *,
        now_ms: int,
        state: str = "ACTIVE",
    ) -> PlacementGroup:
        current = self.current_group(pg_id)
        next_generation = (current.generation if current else 0) + 1
        return self.create_group(
            pg_id,
            bundles,
            now_ms=now_ms,
            job_id=current.job_id if current else "default-job",
            generation=next_generation,
            state=state,
        )

    def current_group(self, pg_id: str) -> PlacementGroup | None:
        key = self.current_key.get(pg_id)
        if key is None:
            return None
        return self.groups.peek(key)

    def group_generation(self, pg_id: str) -> int | None:
        group = self.current_group(pg_id)
        return group.generation if group else None

    def stats_dict(self) -> dict[str, Any]:
        stats = self.groups.stats_dict()
        stats["nodes"] = len(self.nodes)
        stats["alive_nodes"] = sum(1 for node in self.nodes.values() if node.get("state") == "ALIVE")
        return stats
