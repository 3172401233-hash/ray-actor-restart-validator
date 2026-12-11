"""Immutable lineage records used only for ancestry and dependency verification."""

from __future__ import annotations

from typing import Any

from .bounded import BoundedMap
from .limits import ResourceLimits


class LineageStore:
    """Bounded append-only lineage node table.

    The safe recovery path uses lineage to locate and validate a checkpoint and
    its object ancestry.  It never reconstructs the old actor generation as a
    live instance from lineage alone.
    """

    def __init__(self, limits: ResourceLimits) -> None:
        self.limits = limits
        self.nodes = BoundedMap(
            "lineage",
            limits.lineage_max_entries,
            limits.lineage_max_bytes,
            entry_overhead=128,
        )
        self.edges: list[dict[str, str]] = []

    def add_node(self, node_id: str, kind: str, record: dict[str, Any], *, now_ms: int) -> dict[str, Any]:
        node = {
            "node_id": node_id,
            "kind": kind,
            "created_at_ms": now_ms,
            "record": record,
        }
        self.nodes.put(node_id, node)
        return node

    def add_edge(self, source_id: str, target_id: str, relation: str) -> None:
        self.edges.append({"source": source_id, "target": target_id, "relation": relation})

    def get(self, node_id: str) -> dict[str, Any] | None:
        return self.nodes.peek(node_id)

    def nodes_of_kind(self, kind: str) -> list[dict[str, Any]]:
        return [node for node in self.nodes.values() if node.get("kind") == kind]

    def ancestry_ids(self, node_id: str) -> list[str]:
        parents = [edge["source"] for edge in self.edges if edge["target"] == node_id]
        result: list[str] = []
        for parent in parents:
            if parent not in result:
                result.append(parent)
            result.extend(item for item in self.ancestry_ids(parent) if item not in result)
        return result

    def stats_dict(self) -> dict[str, Any]:
        stats = self.nodes.stats_dict()
        stats["edges"] = len(self.edges)
        return stats

    def __len__(self) -> int:
        return len(self.nodes)
