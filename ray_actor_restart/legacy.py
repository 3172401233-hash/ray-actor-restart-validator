"""Deliberately unsafe baseline that reproduces the reported failure chain."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from .hashing import digest_json


@dataclass
class LegacyActor:
    actor_id: str
    generation_label: str
    state: dict[str, Any] = field(default_factory=lambda: {"processed": 12, "balance": 500})
    effects: list[dict[str, Any]] = field(default_factory=list)
    mailbox: dict[str, Any] = field(default_factory=dict)
    next_result: Any = None

    def submit(self, task: dict[str, Any], now_ms: int) -> dict[str, Any]:
        # The unsafe plane keys only by stable actor id and trusts the old handle.
        if task["method"] == "charge":
            effect = {
                "effect_id": f"ext-{task['idempotency_key']}",
                "idempotency_key": task["idempotency_key"],
                "amount": task["args"]["amount"],
                "applied_at_ms": now_ms,
            }
            self.effects.append(effect)
            self.state["processed"] += 1
            self.state["balance"] += task["args"]["amount"]
            return {"ok": True, "value": {"status": "CHARGED", **effect}, "actor_generation": self.generation_label}
        if task["method"] == "read_raw_object":
            object_id = task["object_id"]
            # Raw id lookup after slot recycling returns whatever now occupies it.
            return {"ok": True, "object_id": object_id, "payload": self._raw_object_slot[object_id]}
        return {"ok": True, "value": "legacy-ok"}

    _raw_object_slot: dict[str, str] = field(default_factory=dict, repr=False)


def run_legacy_incident(seed: int = 81801) -> dict[str, Any]:
    """Replay the same dangerous interleaving without generation fencing."""

    symptoms: list[dict[str, Any]] = []
    actor_id = "actor-order-81801"
    raw_slot = {"obj-slot-reuse": "TASK-A-DATA"}
    old_actor = LegacyActor(actor_id, "g1", _raw_object_slot=raw_slot)

    # The acknowledged charge existed before the crash.  The unsafe restorer
    # rebuilds the previous lineage generation instead of a fenced next epoch.
    old_actor.effects.append(
        {
            "effect_id": "ext-idem-charge-81801",
            "idempotency_key": "idem-charge-81801",
            "amount": 42,
            "applied_at_ms": 950,
        }
    )
    restorer_generation = "lineage-rebuilt-g1"
    rebuilt = LegacyActor(
        actor_id,
        restorer_generation,
        state=dict(old_actor.state),
        effects=list(old_actor.effects),
        _raw_object_slot=raw_slot,
    )
    symptoms.append(
        {
            "code": "LINEAGE_REBUILDS_OLD_GENERATION",
            "detail": f"restorer activated {restorer_generation} for same actor id instead of g2",
        }
    )

    # A delayed completion from the old task is routed only by actor id.  The
    # client's next request receives it as its own result.
    old_completion = {
        "task_id": "task-old-result-7",
        "actor_id": actor_id,
        "generation": "g1",
        "result": {"ok": True, "value": "OLD_GENERATION_RESULT_7"},
        "delivered_at_ms": 1500,
    }
    rebuilt.mailbox[old_completion["task_id"]] = old_completion["result"]
    new_request_id = "task-new-8"
    delivered_to_new_request = rebuilt.mailbox.get("task-old-result-7")
    rebuilt.next_result = delivered_to_new_request
    if delivered_to_new_request and delivered_to_new_request["value"] == "OLD_GENERATION_RESULT_7":
        symptoms.append(
            {
                "code": "OLD_COMPLETION_DELIVERED_TO_NEW_REQUEST",
                "new_task_id": new_request_id,
                "old_task_id": old_completion["task_id"],
                "returned_value": delivered_to_new_request["value"],
            }
        )

    # The retained handle has no epoch fence and the rebuilt actor accepts it.
    old_handle = {"handle_id": "handle-old-g1", "actor_id": actor_id, "generation": 1}
    retry = {
        "task_id": "task-retry-charge-81801",
        "actor_id": actor_id,
        "method": "charge",
        "args": {"amount": 42},
        "idempotency_key": "idem-charge-81801",
        "handle_generation": old_handle["generation"],
    }
    retry_result = rebuilt.submit(retry, now_ms=2000)
    duplicate_effects = [e for e in rebuilt.effects if e["effect_id"] == "ext-idem-charge-81801"]
    if len(duplicate_effects) == 2:
        symptoms.append(
            {
                "code": "DUPLICATE_EXTERNAL_SIDE_EFFECT",
                "effect_id": "ext-idem-charge-81801",
                "occurrences": len(duplicate_effects),
                "retry_result": retry_result,
            }
        )
    symptoms.append(
        {
            "code": "STALE_HANDLE_COMMITS_AFTER_RESTART",
            "handle_generation": old_handle["generation"],
            "accepted_generation": restorer_generation,
        }
    )

    # The unpinned object slot is recycled for another task.  A raw id read in
    # the rebuilt actor returns the unrelated payload.
    raw_slot["obj-slot-reuse"] = "TASK-B-DATA"
    object_read = rebuilt.submit(
        {
            "task_id": "task-read-stale-object",
            "actor_id": actor_id,
            "method": "read_raw_object",
            "object_id": "obj-slot-reuse",
            "idempotency_key": "read-stale-1",
        },
        now_ms=2300,
    )
    if object_read["payload"] == "TASK-B-DATA":
        symptoms.append(
            {
                "code": "RECYCLED_OBJECT_CROSS_READ",
                "object_id": "obj-slot-reuse",
                "expected_owner_payload": "TASK-A-DATA",
                "observed_payload": object_read["payload"],
                "digest_of_wrong_data": digest_json(object_read["payload"]),
            }
        )

    # The lost in-flight task is neither retried nor failed explicitly; the
    # stale mailbox result is treated as completion.
    symptoms.append(
        {
            "code": "LOST_TASK_HAS_NO_EXPLICIT_RETRY_OR_FAILURE",
            "lost_task_id": "task-inflight-11",
            "classification": "silently_confused_with_old_completion",
        }
    )

    return {
        "seed": seed,
        "plane": "legacy-unfenced",
        "ok": False,
        "symptom_count": len(symptoms),
        "symptoms": symptoms,
        "duplicate_effect_count": len(duplicate_effects),
        "wrong_object_payload": object_read["payload"],
        "old_generation_result_leak": delivered_to_new_request["value"],
    }
