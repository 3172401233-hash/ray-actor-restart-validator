import unittest

from ray_actor_restart.legacy import run_legacy_incident


class LegacyBaselineTests(unittest.TestCase):
    def test_legacy_reproduces_all_target_failure_classes(self) -> None:
        legacy = run_legacy_incident(81801)
        codes = {item["code"] for item in legacy["symptoms"]}
        required = {
            "LINEAGE_REBUILDS_OLD_GENERATION",
            "OLD_COMPLETION_DELIVERED_TO_NEW_REQUEST",
            "STALE_HANDLE_COMMITS_AFTER_RESTART",
            "DUPLICATE_EXTERNAL_SIDE_EFFECT",
            "RECYCLED_OBJECT_CROSS_READ",
            "LOST_TASK_HAS_NO_EXPLICIT_RETRY_OR_FAILURE",
        }
        self.assertTrue(required.issubset(codes), msg=f"missing symptoms: {required - codes}")
        self.assertEqual(legacy["duplicate_effect_count"], 2)
        self.assertEqual(legacy["wrong_object_payload"], "TASK-B-DATA")
        self.assertEqual(legacy["old_generation_result_leak"], "OLD_GENERATION_RESULT_7")


if __name__ == "__main__":
    unittest.main()
