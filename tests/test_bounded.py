import unittest

from ray_actor_restart.bounded import BoundedMap, BoundedQueue, measure_value
from ray_actor_restart.errors import CapacityExceeded


class BoundedContainerTests(unittest.TestCase):
    def test_map_entry_capacity_evicts_lru(self) -> None:
        table = BoundedMap("actors", max_entries=2, max_bytes=10_000, entry_overhead=0)
        table.put("a", {"value": 1}, size=10)
        table.put("b", {"value": 2}, size=20)
        table.get("b")
        table.put("c", {"value": 3}, size=30)

        self.assertEqual(list(table.keys()), ["b", "c"])
        self.assertEqual(table.stats_dict()["evictions"], 1)
        self.assertEqual(table.stats_dict()["used_bytes"], 50)
        self.assertTrue(table.stats_dict()["within_limits"])

    def test_map_byte_capacity_evicts_oldest(self) -> None:
        table = BoundedMap("tasks", max_entries=10, max_bytes=100, entry_overhead=0)
        table.put("a", "a", size=60)
        table.put("b", "b", size=50)

        self.assertEqual(list(table.keys()), ["b"])
        self.assertEqual(table.stats_dict()["used_bytes"], 50)
        self.assertEqual(table.stats_dict()["evictions"], 1)

    def test_single_oversized_entry_is_rejected(self) -> None:
        table = BoundedMap("refs", max_entries=4, max_bytes=64, entry_overhead=0)
        with self.assertRaises(CapacityExceeded):
            table.put("big", b"x" * 128, size=128)
        self.assertEqual(table.stats_dict()["rejections"], 1)
        self.assertEqual(len(table), 0)

    def test_queue_entry_and_byte_backpressure(self) -> None:
        queue = BoundedQueue("recovery", max_entries=2, max_bytes=100, entry_overhead=0)
        queue.push("one", size=40)
        queue.push("two", size=40)
        with self.assertRaises(CapacityExceeded):
            queue.push("three", size=10)
        with self.assertRaises(CapacityExceeded):
            queue.push("large", size=200)

        self.assertEqual(queue.pop(), "one")
        queue.push("three", size=10)
        self.assertEqual(len(queue), 2)
        stats = queue.stats_dict()
        self.assertLessEqual(stats["entries"], 2)
        self.assertLessEqual(stats["used_bytes"], 100)

    def test_measure_value_handles_nested_json_like_state(self) -> None:
        size = measure_value({"a": [1, 2, {"b": "c"}], "bytes": b"abc"})
        self.assertGreater(size, 20)


if __name__ == "__main__":
    unittest.main()
