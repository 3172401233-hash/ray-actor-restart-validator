"""Bounded maps and queues with real entry/byte accounting."""

from __future__ import annotations

import sys
from collections import OrderedDict, deque
from dataclasses import dataclass, fields, is_dataclass
from typing import Any, Callable, Iterator

from .errors import CapacityExceeded
from .hashing import canonical_bytes


def measure_value(value: Any) -> int:
    """Return a deterministic, conservative memory accounting for a value."""

    if isinstance(value, (bytes, bytearray)):
        return len(value)
    if isinstance(value, str):
        return sys.getsizeof(value)
    if value is None or isinstance(value, (bool, int, float)):
        return sys.getsizeof(value)
    if isinstance(value, dict):
        return sum(measure_value(k) + measure_value(v) for k, v in value.items()) + sys.getsizeof(value)
    if isinstance(value, (list, tuple, set, frozenset, deque)):
        return sum(measure_value(item) for item in value) + sys.getsizeof(value)
    if hasattr(value, "to_dict"):
        return measure_value(value.to_dict())
    if is_dataclass(value):
        return sys.getsizeof(value) + sum(measure_value(getattr(value, item.name)) for item in fields(value))
    return len(canonical_bytes(value))


@dataclass
class MemoryStats:
    name: str
    max_entries: int
    max_bytes: int
    entries: int = 0
    used_bytes: int = 0
    peak_entries: int = 0
    peak_bytes: int = 0
    rejections: int = 0
    evictions: int = 0
    pushes: int = 0
    pops: int = 0

    def record(self, entries: int, used_bytes: int) -> None:
        self.entries = entries
        self.used_bytes = used_bytes
        self.peak_entries = max(self.peak_entries, entries)
        self.peak_bytes = max(self.peak_bytes, used_bytes)

    def as_dict(self) -> dict[str, Any]:
        return {
            "name": self.name,
            "entries": self.entries,
            "used_bytes": self.used_bytes,
            "max_entries": self.max_entries,
            "max_bytes": self.max_bytes,
            "peak_entries": self.peak_entries,
            "peak_bytes": self.peak_bytes,
            "rejections": self.rejections,
            "evictions": self.evictions,
            "pushes": self.pushes,
            "pops": self.pops,
            "within_limits": self.entries <= self.max_entries and self.used_bytes <= self.max_bytes,
        }


EvictionCallback = Callable[[str, Any, str], None]


class BoundedMap:
    """An LRU map bounded by both number of entries and serialized bytes."""

    def __init__(
        self,
        name: str,
        max_entries: int,
        max_bytes: int,
        *,
        entry_overhead: int = 192,
        on_evict: EvictionCallback | None = None,
    ) -> None:
        if max_entries <= 0 or max_bytes <= 0:
            raise ValueError("bounded capacities must be positive")
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.entry_overhead = entry_overhead
        self.on_evict = on_evict
        self._data: OrderedDict[str, Any] = OrderedDict()
        self._sizes: dict[str, int] = {}
        self._used_bytes = 0
        self.stats = MemoryStats(name, max_entries, max_bytes)

    def _entry_size(self, key: str, value: Any, explicit_size: int | None = None) -> int:
        if explicit_size is not None:
            return int(explicit_size)
        return measure_value(key) + measure_value(value) + self.entry_overhead

    def _refresh_peak(self) -> None:
        self.stats.record(len(self._data), self._used_bytes)

    def _evict_oldest(self, reason: str) -> None:
        if not self._data:
            return
        key, value = self._data.popitem(last=False)
        size = self._sizes.pop(key, 0)
        self._used_bytes -= size
        self.stats.evictions += 1
        self._refresh_peak()
        if self.on_evict is not None:
            self.on_evict(key, value, reason)

    def put(self, key: str, value: Any, *, size: int | None = None) -> None:
        new_size = self._entry_size(key, value, size)
        if new_size > self.max_bytes:
            self.stats.rejections += 1
            raise CapacityExceeded(
                f"{self.name}: single entry {key!r} needs {new_size} bytes > max {self.max_bytes}",
                details={"name": self.name, "key": key, "size": new_size, "max_bytes": self.max_bytes},
            )

        if key in self._data:
            old_size = self._sizes[key]
            self._data.move_to_end(key)
            self._used_bytes -= old_size
            while self._used_bytes + new_size > self.max_bytes and len(self._data) > 1:
                self._evict_oldest("byte-capacity-update")
            self._data[key] = value
            self._sizes[key] = new_size
            self._used_bytes += new_size
            self._data.move_to_end(key)
            self._refresh_peak()
            return

        while len(self._data) >= self.max_entries:
            self._evict_oldest("entry-capacity")

        while self._used_bytes + new_size > self.max_bytes and self._data:
            self._evict_oldest("byte-capacity")

        self._data[key] = value
        self._sizes[key] = new_size
        self._used_bytes += new_size
        self._refresh_peak()

    def get(self, key: str, default: Any = None) -> Any:
        if key not in self._data:
            return default
        self._data.move_to_end(key)
        return self._data[key]

    def peek(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)

    def pop(self, key: str, default: Any = None) -> Any:
        if key not in self._data:
            return default
        value = self._data.pop(key)
        size = self._sizes.pop(key, 0)
        self._used_bytes -= size
        self._refresh_peak()
        return value

    def contains(self, key: str) -> bool:
        return key in self._data

    def keys(self) -> Iterator[str]:
        return iter(self._data.keys())

    def values(self) -> Iterator[Any]:
        return iter(self._data.values())

    def items(self) -> Iterator[tuple[str, Any]]:
        return iter(self._data.items())

    def clear(self) -> None:
        self._data.clear()
        self._sizes.clear()
        self._used_bytes = 0
        self._refresh_peak()

    def __contains__(self, key: object) -> bool:
        return key in self._data

    def __getitem__(self, key: str) -> Any:
        return self.get(key)

    def __setitem__(self, key: str, value: Any) -> None:
        self.put(key, value)

    def __delitem__(self, key: str) -> None:
        self.pop(key)

    def __len__(self) -> int:
        return len(self._data)

    def stats_dict(self) -> dict[str, Any]:
        self._refresh_peak()
        return self.stats.as_dict()


class BoundedQueue:
    """FIFO queue with hard entry/byte caps and explicit backpressure."""

    def __init__(self, name: str, max_entries: int, max_bytes: int, *, entry_overhead: int = 192) -> None:
        if max_entries <= 0 or max_bytes <= 0:
            raise ValueError("bounded queue capacities must be positive")
        self.name = name
        self.max_entries = max_entries
        self.max_bytes = max_bytes
        self.entry_overhead = entry_overhead
        self._items: deque[Any] = deque()
        self._sizes: deque[int] = deque()
        self._used_bytes = 0
        self.stats = MemoryStats(name, max_entries, max_bytes)

    def _size(self, item: Any, explicit_size: int | None) -> int:
        if explicit_size is not None:
            return int(explicit_size)
        return measure_value(item) + self.entry_overhead

    def _refresh(self) -> None:
        self.stats.record(len(self._items), self._used_bytes)

    def push(self, item: Any, *, size: int | None = None) -> None:
        item_size = self._size(item, size)
        if len(self._items) >= self.max_entries or self._used_bytes + item_size > self.max_bytes:
            self.stats.rejections += 1
            raise CapacityExceeded(
                f"{self.name}: queue full ({len(self._items)}/{self.max_entries} entries, "
                f"{self._used_bytes}/{self.max_bytes} bytes)",
                details={
                    "name": self.name,
                    "entries": len(self._items),
                    "used_bytes": self._used_bytes,
                    "item_size": item_size,
                    "max_entries": self.max_entries,
                    "max_bytes": self.max_bytes,
                },
            )
        self._items.append(item)
        self._sizes.append(item_size)
        self._used_bytes += item_size
        self.stats.pushes += 1
        self._refresh()

    def pop(self) -> Any:
        if not self._items:
            raise IndexError(f"{self.name}: queue is empty")
        item = self._items.popleft()
        item_size = self._sizes.popleft()
        self._used_bytes -= item_size
        self.stats.pops += 1
        self._refresh()
        return item

    def peek(self) -> Any:
        if not self._items:
            return None
        return self._items[0]

    def clear(self) -> None:
        self._items.clear()
        self._sizes.clear()
        self._used_bytes = 0
        self._refresh()

    def __len__(self) -> int:
        return len(self._items)

    def stats_dict(self) -> dict[str, Any]:
        self._refresh()
        return self.stats.as_dict()
