"""Student implementation for CSAI 302 Lab 11 Practice.

Uses only the Python standard library.
"""

import bisect
import math
import threading
import time
from collections import OrderedDict, defaultdict


MISSING = object()
_NEGATIVE = object()


# ===================================================== Part A: two-tier cache
class SharedStore:
    """Thread-safe shared L2 cache with TTL, LRU, and pub/sub."""

    def __init__(self, clock=time.monotonic, max_keys=None):
        self.clock = clock
        self.max_keys = max_keys
        self._data = OrderedDict()  # key -> (value, expires_at or None)
        self._subscribers = []
        self._lock = threading.RLock()
        self._versions = defaultdict(int)

    def _purge_expired_locked(self):
        now = self.clock()
        expired = [
            key for key, (_, deadline) in self._data.items()
            if deadline is not None and deadline <= now
        ]
        for key in expired:
            del self._data[key]

    def get(self, key):
        with self._lock:
            entry = self._data.get(key, MISSING)
            if entry is MISSING:
                return MISSING
            value, deadline = entry
            if deadline is not None and deadline <= self.clock():
                del self._data[key]
                return MISSING
            self._data.move_to_end(key)
            return value

    def _set_locked(self, key, value, ttl=None):
        self._purge_expired_locked()
        deadline = None if ttl is None else self.clock() + max(0.0, ttl)
        if key in self._data:
            del self._data[key]
        elif self.max_keys is not None and self.max_keys >= 0:
            while len(self._data) >= self.max_keys and self._data:
                self._data.popitem(last=False)
            if self.max_keys == 0:
                return
        self._data[key] = (value, deadline)

    def set(self, key, value, ttl=None) -> None:
        with self._lock:
            self._set_locked(key, value, ttl)

    def delete(self, key) -> bool:
        with self._lock:
            entry = self._data.get(key, MISSING)
            if entry is MISSING:
                return False
            _, deadline = entry
            if deadline is not None and deadline <= self.clock():
                del self._data[key]
                return False
            del self._data[key]
            return True

    def subscribe(self, callback) -> None:
        with self._lock:
            self._subscribers.append(callback)

    def publish(self, message) -> None:
        with self._lock:
            callbacks = list(self._subscribers)
        # Do not hold the store lock while running arbitrary subscriber code.
        for callback in callbacks:
            callback(message)

    # Internal coordination primitives used by TieredCache. The version and
    # store operation are protected by the same lock as ordinary L2 operations.
    def _version(self, key):
        with self._lock:
            return self._versions[key]

    def _get_versioned(self, key):
        with self._lock:
            entry = self._data.get(key, MISSING)
            if entry is MISSING:
                return MISSING, self._versions[key]
            value, deadline = entry
            if deadline is not None and deadline <= self.clock():
                del self._data[key]
                return MISSING, self._versions[key]
            self._data.move_to_end(key)
            return value, self._versions[key]

    def _invalidate_version(self, key):
        with self._lock:
            self._versions[key] += 1
            self._data.pop(key, None)
            return self._versions[key]

    def _write_versioned(self, key, value, ttl, expected_version):
        with self._lock:
            if self._versions[key] != expected_version:
                return False
            self._set_locked(key, value, ttl)
            return True

    def _run_if_version(self, key, expected_version, callback):
        """Run callback atomically with respect to invalidation/version changes."""
        with self._lock:
            if self._versions[key] != expected_version:
                return False
            callback()
            return True

    def _versioned_put(self, key, value, ttl, callback=None):
        with self._lock:
            self._versions[key] += 1
            self._set_locked(key, value, ttl)
            if callback is not None:
                callback()
            return self._versions[key]


class _Invalidation:
    __slots__ = ("key", "origin")

    def __init__(self, key, origin=None):
        self.key = key
        self.origin = origin


class _Flight:
    __slots__ = ("event", "result", "error")

    def __init__(self):
        self.event = threading.Event()
        self.result = None
        self.error = None


class TieredCache:
    """One app server's L1 cache in front of a shared L2 store."""

    def __init__(self, loader, store: SharedStore, clock=time.monotonic,
                 l1_size=128, l1_ttl=5.0, l2_ttl=60.0, negative_ttl=10.0):
        self.loader = loader
        self.store = store
        self.clock = clock
        self.l1_size = max(0, int(l1_size))
        self.l1_ttl = l1_ttl
        self.l2_ttl = l2_ttl
        self.negative_ttl = negative_ttl
        self.stats = {"l1_hits": 0, "l2_hits": 0, "loads": 0, "negative_hits": 0}
        self.last_tier = None

        self._l1 = OrderedDict()  # key -> (value/sentinel, deadline)
        self._lock = threading.RLock()
        self._flights = {}
        self.store.subscribe(self._on_invalidation)

    def _on_invalidation(self, message):
        if isinstance(message, _Invalidation):
            key = message.key
            if message.origin is self:
                return
        else:
            key = message
        with self._lock:
            self._l1.pop(key, None)

    def _l1_get(self, key):
        with self._lock:
            entry = self._l1.get(key, MISSING)
            if entry is MISSING:
                return MISSING
            value, deadline = entry
            if deadline is not None and deadline <= self.clock():
                del self._l1[key]
                return MISSING
            self._l1.move_to_end(key)
            return value

    def _l1_set_locked(self, key, value, ttl):
        if self.l1_size <= 0 or ttl is not None and ttl <= 0:
            self._l1.pop(key, None)
            return
        deadline = None if ttl is None else self.clock() + ttl
        self._l1.pop(key, None)
        self._l1[key] = (value, deadline)
        while len(self._l1) > self.l1_size:
            self._l1.popitem(last=False)

    @staticmethod
    def _ttl_for(value, positive_ttl, negative_ttl):
        return negative_ttl if value is _NEGATIVE else positive_ttl

    def _record_hit(self, tier, value):
        self.last_tier = tier
        if tier == "L1":
            self.stats["l1_hits"] += 1
        elif tier == "L2":
            self.stats["l2_hits"] += 1
        if value is _NEGATIVE:
            self.stats["negative_hits"] += 1
            return None
        return value

    def get(self, key):
        value = self._l1_get(key)
        if value is not MISSING:
            return self._record_hit("L1", value)

        value, version = self.store._get_versioned(key)
        if value is not MISSING:
            # The value and generation were read atomically. Conditional local
            # installation prevents an invalidation racing this L2 hit.
            def install():
                with self._lock:
                    self._l1_set_locked(key, value, self._ttl_for(
                        value, self.l1_ttl, self.negative_ttl))
            self.store._run_if_version(key, version, install)
            return self._record_hit("L2", value)

        # Single-flight is per app-server instance and per key. Different keys
        # have independent flight records and can load concurrently.
        with self._lock:
            # Recheck L1 after acquiring the lock; another thread may have filled it.
            value = self._l1_get(key)
            if value is not MISSING:
                return self._record_hit("L1", value)

            flight = self._flights.get(key)
            if flight is None:
                flight = _Flight()
                self._flights[key] = flight
                leader = True
                starting_version = self.store._version(key)
                self.stats["loads"] += 1
            else:
                leader = False
                starting_version = None

        if not leader:
            flight.event.wait()
            if flight.error is not None:
                raise flight.error
            self.last_tier = "loader"
            return None if flight.result is _NEGATIVE else flight.result

        try:
            loaded = self.loader(key)
            cached_value = _NEGATIVE if loaded is None else loaded
            ttl = self._ttl_for(cached_value, self.l2_ttl, self.negative_ttl)

            def install_both():
                # This callback executes under SharedStore's version lock.
                self.store._set_locked(key, cached_value, ttl)
                with self._lock:
                    self._l1_set_locked(
                        key, cached_value,
                        self._ttl_for(cached_value, self.l1_ttl, self.negative_ttl)
                    )

            self.store._run_if_version(key, starting_version, install_both)
            flight.result = cached_value
            self.last_tier = "loader"
            return loaded
        except BaseException as exc:
            flight.error = exc
            self.last_tier = "loader"
            raise
        finally:
            with self._lock:
                self._flights.pop(key, None)
                flight.event.set()

    def put(self, key, value) -> None:
        cached_value = _NEGATIVE if value is None else value
        ttl = self._ttl_for(cached_value, self.l2_ttl, self.negative_ttl)
        def install_local():
            with self._lock:
                self._l1_set_locked(
                    key, cached_value,
                    self._ttl_for(cached_value, self.l1_ttl, self.negative_ttl)
                )
        self.store._versioned_put(key, cached_value, ttl, callback=install_local)
        # Notify peers but retain this server's freshly written L1 value.
        self.store.publish(_Invalidation(key, origin=self))

    def invalidate(self, key) -> None:
        self.store._invalidate_version(key)
        with self._lock:
            self._l1.pop(key, None)
        self.store.publish(key)


# ========================================== Part B: error-bounded learned index
class LearnedIndex:
    """Piecewise-linear index with a bounded prediction error.

    Each segment is anchored at its first (key, position). Its slope is chosen
    from the feasible slope interval that keeps every key assigned to that
    segment within eps positions of the prediction.
    """

    def __init__(self, keys, eps=32, buffer_limit=256):
        if eps < 0:
            raise ValueError("eps must be non-negative")
        self.eps = int(eps)
        self.buffer_limit = max(1, int(buffer_limit))
        self._keys = sorted(set(keys))
        self._buffer = []
        self.segments = []
        self._segment_starts = []
        self.last_probes = 0
        self.retrains = 0
        self._build_segments()

    def _build_segments(self):
        self.segments = []
        self._segment_starts = []
        n = len(self._keys)
        if not n:
            return

        start = 0
        while start < n:
            x0 = self._keys[start]
            y0 = start
            low_slope = 0.0
            high_slope = float("inf")
            end = start + 1

            while end < n:
                dx = self._keys[end] - x0
                dy = end - y0
                lo = (dy - self.eps) / dx
                hi = (dy + self.eps) / dx
                new_low = max(low_slope, lo)
                new_high = min(high_slope, hi)
                if new_low > new_high:
                    break
                low_slope, high_slope = new_low, new_high
                end += 1

            if end == start + 1:
                slope = 0.0
            else:
                slope = (low_slope + high_slope) / 2.0
            self.segments.append((x0, y0, slope))
            self._segment_starts.append(x0)
            start = end

    def predict(self, key) -> int:
        if not self._keys:
            return 0
        idx = bisect.bisect_right(self._segment_starts, key) - 1
        if idx < 0:
            idx = 0
        x0, y0, slope = self.segments[idx]
        prediction = y0 + slope * (key - x0)
        return int(round(prediction))

    def lookup(self, key):
        self.last_probes = 0
        if not self._keys:
            return None
        prediction = self.predict(key)
        lo = max(0, prediction - self.eps)
        hi = min(len(self._keys), prediction + self.eps + 1)

        # Exact binary search restricted to the guaranteed error window.
        # Counting only inspected array keys keeps probes within the contract.
        left, right = lo, hi - 1
        while left <= right:
            mid = (left + right) // 2
            self.last_probes += 1
            candidate = self._keys[mid]
            if candidate == key:
                return mid
            if candidate < key:
                left = mid + 1
            else:
                right = mid - 1
        return None

    def contains(self, key) -> bool:
        if self.lookup(key) is not None:
            return True
        i = bisect.bisect_left(self._buffer, key)
        return i < len(self._buffer) and self._buffer[i] == key

    def insert(self, key) -> None:
        if self.lookup(key) is not None:
            return
        i = bisect.bisect_left(self._buffer, key)
        if i < len(self._buffer) and self._buffer[i] == key:
            return
        self._buffer.insert(i, key)
        if len(self._buffer) >= self.buffer_limit:
            self._keys = list(heap_merge(self._keys, self._buffer))
            self._buffer.clear()
            self.retrains += 1
            self._build_segments()

    def range(self, lo, hi) -> list:
        if lo >= hi:
            return []
        a = self._keys[bisect.bisect_left(self._keys, lo):
                       bisect.bisect_left(self._keys, hi)]
        b = self._buffer[bisect.bisect_left(self._buffer, lo):
                         bisect.bisect_left(self._buffer, hi)]
        return list(heap_merge(a, b))

    def __len__(self) -> int:
        return len(self._keys) + len(self._buffer)


def heap_merge(a, b):
    """Merge two already-sorted iterables without importing non-stdlib code."""
    i = j = 0
    while i < len(a) and j < len(b):
        if a[i] <= b[j]:
            yield a[i]
            i += 1
        else:
            yield b[j]
            j += 1
    yield from a[i:]
    yield from b[j:]


# ======================================================== Part C: recommender
def item_similarity(interactions, a, b) -> float:
    buyers_a = set()
    buyers_b = set()
    for user, item in interactions:
        if item == a:
            buyers_a.add(user)
        if item == b:
            buyers_b.add(user)
    if not buyers_a or not buyers_b:
        return 0.0
    return len(buyers_a & buyers_b) / math.sqrt(len(buyers_a) * len(buyers_b))


def recommend(interactions, user, n=5) -> list:
    if n <= 0:
        return []

    buyers_by_item = defaultdict(set)
    bought_by_user = set()
    for buyer, item in interactions:
        buyers_by_item[item].add(buyer)
        if buyer == user:
            bought_by_user.add(item)

    catalogue = set(buyers_by_item)
    candidates = catalogue - bought_by_user
    scored = []
    for candidate in candidates:
        score = sum(
            len(buyers_by_item[item] & buyers_by_item[candidate]) /
            math.sqrt(len(buyers_by_item[item]) * len(buyers_by_item[candidate]))
            for item in bought_by_user
            if buyers_by_item[item] and buyers_by_item[candidate]
        )
        if score > 0:
            scored.append((candidate, score))

    # Item names are expected to be strings by the declared API.
    scored.sort(key=lambda pair: (-pair[1], pair[0]))
    result = [item for item, _ in scored[:n]]
    if len(result) < n:
        selected = set(result)
        popularity = sorted(
            (item for item in candidates if item not in selected),
            key=lambda item: (-len(buyers_by_item[item]), item)
        )
        result.extend(popularity[:n - len(result)])
    return result
