"""Original tests for Lab 11 Practice 11."""

import threading
import time
import unittest

from student import LearnedIndex, MISSING, SharedStore, TieredCache


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


class ExtraTests(unittest.TestCase):
    def test_shared_store_lru_order(self):
        store = SharedStore(max_keys=3)
        store.set("a", 1)
        store.set("b", 2)
        store.set("c", 3)
        store.get("a")
        store.get("b")
        store.set("d", 4)
        self.assertIs(store.get("c"), MISSING)
        self.assertEqual(store.get("a"), 1)
        self.assertEqual(store.get("b"), 2)
        self.assertEqual(store.get("d"), 4)

    def test_loader_failure_then_success(self):
        calls = [0]

        def loader(key):
            calls[0] += 1
            if calls[0] == 1:
                raise RuntimeError("temporary failure")
            return "recovered"

        cache = TieredCache(loader, SharedStore())
        with self.assertRaisesRegex(RuntimeError, "temporary failure"):
            cache.get("x")
        self.assertEqual(cache.get("x"), "recovered")
        self.assertEqual(calls[0], 2)

    def test_stale_fill_invalidated_by_another_instance(self):
        store = SharedStore()
        started = threading.Event()
        release = threading.Event()
        db_value = ["old"]

        def loader(key):
            value = db_value[0]
            started.set()
            release.wait(2)
            return value

        reader_cache = TieredCache(loader, store)
        writer_cache = TieredCache(loader, store)
        result = []
        thread = threading.Thread(target=lambda: result.append(reader_cache.get("item")))
        thread.start()
        self.assertTrue(started.wait(1))
        db_value[0] = "new"
        writer_cache.invalidate("item")
        release.set()
        thread.join(2)
        self.assertEqual(result, ["old"])
        self.assertIs(store.get("item"), MISSING)
        self.assertEqual(reader_cache.get("item"), "new")

    def test_learned_index_empty_and_buffer_boundary(self):
        index = LearnedIndex([], eps=2, buffer_limit=2)
        index.insert(9)
        self.assertIsNone(index.lookup(9))  # buffered keys have no trained position
        index.insert(3)                     # buffer reaches limit and retrains
        self.assertEqual(index.retrains, 1)
        self.assertEqual(index.lookup(3), 0)
        self.assertEqual(index.lookup(9), 1)
        self.assertEqual(index.range(3, 10), [3, 9])

    def test_put_on_one_server_is_visible_on_another(self):
        store = SharedStore()
        db_calls = [0]

        def loader(key):
            db_calls[0] += 1
            return "database"

        first = TieredCache(loader, store)
        second = TieredCache(loader, store)
        self.assertEqual(second.get("p"), "database")
        first.put("p", "updated")
        self.assertEqual(second.get("p"), "updated")
        self.assertEqual(second.last_tier, "L2")
        self.assertEqual(db_calls[0], 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
