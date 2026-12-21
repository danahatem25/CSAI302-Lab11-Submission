# CSAI 302 — Lab 11 Practice Results

## Test evidence

All commands were run from the course repository root using the local `.venv` Python interpreter.

```powershell
.\.venv\Scripts\python.exe labs\lab11\practice\test_student.py
.\.venv\Scripts\python.exe labs\lab11\practice\test_extra.py
.\.venv\Scripts\python.exe labs\lab11\practice\benchmark.py
```

- Public tests: **19/19 passed**.
- Extra tests: **5/5 passed**.
- Benchmark: **completed successfully** and generated `labs/lab11/practice/out/practice_dashboard.html`; the dashboard was copied to `labs/lab11/practice/practice_dashboard.html` for submission.

## Required cases to reason about

| Case | Expected/observed behavior |
|---|---|
| 1. Cold read, then second server | The first server misses L1 and L2, calls the loader, and fills both tiers. A second server misses its own L1 but finds the shared L2 entry, copies it into L1, and does not call the loader. |
| 2. 32 simultaneous requests | With single-flight, one loader call serves all 32 callers. The benchmark observed **1 loader call** for 32 threads requesting one cold key, with a wall time of **212 ms** for a loader configured to take 0.2 s. If the loader raises, the shared flight propagates the failure to waiters and caches nothing; a later independent request retries. |
| 3. Stale-fill race | A reader captures the key's generation and begins loading. Another server invalidates the key, advancing its generation and deleting cached entries. The old reader may still receive the value it read, but its generation-conditional fill fails, so neither tier is repopulated with stale data. The benchmark observed **0 stale reads** in all three cache configurations. |
| 4. Missing product, 1,000 reads | Without negative caching, 1,000 sequential uncached misses can cause 1,000 loader calls. With negative caching, the first miss loads once and subsequent reads within the negative TTL hit the cached negative entry. If the product is created during that TTL, it remains hidden until expiry or explicit invalidation; invalidating on product creation makes it visible immediately. |
| 5. Learned-index distributions | Actual segment counts, average probes, and build times are reported in the learned-index benchmark table below for sequential, uniform, and lognormal keys at `eps=8` and `eps=64`. The benchmark compares average probes with `log2(200000) = 17.6` and the estimated B+tree leaf count of 3,125. |

## Part C questions

### 1. Laptop and mouse similarity

The laptop buyers are `{u1, u2, u3}` and the mouse buyers are `{u1, u2, u6}`. Their intersection is `{u1, u2}`, so the cosine similarity is `2 / sqrt(3 × 3) = 2/3 ≈ 0.6667`. The implementation returns the same value because it converts each item's buyers into a set, so the duplicate `(u2, mouse)` purchase counts only once.

### 2. When recommending an already-bought item can be useful

A grocery or household-supplies shop may reasonably recommend repeat purchases such as milk, coffee, detergent, or pet food. For that shop, remove the exclusion of previously purchased items for replenishable products, or apply a configurable repeat-purchase rule based on product category and time since the last purchase.

### 3. New users and new items

A brand-new user has no purchase history, so every item has a similarity score of zero and the fallback returns the most popular items, with item-name order breaking popularity ties. The algorithm cannot recommend an item nobody has bought because such an item does not appear in the interaction-derived catalogue; it would need a separate catalogue source or content-based features to discover it.

### 4. Caching recommendations

Cache each user's recommendation list in the shared L2 cache, with each app server keeping its own L1 copy; a suitable key is `recommendations:<user_id>:<model_version>`. Invalidate that key when the user's purchases change or when catalogue interactions/popularity change enough to affect recommendations, and invalidate or version keys when the recommendation algorithm changes.

### 5. Popularity fallback problem

Showing everyone the same popular products is a popularity-bias problem, and it reduces recommendation diversity and discovery of less popular items. It can be reduced by adding diversity- or novelty-aware reranking, or by mixing in exploration of less-exposed items while monitoring relevance.

## Cache invariants and simplifications

- A live L1 entry is bounded by `l1_ttl`; a live L2 entry is bounded by its positive or negative TTL. Expired entries are treated as misses.
- A missing database value is represented internally by a private negative sentinel, distinct from a real stored `None` in `SharedStore`.
- L1 is an LRU bounded by `l1_size`; L2 optionally enforces `max_keys` with LRU eviction.
- Per-instance single-flight ensures concurrent requests for the same key on one app server share one loader operation. Different keys can load concurrently. This is not a distributed lock across separate app servers.
- Invalidation advances a per-key generation. A load may return its already-read result to its waiting callers, but it may fill neither tier if the generation changed before installation.
- `put` advances the generation, writes through to L2 and local L1, and publishes invalidation so other servers discard their L1 copies.
- The learned index stores sorted trained keys and a separate sorted insert buffer. `lookup` searches trained keys only; `contains` and `range` include buffered keys. Reaching the buffer limit merges and retrains.
- This is an in-memory teaching implementation: it does not persist cache/index state, and its pub/sub is process-local rather than a networked Redis implementation.

## Learned index compared with a B+tree

The learned index predicts a key's approximate array position using piecewise-linear segments, then performs a bounded binary search around that prediction. Its number of segments depends on the key distribution and `eps`; larger `eps` generally permits fewer segments but can require more final-search probes. A B+tree instead uses explicit hierarchical page/leaf structure and does not rely on a learned model of key distribution. The benchmark's B+tree-leaf column is a reference estimate using 64 keys per leaf, not a measured implementation of a B+tree.

## Benchmark results

### Cache benchmark

40,000 requests across 4 servers.

| L1 configuration | L1 hits | L2 hits | Loader calls | Negative hits | Stale reads |
|---|---:|---:|---:|---:|---:|
| Off | 0.0% | 71.7% | 11,218 | 74 | 0 |
| 50 entries | 27.5% | 44.2% | 11,217 | 74 | 0 |
| 500 entries | 30.9% | 40.8% | 11,214 | 74 | 0 |

**Interpretation:** Enabling L1 reduced the proportion of requests reaching L2: L2 hits fell from 71.7% with L1 off to 44.2% with 50 entries and 40.8% with 500 entries, while L1 handled 27.5% and 30.9% respectively. Loader calls were similar across these runs (11,218, 11,217, and 11,214), so the measured workload shows a substantial shift from L2 to L1 but only a small reduction in loader calls. Negative hits remained 74 in all configurations, and stale reads were zero in every configuration.

### Single-flight benchmark

| Case | Loader calls | Wall time |
|---|---:|---:|
| 32 threads, one cold key, 0.2 s loader | 1 | 212 ms |

**Interpretation:** All 32 concurrent requests shared one loader operation instead of independently invoking the loader. The measured 212 ms wall time is close to the configured 200 ms loader delay, with a small amount of coordination and scheduling overhead.

### Learned-index benchmark

| Key distribution | ε | Segments | Estimated B+tree leaves | Average probes | `log2(n)` | Build time |
|---|---:|---:|---:|---:|---:|---:|
| Sequential | 8 | 1 | 3,125 | 1.0 | 17.6 | 0.05 s |
| Sequential | 64 | 1 | 3,125 | 1.0 | 17.6 | 0.05 s |
| Uniform | 8 | 1,035 | 3,125 | 3.3 | 17.6 | 0.14 s |
| Uniform | 64 | 17 | 3,125 | 6.1 | 17.6 | 0.14 s |
| Lognormal | 8 | 1,037 | 3,125 | 3.3 | 17.6 | 0.15 s |
| Lognormal | 64 | 60 | 3,125 | 6.1 | 17.6 | 0.14 s |

Additional insertion workload: **uniform + 5,000 inserts**, `eps=32`, with **20 segments** after **5 retrains**.

**Interpretation:** Sequential keys were represented by one segment for both error bounds and required only 1.0 average probe. Uniform and lognormal distributions needed about 1,035–1,037 segments at `eps=8`, but only 17 and 60 segments respectively at `eps=64`. Increasing `eps` therefore greatly reduced model size for these non-sequential distributions, while average probes increased from about 3.3 to 6.1. All reported average probe counts remained below the `log2(n)` reference of 17.6. The estimated B+tree baseline has 3,125 leaves (at 64 keys per leaf); this is a structural estimate, not a measured B+tree benchmark. The insertion workload completed five retraining operations and ended with 20 segments.
