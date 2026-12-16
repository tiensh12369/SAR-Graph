# SAR-Graph

Storage-Aware Routing for query-specific graph construction over distributed evolving graphs.

This repository holds the code and results of the paper "Storage-Aware Routing for Query-Specific Graph Construction Over Distributed Evolving Graphs", published in the proceedings of FITAT 2026 and available on [IEEE Xplore](https://ieeexplore.ieee.org/document/11832427) (DOI [10.1109/FITAT70831.2026.11832427](https://doi.org/10.1109/FITAT70831.2026.11832427)).

Historical graph analytics usually needs one fragment of the history: the events inside a time interval that also satisfy vertex or edge predicates. SAR-Graph is a research prototype of a storage layer that decides which parts of a distributed graph history to read before reading any of them. It stores the history as time x partition delta shards with compact synopses, chooses a time-first or predicate-first access path from estimated selectivity, groups the selected shards into one batched request per worker, and builds the query-specific graph that a downstream algorithm consumes.

The prototype is a logical simulation written in pure Python. It runs in a single process, keeps all shards in memory, and models workers and access cost instead of using a network.

## Method summary

- **Shards and synopses.** Events are assigned to a shard by time block and vertex-home partition. Each shard keeps a synopsis: time range, vertex labels, edge types, relation signatures, numeric min/max, categorical values, byte size, and delta count.
- **Selectivity-aware routing.** A directory probe yields the temporal candidate set and the predicate candidate set. The cheaper list is enumerated and filtered by the other condition. Both directions return the same shard set, so routing changes access cost and never the result.
- **Worker-level batching.** Selected shards are grouped by owning worker, turning one request per shard into one request per worker.
- **Current delta buffer and migration.** New events enter a buffer that is visible to queries immediately. Background migration later moves them into stable shards.
- **Partition-local anchors.** Reconstruction points are placed per partition. Five placement policies are compared by anchor storage and replay length.
- **Cost model.** Routing cost is `|C| + 1e-5 * bytes + 1e-4 * deltas` over a candidate list. Access cost is `0.20 ms * workers + 0.05 ms * requests + 0.001 ms/KB * read + 0.006 ms/KB * transferred`. The access-cost constants are assumed values, so reported costs are relative comparisons.

## Repository structure

```
sargraph/               core package
  events.py             event model
  synthetic.py          seeded synthetic history and update batches
  partitioning.py       vertex-home hashing and time blocks
  shards.py             shards, synopses, shard store
  routing.py            query model and routing directory
  scan_baselines.py     log-scan baselines
  window_graph.py       graph construction and connected components
  cost_model.py         access-cost model and directory size estimate
  delta_buffer.py       current delta buffer
  migration.py          background migration
  online_query.py       query engine over stable shards plus buffer
  anchors.py            anchor placement policies and replay cost
  workloads.py          query workloads
  runners.py            experiment runners
  stats.py              medians, quartiles, aggregation over runs
  csvio.py              csv helpers
experiments/            experiment entry points
analysis/               table generation
results/
  runs/                 per-run raw results
  tables/               summary tables
  RESULTS.md            settings, tables, interpretation, column reference
```

## Requirements

Python 3.9 or newer. The code uses the standard library only, so there is nothing to install. It was run with CPython 3.9, 3.11, and 3.13; the reported results were produced with CPython 3.13.0.

## Data

No external dataset is needed. The history is produced by a seeded generator in `sargraph/synthetic.py`:

- routing, cost, and migration experiments: 800 vertices, 50,000 edge insertions plus derived updates and deletions (57,071 events), seed 42
- migration update batches: ten batches of 2,500 events, seed 1900 + migration interval + batch number
- anchor experiment: 1,000 vertices, 60,000 edge insertions plus eight update batches of 3,500 events (96,524 events), seed 77 for the base history and 3100 + 2 x batch number for the batches

## Running

Run every command from the repository root.

```bash
python -m experiments.run_routing
python -m experiments.run_cost_and_migration
python -m experiments.run_anchor_placement
python -m analysis.make_tables --runs-dir outputs/runs --out-dir outputs/tables
```

The experiment scripts write to `outputs/runs` by default, which keeps the shipped files under `results/` untouched. Use `--out-dir` to choose another directory. `run_cost_and_migration` accepts `--repeat` (default 10) and `--warmup` (default 1).

To rebuild the shipped tables from the shipped runs:

```bash
python -m analysis.make_tables
```

Approximate run times on an Intel Core i7-12700K:

| Script | Time |
|---|---|
| `run_routing` | 1 s |
| `run_cost_and_migration` (1 warm-up + 10 runs) | 75 s |
| `run_anchor_placement` | 4 s |
| `make_tables` | under 1 s |

Counts such as candidate shards, scanned events, bytes, requests, and constructed graph sizes are deterministic and reproduce exactly. Millisecond values depend on the machine and vary between runs.

## Results summary

Scanned events against a time-ordered log scan, on six query types:

| Query | Time / predicate | Direction chosen | Scanned events | Reduction |
|---|---|---|---|---|
| Q1 | narrow / broad | time-first | 7,862 to 2,749 | 65.03% |
| Q2 | broad / narrow | predicate-first | 57,071 to 4,955 | 91.32% |
| Q3 | narrow / narrow | time-first | 26,041 to 4,706 | 81.93% |
| Q4 | broad / broad | time-first | 57,071 to 57,071 | 0.00% |
| Q5 | mid / category | time-first | 40,119 to 25,179 | 37.24% |
| Q6 | mid / relation | time-first | 45,660 to 31,360 | 31.32% |

Every query returns the same graph as a full log scan.

Estimated cost of a 50-query workload, medians over ten runs, including the one-time build of the shard store and directory for the routing methods:

| Method | Per query (ms) | 50-query total (ms) | Relative |
|---|---|---|---|
| Time-ordered scan | 29.50 | 1,475.25 | 1.00 |
| Routing, unbatched | 25.69 | 1,549.29 | 1.05 |
| Routing, batched | 17.71 | 1,150.46 | 0.78 |

Anchor placement: the adaptive policy writes the most anchors (148) and replays the fewest events (28,796 on average), 31.9% fewer than the fixed-delta policy and 29.4% fewer than the fixed-byte policy, at the cost of the largest anchor storage.

See [results/RESULTS.md](results/RESULTS.md) for settings, all tables, limitations, and column descriptions.

## Citation

S. Kim, C. Retiti Diop Emane, W. Sung, S. Song, K. Bok, and J. Yoo, "Storage-Aware Routing for Query-Specific Graph Construction Over Distributed Evolving Graphs," in 2026 18th International Conference on Frontiers of Information Technology, Applications and Tools (FITAT), Cheongju, Republic of Korea, 2026, pp. 1-6, doi: 10.1109/FITAT70831.2026.11832427.

```bibtex
@inproceedings{kim2026storage,
  author    = {Kim, Sanghyeuk and {Retiti Diop Emane}, Christopher and Sung, Wooje and Song, Sangho and Bok, Kyoungsoo and Yoo, Jaesoo},
  title     = {Storage-Aware Routing for Query-Specific Graph Construction Over Distributed Evolving Graphs},
  booktitle = {2026 18th International Conference on Frontiers of Information Technology, Applications and Tools (FITAT)},
  address   = {Cheongju, Republic of Korea},
  publisher = {IEEE},
  year      = {2026},
  pages     = {1--6},
  doi       = {10.1109/FITAT70831.2026.11832427}
}
```

## License

Released under the MIT License. See [LICENSE](LICENSE).
