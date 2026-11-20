# Results

This document describes the experiments behind the files in `results/runs` and `results/tables`: settings, summary tables, interpretation, limitations, and a column reference.

All tables can be rebuilt with `python -m analysis.make_tables`.

## Common setup

| Parameter | Value |
|---|---|
| Events in the base history | 57,071 |
| Vertices | 800 |
| Vertex-home partitions | 24 |
| Time block size | 50 ticks, 20 blocks over the range 0 to 999 |
| Stable shards | 480 |
| Logical workers | 8, worker = partition mod 8 |
| Routing directory size | 853,888 bytes |
| Stable shard data | 6,372,913 bytes |
| Anchor references in these experiments | fixed interval, one per five time blocks |
| Machine | Intel Core i7-12700K, 64 GB RAM, Windows 11 |
| Interpreter | CPython 3.13.0, single process |
| Timing protocol | one warm-up run, then ten measured runs; medians reported |

The base history comes from a seeded generator (seed 42): four vertex labels, four edge types drawn with weights 0.35, 0.15, 0.20, 0.30, five country values, timestamps uniform in 1 to 999, and an amount attribute drawn from an exponential distribution. Every 11th inserted edge also receives an update event and every 29th a delete event.

A constructed graph contains the edges whose insert or update events fall inside the query interval and satisfy the predicates. Result equivalence is checked by comparing the connected components of each method with those of a full log scan.

## 1. Routing

Script: `experiments/run_routing.py`. Raw file: `runs/routing_runs.csv`. Tables: `tables/routing_summary.csv`, `tables/constructed_graph.csv`.

Six queries vary temporal and predicate selectivity:

| Query | Interval | Predicate |
|---|---|---|
| Q1 `T_narrow_A_broad` | 100 to 125 | edge type TRANSFER |
| Q2 `T_broad_A_narrow` | 0 to 999 | TRANSFER, amount at least 30,000 |
| Q3 `T_narrow_A_narrow` | 410 to 450 | relation (Account, TRANSFER, Merchant), amount at least 18,000 |
| Q4 `T_broad_A_broad` | 0 to 999 | TRANSFER |
| Q5 `T_mid_A_category` | 300 to 700 | TRANSFER, country KR |
| Q6 `T_mid_A_relation` | 200 to 800 | relation (User, FOLLOWS, User) |

Five methods run on each query: a full log scan, a time-ordered log scan that stops at the end of the interval, time-first routing, attribute-first routing, and selectivity-aware routing, which picks the cheaper of the two directions.

| Query | Time candidates | Predicate candidates | Direction | Scanned events, time-ordered scan | Scanned events, routing | Reduction |
|---|---|---|---|---|---|---|
| Q1 | 24 | 480 | time-first | 7,862 | 2,749 | 65.03% |
| Q2 | 480 | 38 | attribute-first | 57,071 | 4,955 | 91.32% |
| Q3 | 48 | 368 | time-first | 26,041 | 4,706 | 81.93% |
| Q4 | 480 | 480 | time-first | 57,071 | 57,071 | 0.00% |
| Q5 | 216 | 480 | time-first | 40,119 | 25,179 | 37.24% |
| Q6 | 312 | 405 | time-first | 45,660 | 31,360 | 31.32% |

Interpretation. When at least one condition is selective, routing reads 31.32% to 91.32% fewer events than the time-ordered scan. The direction follows selectivity: Q2 has a broad interval and a selective predicate, so the predicate list of 38 shards is enumerated instead of the temporal list of 480. Q4 has two broad conditions, needs all 480 shards, and gains nothing, which marks the boundary of the method. All methods return the same graph as the full log scan on all six queries.

Constructed graph per query, with the measured construction time of the batched method from the cost experiment below:

| Query | Edges | Vertices | Components | Construction ms, median | Quartiles |
|---|---|---|---|---|---|
| Q1 | 462 | 549 | 93 | 1.29 | 1.27 to 1.42 |
| Q2 | 16 | 32 | 16 | 2.40 | 2.07 to 3.59 |
| Q3 | 0 | 0 | 0 | 1.40 | 1.27 to 1.89 |
| Q4 | 17,373 | 800 | 1 | 37.27 | 30.91 to 42.45 |
| Q5 | 1,446 | 780 | 1 | 14.54 | 13.32 to 16.81 |
| Q6 | 557 | 599 | 69 | 16.69 | 15.13 to 18.29 |

Construction time covers routing, graph construction from the selected shards, and connected components. The timing columns inside `routing_runs.csv` come from a single run and are not used in any table.

## 2. Workload cost

Script: `experiments/run_cost_and_migration.py`. Raw files: `runs/workload_cost_runs.csv`, `runs/build_runs.csv`. Tables: `tables/workload_cost_summary.csv`, `tables/workload_cost_per_query.csv`, `tables/build_summary.csv`.

Each query and method is timed and priced with the access-cost model:

```
NetCost = 0.20 ms * W + 0.05 ms * R + 0.001 ms/KB * B_read + 0.006 ms/KB * B_transfer
```

`W` is the number of participating workers. `R` is the number of requests: `W` with batching, the number of selected shards without batching, and one per worker for the scan baselines. `B_read` is the delta bytes of the selected shards, or scanned events times 96 bytes for the scan baselines. `B_transfer` is 48 bytes per matched edge. The four constants are assumed values.

The per-query estimate is measured construction time plus `NetCost`. The workload value of one run is the mean over the six queries. The 50-query total is 50 times the median workload value plus, for the routing methods only, the median one-time build cost of the shard store and directory.

| Method | Per query ms, median | Quartiles | 50-query total ms | Relative |
|---|---|---|---|---|
| Time-ordered scan | 29.50 | 29.45 to 31.30 | 1,475.25 | 1.00 |
| Routing, unbatched | 25.69 | 24.75 to 27.22 | 1,549.29 | 1.05 |
| Routing, batched | 17.71 | 16.30 to 18.65 | 1,150.46 | 0.78 |

Build cost of the shard store and directory: median 264.89 ms, quartiles 260.84 to 267.27 ms.

Interpretation. With batching the routing method costs 0.78 of the baseline over 50 queries, and the build cost is recovered after about 22 queries. Without batching, one request per shard cancels the gain from pruning, and the total stays above the baseline. Pruning and batching have to be used together. For Q2 batching turns 38 shard requests into 8 worker requests.

`workload_cost_summary.csv` also keeps `total_workload_cost_est_ms`, the median of the per-run totals. It differs from the derived total by about 2 ms because a median of sums is not the sum of medians.

## 3. Online update and migration

Script: `experiments/run_cost_and_migration.py`. Raw files: `runs/migration_runs.csv`, `runs/online_query_runs.csv`. Tables: `tables/migration_summary.csv`, `tables/online_query_summary.csv`.

Ten batches of 2,500 events are appended after the base history at times 1,000 to 1,499 (seed 1900 + interval + batch number). Events enter the current delta buffer. Every `interval` batches the buffer is migrated into stable shards. After the tenth batch four online queries run with batched selectivity-aware routing and are checked against a full log scan:

| Query | Interval | Predicate |
|---|---|---|
| `historical_only` | 100 to 125 | TRANSFER |
| `recent_only` | 1,000 to 1,499 | TRANSFER, amount at least 22,000 |
| `cross_stable_current` | 900 to 1,499 | relation (Account, TRANSFER, Merchant), amount at least 12,000 |
| `broad_all` | 0 to 1,499 | TRANSFER |

| Migration interval | Stable events | Buffered events | Migration ms, median | Quartiles | Query ms, median | Quartiles | Equivalent |
|---|---|---|---|---|---|---|---|
| 1 | 82,071 | 0 | 109.31 | 108.21 to 111.46 | 20.25 | 19.93 to 20.72 | yes |
| 3 | 79,571 | 2,500 | 101.02 | 99.49 to 105.15 | 20.14 | 19.79 to 21.02 | yes |
| 5 | 82,071 | 0 | 112.09 | 111.29 to 117.24 | 20.64 | 19.85 to 21.24 | yes |
| 10 | 82,071 | 0 | 111.83 | 110.97 to 113.01 | 20.11 | 19.52 to 21.13 | yes |
| 999 | 57,071 | 25,000 | 0.00 | 0.00 to 0.00 | 19.78 | 19.62 to 20.16 | yes |

Migration ms is the total over the ten batches. Query ms is the mean over the four online queries. Interval 999 never migrates during the experiment.

Interpretation. Recent events are answered correctly whether they sit in the buffer or in stable shards. Median query time stays between 19.78 and 20.64 ms across the five intervals. This spread of 0.86 ms is comparable to the run-to-run quartile ranges of 0.5 to 1.6 ms, so on this history the position of recent events does not measurably change query time. Migration decides how much background work is done and how large the buffer grows.

## 4. Anchor placement

Script: `experiments/run_anchor_placement.py`. Raw files: `runs/anchor_placement_runs.csv`, `runs/anchor_points.csv`. Table: `tables/anchor_placement_summary.csv`.

This experiment uses a separate stream: 1,000 vertices, 60,000 edge insertions (seed 77) followed by eight update batches of 3,500 events at times 1,000 to 1,399 (seed 3100 + 2 x batch number), 96,524 events in total, on 24 partitions. Eight query windows are evaluated: 1,319 to 1,399, 1,149 to 1,399, 420 to 520, 350 to 650, 100 to 1,399, 10 to 120, 880 to 1,120, and 1,000 to 1,399.

For a window, each partition replays from its latest anchor at or before the window start to the window end. Replay events is the number of delta events applied, summed over partitions.

| Policy | Rule for a new anchor |
|---|---|
| `fixed_time` | every 250 ticks |
| `fixed_delta` | 1,800 delta events since the last anchor |
| `fixed_byte` | 180,000 delta bytes since the last anchor |
| `change_aware` | at least 600 delta events and a block change rate of at least 0.42 |
| `adaptive` | 1.15 times the byte or delta threshold, or the change-aware rule, or at least 600 delta events within 25 ticks of a query window boundary; a final anchor is added when at least 1,440 delta events remain after the last one |

Every policy starts with one anchor per partition at time 0. The block change rate is (deletes + updates + 0.25 x edge events) / events of the time block.

| Policy | Anchors | Total storage MB | Mean replay events | Estimated replay ms |
|---|---|---|---|---|
| adaptive | 148 | 26.26 | 28,795.88 | 19.45 |
| fixed_time | 144 | 24.38 | 30,536.50 | 20.62 |
| fixed_byte | 75 | 17.72 | 40,815.88 | 27.56 |
| fixed_delta | 66 | 16.49 | 42,307.12 | 28.56 |
| change_aware | 28 | 11.18 | 65,245.50 | 44.03 |

Total storage is the delta log (10.83 MB, the same for every policy) plus anchor storage. Anchor size is estimated as 256 + 32 bytes per active vertex + 48 bytes per active edge. Replay time is estimated as 0.00045 ms per replayed event plus 0.000002 ms per replayed byte; it is not measured.

Interpretation. More anchors mean a closer starting point and fewer replayed events, at the cost of storage. The adaptive policy replays 31.94% fewer events than fixed-delta and 29.45% fewer than fixed-byte, and change-aware replays 2.27 times as many events as adaptive while storing the least.

## Limitations

- The data are synthetic. The generator has uniform timestamps and does not reproduce the temporal skew or burstiness of real evolving graphs.
- The workers are logical. Everything runs in one Python process with memory-resident shards; no network or disk is involved.
- Counts are exact, but access cost and replay time follow cost models with assumed constants, so they are relative comparisons.
- In the routing, cost, and migration experiments each shard carries a fixed-interval anchor reference, and graph construction filters the edge events of the selected shards inside the query interval. Anchor policies are evaluated separately by replay length.
- The history is small and fits in memory. The results show the mechanism and its effect on scanned events and requests, not absolute performance or scalability.
- Timings come from one machine. A few runs contain spikes from background activity, which is why medians and quartiles are reported.

## Column reference

Summary tables built by `aggregate` keep every deterministic column of the raw file. For each timing column `x` they store the median in `x` and add `x_mean`, `x_std`, `x_q1`, `x_q3`, plus `runs`.

### runs/routing_runs.csv

| Column | Meaning |
|---|---|
| `query_id`, `query_type`, `query_description` | query identity |
| `method` | `rr_full_log_scan`, `rr_time_ordered_scan`, `time_first`, `attribute_first`, `selectivity_aware` |
| `chosen_strategy` | direction actually used |
| `time_candidate_count`, `attr_candidate_count` | sizes of the temporal and predicate candidate sets |
| `routing_examined_units` | shards enumerated by the chosen direction, or workers visited by a scan |
| `candidate_units` | shards selected, or workers scanned |
| `scanned_events` | events read |
| `transferred_bytes`, `delta_replay_length` | bytes and delta events of the selected shards |
| `materialized_edges`, `materialized_vertices`, `components` | size of the constructed graph |
| `route_ms`, `materialize_ms`, `cc_ms`, `total_ms` | single-run timings, not used in tables |
| `equivalent_to_rr_full` | same components as the full log scan |

### runs/workload_cost_runs.csv

| Column | Meaning |
|---|---|
| `run` | measured run number |
| `method` | scan baselines, `time_first_unbatched`, `attribute_first_unbatched`, `selectivity_aware_unbatched`, `selectivity_aware_batched` |
| `final_candidate_count`, `candidate_shards` | selected shards |
| `matched_events` | matched edges |
| `participating_workers`, `request_count` | `W` and `R` of the cost model |
| `read_bytes`, `transfer_bytes` | `B_read` and `B_transfer` |
| `max_worker_read_bytes`, `max_worker_transfer_bytes`, `worker_skew_ratio` | load of the busiest worker and its ratio to the mean |
| `network_cost_est_ms` | `NetCost` |
| `route_ms`, `materialize_ms`, `cc_ms`, `compute_ms` | measured routing, construction, components, and their sum |
| `total_cost_est_ms` | `compute_ms + network_cost_est_ms` |

Other columns have the same meaning as in `routing_runs.csv`.

### runs/build_runs.csv

| Column | Meaning |
|---|---|
| `generate_ms` | time to generate the history |
| `naive_log_build_ms` | time to build the worker logs of the scan baselines |
| `shard_build_ms`, `directory_build_ms`, `index_build_ms` | shard store build, directory build, and their sum |
| `directory_size_bytes`, `shard_bytes` | estimated directory size and stable delta bytes |

### runs/migration_runs.csv

| Column | Meaning |
|---|---|
| `migration_interval`, `num_batches`, `batch_events` | setting |
| `stable_shards`, `stable_events` | state of the stable store after the last batch |
| `current_buffer_shards`, `current_buffer_events` | state of the buffer after the last batch |
| `stable_directory_size_bytes`, `buffer_directory_size_bytes` | estimated directory sizes |
| `total_update_ms` | time to append the ten batches to the buffer |
| `total_migration_ms`, `total_directory_rebuild_ms` | background migration time and directory rebuild time |
| `mean_online_query_ms`, `mean_network_cost_est_ms`, `mean_scanned_total_events` | means over the four online queries |
| `all_queries_equivalent` | all four queries match the full log scan |

### runs/online_query_runs.csv

One row per run, interval, and online query: selected stable and buffer shards, directions, candidate counts, scanned events, matched edges, cost-model inputs, `online_query_ms`, and the full-scan reference.

### runs/anchor_placement_runs.csv and runs/anchor_points.csv

| Column | Meaning |
|---|---|
| `strategy` | anchor policy |
| `start_t`, `end_t` | query window |
| `anchor_count`, `anchor_storage_bytes`, `delta_log_bytes`, `total_storage_bytes` | anchors and storage of the policy |
| `avg_anchor_age`, `min_anchor_t`, `max_anchor_t` | distance from window start to the anchors used |
| `replay_events`, `replay_bytes` | replay length summed over partitions |
| `estimated_replay_ms`, `estimated_anchor_write_ms` | estimates from the replay and write cost constants |
| `anchor_t`, `reason` | time of an anchor and the rule that created it |
| `active_vertices`, `active_edges`, `snapshot_bytes` | partition state at the anchor and its estimated size |
| `events_since_previous`, `bytes_since_previous` | deltas accumulated since the previous anchor |

### tables

| File | Content |
|---|---|
| `configuration.csv` | setup values and measurement environment |
| `routing_summary.csv` | one row per query: candidates, direction, scanned events, reduction |
| `constructed_graph.csv` | graph size per query and construction time |
| `workload_cost_per_query.csv` | cost experiment aggregated per query and method |
| `workload_cost_summary.csv` | per-query workload value and 50-query totals per method; `total_derived_ms` and `relative_derived` are the derived totals described above |
| `build_summary.csv` | build times aggregated over runs |
| `migration_summary.csv` | migration experiment aggregated per interval |
| `online_query_summary.csv` | online queries aggregated per interval and query |
| `anchor_placement_summary.csv` | anchor policies averaged over the eight windows |

`runs/environment.json` records the interpreter, platform, CPU, and run counts of the shipped measurements.
