# Same plan, different engines

`bin/plan-bench.sh` exports optimized plans from DuckDB, DataFusion and Spark as
Substrait JSON and replays each file on Velox, DuckDB and DataFusion. Every
engine runs the same joins in the same order with the same build sides, so the
difference is in the operators and the runtime, not in the optimizer.

```bash
build/docker.sh build/build-all.sh duckdb datafusion spark velox   # once
bin/plan-bench.sh all --sf 10            # dump, run, report
bin/plan-bench.sh dump --source duckdb --stage logical
bin/plan-bench.sh run --engine velox --only q03,q09 --threads 8
```

Output is in `bench/out/sf<N>/`: `plans/<source>-<stage>/` has the Substrait plan
and the source engine's own EXPLAIN, `runs/<source>-<stage>/<engine>/` has the
executed plan, operator times and result rows, and `report.md` compares them.

## Logical and physical

- Every exported file holds Substrait *logical* relations. None of the three
  engines can export its physical operators as Substrait.
- `--stage physical` (default) also carries the build side of each join, read
  from the engine's physical plan. The build side is always the right input.
- `--stage logical` leaves the inputs in the order of the optimized logical plan.
- For DuckDB both are the same: it picks build sides in its logical optimizer.
- For Spark, a sort-merge join has no build side; the input Spark estimates to
  be smaller is used. Adaptive execution is off during export.

## What is held fixed

| | How the plan is kept |
|---|---|
| Velox | has no optimizer; the translator's own build-side swap is off |
| DuckDB | join order, build side, CTE and join-elimination passes are disabled |
| DataFusion | `join_reordering` is off and join inputs are flipped, as it builds on the left |

`velox` runs with Velox's default settings. `velox-tuned` changes one,
`min_local_exchange_partition_count_to_use_partition_buffer`, from 33 to 2:
below that many threads Velox splits every batch across the partitions without
collecting rows first, so later operators get batches of a few rows.
`velox_server` uses the tuned value.

Each engine still chooses how to run an operator: parallelism, exchanges,
partial aggregation, runtime join filters, and which filters the scan evaluates.
That is part of what is being measured.

## Reading the numbers

- **CPU of the whole process** is the fairest single number. It is measured the
  same way for each engine and does not depend on its own accounting.
- **Operator times are each engine's own.** Velox reports CPU time, DuckDB and
  DataFusion elapsed time summed over threads. The report shows how much of the
  process CPU they add up to.
- Work can move between rows of the table: a filter evaluated in the scan counts
  as scan, and a runtime join filter makes the scan slower and the join faster.
- A plan is counted only if all engines return equal rows.
- A subplan DuckDB shares (Q15's CTE) is inlined, so every engine computes it
  once per use.

## Engine differences the tools work around

- DataFusion 56's Substrait consumer never applies the filter of a `ReadRel` to
  the rows. The replay tool moves it into a `FilterRel`.
- Velox averages and divides decimals in the scale of its inputs. The translator
  now widens the input when the plan declares a finer result. This also applies
  to `velox_server`.
