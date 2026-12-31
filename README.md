# queryflow-engine

Core streaming and analytical SQL query engine for QueryFlow—the Crystal counterpart to `datafusion-core`, `datafusion-expr`, `datafusion-optimizer`, and `datafusion-physical-plan` in Apache DataFusion, extended with Arroyo-style streaming execution and incremental `EMIT CHANGES` retractions.

## Features

- **Logical & physical planning:** `SqlToRel` planner, `LogicalPlan` / `LogicalPlanBuilder`, fluent `DataFrame` API, rule-based `LogicalOptimizer`, and `PhysicalOptimizer` (`StreamingPlanValidator`, `CombinePartialFinalAggregate`, `EnforceDistribution`, `EnforceSorting`).
- **Unified streaming & analytical runtime:** Every `ExecutionPlan` streams `StreamMessage = Arrow::RecordBatch | Watermark | CheckpointBarrier | EndOfStream` with bounded-channel backpressure, cancellation tokens, and `Fiber::ExecutionContext` multi-core parallelism.
- **Stateful & analytical operators:** Two-phase `HashAggregateExec` (with `TUMBLE`/`HOP` event-time window eviction), `HashJoinExec`, streaming `SymmetricHashJoinExec`, `SortExec` & spilling `ExternalSortExec` (`DiskManager`), `WindowExec`, `UnnestExec`, `RepartitionExec`, and set operations.
- **Parallel execution:** With `-Dexecution_context` and `target_partitions > 1`, scans, aggregates, joins, windows with a `PARTITION BY`, `DISTINCT` aggregates, and `UNION`/`INTERSECT`/`EXCEPT` run on hash partitions of their input. The order of rows without an `ORDER BY` is therefore unspecified.
- **Selective Parquet scans:** Filters are evaluated while decoding, and join keys of a finished build side skip row groups and rows of the scans that probe it.
- **Incremental `EMIT CHANGES` & materialized views:** Retractable accumulators (`+I`/`-U`/`+U`/`-D`), `ChangelogHashAggStream`, `MaterializedView` Z-set state, and Chandy-Lamport checkpointing via `MemoryStateStore` / `FileStateStore`.
- **Catalogs, formats, lakehouses & typed streams:** `CatalogProvider` → `SchemaProvider` → `TableProvider`, `information_schema`, vectorized `ScalarUDF` / `AggregateUDF` / `WindowUDF` / `TableFunction`, built-in Parquet, Vortex, Avro, ORC, CSV, NDJSON, Arrow IPC / QIPC, Delta Lake, Apache Iceberg v2 (and REST Catalog), and DuckLake providers, plus compile-time typed row decoding via `QueryFlow.define_schema`.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  queryflow-engine:
    github: queryflow-cr/engine
    branch: main
```

**Native prerequisites:**
- `libssl-dev` (via `object-store` HTTPS support)
- `libzstd-dev` and `pkg-config` (via `arrow-parquet`, `arrow-vortex`, `arrow-avro`, and `arrow-orc`)
- `lld` (Linux only; Crystal uses it by itself once it is installed). GNU ld takes Crystal method names with an `@` for versioned symbols and can hold only 32,767 of them. A program with more, such as a debug build of the engine specs, then fails to start with `symbol lookup error: undefined symbol: dl_iterate_phdr`
- Rust toolchain (`cargo` / `rustc`) for building `arrow-vortex`'s static `pco_shim` (`postinstall` runs `make -C native`)

## Quick Example

```crystal
require "queryflow-engine"

pool = Arrow::MemoryPool.new
session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))

QueryFlow.define_schema RegionSummary, region: String, revenue: Float64

schema = Arrow::Schema.new([
  Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
  Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
])
batch = Arrow::RecordBatch.new(schema, [
  Arrow::Utf8ViewArray.from_values(["east", "west", "east"], pool: pool),
  Arrow::Float64Array.from_values([10.0, 25.0, 15.0], pool: pool),
] of Arrow::ColumnArray)
session.register_batches("sales", schema, [batch])

plan = session.sql("SELECT region, SUM(amount) AS revenue FROM sales GROUP BY region ORDER BY revenue DESC")
session.stream_typed(RegionSummary, plan).each do |row|
  puts "#{row.region}: #{row.revenue}"
end
```

## Testing & Benchmarking

```bash
crystal spec
crystal spec -Dexecution_context
crystal run --release -Dexecution_context bench/benchmark.cr
```

## License

MIT — see [LICENSE](LICENSE).
