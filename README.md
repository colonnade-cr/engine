# querious-engine

Core streaming and analytical SQL query engine for Querious—the Crystal counterpart to `datafusion-core`, `datafusion-expr`, `datafusion-optimizer`, and `datafusion-physical-plan` in Apache DataFusion, extended with Arroyo-style streaming execution and incremental `EMIT CHANGES` retractions.

## Features

- **Logical & physical planning:** `SqlToRel` planner, `LogicalPlan` / `LogicalPlanBuilder`, fluent `DataFrame` API, rule-based `LogicalOptimizer`, and `PhysicalOptimizer` (`StreamingPlanValidator`, `CombinePartialFinalAggregate`, `EnforceDistribution`, `EnforceSorting`).
- **Unified streaming & analytical runtime:** Every `ExecutionPlan` streams `StreamMessage = RecordBatch | Watermark | CheckpointBarrier | EndOfStream` with bounded-channel backpressure, cancellation tokens, and `Fiber::ExecutionContext` multi-core parallelism.
- **Stateful & analytical operators:** Two-phase `HashAggregateExec` (with `TUMBLE`/`HOP` event-time window eviction), `HashJoinExec`, streaming `SymmetricHashJoinExec`, `SortExec` & spilling `ExternalSortExec` (`DiskManager`), `WindowExec`, `UnnestExec`, `RepartitionExec`, and set operations.
- **Incremental `EMIT CHANGES` & materialized views:** Retractable accumulators (`+I`/`-U`/`+U`/`-D`), `ChangelogHashAggStream`, `MaterializedView` Z-set state, and Chandy-Lamport checkpointing via `MemoryStateStore` / `FileStateStore`.
- **Catalogs, UDFs, I/O & typed streams:** `CatalogProvider` → `SchemaProvider` → `TableProvider`, `information_schema`, vectorized `ScalarUDF`s, streaming CSV & lossless binary QIPC I/O, and compile-time typed row decoding via `Querious.define_schema`.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  querious-engine:
    github: querious-cr/engine
    branch: main
```

**Native prerequisites:** `libssl-dev` (via `querious-object-store` HTTPS support).

## Quick Example

```crystal
require "querious-engine"

pool = Querious::Columnar::MemoryPool.new
session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

Querious.define_schema RegionSummary, region: String, revenue: Float64

schema = Querious::Columnar::Schema.new([
  Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
  Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
])
batch = Querious::Columnar::RecordBatch.new(schema, [
  Querious::Columnar::Utf8ViewArray.from_values(["east", "west", "east"], pool: pool),
  Querious::Columnar::Float64Array.from_values([10.0, 25.0, 15.0], pool: pool),
] of Querious::Columnar::ColumnArray)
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
