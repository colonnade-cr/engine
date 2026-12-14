require "../common/stream_message"
require "querious-columnar"
require "../expr/logical_expr"
require "../physical_plan/execution_plan"

module Querious
  # Indicates how a `TableProvider` handles a pushed-down filter predicate.
  enum FilterPushdown : UInt8
    # Source ignores the filter; optimizer must keep a `Filter` node above the scan.
    Unsupported
    # Source uses the filter to prune/skip data, but may still emit non-matching rows;
    # optimizer passes the filter to the scan AND keeps a residual `Filter` above it.
    Inexact
    # Source guarantees every emitted row satisfies the filter; optimizer removes
    # the `Filter` node above the scan.
    Exact
  end

  # Extensible data source contract (Crystal equivalent of DataFusion's `TableProvider`).
  # Implement this module to plug in in-memory tables, streaming channels,
  # Kafka/NATS topics, Parquet datasets, or custom storage engines.
  module TableProvider
    abstract def schema : Columnar::Schema

    def boundedness : Boundedness
      Boundedness::Bounded
    end

    # Reports filter pushdown support for each candidate conjunct.
    def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
      Array(FilterPushdown).new(filters.size, FilterPushdown::Unsupported)
    end

    # Builds a physical `ExecutionPlan` scanning this table with optional
    # column projection, pushed-down filters, and row limit hint.
    abstract def scan(
      projection : Array(Int32)?,
      filters : Array(LogicalExpr),
      fetch : Int64?,
    ) : ExecutionPlan
  end
end
