require "../common/stream_message"
require "querious-common"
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

  # Per-column statistics for cost-based optimization (CBO).
  struct ColumnStatistics
    getter min_value : ScalarValue?
    getter max_value : ScalarValue?
    getter null_count : Int64?
    getter distinct_count : Int64?

    def initialize(
      @min_value : ScalarValue? = nil,
      @max_value : ScalarValue? = nil,
      @null_count : Int64? = nil,
      @distinct_count : Int64? = nil,
    )
    end
  end

  # Table-level & per-column statistics used by CBO rules (join build-side,
  # join ordering, selectivity estimation).
  struct TableStatistics
    getter row_count : Int64?
    getter total_byte_size : Int64?
    getter column_statistics : Hash(String, ColumnStatistics)

    def initialize(
      @row_count : Int64? = nil,
      @total_byte_size : Int64? = nil,
      @column_statistics : Hash(String, ColumnStatistics) = {} of String => ColumnStatistics,
    )
    end

    def column(name : String) : ColumnStatistics?
      @column_statistics[name]?
    end
  end

  # Extensible data source contract (Crystal equivalent of DataFusion's `TableProvider`).
  #
  # Implement this module to plug in in-memory tables, streaming channels,
  # Kafka/NATS topics, Parquet/Vortex/Delta/Iceberg datasets, or custom storage engines.
  #
  # ```
  # class MyTable
  #   include Querious::TableProvider
  #
  #   def schema : Arrow::Schema
  #     Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
  #   end
  #
  #   def scan(projection, filters, fetch) : Querious::ExecutionPlan
  #     Querious::Physical::EmptyExec.new(projection ? schema.project(projection) : schema)
  #   end
  # end
  #
  # session.register_table("my_table", MyTable.new)
  # ```
  module TableProvider
    # Returns the full Arrow schema of the table.
    abstract def schema : Arrow::Schema

    # Returns whether scans of this table are `Bounded` or `Unbounded`.
    def boundedness : Boundedness
      Boundedness::Bounded
    end

    # Optional table & column statistics for cost-based optimization.
    def statistics : TableStatistics?
      nil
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

    # Optional DML write hook (`INSERT INTO ...`). Returns number of inserted rows.
    def insert_batches(
      batches : Array(Arrow::RecordBatch),
      pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    ) : Int64
      raise UnsupportedError.new("#{self.class} does not support INSERT")
    end
  end

  # User-Defined Table Function (UDTF) contract (`SELECT * FROM my_udtf(arg1, arg2)`).
  module TableFunction
    abstract def name : String
    abstract def call(args : Array(ScalarValue), pool : Arrow::MemoryPool) : TableProvider
  end

  class BlockTableFunction
    include TableFunction

    getter name : String
    @fn : Proc(Array(ScalarValue), Arrow::MemoryPool, TableProvider)

    def initialize(
      @name : String,
      &block : Array(ScalarValue), Arrow::MemoryPool -> TableProvider
    )
      @fn = block
    end

    def call(args : Array(ScalarValue), pool : Arrow::MemoryPool) : TableProvider
      @fn.call(args, pool)
    end
  end
end
