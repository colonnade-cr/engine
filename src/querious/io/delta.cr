require "arrow-delta"
require "./object_store_compat"
require "./parquet"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module Querious
  module Delta
    alias Error = Arrow::Delta::Error
    alias CommitConflictError = Arrow::Delta::CommitConflictError
    alias VersionNotFoundError = Arrow::Delta::VersionNotFoundError
    alias DeltaSchemaCodec = Arrow::Delta::DeltaSchemaCodec
    alias DeltaSchema = Arrow::Delta::DeltaSchema
    alias Format = Arrow::Delta::Format
    alias LastCheckpoint = Arrow::Delta::LastCheckpoint
    alias DeltaAction = Arrow::Delta::DeltaAction
    alias ProtocolAction = Arrow::Delta::ProtocolAction
    alias MetadataAction = Arrow::Delta::MetadataAction
    alias AddAction = Arrow::Delta::AddAction
    alias RemoveAction = Arrow::Delta::RemoveAction
    alias CommitInfo = Arrow::Delta::CommitInfo
    alias FilePredicate = Arrow::Delta::FilePredicate
    alias PredicateOp = Arrow::Delta::PredicateOp
    alias PredicateValue = Arrow::Delta::PredicateValue
    alias DeltaFileStats = Arrow::Delta::DeltaFileStats
    alias DeltaSnapshot = Arrow::Delta::DeltaSnapshot
    alias DeltaLog = Arrow::Delta::DeltaLog
    alias CachedParquetMeta = Arrow::Delta::CachedParquetMeta
    alias DeltaTableCache = Arrow::Delta::DeltaTableCache
    alias ReadMetrics = Arrow::Delta::ReadMetrics
    alias ScanScratch = Arrow::Delta::ScanScratch
    alias ParquetScratchPool = Arrow::Delta::ParquetScratchPool
    alias FastParquetIO = Arrow::Delta::FastParquetIO
    alias DirectDeltaBatchStream = Arrow::Delta::DirectDeltaBatchStream
    alias IncrementalDeltaBatchStream = Arrow::Delta::IncrementalDeltaBatchStream
    alias Reader = Arrow::Delta::Reader
    alias Writer = Arrow::Delta::Writer

    # Bridges `Querious::LogicalExpr` filters to pure `Arrow::Delta::FilePredicate`s
    # and delegates partition-value + JSON stats file pruning to `Arrow::Delta::DeltaFilePruner`.
    module DeltaFilePruner
      extend self

      def to_predicates(
        filters : Array(LogicalExpr),
        schema : Arrow::Schema,
      ) : Array(Arrow::Delta::FilePredicate)
        IOFormat::Parquet::RowGroupPruner.to_predicates(filters, schema)
      end

      def can_prune?(
        add : AddAction,
        schema : Arrow::Schema,
        filters : Array(LogicalExpr),
        stats : DeltaFileStats?,
      ) : Bool
        preds = to_predicates(filters, schema)
        return false if preds.empty?
        Arrow::Delta::DeltaFilePruner.can_prune?(add, schema, preds, stats)
      end

      def can_prune?(
        add : AddAction,
        schema : Arrow::Schema,
        predicates : Array(Arrow::Delta::FilePredicate),
        stats : DeltaFileStats?,
      ) : Bool
        Arrow::Delta::DeltaFilePruner.can_prune?(add, schema, predicates, stats)
      end

      def prunable_filter?(expr : LogicalExpr) : Bool
        case expr
        when BinaryExpr
          return prunable_filter?(expr.left) || prunable_filter?(expr.right) if expr.op.and?
          return prunable_filter?(expr.left) && prunable_filter?(expr.right) if expr.op.or?
          expr.op.comparison? && (
            (expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)) ||
              (expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr))
          )
        when InListExpr
          !expr.negated? &&
            expr.expr.is_a?(ColumnExpr) &&
            !expr.list.empty? &&
            expr.list.all?(&.is_a?(LiteralExpr))
        else
          false
        end
      end
    end

    # Pull-based `RecordBatchStream` adapting an `Arrow::BatchStream` with
    # cooperative cancellation, scan-byte accounting, and bounded `Watermark::MAX`.
    private class DeltaRecordBatchStream < RecordBatchStream
      getter schema : Arrow::Schema

      @inner : Arrow::BatchStream
      @context : TaskContext
      @bounded : Bool
      @closed = false
      @watermark_sent = false

      def initialize(@inner : Arrow::BatchStream, @context : TaskContext, @bounded : Bool = true)
        @schema = @inner.schema
      end

      def next_message : StreamMessage
        return EndOfStream.new if @closed
        if @context.cancellation.cancelled?
          close
          return EndOfStream.new
        end

        if batch = @inner.next_batch
          begin
            @context.record_scan_bytes!(ColumnarSpillCodec.estimate_batch_bytes(batch))
          rescue ex
            batch.release
            close
            return StreamError.new(ex)
          end
          return batch
        end

        if @bounded && !@watermark_sent
          @watermark_sent = true
          return Watermark::MAX
        end

        close
        EndOfStream.new
      rescue ex
        close
        StreamError.new(ex)
      end

      def close : Nil
        return if @closed
        @closed = true
        @inner.close
      end
    end

    # Physical scan operator over a Delta Lake snapshot delegating file pruning,
    # Parquet row-group/Bloom pruning, projection pushdown, parallel decoding,
    # and fetch limits directly to `Arrow::Delta::Reader`.
    class DeltaScanExec < ExecutionPlan
      getter log : DeltaLog
      getter snapshot : DeltaSnapshot
      getter full_schema : Arrow::Schema
      getter schema : Arrow::Schema
      getter projection : Array(Int32)?
      getter filters : Array(LogicalExpr)
      getter predicates : Array(FilePredicate)
      getter fetch : Int64?
      getter active_files : Array(AddAction)
      getter pruned_files : Int32
      getter metrics : ReadMetrics

      @cache : DeltaTableCache?

      def initialize(
        @log : DeltaLog,
        @snapshot : DeltaSnapshot,
        @projection : Array(Int32)? = nil,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
        @cache : DeltaTableCache? = nil,
        @metrics : ReadMetrics = ReadMetrics.new,
      )
        @full_schema = @snapshot.schema
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
        @predicates = DeltaFilePruner.to_predicates(@filters, @full_schema)
        @active_files, @pruned_files = Arrow::Delta::ScanHelpers.prune_files(
          @snapshot,
          @predicates,
          @cache,
          @metrics,
        )
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("DeltaScanExec only has 1 partition, got #{partition}") unless partition == 0

        if @active_files.empty?
          return DeltaRecordBatchStream.new(Arrow::ArrayBatchStream.new(@schema), context, bounded: true)
        end

        stream = Arrow::Delta::Reader.scan(
          @log,
          projection: @projection,
          predicates: @predicates,
          limit: @fetch,
          pool: context.memory_pool,
          cache: @cache,
          metrics: @metrics,
          snapshot: @snapshot,
        )
        DeltaRecordBatchStream.new(stream, context, bounded: true)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["DeltaScanExec: #{@log.table_path.inspect} version=#{@snapshot.version} files=#{@active_files.size}"]
        parts << "pruned_files=#{@pruned_files}" if @pruned_files > 0
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end
    end

    # Delta Lake `TableProvider` with ACID time-travel (`version`), projection
    # pushdown, Delta JSON stats + Parquet row-group/Bloom pruning, and limit pushdown.
    class DeltaTable
      include TableProvider

      getter log : DeltaLog
      getter version : Int64?
      getter snapshot : DeltaSnapshot
      getter schema : Arrow::Schema
      getter cache : DeltaTableCache

      def initialize(
        @log : DeltaLog,
        @version : Int64? = nil,
        @cache : DeltaTableCache = DeltaTableCache.new,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
        @snapshot = @log.snapshot(@version, pool: pool)
        @schema = @snapshot.schema
      end

      def self.new(
        store : IOStore::ObjectStore,
        table_path : String,
        version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
        new(DeltaLog.new(store, table_path), version: version, pool: pool)
      end

      def self.open(
        store : IOStore::ObjectStore,
        table_path : String,
        version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : DeltaTable
        new(store, table_path, version: version, pool: pool)
      end

      def self.create(
        store : IOStore::ObjectStore,
        table_path : String,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch) = [] of Arrow::RecordBatch,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        name : String? = nil,
        description : String? = nil,
        partition_columns : Array(String) = [] of String,
        configuration : Hash(String, String) = {} of String => String,
        partition_values : Hash(String, String) = {} of String => String,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        write_stats : Bool = true,
      ) : DeltaTable
        log = DeltaLog.new(store, table_path)
        log.create(
          schema,
          batches: batches,
          pool: pool,
          name: name,
          description: description,
          partition_columns: partition_columns,
          configuration: configuration,
          partition_values: partition_values,
          options: options,
          write_stats: write_stats,
        )
        new(log, pool: pool)
      end

      def active_files : Array(AddAction)
        @snapshot.active_files
      end

      def latest_version : Int64
        @log.latest_version
      end

      def refresh(pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : DeltaSnapshot
        @snapshot = @log.snapshot(@version, pool: pool)
        @schema = @snapshot.schema
        @snapshot
      end

      def at_version(
        target_version : Int64,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : DeltaTable
        DeltaTable.new(@log, version: target_version, cache: @cache, pool: pool)
      end

      def append(
        batches : Array(Arrow::RecordBatch),
        schema : Arrow::Schema? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        partition_values : Hash(String, String) = {} of String => String,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        ver = @log.append(
          schema || @schema,
          batches,
          pool: pool,
          options: options,
          partition_values: partition_values,
          write_stats: write_stats,
          max_retries: max_retries,
        )
        refresh(pool: pool) if @version.nil?
        ver
      end

      def overwrite(
        batches : Array(Arrow::RecordBatch),
        schema : Arrow::Schema? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        partition_values : Hash(String, String) = {} of String => String,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        ver = @log.overwrite(
          schema || @schema,
          batches,
          pool: pool,
          options: options,
          partition_values: partition_values,
          write_stats: write_stats,
          max_retries: max_retries,
        )
        refresh(pool: pool) if @version.nil?
        ver
      end

      def delete(
        relative_paths : Array(String),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        max_retries : Int32 = 0,
      ) : Int64
        ver = @log.remove_files(relative_paths, max_retries: max_retries)
        refresh(pool: pool) if @version.nil?
        ver
      end

      def delete(
        relative_path : String,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        max_retries : Int32 = 0,
      ) : Int64
        delete([relative_path], pool: pool, max_retries: max_retries)
      end

      def checkpoint(
        target_version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : LastCheckpoint
        @log.checkpoint(target_version || @version, pool: pool)
      end

      def vacuum(
        retention : Time::Span = 168.hours,
        dry_run : Bool = false,
        now : Time = Time.utc,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Array(String)
        @log.vacuum(retention: retention, dry_run: dry_run, now: now, pool: pool)
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |f|
          if DeltaFilePruner.prunable_filter?(f)
            FilterPushdown::Inexact
          else
            FilterPushdown::Unsupported
          end
        end
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        snap = @version ? @snapshot : @log.snapshot(nil)
        DeltaScanExec.new(@log, snap, projection, filters, fetch, cache: @cache)
      end
    end

    # Incremental streaming execution plan polling a `DeltaLog` for newly
    # committed `AddAction` Parquet files via `Arrow::Delta::Reader.read_incremental`.
    class DeltaStreamExec < ExecutionPlan
      getter log : DeltaLog
      getter full_schema : Arrow::Schema
      getter schema : Arrow::Schema
      getter starting_version : Int64
      getter poll_interval : Time::Span
      getter? bounded : Bool
      getter max_polls : Int32?
      getter projection : Array(Int32)?
      getter filters : Array(LogicalExpr)
      getter fetch : Int64?

      def initialize(
        @log : DeltaLog,
        @full_schema : Arrow::Schema,
        @starting_version : Int64 = 0_i64,
        @poll_interval : Time::Span = 25.milliseconds,
        @bounded : Bool = false,
        @max_polls : Int32? = nil,
        @projection : Array(Int32)? = nil,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
      )
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      def boundedness : Boundedness
        (@bounded || @fetch) ? Boundedness::Bounded : Boundedness::Unbounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("DeltaStreamExec only has 1 partition, got #{partition}") unless partition == 0

        preds = DeltaFilePruner.to_predicates(@filters, @full_schema)
        stream = Arrow::Delta::Reader.read_incremental(
          @log,
          starting_version: @starting_version,
          poll_interval: @poll_interval,
          bounded: @bounded,
          max_polls: @max_polls,
          projection: @projection,
          predicates: preds,
          limit: @fetch,
          pool: context.memory_pool,
          schema: @full_schema,
        )
        DeltaRecordBatchStream.new(stream, context, bounded: @bounded)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["DeltaStreamExec: #{@log.table_path.inspect} starting_version=#{@starting_version} mode=#{boundedness}"]
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end
    end

    # Streaming `TableProvider` over a `DeltaLog` that incrementally tails newly
    # committed Delta versions as batches arrive.
    class DeltaStreamTable
      include TableProvider

      getter log : DeltaLog
      getter starting_version : Int64
      getter poll_interval : Time::Span
      getter? bounded : Bool
      getter max_polls : Int32?
      getter schema : Arrow::Schema

      def initialize(
        @log : DeltaLog,
        @starting_version : Int64 = 0_i64,
        @poll_interval : Time::Span = 25.milliseconds,
        @bounded : Bool = false,
        @max_polls : Int32? = nil,
        schema : Arrow::Schema? = nil,
      )
        @schema = schema || @log.snapshot.schema
      end

      def boundedness : Boundedness
        @bounded ? Boundedness::Bounded : Boundedness::Unbounded
      end

      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |f|
          if DeltaFilePruner.prunable_filter?(f)
            FilterPushdown::Inexact
          else
            FilterPushdown::Unsupported
          end
        end
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        DeltaStreamExec.new(
          @log,
          @schema,
          @starting_version,
          @poll_interval,
          @bounded,
          @max_polls,
          projection,
          filters,
          fetch,
        )
      end
    end
  end

  module IOFormat
    alias Delta = Querious::Delta
  end

  class Session
    # Registers a Delta Lake table at `uri` (optionally pinned to `version` for
    # time-travel queries).
    def register_delta(
      name : String,
      uri : String,
      version : Int64? = nil,
    ) : Delta::DeltaTable
      store, path = @object_stores.resolve(uri)
      log = Delta::DeltaLog.new(store, path)
      tbl = Delta::DeltaTable.new(log, version: version, pool: memory_pool)
      register_table(name, tbl)
      tbl
    end

    # Materializes `plan` and writes it to a Delta Lake table at `uri`
    # (`mode: "append"` or `"overwrite"`), returning the number of rows written.
    def write_delta(
      plan : LogicalPlan | LogicalPlanBuilder,
      uri : String,
      mode : String = "append",
      options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      partition_values : Hash(String, String) = {} of String => String,
      write_stats : Bool = true,
    ) : Int64
      store, path = @object_stores.resolve(uri)
      log = Delta::DeltaLog.new(store, path)
      stream = execute_stream(plan)
      batches = stream.collect_batches
      rows = batches.sum(&.row_count.to_i64)
      begin
        case mode.strip.downcase
        when "append"
          log.append(
            stream.schema,
            batches,
            pool: memory_pool,
            options: options,
            partition_values: partition_values,
            write_stats: write_stats,
          )
        when "overwrite"
          log.overwrite(
            stream.schema,
            batches,
            pool: memory_pool,
            options: options,
            partition_values: partition_values,
            write_stats: write_stats,
          )
        else
          raise ArgumentError.new("Unsupported write_delta mode #{mode.inspect} (expected 'append' or 'overwrite')")
        end
      ensure
        batches.each(&.release)
      end
      rows
    end
  end
end
