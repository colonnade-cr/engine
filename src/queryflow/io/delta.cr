require "arrow-delta"
require "./object_store_compat"
require "./predicate_translator"
require "./parquet"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module QueryFlow
  # Delta Lake table format integration for QueryFlow, providing ACID snapshot
  # queries, time-travel reads, incremental streaming, file/row-group pruning,
  # and transactional writes over `Arrow::Delta`.
  #
  # ```
  # session = QueryFlow::Session.new
  # session.register_delta("orders", "file:///lake/orders")
  # batches = session.collect(session.sql("SELECT COUNT(*) FROM orders"))
  # batches.each(&.release)
  # ```
  module Delta
    # Base error raised for Delta Lake protocol, log, or I/O failures.
    alias Error = Arrow::Delta::Error
    # Error raised when an optimistic concurrency commit conflict cannot be resolved.
    alias CommitConflictError = Arrow::Delta::CommitConflictError
    # Error raised when a requested Delta Lake table version does not exist.
    alias VersionNotFoundError = Arrow::Delta::VersionNotFoundError
    # Codec translating between Delta Lake JSON schemas and `Arrow::Schema`.
    alias DeltaSchemaCodec = Arrow::Delta::DeltaSchemaCodec
    # Parsed representation of a Delta Lake table schema.
    alias DeltaSchema = Arrow::Delta::DeltaSchema
    # File format descriptor stored inside Delta table metadata (e.g., `"parquet"`).
    alias Format = Arrow::Delta::Format
    # Descriptor parsed from a table's `_delta_log/_last_checkpoint` pointer file.
    alias LastCheckpoint = Arrow::Delta::LastCheckpoint
    # Union of transaction log action records (`protocol`, `metaData`, `add`, `remove`, `commitInfo`).
    alias DeltaAction = Arrow::Delta::DeltaAction
    # Delta transaction log action specifying minimum reader and writer protocol versions.
    alias ProtocolAction = Arrow::Delta::ProtocolAction
    # Delta transaction log action describing table schema, partitioning, and configuration.
    alias MetadataAction = Arrow::Delta::MetadataAction
    # Delta transaction log action adding an active Parquet data file with optional stats.
    alias AddAction = Arrow::Delta::AddAction
    # Delta transaction log action tombstoning a previously active data file.
    alias RemoveAction = Arrow::Delta::RemoveAction
    # Delta transaction log action capturing commit audit metadata and operation parameters.
    alias CommitInfo = Arrow::Delta::CommitInfo
    # Column predicate evaluated against Delta partition values and JSON file statistics.
    alias FilePredicate = Arrow::Delta::FilePredicate
    # Comparison operator supported by `FilePredicate`.
    alias PredicateOp = Arrow::Delta::PredicateOp
    # Typed literal value used in a `FilePredicate`.
    alias PredicateValue = Arrow::Delta::PredicateValue
    # Parsed per-file min/max, null-count, and record-count statistics from an `AddAction`.
    alias DeltaFileStats = Arrow::Delta::DeltaFileStats
    # Immutable point-in-time snapshot of a Delta Lake table at a specific version.
    alias DeltaSnapshot = Arrow::Delta::DeltaSnapshot
    # Transaction log manager handling Delta commits, checkpoints, snapshots, and vacuuming.
    alias DeltaLog = Arrow::Delta::DeltaLog
    # Cached Parquet footer metadata for a Delta data file.
    alias CachedParquetMeta = Arrow::Delta::CachedParquetMeta
    # Thread-safe cache of parsed Parquet metadata and file statistics for a Delta table.
    alias DeltaTableCache = Arrow::Delta::DeltaTableCache
    # Counters tracking files scanned, files pruned, and bytes read during Delta scans.
    alias ReadMetrics = Arrow::Delta::ReadMetrics
    # Reusable scratch buffers used during Delta Parquet scan decoding.
    alias ScanScratch = Arrow::Delta::ScanScratch
    # Pool of `ScanScratch` instances shared across concurrent Delta scan fibers.
    alias ParquetScratchPool = Arrow::Delta::ParquetScratchPool
    # Optimized Parquet reader I/O wrapper used by the Delta scan engine.
    alias FastParquetIO = Arrow::Delta::FastParquetIO
    # Streaming Parquet record batch iterator backing direct Delta snapshot scans.
    alias DirectDeltaBatchStream = Arrow::Dataset::DirectParquetStream
    # Incremental batch stream polling newly committed Delta Lake versions.
    alias IncrementalDeltaBatchStream = Arrow::Delta::IncrementalDeltaBatchStream
    # Planned Delta Lake scan containing pruned active files, schema, and execution parameters.
    alias ScanPlan = Arrow::Delta::ScanPlan
    # High-level Delta Lake reader supporting snapshot planning and incremental reads.
    alias Reader = Arrow::Delta::Reader
    # High-level Delta Lake writer for committing Arrow batches to a `DeltaLog`.
    alias Writer = Arrow::Delta::Writer

    # Bridges `QueryFlow::LogicalExpr` filters to unified `Arrow::Predicate`s
    # (`Arrow::Delta::FilePredicate`) and delegates partition-value + JSON stats
    # file pruning to `Arrow::Delta::DeltaFilePruner`.
    #
    # ```
    # preds = QueryFlow::Delta::DeltaFilePruner.to_predicates(filters, schema)
    # skip = QueryFlow::Delta::DeltaFilePruner.can_prune?(add_action, schema, preds, stats)
    # ```
    module DeltaFilePruner
      extend self

      # Translates QueryFlow `LogicalExpr` filter expressions into Delta `FilePredicate`s
      # against `schema`.
      def to_predicates(
        filters : Enumerable(LogicalExpr),
        schema : Arrow::Schema,
      ) : Array(Arrow::Delta::FilePredicate)
        IOFormat::PredicateTranslator.to_predicates(filters, schema)
      end

      # Returns `true` if `add` can be provably skipped for `filters` using its
      # partition values and optional JSON `stats`.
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

      # Returns `true` if `add` can be provably skipped for pre-translated `predicates`
      # using its partition values and optional JSON `stats`.
      def can_prune?(
        add : AddAction,
        schema : Arrow::Schema,
        predicates : Array(Arrow::Delta::FilePredicate),
        stats : DeltaFileStats?,
      ) : Bool
        Arrow::Delta::DeltaFilePruner.can_prune?(add, schema, predicates, stats)
      end

      # Returns `true` if `expr` can be translated into a prunable file-level predicate.
      def prunable_filter?(expr : LogicalExpr) : Bool
        IOFormat::PredicateTranslator.prunable_filter?(expr)
      end
    end

    # Physical scan operator over a Delta Lake snapshot delegating file pruning,
    # Parquet row-group/Bloom pruning, projection pushdown, parallel decoding,
    # and fetch limits directly to `Arrow::Delta::Reader` / `Arrow::Delta::ScanPlan`.
    #
    # ```
    # plan = QueryFlow::Delta::DeltaScanExec.new(log, snapshot, projection: [0, 1], fetch: 100_i64)
    # stream = plan.execute(0, context)
    # ```
    class DeltaScanExec < ExecutionPlan
      # Underlying Delta transaction log being scanned.
      getter log : DeltaLog
      # Resolved Delta snapshot pinned for this scan.
      getter snapshot : DeltaSnapshot
      # Underlying `Arrow::Delta::ScanPlan` holding pruned files and read configuration.
      getter plan : Arrow::Delta::ScanPlan
      # Full unprojected Arrow schema of the Delta snapshot.
      getter full_schema : Arrow::Schema
      # Output Arrow schema produced by this operator after projection.
      getter schema : Arrow::Schema
      # Optional column index projection applied to each scanned file.
      getter projection : Array(Int32)?
      # Logical filter expressions pushed down for file and row-group pruning.
      getter filters : Array(LogicalExpr)
      # Translated Delta `FilePredicate`s derived from `#filters`.
      getter predicates : Array(FilePredicate)
      # Optional maximum row limit pushed into the scan.
      getter fetch : Int64?
      # Active `AddAction` files surviving partition and stats pruning.
      getter active_files : Array(AddAction)
      # Number of snapshot files skipped by partition or JSON stats pruning.
      getter pruned_files : Int32
      # Metrics collector recording scan activity and pruning statistics.
      getter metrics : ReadMetrics

      @cache : DeltaTableCache?

      # Creates a physical Delta Lake scan plan for `snapshot` on `log`, applying
      # optional column `projection`, `filters`, row `fetch` limit, `cache`, and `metrics`.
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
        @predicates = DeltaFilePruner.to_predicates(@filters, @full_schema)
        @plan = Arrow::Delta::Reader.plan_scan(
          @log,
          projection: @projection,
          predicates: @predicates,
          limit: @fetch,
          cache: @cache,
          metrics: @metrics,
          snapshot: @snapshot,
        )
        @schema = @plan.schema
        @active_files = @plan.active_files
        @pruned_files = @plan.pruned_files
      end

      # Returns `Boundedness::Bounded`, as a Delta snapshot contains a finite set of files.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns an empty array because `DeltaScanExec` is a leaf scan operator.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes partition `0` of this scan and returns a `RecordBatchStream`
      # yielding projected record batches from the surviving Parquet data files.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("DeltaScanExec only has 1 partition, got #{partition}") unless partition == 0

        stream = @plan.open_stream(
          pool: context.memory_pool,
          cancellation: context.cancellation,
        )
        IOFormat::ArrowBatchStreamAdapter.new(stream, context, bounded: true)
      end

      # Writes a human-readable summary of this scan operator to `io` at `indent`.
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
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_delta("orders", "file:///lake/orders")
    # session.register_delta("orders_v0", "file:///lake/orders", version: 0_i64)
    # batches = session.collect(session.sql("SELECT COUNT(*) FROM orders"))
    # batches.each(&.release)
    # ```
    class DeltaTable
      include TableProvider

      # Underlying Delta Lake transaction log.
      getter log : DeltaLog
      # Optional pinned version for time-travel reads (`nil` reads latest version).
      getter version : Int64?
      # Most recently loaded `DeltaSnapshot` for this table handle.
      getter snapshot : DeltaSnapshot
      # Current Arrow schema resolved from `#snapshot`.
      getter schema : Arrow::Schema
      # Shared Parquet metadata and file-statistics cache used across scans.
      getter cache : DeltaTableCache

      # Creates a `DeltaTable` backed by an existing `DeltaLog`, optionally pinned
      # to `version` for time-travel queries.
      def initialize(
        @log : DeltaLog,
        @version : Int64? = nil,
        @cache : DeltaTableCache = DeltaTableCache.new,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
        @snapshot = @log.snapshot(@version, pool: pool)
        @schema = @snapshot.schema
      end

      # Creates a `DeltaTable` for `table_path` on `store`, optionally pinned to
      # `version` for time-travel queries.
      def self.new(
        store : IOStore::ObjectStore,
        table_path : String,
        version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
        new(DeltaLog.new(store, table_path), version: version, pool: pool)
      end

      # Opens an existing Delta Lake table at `table_path` on `store`, optionally
      # pinned to `version` for time-travel reads.
      #
      # ```
      # table = QueryFlow::Delta::DeltaTable.open(store, "lake/orders", version: 2_i64)
      # puts table.snapshot.version
      # ```
      def self.open(
        store : IOStore::ObjectStore,
        table_path : String,
        version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : DeltaTable
        new(store, table_path, version: version, pool: pool)
      end

      # Creates a new Delta Lake table at `table_path` with `schema` and optional initial `batches`.
      #
      # ```
      # table = QueryFlow::Delta::DeltaTable.create(store, "lake/orders", schema, batches: [batch])
      # ```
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

      # Returns the active `AddAction` data files in the currently loaded `#snapshot`.
      def active_files : Array(AddAction)
        @snapshot.active_files
      end

      # Queries the transaction log for the highest committed version number.
      def latest_version : Int64
        @log.latest_version
      end

      # Reloads `#snapshot` and `#schema` from `#log` (at `#version` if pinned,
      # otherwise at the latest committed version).
      def refresh(pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : DeltaSnapshot
        @snapshot = @log.snapshot(@version, pool: pool)
        @schema = @snapshot.schema
        @snapshot
      end

      # Returns a time-travel `DeltaTable` view pinned to `target_version`.
      #
      # ```
      # v0 = table.at_version(0_i64)
      # session.register_table("orders_v0", v0)
      # ```
      def at_version(
        target_version : Int64,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : DeltaTable
        DeltaTable.new(@log, version: target_version, cache: @cache, pool: pool)
      end

      # Commits `batches` as a new ACID append version and returns the new version number.
      #
      # ```
      # version = table.append([batch], partition_values: {"region" => "us"})
      # ```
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

      # Atomically replaces all active data files in the table with `batches`
      # and returns the newly committed version number.
      #
      # ```
      # version = table.overwrite([replacement_batch])
      # ```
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

      # Commits `RemoveAction` tombstones for `relative_paths` and returns the
      # newly committed version number.
      def delete(
        relative_paths : Array(String),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        max_retries : Int32 = 0,
      ) : Int64
        ver = @log.remove_files(relative_paths, max_retries: max_retries)
        refresh(pool: pool) if @version.nil?
        ver
      end

      # Commits a `RemoveAction` tombstone for a single `relative_path` and returns
      # the newly committed version number.
      def delete(
        relative_path : String,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        max_retries : Int32 = 0,
      ) : Int64
        delete([relative_path], pool: pool, max_retries: max_retries)
      end

      # Writes a Parquet checkpoint file for `target_version` (or `#version` / latest)
      # and updates `_last_checkpoint`, returning the resulting `LastCheckpoint`.
      def checkpoint(
        target_version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : LastCheckpoint
        @log.checkpoint(target_version || @version, pool: pool)
      end

      # Deletes unreferenced Parquet data files older than `retention` (or lists
      # candidate paths when `dry_run` is `true`) and returns the affected file paths.
      def vacuum(
        retention : Time::Span = 168.hours,
        dry_run : Bool = false,
        now : Time = Time.utc,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Array(String)
        @log.vacuum(retention: retention, dry_run: dry_run, now: now, pool: pool)
      end

      # Returns `Boundedness::Bounded` for snapshot table reads.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Reports `FilterPushdown::Inexact` for predicates usable in Delta file and
      # Parquet row-group pruning, and `FilterPushdown::Unsupported` otherwise.
      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |f|
          if DeltaFilePruner.prunable_filter?(f)
            FilterPushdown::Inexact
          else
            FilterPushdown::Unsupported
          end
        end
      end

      # Builds a `DeltaScanExec` physical plan for the table with optional
      # `projection`, pushed `filters`, and `fetch` limit.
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
    #
    # ```
    # exec = QueryFlow::Delta::DeltaStreamExec.new(
    #   log,
    #   schema,
    #   starting_version: 0_i64,
    #   bounded: true,
    # )
    # stream = exec.execute(0, context)
    # ```
    class DeltaStreamExec < ExecutionPlan
      # Delta transaction log polled for new commits.
      getter log : DeltaLog
      # Full unprojected Arrow schema of the Delta table.
      getter full_schema : Arrow::Schema
      # Output Arrow schema after applying `#projection`.
      getter schema : Arrow::Schema
      # First Delta version number included in the incremental stream.
      getter starting_version : Int64
      # Delay between consecutive polls when tailing for new commits.
      getter poll_interval : Time::Span
      # Returns `true` when the stream stops once caught up to the latest commit.
      getter? bounded : Bool
      # Optional maximum number of poll iterations before ending the stream.
      getter max_polls : Int32?
      # Optional column index projection applied to each emitted batch.
      getter projection : Array(Int32)?
      # Logical filter expressions pushed down for file and row-group pruning.
      getter filters : Array(LogicalExpr)
      # Optional maximum number of rows to emit before terminating.
      getter fetch : Int64?

      # Creates an incremental Delta streaming scan starting at `starting_version`.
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

      # Returns `Boundedness::Bounded` when `#bounded?` or `#fetch` is set,
      # otherwise `Boundedness::Unbounded`.
      def boundedness : Boundedness
        (@bounded || @fetch) ? Boundedness::Bounded : Boundedness::Unbounded
      end

      # Returns an empty array because `DeltaStreamExec` is a leaf scan operator.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes partition `0` and returns a `RecordBatchStream` emitting batches
      # from newly committed Delta versions starting at `#starting_version`.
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
          cancellation: context.cancellation,
        )
        IOFormat::ArrowBatchStreamAdapter.new(stream, context, bounded: @bounded)
      end

      # Writes a human-readable summary of this streaming scan to `io` at `indent`.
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
    #
    # ```
    # stream_table = QueryFlow::Delta::DeltaStreamTable.new(log, starting_version: 1_i64, bounded: true)
    # session.register_table("orders_changes", stream_table)
    # batches = session.collect(session.sql("SELECT * FROM orders_changes"))
    # batches.each(&.release)
    # ```
    class DeltaStreamTable
      include TableProvider

      # Underlying Delta transaction log tailed by this table.
      getter log : DeltaLog
      # First Delta version number read when scanning this streaming table.
      getter starting_version : Int64
      # Delay between polls when checking for new Delta versions.
      getter poll_interval : Time::Span
      # Returns `true` when scans terminate after catching up to the latest version.
      getter? bounded : Bool
      # Optional maximum number of polls before ending a scan.
      getter max_polls : Int32?
      # Arrow schema of the streaming table.
      getter schema : Arrow::Schema

      # Creates a streaming `DeltaStreamTable` over `log` starting at `starting_version`.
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

      # Returns `Boundedness::Bounded` when `#bounded?` is `true`, otherwise
      # `Boundedness::Unbounded`.
      def boundedness : Boundedness
        @bounded ? Boundedness::Bounded : Boundedness::Unbounded
      end

      # Reports `FilterPushdown::Inexact` for predicates usable in Delta file and
      # Parquet row-group pruning, and `FilterPushdown::Unsupported` otherwise.
      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |f|
          if DeltaFilePruner.prunable_filter?(f)
            FilterPushdown::Inexact
          else
            FilterPushdown::Unsupported
          end
        end
      end

      # Builds a `DeltaStreamExec` physical plan with optional `projection`,
      # pushed `filters`, and `fetch` row limit.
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

  # Reopens `IOFormat` to expose `QueryFlow::Delta` under `QueryFlow::IOFormat::Delta`.
  module IOFormat
    # Convenience alias referencing `QueryFlow::Delta`.
    alias Delta = QueryFlow::Delta
  end

  # Reopens `Session` to expose Delta Lake registration and export helpers.
  class Session
    # Registers a Delta Lake table at `uri` (optionally pinned to `version` for
    # time-travel queries).
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_delta("orders", "file:///lake/orders")
    # session.register_delta("orders_v0", "file:///lake/orders", version: 0_i64)
    # ```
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
    #
    # ```
    # rows = session.write_delta(session.sql("SELECT * FROM source"), "file:///lake/orders", mode: "overwrite")
    # ```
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
