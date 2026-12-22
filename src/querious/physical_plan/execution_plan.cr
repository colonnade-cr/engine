require "../common/stream_message"
require "../execution/disk_manager"
require "../execution/state_store"
require "querious-common"

module Querious
  # Pull-based / channel-backed stream of `StreamMessage` values produced by
  # an `ExecutionPlan` partition.
  abstract class RecordBatchStream
    include Arrow::BatchStream

    abstract def schema : Arrow::Schema

    # Returns the next `StreamMessage` (`RecordBatch`, `Watermark`,
    # `CheckpointBarrier`, or `EndOfStream`). Raises if the upstream producer
    # encountered an error.
    abstract def next_message : StreamMessage

    # Idempotent teardown: signals cooperative cancellation and releases any
    # buffered `RecordBatch`es so early exits (e.g. `LIMIT`) leak zero memory.
    abstract def close : Nil

    # Pulls the next `Arrow::RecordBatch` (skipping `Watermark`/`CheckpointBarrier`),
    # returning `nil` at `EndOfStream`. Satisfies `Arrow::BatchStream`.
    def next_batch : Arrow::RecordBatch?
      loop do
        msg = next_message
        case msg
        when Arrow::RecordBatch
          return msg
        when EndOfStream
          return nil
        when StreamError
          raise msg.exception
        else
          # Skip Watermark / CheckpointBarrier
        end
      end
    end

    # Iterates over every non-terminal `StreamMessage` until `EndOfStream`.
    # Always closes the stream on normal exit or exception.
    def each_message(&) : Nil
      begin
        loop do
          msg = next_message
          case msg
          when EndOfStream
            break
          when StreamError
            raise msg.exception
          else
            yield msg
          end
        end
      ensure
        close
      end
    end

    # Iterates over `RecordBatch`es only (skipping `Watermark` and
    # `CheckpointBarrier`). Caller owns each yielded batch and should `#release`
    # it when finished.
    def each_batch(&) : Nil
      each_message do |msg|
        yield msg if msg.is_a?(Arrow::RecordBatch)
      end
    end

    # Collects all remaining `RecordBatch`es into an `Array`.
    # Intended for bounded streams or bounded slices (`Limit`).
    def collect_batches : Array(Arrow::RecordBatch)
      out = [] of Arrow::RecordBatch
      begin
        each_batch { |b| out << b }
      rescue ex
        out.each(&.release)
        raise ex
      end
      out
    end
  end

  # Adapts any pure `Arrow::BatchStream` into a `Querious::RecordBatchStream`.
  class ArrowBatchStreamAdapter < RecordBatchStream
    @inner : Arrow::BatchStream
    @closed = false

    def initialize(@inner : Arrow::BatchStream)
    end

    def schema : Arrow::Schema
      @inner.schema
    end

    def next_message : StreamMessage
      return EndOfStream.new if @closed
      if batch = @inner.next_batch
        batch
      else
        close
        EndOfStream.new
      end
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

  # Raised when a query scans more bytes than its configured `scan_bytes_limit`.
  class ScanLimitError < Error
    getter scanned_bytes : Int64
    getter limit_bytes : Int64

    def initialize(@scanned_bytes : Int64, @limit_bytes : Int64, message : String? = nil)
      super(message || "Scan byte limit exceeded: scanned #{@scanned_bytes} bytes, limit #{@limit_bytes} bytes")
    end
  end

  # Per-session execution configuration (timeouts, cardinality guards, spill & scan/memory budgets).
  struct SessionConfig
    getter query_timeout : Time::Span?
    getter max_groups : Int64?
    getter spill_memory_budget : Int64?
    getter batch_size : Int32
    getter target_partitions : Int32
    getter scan_bytes_limit : Int64?
    getter memory_limit_bytes : Int64?
    getter? information_schema : Bool
    getter? enable_ident_normalization : Bool
    getter? coalesce_batches : Bool
    getter max_recursive_cte_iterations : Int32

    def initialize(
      @query_timeout : Time::Span? = nil,
      @max_groups : Int64? = nil,
      @spill_memory_budget : Int64? = nil,
      @batch_size : Int32 = 8_192,
      @target_partitions : Int32 = 1,
      @scan_bytes_limit : Int64? = nil,
      @memory_limit_bytes : Int64? = nil,
      @information_schema : Bool = false,
      @enable_ident_normalization : Bool = false,
      @coalesce_batches : Bool = false,
      @max_recursive_cte_iterations : Int32 = 1_000,
    )
      raise ArgumentError.new("target_partitions must be >= 1") if @target_partitions < 1
      if (sl = @scan_bytes_limit) && sl < 0
        raise ArgumentError.new("scan_bytes_limit cannot be negative: #{sl}")
      end
      if (ml = @memory_limit_bytes) && ml < 0
        raise ArgumentError.new("memory_limit_bytes cannot be negative: #{ml}")
      end
    end

    def to_settings_hash : Hash(String, String)
      {
        "querious.batch_size"                   => @batch_size.to_s,
        "querious.target_partitions"            => @target_partitions.to_s,
        "querious.max_groups"                   => (@max_groups ? @max_groups.to_s : ""),
        "querious.spill_memory_budget"          => (@spill_memory_budget ? @spill_memory_budget.to_s : ""),
        "querious.scan_bytes_limit"             => (@scan_bytes_limit ? @scan_bytes_limit.to_s : ""),
        "querious.memory_limit_bytes"           => (@memory_limit_bytes ? @memory_limit_bytes.to_s : ""),
        "querious.information_schema"           => @information_schema.to_s,
        "querious.enable_ident_normalization"   => @enable_ident_normalization.to_s,
        "querious.coalesce_batches"             => @coalesce_batches.to_s,
        "querious.max_recursive_cte_iterations" => @max_recursive_cte_iterations.to_s,
      }
    end
  end

  # Runtime environment shared across a `Session` (off-GC memory pool,
  # Crystal `Fiber::ExecutionContext`, default batch & channel sizing,
  # optional disk spill manager and checkpoint state store).
  class RuntimeEnv
    getter memory_pool : Arrow::MemoryPool
    getter execution_context : Fiber::ExecutionContext
    getter default_channel_capacity : Int32
    getter default_batch_size : Int32
    getter target_partitions : Int32
    getter disk_manager : DiskManager?
    getter spill_memory_budget : Int64?
    getter state_store : StateStore?
    @active_queries = Atomic(Int32).new(0)

    def initialize(
      @memory_pool : Arrow::MemoryPool = Arrow::MemoryPool.new,
      @execution_context : Fiber::ExecutionContext = Fiber::ExecutionContext.default,
      @default_channel_capacity : Int32 = 4,
      @default_batch_size : Int32 = 8_192,
      @target_partitions : Int32 = 1,
      @disk_manager : DiskManager? = nil,
      @spill_memory_budget : Int64? = nil,
      @state_store : StateStore? = nil,
    )
      raise ArgumentError.new("target_partitions must be >= 1") if @target_partitions < 1
    end

    def active_queries : Int32
      @active_queries.get
    end

    def increment_active_queries : Int32
      n = @active_queries.add(1) + 1
      {% if flag?(:execution_context) %}
        if n > 1 && (pctx = @execution_context.as?(Fiber::ExecutionContext::Parallel))
          pctx.scale_up(to: n)
        end
      {% end %}
      n
    end

    def decrement_active_queries : Int32
      prev = @active_queries.sub(1)
      prev > 0 ? prev - 1 : 0
    end

    # Computes an adaptive intra-query partition count given the configured
    # base target partitions and current concurrent active query count.
    # When 1 query is active (or 0 during standalone EXPLAIN), returns `configured`.
    # Under high concurrency, scales down intra-query fan-out so active queries
    # share CPU cores cleanly without spawning hundreds of competing fibers.
    def effective_target_partitions(configured : Int32) : Int32
      return 1 if configured <= 1
      active = @active_queries.get
      return configured if active <= 1
      return Math.max(1, configured // 4) if active == 2
      return Math.max(1, configured // 8) if active == 3
      1
    end

    # Dispatches work onto `@execution_context` when compiled with `-Dexecution_context`
    # (or falls back to standard `spawn` otherwise) so parallel execution contexts are
    # utilized across multi-core workloads.
    {% if flag?(:execution_context) %}
      def spawn_work(&block : ->) : Fiber
        f = @execution_context.spawn(&block)
        if pctx = @execution_context.as?(Fiber::ExecutionContext::Parallel)
          pctx.scale_up(to: Math.min(pctx.capacity, @active_queries.get + 2))
        end
        f
      end
    {% else %}
      def spawn_work(&block : ->) : Fiber
        spawn(&block)
      end
    {% end %}

    # Builds a multi-core `RuntimeEnv` sized to `System.cpu_count`, using
    # `Fiber::ExecutionContext::Parallel` when compiled with `-Dexecution_context`.
    def self.default_parallel(
      memory_pool : Arrow::MemoryPool = Arrow::MemoryPool.new,
      target_partitions : Int32? = nil,
      disk_manager : DiskManager? = nil,
      spill_memory_budget : Int64? = nil,
      default_channel_capacity : Int32 = 4,
      default_batch_size : Int32 = 8_192,
    ) : RuntimeEnv
      cpus = Math.max(1, System.cpu_count.to_i32)
      parts = Math.max(1, target_partitions || cpus)
      ctx = {% if flag?(:execution_context) %}
              Fiber::ExecutionContext::Parallel.new("querious-parallel", maximum: parts).tap(&.scale_up)
            {% else %}
              Fiber::ExecutionContext.default
            {% end %}
      new(
        memory_pool: memory_pool,
        execution_context: ctx,
        default_channel_capacity: default_channel_capacity,
        default_batch_size: default_batch_size,
        target_partitions: parts,
        disk_manager: disk_manager,
        spill_memory_budget: spill_memory_budget,
      )
    end
  end

  # Per-query execution context passed to every `ExecutionPlan#execute`.
  class TaskContext
    getter runtime_env : RuntimeEnv
    getter cancellation : CancellationToken
    getter max_groups : Int64?
    getter query_timeout : Time::Span?
    getter scan_bytes_limit : Int64?
    getter memory_limit_bytes : Int64?
    getter restore_epoch : UInt64?

    @disk_manager : DiskManager?
    @spill_memory_budget : Int64?
    @state_store : StateStore?
    @scanned_bytes = Atomic(Int64).new(0_i64)
    @query_memory_pool : Arrow::MemoryPool?

    def initialize(
      @runtime_env : RuntimeEnv = RuntimeEnv.new,
      @cancellation : CancellationToken = CancellationToken.new,
      @max_groups : Int64? = nil,
      @query_timeout : Time::Span? = nil,
      @disk_manager : DiskManager? = nil,
      @spill_memory_budget : Int64? = nil,
      @scan_bytes_limit : Int64? = nil,
      @memory_limit_bytes : Int64? = nil,
      @state_store : StateStore? = nil,
      @restore_epoch : UInt64? = nil,
    )
      if (sl = @scan_bytes_limit) && sl < 0
        raise ArgumentError.new("scan_bytes_limit cannot be negative: #{sl}")
      end
      if (ml = @memory_limit_bytes) && ml < 0
        raise ArgumentError.new("memory_limit_bytes cannot be negative: #{ml}")
      end
      if qt = @query_timeout
        @cancellation.apply_timeout!(qt)
      end
      @query_memory_pool = if ml = @memory_limit_bytes
                             env_limit = @runtime_env.memory_pool.limit_bytes
                             eff = env_limit ? Math.min(env_limit, ml) : ml
                             Arrow::MemoryPool.new(limit_bytes: eff, max_cache_bytes: 0_i64)
                           else
                             nil
                           end
    end

    def memory_pool : Arrow::MemoryPool
      @query_memory_pool || @runtime_env.memory_pool
    end

    def execution_context : Fiber::ExecutionContext
      @runtime_env.execution_context
    end

    def spawn_work(&block : ->) : Fiber
      @runtime_env.spawn_work(&block)
    end

    def channel_capacity : Int32
      @runtime_env.default_channel_capacity
    end

    def batch_size : Int32
      @runtime_env.default_batch_size
    end

    def disk_manager : DiskManager?
      @disk_manager || @runtime_env.disk_manager
    end

    def spill_memory_budget : Int64?
      @spill_memory_budget || @runtime_env.spill_memory_budget
    end

    def state_store : StateStore?
      @state_store || @runtime_env.state_store
    end

    def scanned_bytes : Int64
      @scanned_bytes.get
    end

    # Atomically adds `bytes` to this query's scanned-byte total and raises
    # `ScanLimitError` if `scan_bytes_limit` is exceeded.
    def record_scan_bytes!(bytes : Int64) : Int64
      return @scanned_bytes.get if bytes <= 0_i64
      total = @scanned_bytes.add(bytes) + bytes
      if (limit = @scan_bytes_limit) && total > limit
        raise ScanLimitError.new(total, limit)
      end
      total
    end

    def check_memory_limit! : Nil
      if ml = @memory_limit_bytes
        used = memory_pool.used_bytes
        if used > ml
          raise MemoryLimitError.new(0_i64, used, ml)
        end
      end
    end

    def cancel(reason : String? = nil) : Nil
      @cancellation.cancel(reason)
    end

    def cancelled? : Bool
      @cancellation.cancelled?
    end

    @[AlwaysInline]
    def check_cancelled! : Nil
      @cancellation.check!
    end
  end

  # Physical operator contract (Crystal equivalent of DataFusion's `ExecutionPlan`).
  abstract class ExecutionPlan
    abstract def schema : Arrow::Schema
    abstract def boundedness : Boundedness
    abstract def children : Array(ExecutionPlan)
    abstract def execute(partition : Int32, context : TaskContext) : RecordBatchStream
    abstract def describe(io : IO, indent : Int32 = 0) : Nil

    def output_partitioning : Partitioning
      Partitioning::Unknown.new(1)
    end

    def output_partitions : Int32
      output_partitioning.partition_count
    end

    def required_input_distribution : Array(Distribution)
      Array(Distribution).new(children.size, Distribution::Unspecified.new)
    end

    def output_ordering : Array(Physical::PhysicalSortExpr)?
      nil
    end

    def required_input_ordering : Array(Array(Physical::PhysicalSortExpr)?)
      Array(Array(Physical::PhysicalSortExpr)?).new(children.size, nil)
    end

    @override_statistics : TableStatistics? = nil

    def override_statistics=(stats : TableStatistics?) : TableStatistics?
      @override_statistics = stats
    end

    # Optional table/operator statistics for cost-based optimization.
    def statistics : TableStatistics?
      @override_statistics
    end

    # Estimated output cardinality used by physical optimizer rules (e.g. join build-side selection).
    def estimated_row_count : Int64?
      statistics.try(&.row_count)
    end

    # Hook for leaf scan operators to shard themselves across `target_partitions`.
    def with_target_partitions(target_partitions : Int32) : ExecutionPlan
      self
    end

    # Optional hint propagated from a small upstream `LimitExec` down through
    # streaming filter/projection pipelines so leaf scans can read in small
    # prefix windows instead of decoding an entire chunk before `LimitExec`
    # closes. Must never alter query semantics (batching/window hint only).
    def with_soft_limit_hint(limit : Int64) : ExecutionPlan
      self
    end

    # Optional hint propagated from a dictionary-aware consumer (such as
    # `HashAggregateExec`) down through pass-through operators so leaf scans
    # (e.g., `VortexScanExec`, `TieredTableScanExec`) and small-build
    # `HashJoinExec` can emit low-cardinality UTF-8 columns as zero-copy
    # `DictionaryArray`s without altering external query output schemas.
    def with_preserve_dictionary(enabled : Bool = true) : ExecutionPlan
      self
    end

    # Returns `base_schema` when every column's `data_type` already matches it,
    # or constructs a matching `Schema` (preserving field names & nullability)
    # when any column is dictionary-encoded (`DictionaryArray`).
    def self.schema_for_columns(
      base_schema : Arrow::Schema,
      cols : Array(Arrow::ColumnArray),
    ) : Arrow::Schema
      mismatch = false
      cols.each_with_index do |col, i|
        if col.data_type != base_schema[i].data_type
          mismatch = true
          break
        end
      end
      return base_schema unless mismatch

      fields = Array(Arrow::Field).new(base_schema.size) do |i|
        f = base_schema[i]
        col_dt = cols[i].data_type
        if col_dt == f.data_type
          f
        else
          Arrow::Field.new(f.name, col_dt, nullable: f.nullable?)
        end
      end
      Arrow::Schema.new(fields)
    end

    # Variant of `schema_for_columns` for zero-copy column projection without
    # allocating an intermediate `RecordBatch` or `Array(ColumnArray)`.
    def self.schema_for_projected_columns(
      base_schema : Arrow::Schema,
      batch : Arrow::RecordBatch,
      indices : Array(Int32),
    ) : Arrow::Schema
      mismatch = false
      indices.each_with_index do |src_i, out_i|
        if batch[src_i].data_type != base_schema[out_i].data_type
          mismatch = true
          break
        end
      end
      return base_schema unless mismatch

      fields = Array(Arrow::Field).new(base_schema.size) do |out_i|
        f = base_schema[out_i]
        col_dt = batch[indices[out_i]].data_type
        if col_dt == f.data_type
          f
        else
          Arrow::Field.new(f.name, col_dt, nullable: f.nullable?)
        end
      end
      Arrow::Schema.new(fields)
    end

    def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
      return self if children.empty?
      raise UnsupportedError.new("#{self.class} does not implement with_new_children")
    end

    def explain : String
      String.build { |io| describe(io, 0) }
    end

    protected def write_line(io : IO, indent : Int32, text : String) : Nil
      indent.times { io << "  " }
      io << text << '\n'
    end
  end
end
