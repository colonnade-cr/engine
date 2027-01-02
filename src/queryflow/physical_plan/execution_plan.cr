require "../common/stream_message"
require "../execution/disk_manager"
require "../execution/state_store"
require "queryflow-common"

module QueryFlow
  # Pull-based / channel-backed stream of `StreamMessage` values produced by
  # an `ExecutionPlan` partition.
  #
  # ```
  # stream = plan.execute(0, QueryFlow::TaskContext.new)
  # stream.each_batch do |batch|
  #   puts "rows=#{batch.row_count}"
  #   batch.release
  # end
  # ```
  abstract class RecordBatchStream
    include Arrow::BatchStream

    # Returns the `Arrow::Schema` shared by every `Arrow::RecordBatch` emitted
    # by this stream.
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

    # Scoped block form of `#collect_batches`: collects all remaining batches, yields
    # them to the block, and deterministically releases every batch on exit.
    def collect_batches(& : Array(Arrow::RecordBatch) -> U) : U forall U
      batches = collect_batches
      begin
        yield batches
      ensure
        batches.each(&.release)
      end
    end
  end

  # Adapts any pure `Arrow::BatchStream` into a `QueryFlow::RecordBatchStream`.
  #
  # ```
  # adapted = QueryFlow::ArrowBatchStreamAdapter.new(raw_arrow_stream)
  # batches = adapted.collect_batches
  # batches.each(&.release)
  # ```
  class ArrowBatchStreamAdapter < RecordBatchStream
    @inner : Arrow::BatchStream
    @closed = false

    # Creates an adapter wrapping `inner`.
    def initialize(@inner : Arrow::BatchStream)
    end

    # Returns the `Arrow::Schema` of the wrapped `Arrow::BatchStream`.
    def schema : Arrow::Schema
      @inner.schema
    end

    # Pulls the next batch from the wrapped stream, returning `EndOfStream`
    # when exhausted or wrapping any raised exception in `StreamError`.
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

    # Closes the underlying `Arrow::BatchStream` idempotently.
    def close : Nil
      return if @closed
      @closed = true
      @inner.close
    end
  end

  # Raised when a query scans more bytes than its configured `scan_bytes_limit`.
  #
  # ```
  # begin
  #   ctx.record_scan_bytes!(10_000_000_i64)
  # rescue ex : QueryFlow::ScanLimitError
  #   puts "Exceeded #{ex.limit_bytes} bytes (scanned #{ex.scanned_bytes})"
  # end
  # ```
  class ScanLimitError < Error
    # Cumulative number of bytes scanned when the limit was breached.
    getter scanned_bytes : Int64

    # Configured maximum scanned-byte budget for the query.
    getter limit_bytes : Int64

    # Creates a `ScanLimitError` recording `scanned_bytes`, `limit_bytes`, and
    # an optional custom error `message`.
    def initialize(@scanned_bytes : Int64, @limit_bytes : Int64, message : String? = nil)
      super(message || "Scan byte limit exceeded: scanned #{@scanned_bytes} bytes, limit #{@limit_bytes} bytes")
    end
  end

  # Per-session execution configuration (timeouts, cardinality guards, spill & scan/memory budgets).
  #
  # ```
  # config = QueryFlow::SessionConfig.new(
  #   batch_size: 8_192,
  #   target_partitions: 4,
  #   query_timeout: 30.seconds,
  #   coalesce_batches: true,
  # )
  # config.target_partitions # => 4
  # ```
  struct SessionConfig
    # Optional wall-clock timeout enforced per query execution.
    getter query_timeout : Time::Span?

    # Optional upper bound on distinct groups allowed in hash aggregations.
    getter max_groups : Int64?

    # Optional memory budget (in bytes) before spillable operators flush to disk.
    getter spill_memory_budget : Int64?

    # Default target row count per `Arrow::RecordBatch`.
    getter batch_size : Int32

    # Target parallelism (number of partitions) used during physical planning.
    getter target_partitions : Int32

    # Optional upper bound on scanned bytes per query before raising `ScanLimitError`.
    getter scan_bytes_limit : Int64?

    # Optional per-query memory ceiling (in bytes) enforced via a query-scoped memory pool.
    getter memory_limit_bytes : Int64?

    # Returns `true` when `information_schema` virtual tables are enabled.
    getter? information_schema : Bool

    # Returns `true` when unquoted SQL identifiers are normalized to lowercase.
    getter? enable_ident_normalization : Bool

    # Returns `true` when `CoalesceBatchesExec` should be inserted above selective operators.
    getter? coalesce_batches : Bool

    # Maximum iterations permitted for `WITH RECURSIVE` CTE evaluation.
    getter max_recursive_cte_iterations : Int32

    # Creates a `SessionConfig` with the specified execution limits and planner options.
    # Raises `ArgumentError` if `target_partitions < 1` or byte limits are negative.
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

    # Returns all configuration values as a `queryflow.*` settings hash suitable
    # for `SHOW ALL` and `information_schema.df_settings`.
    def to_settings_hash : Hash(String, String)
      {
        "queryflow.batch_size"                   => @batch_size.to_s,
        "queryflow.target_partitions"            => @target_partitions.to_s,
        "queryflow.max_groups"                   => (@max_groups ? @max_groups.to_s : ""),
        "queryflow.spill_memory_budget"          => (@spill_memory_budget ? @spill_memory_budget.to_s : ""),
        "queryflow.scan_bytes_limit"             => (@scan_bytes_limit ? @scan_bytes_limit.to_s : ""),
        "queryflow.memory_limit_bytes"           => (@memory_limit_bytes ? @memory_limit_bytes.to_s : ""),
        "queryflow.information_schema"           => @information_schema.to_s,
        "queryflow.enable_ident_normalization"   => @enable_ident_normalization.to_s,
        "queryflow.coalesce_batches"             => @coalesce_batches.to_s,
        "queryflow.max_recursive_cte_iterations" => @max_recursive_cte_iterations.to_s,
      }
    end
  end

  # Runtime environment shared across a `Session` (off-GC memory pool,
  # Crystal `Fiber::ExecutionContext`, default batch & channel sizing,
  # optional disk spill manager and checkpoint state store).
  #
  # ```
  # env = QueryFlow::RuntimeEnv.default_parallel(target_partitions: 4)
  # ctx = QueryFlow::TaskContext.new(runtime_env: env)
  # ctx.memory_pool.used_bytes # => 0
  # ```
  class RuntimeEnv
    # Shared off-GC `Arrow::MemoryPool` used for columnar buffer allocations.
    getter memory_pool : Arrow::MemoryPool

    # Crystal `Fiber::ExecutionContext` on which operator fibers are scheduled.
    getter execution_context : Fiber::ExecutionContext

    # Default bounded channel capacity for inter-operator `ChannelBatchStream`s.
    getter default_channel_capacity : Int32

    # Default target row count per produced `Arrow::RecordBatch`.
    getter default_batch_size : Int32

    # Default intra-query partition fan-out configured for this runtime.
    getter target_partitions : Int32

    # Optional `DiskManager` used by spill-to-disk operators (e.g. external sort).
    getter disk_manager : DiskManager?

    # Optional default spill memory threshold (in bytes) inherited by `TaskContext`s.
    getter spill_memory_budget : Int64?

    # Optional `StateStore` backend used for streaming operator checkpoints.
    getter state_store : StateStore?

    @active_queries = Atomic(Int32).new(0)

    # Creates a `RuntimeEnv` with the given memory pool, execution context,
    # sizing defaults, and optional spill/checkpoint managers.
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

    # Returns the number of queries currently executing within this runtime.
    def active_queries : Int32
      @active_queries.get
    end

    # Atomically increments the active query counter, scaling up parallel
    # execution workers when compiled with `-Dexecution_context`, and returns
    # the updated count.
    def increment_active_queries : Int32
      n = @active_queries.add(1) + 1
      {% if flag?(:execution_context) %}
        if n > 1 && (pctx = @execution_context.as?(Fiber::ExecutionContext::Parallel))
          pctx.scale_up(to: n)
        end
      {% end %}
      n
    end

    # Atomically decrements the active query counter (clamped at 0) and returns
    # the updated count.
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

    {% if flag?(:execution_context) %}
      # Dispatches `block` onto `#execution_context` (scaling up parallel worker
      # threads when compiled with `-Dexecution_context`) and returns the spawned `Fiber`.
      def spawn_work(&block : ->) : Fiber
        f = @execution_context.spawn(&block)
        if pctx = @execution_context.as?(Fiber::ExecutionContext::Parallel)
          pctx.scale_up(to: Math.min(pctx.capacity, @active_queries.get + 2))
        end
        f
      end
    {% else %}
      # Dispatches `block` onto a new `Fiber` (or `#execution_context` when
      # compiled with `-Dexecution_context`) and returns the spawned `Fiber`.
      def spawn_work(&block : ->) : Fiber
        spawn(&block)
      end
    {% end %}

    # Builds a multi-core `RuntimeEnv` sized to `System.cpu_count`, using
    # `Fiber::ExecutionContext::Parallel` when compiled with `-Dexecution_context`.
    #
    # Unless a `memory_pool` is given, creates one that keeps up to 32 MiB of
    # released buffers per partition for reuse, as asking the operating system
    # for them again is slow.
    #
    # ```
    # env = QueryFlow::RuntimeEnv.default_parallel(target_partitions: 8)
    # env.target_partitions # => 8
    # ```
    def self.default_parallel(
      memory_pool : Arrow::MemoryPool? = nil,
      target_partitions : Int32? = nil,
      disk_manager : DiskManager? = nil,
      spill_memory_budget : Int64? = nil,
      default_channel_capacity : Int32 = 4,
      default_batch_size : Int32 = 8_192,
    ) : RuntimeEnv
      cpus = Math.max(1, System.cpu_count.to_i32)
      parts = Math.max(1, target_partitions || cpus)
      ctx = {% if flag?(:execution_context) %}
              Fiber::ExecutionContext::Parallel.new("queryflow-parallel", maximum: parts).tap(&.scale_up)
            {% else %}
              Fiber::ExecutionContext.default
            {% end %}
      new(
        memory_pool: memory_pool || Arrow::MemoryPool.new(max_cache_bytes: parts.to_i64 * 32 * 1024 * 1024),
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
  #
  # Carries the shared `RuntimeEnv`, cooperative `CancellationToken`, per-query
  # memory/scan/group limits, optional timeout, and checkpoint restore epoch.
  #
  # ```
  # ctx = QueryFlow::TaskContext.new(
  #   query_timeout: 10.seconds,
  #   scan_bytes_limit: 100_000_000_i64,
  # )
  # stream = plan.execute(0, ctx)
  # batches = stream.collect_batches
  # batches.each(&.release)
  # ```
  class TaskContext
    # Underlying shared `RuntimeEnv` for this query.
    getter runtime_env : RuntimeEnv

    # Cooperative cancellation token checked across operators and streams.
    getter cancellation : CancellationToken

    # Optional maximum distinct groups allowed by hash aggregations in this query.
    getter max_groups : Int64?

    # Optional query deadline duration applied to `#cancellation`.
    getter query_timeout : Time::Span?

    # Optional maximum bytes permitted to be scanned before raising `ScanLimitError`.
    getter scan_bytes_limit : Int64?

    # Optional per-query off-GC memory ceiling in bytes.
    getter memory_limit_bytes : Int64?

    # Optional checkpoint epoch from which stateful streaming operators restore.
    getter restore_epoch : UInt64?

    @disk_manager : DiskManager?
    @spill_memory_budget : Int64?
    @state_store : StateStore?
    @scanned_bytes = Atomic(Int64).new(0_i64)
    @query_memory_pool : Arrow::MemoryPool?
    @root : TaskContext?
    @runtime_filters : Hash(UInt64, Physical::RuntimeFilterSlot)?

    # Creates a `TaskContext` backed by `runtime_env` with optional per-query
    # cancellation, resource budgets, spill manager, and checkpoint state.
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

    # Returns a context for running part of this query, whose `#cancellation` can
    # be cancelled without stopping the rest. Everything else, including memory
    # and scan accounting, is shared with this context.
    #
    # ```
    # ctx = QueryFlow::TaskContext.new
    # scope = ctx.scoped
    # scope.cancel
    # ctx.cancelled?                 # => false
    # scope.query_id == ctx.query_id # => true
    # ```
    def scoped : TaskContext
      TaskContext.new(self, ScopedCancellationToken.new(@cancellation), @runtime_filters)
    end

    # Returns a context for running the probe side of a join, whose scans can
    # look up the filters in `slots` by `Physical::RuntimeFilterSource#id`.
    # Everything else is shared with this context, including `#cancellation`.
    #
    # ```
    # slot = QueryFlow::Physical::RuntimeFilterSlot.new
    # probe = ctx.with_runtime_filters({1_u64 => slot})
    # probe.runtime_filter(1_u64) # => slot
    # ctx.runtime_filter(1_u64)   # => nil
    # ```
    def with_runtime_filters(slots : Hash(UInt64, Physical::RuntimeFilterSlot)) : TaskContext
      known = @runtime_filters
      TaskContext.new(self, @cancellation, known ? known.merge(slots) : slots)
    end

    # Returns the slot of runtime filter `id`, or `nil` if no enclosing join provides it.
    #
    # ```
    # ctx.runtime_filter(1_u64) # => nil
    # ```
    def runtime_filter(id : UInt64) : Physical::RuntimeFilterSlot?
      @runtime_filters.try(&.[id]?)
    end

    # :nodoc:
    protected def initialize(
      parent : TaskContext,
      @cancellation : CancellationToken,
      @runtime_filters : Hash(UInt64, Physical::RuntimeFilterSlot)?,
    )
      @root = parent.root
      @runtime_env = parent.runtime_env
      @max_groups = parent.max_groups
      @query_timeout = parent.query_timeout
      @disk_manager = parent.disk_manager
      @spill_memory_budget = parent.spill_memory_budget
      @scan_bytes_limit = parent.scan_bytes_limit
      @memory_limit_bytes = parent.memory_limit_bytes
      @state_store = parent.state_store
      @restore_epoch = parent.restore_epoch
      @query_memory_pool = parent.@query_memory_pool
    end

    # :nodoc:
    protected def root : TaskContext
      @root || self
    end

    # Identifies the query this context belongs to. Contexts from `#scoped` share
    # the identifier of the context they were created from.
    def query_id : UInt64
      root.object_id
    end

    # Returns the query-scoped `Arrow::MemoryPool` if `memory_limit_bytes` was
    # configured, otherwise the shared `RuntimeEnv#memory_pool`.
    def memory_pool : Arrow::MemoryPool
      @query_memory_pool || @runtime_env.memory_pool
    end

    # Returns the `Fiber::ExecutionContext` from `#runtime_env`.
    def execution_context : Fiber::ExecutionContext
      @runtime_env.execution_context
    end

    # Dispatches `block` onto `#runtime_env`'s execution context.
    def spawn_work(&block : ->) : Fiber
      @runtime_env.spawn_work(&block)
    end

    # Returns the default channel capacity from `#runtime_env`.
    def channel_capacity : Int32
      @runtime_env.default_channel_capacity
    end

    # Returns the default batch size from `#runtime_env`.
    def batch_size : Int32
      @runtime_env.default_batch_size
    end

    # Returns the per-query `DiskManager` override, or falls back to `#runtime_env`.
    def disk_manager : DiskManager?
      @disk_manager || @runtime_env.disk_manager
    end

    # Returns the per-query spill memory budget override, or falls back to `#runtime_env`.
    def spill_memory_budget : Int64?
      @spill_memory_budget || @runtime_env.spill_memory_budget
    end

    # Returns the per-query `StateStore` override, or falls back to `#runtime_env`.
    def state_store : StateStore?
      @state_store || @runtime_env.state_store
    end

    # Returns the cumulative number of bytes scanned so far by this query.
    def scanned_bytes : Int64
      root.@scanned_bytes.get
    end

    # Atomically adds `bytes` to this query's scanned-byte total and raises
    # `ScanLimitError` if `scan_bytes_limit` is exceeded.
    def record_scan_bytes!(bytes : Int64) : Int64
      if parent = @root
        return parent.record_scan_bytes!(bytes)
      end
      return @scanned_bytes.get if bytes <= 0_i64
      total = @scanned_bytes.add(bytes) + bytes
      if (limit = @scan_bytes_limit) && total > limit
        raise ScanLimitError.new(total, limit)
      end
      total
    end

    # Checks `#memory_pool` usage against `#memory_limit_bytes`, raising
    # `MemoryLimitError` if the budget has been exceeded.
    def check_memory_limit! : Nil
      if ml = @memory_limit_bytes
        used = memory_pool.used_bytes
        if used > ml
          raise MemoryLimitError.new(0_i64, used, ml)
        end
      end
    end

    # Requests cooperative cancellation of the work using this context, with an
    # optional `reason`. For a context from `#scoped` that is only part of the query.
    def cancel(reason : String? = nil) : Nil
      @cancellation.cancel(reason)
    end

    # Returns `true` if cancellation has been requested or the query timed out.
    def cancelled? : Bool
      @cancellation.cancelled?
    end

    # Raises `QueryCancelledError` if this query has been cancelled or timed out.
    @[AlwaysInline]
    def check_cancelled! : Nil
      @cancellation.check!
    end
  end

  # Size of a table column that a plan's output column comes from, ignoring any
  # filters applied on the way.
  #
  # ```
  # orders_key = QueryFlow::ColumnDomain.new(rows: 1_500_i64, distinct: 1_500_i64)
  # orders_key.unique? # => true
  # ```
  struct ColumnDomain
    # Number of rows in the table.
    getter rows : Int64

    # Upper bound for the number of distinct values in the column.
    getter distinct : Int64

    # Creates a `ColumnDomain`.
    def initialize(@rows : Int64, @distinct : Int64)
    end

    # Builds the domain of a column of a table with `rows` rows from its
    # statistics, or returns `nil` if they do not bound its distinct values.
    #
    # ```
    # stats = QueryFlow::ColumnStatistics.new(distinct_count: 25_i64)
    # QueryFlow::ColumnDomain.from_statistics(10_000_i64, stats).try(&.distinct) # => 25
    # ```
    def self.from_statistics(rows : Int64, column : ColumnStatistics?) : ColumnDomain?
      return nil unless column
      distinct = column.distinct_count
      if distinct.nil? && (min = integer(column.min_value)) && (max = integer(column.max_value)) && max >= min
        distinct = Math.min(max - min, Int64::MAX.to_i128 - 1).to_i64 + 1
      end
      distinct ? new(rows, Math.min(distinct, rows)) : nil
    end

    # Extracts an integer `ScalarValue` as `Int128`, or returns `nil` for
    # non-integer or missing values.
    private def self.integer(value : ScalarValue?) : Int128?
      case v = value.try(&.value)
      when Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64 then v.to_i128
      end
    end

    # Whether the column looks like a key, with a different value in every row.
    def unique? : Bool
      @distinct >= @rows - @rows // 10
    end

    # Estimates the number of distinct keys to divide by when joining a column
    # with this domain to one with `other`: the size of the referenced table if
    # either looks like a key, or the larger number of distinct values otherwise.
    #
    # ```
    # orders = QueryFlow::ColumnDomain.new(1_500_i64, 1_500_i64)
    # lineitem = QueryFlow::ColumnDomain.new(6_000_i64, 1_500_i64)
    # orders.join_size(lineitem) # => 1500
    # ```
    def join_size(other : ColumnDomain) : Int64
      if unique? && other.unique?
        Math.min(@rows, other.rows)
      elsif unique?
        @rows
      elsif other.unique?
        other.rows
      else
        Math.max(@distinct, other.distinct)
      end
    end
  end

  # Physical operator contract (Crystal equivalent of DataFusion's `ExecutionPlan`).
  #
  # Every physical operator forms an immutable tree node declaring its output
  # `#schema`, `#boundedness`, `#output_partitioning`, input `#required_input_distribution`,
  # and `#execute` entry point producing a partitioned `RecordBatchStream`.
  #
  # ```
  # schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
  # plan = QueryFlow::Physical::EmptyExec.new(schema)
  # puts plan.explain
  # batches = plan.execute(0, QueryFlow::TaskContext.new).collect_batches
  # batches.size # => 0
  # ```
  abstract class ExecutionPlan
    # Returns the `Arrow::Schema` of batches produced by this operator.
    abstract def schema : Arrow::Schema

    # Returns whether this operator produces a finite (`Bounded`) or continuous
    # (`Unbounded`) stream.
    abstract def boundedness : Boundedness

    # Returns this operator's direct child `ExecutionPlan` inputs.
    abstract def children : Array(ExecutionPlan)

    # Executes `partition` (0-indexed in `0...output_partitions`) and returns a
    # pull-based `RecordBatchStream` of results.
    abstract def execute(partition : Int32, context : TaskContext) : RecordBatchStream

    # Writes a human-readable indented tree representation of this operator to `io`.
    abstract def describe(io : IO, indent : Int32 = 0) : Nil

    # Describes how output rows are distributed across `#output_partitions`.
    def output_partitioning : Partitioning
      Partitioning::Unknown.new(1)
    end

    # Returns the number of output partitions produced by this operator.
    def output_partitions : Int32
      output_partitioning.partition_count
    end

    # Declares the input `Distribution` required for each child in `#children`,
    # enforced by `PhysicalOptimizerRules::EnforceDistribution`.
    def required_input_distribution : Array(Distribution)
      Array(Distribution).new(children.size, Distribution::Unspecified.new)
    end

    # Returns the guaranteed sort order of output rows, or `nil` if unordered.
    def output_ordering : Array(Physical::PhysicalSortExpr)?
      nil
    end

    # Declares the sort ordering required for each child in `#children`,
    # enforced by `PhysicalOptimizerRules::EnforceSorting`.
    def required_input_ordering : Array(Array(Physical::PhysicalSortExpr)?)
      Array(Array(Physical::PhysicalSortExpr)?).new(children.size, nil)
    end

    @override_statistics : TableStatistics? = nil

    # Overrides the `TableStatistics` reported by `#statistics` for cost-based
    # optimization or testing.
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

    # Describes the table column that output column `index` comes from, before any
    # filtering, or returns `nil` if that is unknown. Used to estimate how many
    # rows a join on that column matches.
    def column_domain(index : Int32) : ColumnDomain?
      return nil unless children.empty?
      stats = statistics
      rows = stats.try(&.row_count)
      return nil unless stats && rows
      ColumnDomain.from_statistics(rows, stats.column(schema[index].name))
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

    # Hook for leaf scan operators to evaluate `predicate`, compiled against
    # `#schema`, themselves. Returns a scan that emits only rows for which it is
    # true, or `nil` if a separate filter is needed.
    #
    # Scans that can skip decoding the other columns of filtered rows override this.
    #
    # ```
    # scan.with_row_filter(predicate) || QueryFlow::Physical::FilterExec.new(scan, predicate)
    # ```
    def with_row_filter(predicate : PhysicalExpr) : ExecutionPlan?
    end

    # Hook for leaf scan operators to skip rows that cannot match a join above
    # them. Returns a scan applying `target` too, or `nil` if it cannot.
    #
    # ```
    # target = QueryFlow::Physical::RuntimeFilterTarget.new(id, column: 0, selectivity: 0.1)
    # scan.with_runtime_filter(target)
    # ```
    def with_runtime_filter(target : Physical::RuntimeFilterTarget) : ExecutionPlan?
    end

    # Returns a copy of this operator with its child plans replaced by `children`.
    def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
      return self if children.empty?
      raise UnsupportedError.new("#{self.class} does not implement with_new_children")
    end

    # Formats this physical plan tree as a multi-line indented `String`.
    def explain : String
      String.build { |io| describe(io, 0) }
    end

    # Writes `text` indented by `2 * indent` spaces followed by a newline to `io`.
    protected def write_line(io : IO, indent : Int32, text : String) : Nil
      indent.times { io << "  " }
      io << text << '\n'
    end
  end
end
