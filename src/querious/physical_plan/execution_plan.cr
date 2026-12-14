require "../common/stream_message"
require "querious-columnar"

module Querious
  # Pull-based / channel-backed stream of `StreamMessage` values produced by
  # an `ExecutionPlan` partition.
  abstract class RecordBatchStream
    abstract def schema : Columnar::Schema

    # Returns the next `StreamMessage` (`RecordBatch`, `Watermark`,
    # `CheckpointBarrier`, or `EndOfStream`). Raises if the upstream producer
    # encountered an error.
    abstract def next_message : StreamMessage

    # Idempotent teardown: signals cooperative cancellation and releases any
    # buffered `RecordBatch`es so early exits (e.g. `LIMIT`) leak zero memory.
    abstract def close : Nil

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
        yield msg if msg.is_a?(Columnar::RecordBatch)
      end
    end

    # Collects all remaining `RecordBatch`es into an `Array`.
    # Intended for bounded streams or bounded slices (`Limit`).
    def collect_batches : Array(Columnar::RecordBatch)
      out = [] of Columnar::RecordBatch
      each_batch { |b| out << b }
      out
    end
  end

  # Runtime environment shared across a `Session` (off-GC memory pool,
  # Crystal `Fiber::ExecutionContext`, default batch & channel sizing).
  class RuntimeEnv
    getter memory_pool : Columnar::MemoryPool
    getter execution_context : Fiber::ExecutionContext
    getter default_channel_capacity : Int32
    getter default_batch_size : Int32
    getter target_partitions : Int32

    def initialize(
      @memory_pool : Columnar::MemoryPool = Columnar::MemoryPool.new,
      @execution_context : Fiber::ExecutionContext = Fiber::ExecutionContext.default,
      @default_channel_capacity : Int32 = 4,
      @default_batch_size : Int32 = 8_192,
      @target_partitions : Int32 = 1,
    )
      raise ArgumentError.new("target_partitions must be >= 1") if @target_partitions < 1
    end
  end

  # Per-query execution context passed to every `ExecutionPlan#execute`.
  class TaskContext
    getter runtime_env : RuntimeEnv
    getter cancellation : CancellationToken

    def initialize(
      @runtime_env : RuntimeEnv = RuntimeEnv.new,
      @cancellation : CancellationToken = CancellationToken.new,
    )
    end

    def memory_pool : Columnar::MemoryPool
      @runtime_env.memory_pool
    end

    def execution_context : Fiber::ExecutionContext
      @runtime_env.execution_context
    end

    def channel_capacity : Int32
      @runtime_env.default_channel_capacity
    end

    def batch_size : Int32
      @runtime_env.default_batch_size
    end

    def cancel : Nil
      @cancellation.cancel
    end

    def cancelled? : Bool
      @cancellation.cancelled?
    end
  end

  # Physical operator contract (Crystal equivalent of DataFusion's `ExecutionPlan`).
  abstract class ExecutionPlan
    abstract def schema : Columnar::Schema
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

    # Estimated output cardinality used by physical optimizer rules (e.g. join build-side selection).
    def estimated_row_count : Int64?
      nil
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
