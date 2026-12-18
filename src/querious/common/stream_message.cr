require "querious-columnar"

module Querious
  {% unless @type.has_constant?("ExecutionError") %}
    class ExecutionError < Error
    end
  {% end %}

  # Whether a table, plan, or stream is finite (`Bounded`) or continuous (`Unbounded`).
  enum Boundedness : UInt8
    Bounded
    Unbounded
  end

  # Event-time progress marker (nanoseconds since epoch).
  # Promises that no future `RecordBatch` on this stream will contain an
  # event-time strictly less than `timestamp` (subject to operator lateness policy).
  struct Watermark
    MIN = new(Int64::MIN)
    MAX = new(Int64::MAX)

    getter timestamp : Int64

    def initialize(@timestamp : Int64)
    end

    def max? : Bool
      @timestamp == Int64::MAX
    end

    def <=>(other : Watermark) : Int32
      @timestamp <=> other.timestamp
    end

    def >(other : Watermark) : Bool
      @timestamp > other.timestamp
    end

    def >=(other : Watermark) : Bool
      @timestamp >= other.timestamp
    end

    def to_s(io : IO) : Nil
      if max?
        io << "Watermark(MAX)"
      else
        io << "Watermark(" << @timestamp << ')'
      end
    end
  end

  # Chandy-Lamport style barrier flowing through streaming operator DAGs
  # to align consistent state snapshots across partitions.
  struct CheckpointBarrier
    getter epoch : UInt64

    def initialize(@epoch : UInt64)
    end

    def to_s(io : IO) : Nil
      io << "CheckpointBarrier(" << @epoch << ')'
    end
  end

  # Terminal sentinel indicating a stream has cleanly finished.
  struct EndOfStream
    def to_s(io : IO) : Nil
      io << "EndOfStream"
    end
  end

  # Wraps an exception raised inside a background producer fiber so it propagates
  # cleanly to downstream stream consumers.
  struct StreamError
    getter exception : Exception

    def initialize(@exception : Exception)
    end
  end

  # Unified message currency flowing through every Querious physical operator.
  alias StreamMessage = Columnar::RecordBatch | Watermark | CheckpointBarrier | EndOfStream | StreamError

  # Raised when a query is cooperatively cancelled via `CancellationToken`.
  class QueryCancelledError < Error
  end

  # Raised when a query exceeds its configured `query_timeout` deadline.
  class QueryTimeoutError < QueryCancelledError
  end

  # Thread-safe cooperative cancellation token shared across a query pipeline,
  # supporting optional wall-clock timeout deadlines.
  class CancellationToken
    getter timeout : Time::Span?
    getter deadline_utc : Time?

    @cancelled = Atomic(Bool).new(false)
    @reason : String? = nil
    @mutex = Mutex.new

    def initialize(@timeout : Time::Span? = nil)
      if t = @timeout
        @deadline_utc = Time.utc + t
      end
    end

    def apply_timeout!(timeout : Time::Span) : Nil
      @mutex.synchronize do
        if @deadline_utc.nil?
          @timeout = timeout
          @deadline_utc = Time.utc + timeout
        end
      end
    end

    @[AlwaysInline]
    def cancel(reason : String? = nil) : Nil
      if reason
        @mutex.synchronize { @reason ||= reason }
      end
      @cancelled.set(true)
    end

    def reason : String?
      @mutex.synchronize { @reason }
    end

    @[AlwaysInline]
    def timed_out? : Bool
      if dl = @deadline_utc
        Time.utc >= dl
      else
        false
      end
    end

    @[AlwaysInline]
    def cancelled? : Bool
      @cancelled.get || timed_out?
    end

    # Raises `QueryTimeoutError` if the deadline elapsed or `QueryCancelledError`
    # if cooperatively cancelled. Safe to call in hot operator loops.
    @[AlwaysInline]
    def check! : Nil
      if timed_out?
        @cancelled.set(true)
        raise QueryTimeoutError.new("Query timed out after #{@timeout}")
      end
      if @cancelled.get
        r = reason
        raise QueryCancelledError.new(r ? "Query cancelled: #{r}" : "Query cancelled")
      end
    end
  end
end
