require "sync"
require "querious-common"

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
  alias StreamMessage = Arrow::RecordBatch | Watermark | CheckpointBarrier | EndOfStream | StreamError

  # Raised when a query is cooperatively cancelled via `CancellationToken`.
  alias QueryCancelledError = Arrow::CancelledError

  # Raised when a query exceeds its configured `query_timeout` deadline.
  alias QueryTimeoutError = Arrow::TimeoutError

  # Thread-safe cooperative cancellation token shared across a query pipeline,
  # supporting optional wall-clock timeout deadlines.
  alias CancellationToken = Arrow::CancellationToken
end
