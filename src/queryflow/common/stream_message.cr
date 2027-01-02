require "sync"
require "queryflow-common"

module QueryFlow
  {% unless @type.has_constant?("ExecutionError") %}
    # Raised when a runtime failure occurs while executing a physical query plan.
    class ExecutionError < Error
    end
  {% end %}

  # Whether a table, plan, or stream is finite (`Bounded`) or continuous (`Unbounded`).
  enum Boundedness : UInt8
    # Finite input or plan that terminates with `EndOfStream`.
    Bounded
    # Continuous streaming input or plan that may produce data indefinitely.
    Unbounded
  end

  # Event-time progress marker (nanoseconds since epoch).
  # Promises that no future `RecordBatch` on this stream will contain an
  # event-time strictly less than `timestamp` (subject to operator lateness policy).
  #
  # ```
  # wm = QueryFlow::Watermark.new(1_700_000_000_000_000_000_i64)
  # wm > QueryFlow::Watermark::MIN # => true
  # ```
  struct Watermark
    # Minimum possible watermark (`Int64::MIN`).
    MIN = new(Int64::MIN)

    # Maximum sentinel watermark (`Int64::MAX`), indicating event-time completion.
    MAX = new(Int64::MAX)

    # Event-time watermark timestamp in nanoseconds since the Unix epoch.
    getter timestamp : Int64

    # Creates a `Watermark` at `timestamp` nanoseconds since epoch.
    def initialize(@timestamp : Int64)
    end

    # Returns `true` if this watermark equals `Watermark::MAX`.
    def max? : Bool
      @timestamp == Int64::MAX
    end

    # Compares this watermark's timestamp with `other`.
    def <=>(other : Watermark) : Int32
      @timestamp <=> other.timestamp
    end

    # Returns `true` if this watermark is strictly later than `other`.
    def >(other : Watermark) : Bool
      @timestamp > other.timestamp
    end

    # Returns `true` if this watermark is at or after `other`.
    def >=(other : Watermark) : Bool
      @timestamp >= other.timestamp
    end

    # Formats a readable representation of the watermark to `io`.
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
  #
  # ```
  # barrier = QueryFlow::CheckpointBarrier.new(42_u64)
  # barrier.epoch # => 42_u64
  # ```
  struct CheckpointBarrier
    # Monotonically increasing checkpoint epoch identifier.
    getter epoch : UInt64

    # Creates a `CheckpointBarrier` for checkpoint `epoch`.
    def initialize(@epoch : UInt64)
    end

    # Formats a readable representation of the barrier to `io`.
    def to_s(io : IO) : Nil
      io << "CheckpointBarrier(" << @epoch << ')'
    end
  end

  # Terminal sentinel indicating a stream has cleanly finished.
  struct EndOfStream
    # Creates an `EndOfStream` sentinel message.
    def initialize
    end

    # Writes `"EndOfStream"` to `io`.
    def to_s(io : IO) : Nil
      io << "EndOfStream"
    end
  end

  # Wraps an exception raised inside a background producer fiber so it propagates
  # cleanly to downstream stream consumers.
  struct StreamError
    # The underlying exception raised by the upstream producer.
    getter exception : Exception

    # Wraps `exception` in a `StreamError` message.
    def initialize(@exception : Exception)
    end
  end

  # Unified message currency flowing through every QueryFlow physical operator.
  alias StreamMessage = Arrow::RecordBatch | Watermark | CheckpointBarrier | EndOfStream | StreamError

  # Raised when a query is cooperatively cancelled via `CancellationToken`.
  alias QueryCancelledError = Arrow::CancelledError

  # Raised when a query exceeds its configured `query_timeout` deadline.
  alias QueryTimeoutError = Arrow::TimeoutError

  # Thread-safe cooperative cancellation token shared across a query pipeline,
  # supporting optional wall-clock timeout deadlines.
  alias CancellationToken = Arrow::CancellationToken

  # Cancellation token for one part of a query.
  #
  # Cancelling it stops only the work holding this token, while cancelling (or
  # timing out) `parent` stops it too. This lets an operator that needs no more
  # input, such as a `LIMIT` in a subquery, stop its own producers without
  # cancelling the rest of the query.
  #
  # ```
  # query = QueryFlow::CancellationToken.new
  # scope = QueryFlow::ScopedCancellationToken.new(query)
  # scope.cancel
  # scope.cancelled? # => true
  # query.cancelled? # => false
  # ```
  class ScopedCancellationToken < CancellationToken
    # Token of the enclosing scope.
    getter parent : CancellationToken

    # Creates a token that is also cancelled whenever `parent` is.
    def initialize(@parent : CancellationToken)
      super()
    end

    # Returns `true` if this scope or any enclosing one was cancelled or timed out.
    def cancelled? : Bool
      super || @parent.cancelled?
    end

    # Returns `true` if the deadline of this scope or any enclosing one has elapsed.
    def timed_out? : Bool
      super || @parent.timed_out?
    end

    # Returns the reason given when this scope, or else an enclosing one, was cancelled.
    def reason : String?
      super || @parent.reason
    end

    # Raises `QueryTimeoutError` or `QueryCancelledError` if this scope or any
    # enclosing one has stopped. The enclosing scope's error takes precedence.
    def check! : Nil
      @parent.check!
      super
    end
  end
end
