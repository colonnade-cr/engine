require "./execution_plan"
require "../common/workers"

module QueryFlow
  # Producer-side handle for writing `StreamMessage`s into a bounded channel
  # with automatic backpressure and leak-free early cancellation.
  #
  # ```
  # ch = Channel(QueryFlow::StreamMessage).new(4)
  # sender = QueryFlow::StreamSender.new(ch, QueryFlow::CancellationToken.new)
  # sender.send(QueryFlow::Watermark::MAX)
  # ```
  class StreamSender
    # Underlying bounded `Channel` carrying `StreamMessage` values downstream.
    getter channel : Channel(StreamMessage)

    # Shared `CancellationToken` checked before sending messages.
    getter cancellation : CancellationToken

    # Creates a `StreamSender` writing into `channel` and observing `cancellation`.
    def initialize(@channel : Channel(StreamMessage), @cancellation : CancellationToken)
    end

    # Returns `true` if the downstream consumer has cancelled execution.
    @[AlwaysInline]
    def cancelled? : Bool
      @cancellation.cancelled?
    end

    # Stops this producer and any work sharing its `#cancellation` token.
    def cancel(reason : String? = nil) : Nil
      @cancellation.cancel(reason)
    end

    # Sends `msg` downstream, blocking if the bounded channel is full
    # (backpressure). If the consumer closed or cancelled early, releases any
    # `RecordBatch` payload and returns `false` so the producer can stop cleanly.
    def send(msg : StreamMessage) : Bool
      if @cancellation.cancelled?
        msg.release if msg.is_a?(Arrow::RecordBatch)
        return false
      end

      begin
        @channel.send(msg)
        Workers.wake
        true
      rescue Channel::ClosedError
        msg.release if msg.is_a?(Arrow::RecordBatch)
        false
      end
    end
  end

  # Bounded-channel-backed `RecordBatchStream` running its producer on a
  # `Fiber::ExecutionContext` (`Parallel` or `default`).
  #
  # Guarantees:
  # - Backpressure via bounded `Channel(StreamMessage)`
  # - Exception propagation via `StreamError`
  # - Zero leaked off-GC buffers on early `#close` / cancellation (drains and
  #   releases all queued `RecordBatch`es and unblocks any waiting producer)
  #
  # ```
  # schema = Arrow::Schema.new([Arrow::Field.new("v", Arrow::DataType.int64)])
  # ctx = QueryFlow::TaskContext.new
  # stream = QueryFlow::ChannelBatchStream.spawn(schema, ctx) do |sender|
  #   sender.send(QueryFlow::Watermark::MAX)
  # end
  # batches = stream.collect_batches
  # batches.size # => 0
  # ```
  class ChannelBatchStream < RecordBatchStream
    # Returns the `Arrow::Schema` of batches emitted by this stream.
    getter schema : Arrow::Schema

    @channel : Channel(StreamMessage)
    @cancellation : CancellationToken
    @closed = Atomic(Bool).new(false)

    # Spawns a producer fiber on `context.execution_context` feeding this stream.
    #
    # Automatically emits `EndOfStream` on normal completion, forwards uncaught
    # exceptions as `StreamError`, and closes the channel on exit.
    #
    # Closing the stream cancels `cancellation`, by default a token of its own so
    # that the rest of the query keeps running. A producer that reads other
    # streams should run them in a `TaskContext#scoped` context and pass that
    # context's token, so they stop as well.
    def self.spawn(
      schema : Arrow::Schema,
      context : TaskContext,
      capacity : Int32 = context.channel_capacity,
      cancellation : CancellationToken = ScopedCancellationToken.new(context.cancellation),
      &producer : StreamSender -> Nil
    ) : ChannelBatchStream
      ch = Channel(StreamMessage).new(capacity)
      cancel = cancellation
      sender = StreamSender.new(ch, cancel)
      stream = new(schema, ch, cancel)

      context.execution_context.spawn do
        begin
          producer.call(sender)
          begin
            ch.send(EndOfStream.new) unless cancel.cancelled?
          rescue Channel::ClosedError
          end
        rescue ex
          begin
            ch.send(StreamError.new(ex))
          rescue Channel::ClosedError
          end
        ensure
          ch.close
        end
      end
      Workers.wake

      stream
    end

    # Creates a `ChannelBatchStream` reading from an existing `channel` with the
    # given `schema` and cooperative `cancellation` token.
    def initialize(
      @schema : Arrow::Schema,
      @channel : Channel(StreamMessage),
      @cancellation : CancellationToken = CancellationToken.new,
    )
    end

    # Pulls the next `StreamMessage` from the channel, waking worker fibers and
    # raising any upstream `StreamError` or cancellation error.
    def next_message : StreamMessage
      return EndOfStream.new if @closed.get

      msg = @channel.receive?
      Workers.wake
      if msg.nil?
        # The producer always sends `EndOfStream` unless it was cancelled, so
        # ending quietly here would pass off partial results as complete.
        @cancellation.check! unless @closed.get
        return EndOfStream.new
      end

      if msg.is_a?(StreamError)
        close
        raise msg.exception
      end

      if msg.is_a?(EndOfStream)
        @closed.set(true)
      end

      msg
    end

    # Closes the channel, cancels this stream's token, and drains/releases any
    # already-buffered `RecordBatch`es so no off-GC memory is leaked.
    def close : Nil
      prev = @closed.swap(true)
      return if prev

      @cancellation.cancel
      @channel.close
      while (queued = @channel.receive?)
        queued.release if queued.is_a?(Arrow::RecordBatch)
      end
    end
  end
end
