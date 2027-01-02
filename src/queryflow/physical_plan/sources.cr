require "./execution_plan"
require "./channel_stream"

module QueryFlow
  module Physical
    # Emits zero rows (or 1 empty-column row when `produce_one_row` is true),
    # followed by `Watermark::MAX` and `EndOfStream`.
    #
    # ```
    # schema = Arrow::Schema.new([Arrow::Field.new("x", Arrow::DataType.int64)])
    # exec = QueryFlow::Physical::EmptyExec.new(schema)
    # batches = exec.execute(0, QueryFlow::TaskContext.new).collect_batches
    # batches.empty? # => true
    # ```
    class EmptyExec < ExecutionPlan
      # Output schema declared by this empty source.
      getter schema : Arrow::Schema

      # Returns `true` when this operator yields a single 0-column row instead of 0 rows.
      getter? produce_one_row : Bool

      # Creates an `EmptyExec` with `schema` and optional single-row placeholder emission.
      def initialize(@schema : Arrow::Schema, @produce_one_row : Bool = false)
      end

      # Always returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns the exact row count (`1` if `#produce_one_row?`, otherwise `0`).
      def estimated_row_count : Int64?
        @produce_one_row ? 1_i64 : 0_i64
      end

      # Leaf operator: returns an empty array.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Returns a stream yielding zero rows (or one empty-column row) followed by
      # `Watermark::MAX` and `EndOfStream`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if @produce_one_row
          SingleRowStream.new(@schema)
        else
          EmptyStream.new(@schema)
        end
      end

      # Writes `"EmptyExec"` (or `"EmptyExec(produce_one_row=true)"`) to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, @produce_one_row ? "EmptyExec(produce_one_row=true)" : "EmptyExec")
      end

      # Stream yielding `Watermark::MAX` followed by `EndOfStream` without any batches.
      private class EmptyStream < RecordBatchStream
        # Output Arrow schema declared by this empty stream.
        getter schema : Arrow::Schema
        @state = 0

        # Creates an `EmptyStream` with the given `schema`.
        def initialize(@schema : Arrow::Schema)
        end

        # Emits `Watermark::MAX` on the first call and `EndOfStream` thereafter.
        def next_message : StreamMessage
          case @state
          when 0
            @state = 1
            Watermark::MAX
          else
            @state = 2
            EndOfStream.new
          end
        end

        # Marks the stream closed so subsequent `#next_message` calls return `EndOfStream`.
        def close : Nil
          @state = 2
        end
      end

      # Stream yielding a single 1-row empty-column batch, then `Watermark::MAX` and `EndOfStream`.
      private class SingleRowStream < RecordBatchStream
        # Output Arrow schema for the single emitted placeholder batch.
        getter schema : Arrow::Schema
        @state = 0

        # Creates a `SingleRowStream` with the given `schema`.
        def initialize(@schema : Arrow::Schema)
        end

        # Emits one 0-column batch with 1 row, then `Watermark::MAX`, then `EndOfStream`.
        def next_message : StreamMessage
          case @state
          when 0
            @state = 1
            Arrow::RecordBatch.new(@schema, [] of Arrow::ColumnArray, 1, nil)
          when 1
            @state = 2
            Watermark::MAX
          else
            @state = 3
            EndOfStream.new
          end
        end

        # Marks the stream closed so subsequent `#next_message` calls return `EndOfStream`.
        def close : Nil
          @state = 3
        end
      end
    end

    # Emits a single 0-column row (used for `SELECT` without `FROM`).
    #
    # ```
    # exec = QueryFlow::Physical::SingleRowExec.new
    # batches = exec.execute(0, QueryFlow::TaskContext.new).collect_batches
    # batches.first.row_count # => 1
    # batches.each(&.release)
    # ```
    class SingleRowExec < ExecutionPlan
      # Output schema (defaults to an empty 0-column `Arrow::Schema`).
      getter schema : Arrow::Schema

      # Creates a `SingleRowExec` with `schema`.
      def initialize(@schema : Arrow::Schema = Arrow::Schema.new([] of Arrow::Field))
      end

      # Always returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Always returns `1_i64` because this operator emits a single row.
      def estimated_row_count : Int64?
        1_i64
      end

      # Leaf operator: returns an empty array.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Returns a stream emitting a single 1-row batch, `Watermark::MAX`, and `EndOfStream`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        SingleRowStream.new(@schema)
      end

      # Writes `"SingleRowExec"` to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "SingleRowExec")
      end

      # Stream yielding a single 1-row batch, followed by `Watermark::MAX` and `EndOfStream`.
      private class SingleRowStream < RecordBatchStream
        # Output Arrow schema for the emitted single-row batch.
        getter schema : Arrow::Schema
        @state = 0

        # Creates a `SingleRowStream` with the given `schema`.
        def initialize(@schema : Arrow::Schema)
        end

        # Emits a single 1-row batch, then `Watermark::MAX`, then `EndOfStream`.
        def next_message : StreamMessage
          case @state
          when 0
            @state = 1
            Arrow::RecordBatch.new(@schema, [] of Arrow::ColumnArray, 1, nil)
          when 1
            @state = 2
            Watermark::MAX
          else
            @state = 3
            EndOfStream.new
          end
        end

        # Marks the stream closed so subsequent `#next_message` calls return `EndOfStream`.
        def close : Nil
          @state = 3
        end
      end
    end

    # Streams in-memory `RecordBatch`es with zero-copy projection, optional
    # fetch limit, and optional multi-partition sharding (`partitions > 1`),
    # terminating each partition with `Watermark::MAX` and `EndOfStream`.
    #
    # ```
    # exec = QueryFlow::Physical::MemorySourceExec.new(schema, batches, projection: [0])
    # out = exec.execute(0, QueryFlow::TaskContext.new).collect_batches
    # out.each(&.release)
    # ```
    class MemorySourceExec < ExecutionPlan
      # Projected output `Arrow::Schema` emitted by this source.
      getter schema : Arrow::Schema

      # Underlying in-memory `Arrow::RecordBatch`es scanned by this operator.
      getter batches : Array(Arrow::RecordBatch)

      # Optional zero-copy column index projection applied to each batch.
      getter projection : Array(Int32)?

      # Optional maximum row count emitted before terminating the stream.
      getter fetch : Int64?

      # Effective number of output partitions across which `#batches` are sharded.
      getter partitions : Int32

      @full_schema : Arrow::Schema
      @table_statistics : TableStatistics?

      # Creates a `MemorySourceExec` scanning `batches` conforming to `full_schema`,
      # with optional column `projection`, row `fetch` limit, `partitions` count,
      # and precomputed `table_statistics`.
      def initialize(
        full_schema : Arrow::Schema,
        @batches : Array(Arrow::RecordBatch),
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
        partitions : Int32 = 1,
        table_statistics : TableStatistics? = nil,
      )
        @full_schema = full_schema
        @table_statistics = table_statistics
        @schema = if proj = @projection
                    full_schema.project(proj)
                  else
                    full_schema
                  end
        # Never use > 1 partition when a global fetch limit is pushed down or fewer batches exist
        @partitions = if @fetch || @batches.size <= 1
                        1
                      else
                        Math.max(1, Math.min(partitions, @batches.size))
                      end
      end

      # Always returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns table statistics for this source, clamped by `#fetch` when set.
      # Uses precomputed statistics if provided, otherwise computes row and byte totals from `#batches`.
      def statistics : TableStatistics?
        if ts = @table_statistics
          if f = @fetch
            rc = ts.row_count.try { |r| Math.min(r, f) } || f
            TableStatistics.new(rc, ts.total_byte_size, ts.column_statistics)
          else
            ts
          end
        else
          total = @batches.sum(&.row_count.to_i64)
          rc = @fetch ? Math.min(total, @fetch.not_nil!) : total
          bytes = @batches.sum { |b| ColumnarSpillCodec.estimate_batch_bytes(b) }
          TableStatistics.new(rc, bytes)
        end
      end

      # Returns the total row count across `#batches`, capped by `#fetch` when set.
      def estimated_row_count : Int64?
        total = @batches.sum(&.row_count.to_i64)
        if f = @fetch
          Math.min(total, f)
        else
          total
        end
      end

      # Returns a re-partitioned copy of this source targeting `target_partitions`
      # when currently single-partition, unbounded by `#fetch`, and backed by multiple batches.
      def with_target_partitions(target_partitions : Int32) : ExecutionPlan
        if @partitions == 1 && @fetch.nil? && @batches.size > 1 && target_partitions > 1
          MemorySourceExec.new(
            @full_schema, @batches, @projection, @fetch,
            partitions: target_partitions, table_statistics: @table_statistics
          )
        else
          self
        end
      end

      # Returns `Partitioning::Unknown` with `#partitions` output partitions.
      def output_partitioning : Partitioning
        Partitioning::Unknown.new(@partitions)
      end

      # Leaf operator: returns an empty array.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Streams the batches assigned to `partition` (strided across `#partitions`),
      # applying `#projection`, `#fetch`, and scan-byte accounting via `context`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if partition < 0 || partition >= @partitions
          raise ArgumentError.new("MemorySourceExec partition #{partition} out of range 0...#{@partitions}")
        end
        shard = if @partitions == 1
                  @batches
                else
                  list = [] of Arrow::RecordBatch
                  idx = partition
                  while idx < @batches.size
                    list << @batches[idx]
                    idx += @partitions
                  end
                  list
                end
        MemoryStream.new(@schema, shard, @projection, @fetch, context)
      end

      # Writes a summary of batch count, partition count, projection, and fetch to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["MemorySourceExec: batches=#{@batches.size}"]
        parts << "partitions=#{@partitions}" if @partitions > 1
        if proj = @projection
          parts << "projection=[#{proj.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      # Stream yielding retained/projected in-memory batches for a single partition shard.
      private class MemoryStream < RecordBatchStream
        # Projected output Arrow schema emitted by this stream.
        getter schema : Arrow::Schema
        @batches : Array(Arrow::RecordBatch)
        @projection : Array(Int32)?
        @fetch : Int64?
        @context : TaskContext
        @cancellation : CancellationToken
        @index = 0
        @emitted = 0_i64
        @watermark_sent = false
        @closed = false

        # Creates a `MemoryStream` over `batches` with optional `projection` and `fetch` limit.
        def initialize(@schema, @batches, @projection, @fetch, @context)
          @cancellation = @context.cancellation
        end

        # Returns the next non-empty projected batch (sliced to respect `@fetch`),
        # followed by `Watermark::MAX` and `EndOfStream`.
        def next_message : StreamMessage
          return EndOfStream.new if @closed || @cancellation.cancelled?

          while @index < @batches.size
            if (f = @fetch) && @emitted >= f
              break
            end

            raw = @batches[@index]
            @index += 1
            next if raw.empty?

            batch = if proj = @projection
                      raw.project(proj)
                    else
                      raw.retain
                    end

            if f = @fetch
              remaining = (f - @emitted).to_i32
              if batch.row_count > remaining
                sliced = batch.slice(0, remaining)
                batch.release
                batch = sliced
              end
            end

            begin
              @context.record_scan_bytes!(ColumnarSpillCodec.estimate_batch_bytes(batch))
            rescue ex
              batch.release
              raise ex
            end

            @emitted += batch.row_count
            return batch
          end

          unless @watermark_sent
            @watermark_sent = true
            return Watermark::MAX
          end

          @closed = true
          EndOfStream.new
        end

        # Marks the stream closed so subsequent calls return `EndOfStream`.
        def close : Nil
          @closed = true
        end
      end
    end

    # Unbounded streaming source reading live `StreamMessage`s from a Crystal
    # `Channel(StreamMessage)` with zero-copy projection pushdown.
    #
    # ```
    # ch = Channel(QueryFlow::StreamMessage).new(4)
    # exec = QueryFlow::Physical::ChannelSourceExec.new(schema, ch, fetch: 100_i64)
    # exec.boundedness.bounded? # => true
    # ```
    class ChannelSourceExec < ExecutionPlan
      # Projected output `Arrow::Schema` emitted by this source.
      getter schema : Arrow::Schema

      # Live Crystal `Channel` supplying incoming `StreamMessage` values.
      getter channel : Channel(StreamMessage)

      # Optional zero-copy column index projection applied to incoming batches.
      getter projection : Array(Int32)?

      # Optional row limit; when set, bounds this source (`Boundedness::Bounded`).
      getter fetch : Int64?

      # Creates a `ChannelSourceExec` reading from `channel` with `full_schema`
      # and optional `projection` and `fetch` pushdown.
      def initialize(
        full_schema : Arrow::Schema,
        @channel : Channel(StreamMessage),
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
      )
        @schema = if proj = @projection
                    full_schema.project(proj)
                  else
                    full_schema
                  end
      end

      # Returns `Boundedness::Bounded` when `#fetch` is set, otherwise `Boundedness::Unbounded`.
      def boundedness : Boundedness
        @fetch ? Boundedness::Bounded : Boundedness::Unbounded
      end

      # Leaf operator: returns an empty array.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Returns a `RecordBatchStream` draining `#channel` for partition `0`.
      # Raises `ArgumentError` if `partition != 0`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("ChannelSourceExec only has 1 partition, got #{partition}") unless partition == 0
        ChannelInputStream.new(@schema, @channel, @projection, @fetch, context)
      end

      # Writes a summary of boundedness mode, projection, and fetch to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["ChannelSourceExec: mode=#{boundedness}"]
        if proj = @projection
          parts << "projection=[#{proj.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      # Stream receiving live `StreamMessage` values from a `Channel` with optional projection and fetch.
      private class ChannelInputStream < RecordBatchStream
        # Projected output Arrow schema emitted by this stream.
        getter schema : Arrow::Schema
        @channel : Channel(StreamMessage)
        @projection : Array(Int32)?
        @fetch : Int64?
        @context : TaskContext
        @cancellation : CancellationToken
        @emitted = 0_i64
        @closed = Atomic(Bool).new(false)

        # Creates a `ChannelInputStream` draining `channel` under `context`.
        def initialize(@schema, @channel, @projection, @fetch, @context)
          @cancellation = @context.cancellation
        end

        # Receives the next message from `@channel`, projecting and slicing batches as configured
        # and raising on `StreamError`.
        def next_message : StreamMessage
          return EndOfStream.new if @closed.get || @cancellation.cancelled?
          if (f = @fetch) && @emitted >= f
            close
            return EndOfStream.new
          end

          msg = @channel.receive?
          if msg.nil?
            @closed.set(true)
            return EndOfStream.new
          end

          case msg
          when StreamError
            close
            raise msg.exception
          when EndOfStream
            @closed.set(true)
            msg
          when Arrow::RecordBatch
            batch = if proj = @projection
                      projected = msg.project(proj)
                      msg.release
                      projected
                    else
                      msg
                    end

            if f = @fetch
              remaining = (f - @emitted).to_i32
              if batch.row_count > remaining
                sliced = batch.slice(0, remaining)
                batch.release
                batch = sliced
              end
            end

            begin
              @context.record_scan_bytes!(ColumnarSpillCodec.estimate_batch_bytes(batch))
            rescue ex
              batch.release
              close
              raise ex
            end

            @emitted += batch.row_count
            batch
          else
            # Watermark or CheckpointBarrier
            msg
          end
        end

        # Closes `@channel` idempotently and releases any queued `RecordBatch` messages.
        def close : Nil
          prev = @closed.swap(true)
          return if prev

          @channel.close
          while (queued = @channel.receive?)
            queued.release if queued.is_a?(Arrow::RecordBatch)
          end
        end
      end
    end
  end
end
