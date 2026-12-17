require "./execution_plan"
require "./channel_stream"

module Querious
  module Physical
    # Emits zero rows (or 1 empty-column row when `produce_one_row` is true),
    # followed by `Watermark::MAX` and `EndOfStream`.
    class EmptyExec < ExecutionPlan
      getter schema : Columnar::Schema
      getter? produce_one_row : Bool

      def initialize(@schema : Columnar::Schema, @produce_one_row : Bool = false)
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def estimated_row_count : Int64?
        @produce_one_row ? 1_i64 : 0_i64
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if @produce_one_row
          SingleRowStream.new(@schema)
        else
          EmptyStream.new(@schema)
        end
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, @produce_one_row ? "EmptyExec(produce_one_row=true)" : "EmptyExec")
      end

      private class EmptyStream < RecordBatchStream
        getter schema : Columnar::Schema
        @state = 0

        def initialize(@schema : Columnar::Schema)
        end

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

        def close : Nil
          @state = 2
        end
      end

      private class SingleRowStream < RecordBatchStream
        getter schema : Columnar::Schema
        @state = 0

        def initialize(@schema : Columnar::Schema)
        end

        def next_message : StreamMessage
          case @state
          when 0
            @state = 1
            Columnar::RecordBatch.new(@schema, [] of Columnar::ColumnArray, 1, nil)
          when 1
            @state = 2
            Watermark::MAX
          else
            @state = 3
            EndOfStream.new
          end
        end

        def close : Nil
          @state = 3
        end
      end
    end

    # Emits a single 0-column row (used for `SELECT` without `FROM`).
    class SingleRowExec < ExecutionPlan
      getter schema : Columnar::Schema

      def initialize(@schema : Columnar::Schema = Columnar::Schema.new([] of Columnar::Field))
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def estimated_row_count : Int64?
        1_i64
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        SingleRowStream.new(@schema)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "SingleRowExec")
      end

      private class SingleRowStream < RecordBatchStream
        getter schema : Columnar::Schema
        @state = 0

        def initialize(@schema : Columnar::Schema)
        end

        def next_message : StreamMessage
          case @state
          when 0
            @state = 1
            Columnar::RecordBatch.new(@schema, [] of Columnar::ColumnArray, 1, nil)
          when 1
            @state = 2
            Watermark::MAX
          else
            @state = 3
            EndOfStream.new
          end
        end

        def close : Nil
          @state = 3
        end
      end
    end

    # Streams in-memory `RecordBatch`es with zero-copy projection, optional
    # fetch limit, and optional multi-partition sharding (`partitions > 1`),
    # terminating each partition with `Watermark::MAX` and `EndOfStream`.
    class MemorySourceExec < ExecutionPlan
      getter schema : Columnar::Schema
      getter batches : Array(Columnar::RecordBatch)
      getter projection : Array(Int32)?
      getter fetch : Int64?
      getter partitions : Int32

      @full_schema : Columnar::Schema
      @table_statistics : TableStatistics?

      def initialize(
        full_schema : Columnar::Schema,
        @batches : Array(Columnar::RecordBatch),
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

      def boundedness : Boundedness
        Boundedness::Bounded
      end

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

      def estimated_row_count : Int64?
        total = @batches.sum(&.row_count.to_i64)
        if f = @fetch
          Math.min(total, f)
        else
          total
        end
      end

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

      def output_partitioning : Partitioning
        Partitioning::Unknown.new(@partitions)
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if partition < 0 || partition >= @partitions
          raise ArgumentError.new("MemorySourceExec partition #{partition} out of range 0...#{@partitions}")
        end
        shard = if @partitions == 1
                  @batches
                else
                  list = [] of Columnar::RecordBatch
                  idx = partition
                  while idx < @batches.size
                    list << @batches[idx]
                    idx += @partitions
                  end
                  list
                end
        MemoryStream.new(@schema, shard, @projection, @fetch, context)
      end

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

      private class MemoryStream < RecordBatchStream
        getter schema : Columnar::Schema
        @batches : Array(Columnar::RecordBatch)
        @projection : Array(Int32)?
        @fetch : Int64?
        @context : TaskContext
        @cancellation : CancellationToken
        @index = 0
        @emitted = 0_i64
        @watermark_sent = false
        @closed = false

        def initialize(@schema, @batches, @projection, @fetch, @context)
          @cancellation = @context.cancellation
        end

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

        def close : Nil
          @closed = true
        end
      end
    end

    # Unbounded streaming source reading live `StreamMessage`s from a Crystal
    # `Channel(StreamMessage)` with zero-copy projection pushdown.
    class ChannelSourceExec < ExecutionPlan
      getter schema : Columnar::Schema
      getter channel : Channel(StreamMessage)
      getter projection : Array(Int32)?
      getter fetch : Int64?

      def initialize(
        full_schema : Columnar::Schema,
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

      def boundedness : Boundedness
        @fetch ? Boundedness::Bounded : Boundedness::Unbounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("ChannelSourceExec only has 1 partition, got #{partition}") unless partition == 0
        ChannelInputStream.new(@schema, @channel, @projection, @fetch, context)
      end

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

      private class ChannelInputStream < RecordBatchStream
        getter schema : Columnar::Schema
        @channel : Channel(StreamMessage)
        @projection : Array(Int32)?
        @fetch : Int64?
        @context : TaskContext
        @cancellation : CancellationToken
        @emitted = 0_i64
        @closed = Atomic(Bool).new(false)

        def initialize(@schema, @channel, @projection, @fetch, @context)
          @cancellation = @context.cancellation
        end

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
          when Columnar::RecordBatch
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

        def close : Nil
          prev = @closed.swap(true)
          return if prev

          @cancellation.cancel
          @channel.close
          while (queued = @channel.receive?)
            queued.release if queued.is_a?(Columnar::RecordBatch)
          end
        end
      end
    end
  end
end
