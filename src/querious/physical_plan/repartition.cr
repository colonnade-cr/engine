require "sync"
require "wait_group"
require "./execution_plan"
require "./properties"
require "./channel_stream"
require "../execution/state_store"
require "querious-common"

module Querious
  module Physical
    # Multi-core parallel partitioning operator (`RoundRobin` or `Hash`).
    #
    # Spawns `M = input.output_partitions` reader fibers on `ExecutionContext::Parallel`
    # and routes rows into `N = partitioning.partition_count` bounded output channels,
    # tracking monotonic joint watermarks and broadcasting barriers across partitions.
    #
    # ```
    # repart = Querious::Physical::RepartitionExec.new(
    #   input_plan,
    #   Querious::Partitioning::RoundRobin.new(4),
    # )
    # repart.output_partitions # => 4
    # ```
    class RepartitionExec < ExecutionPlan
      # Upstream physical plan whose partitions are read and redistributed.
      getter input : ExecutionPlan

      # Output `Partitioning` scheme (`RoundRobin` or `Hash`) applied to rows.
      getter partitioning : Partitioning

      @hub_mutex = Sync::Mutex.new
      @hubs = {} of UInt64 => RepartitionHub

      # Creates a `RepartitionExec` redistributing `input` according to `partitioning`.
      def initialize(@input : ExecutionPlan, @partitioning : Partitioning)
      end

      # Returns `#input`'s output `Arrow::Schema`.
      def schema : Arrow::Schema
        @input.schema
      end

      # Mirrors `#input`'s `Boundedness`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns `#partitioning`.
      def output_partitioning : Partitioning
        @partitioning
      end

      # Returns `[#input]`.
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Rebuilds this operator with `children[0]` as its new input plan.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        RepartitionExec.new(children[0], @partitioning)
      end

      def with_preserve_dictionary(enabled : Bool = true) : ExecutionPlan
        if (hp = @partitioning.as?(Partitioning::Hash)) && !hp.exprs.all?(&.is_a?(PhysicalColumn))
          return self
        end
        new_input = @input.with_preserve_dictionary(enabled)
        new_input.same?(@input) ? self : RepartitionExec.new(new_input, @partitioning)
      end

      # Returns the `RecordBatchStream` for output `partition` (0-indexed).
      # Lazily initializes a shared per-`TaskContext` hub that fans input
      # partitions into all output channels.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        n = @partitioning.partition_count
        if partition < 0 || partition >= n
          raise IndexOutOfBoundsError.new("RepartitionExec partition #{partition} out of range 0...#{n}")
        end

        hub = @hub_mutex.synchronize do
          key = context.object_id
          existing = @hubs[key]?
          unless existing
            existing = RepartitionHub.new(@input, @partitioning, context)
            @hubs[key] = existing
          end
          if existing.claim_partition(partition)
            @hubs.delete(key)
          end
          existing
        end

        hub.stream_for(partition)
      end

      # Writes `"RepartitionExec: partitioning=<partitioning>"` and describes `#input`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "RepartitionExec: partitioning=#{@partitioning}")
        @input.describe(io, indent + 1)
      end

      # Coordinates M input fibers -> N output channels for a single query execution.
      private class RepartitionHub
        @input : ExecutionPlan
        @partitioning : Partitioning
        @context : TaskContext
        @out_channels : Array(Channel(StreamMessage))
        @streams : Array(ChannelBatchStream)
        @claimed = Atomic(Int32).new(0)
        @finished_inputs = Atomic(Int32).new(0)
        @rr_counter = Atomic(Int64).new(0_i64)
        @ctrl_mutex = Sync::Mutex.new
        @input_watermarks : Array(Int64)
        @emitted_wm : Int64 = Int64::MIN
        @barrier_counts = {} of UInt64 => Int32
        @started = false

        def initialize(@input, @partitioning, @context)
          n = @partitioning.partition_count
          m = @input.output_partitions
          cap = @context.channel_capacity
          cancel = @context.cancellation

          @out_channels = Array(Channel(StreamMessage)).new(n) { Channel(StreamMessage).new(cap) }
          @streams = Array(ChannelBatchStream).new(n) { |p| ChannelBatchStream.new(@input.schema, @out_channels[p], cancel) }
          @input_watermarks = Array(Int64).new(m, Int64::MIN)
        end

        def claim_partition(partition : Int32) : Bool
          unless @started
            @started = true
            start_input_fibers
          end
          prev = @claimed.add(1)
          prev + 1 == @partitioning.partition_count
        end

        def stream_for(partition : Int32) : ChannelBatchStream
          @streams[partition]
        end

        private def start_input_fibers : Nil
          m = @input.output_partitions
          m.times do |in_part|
            upstream = @input.execute(in_part, @context)
            @context.execution_context.spawn do
              pump_input(in_part, upstream, m)
            end
          end
        end

        private def pump_input(in_part : Int32, upstream : RecordBatchStream, total_inputs : Int32) : Nil
          pool = @context.memory_pool
          cancel = @context.cancellation

          begin
            loop do
              break if cancel.cancelled?
              msg = upstream.next_message
              case msg
              when EndOfStream
                on_input_watermark(in_part, Int64::MAX, suppress_if_max: false)
                break
              when StreamError
                broadcast_error(msg.exception)
                break
              when Watermark
                on_input_watermark(in_part, msg.timestamp, suppress_if_max: false)
              when CheckpointBarrier
                on_input_barrier(msg.epoch, total_inputs)
              when Arrow::RecordBatch
                begin
                  dispatch_batch(msg, pool, cancel) unless msg.empty?
                ensure
                  msg.release
                end
              end
            end
          rescue ex
            broadcast_error(ex)
          ensure
            upstream.close
            done = @finished_inputs.add(1) + 1
            if done == total_inputs
              @out_channels.each do |ch|
                begin
                  ch.send(EndOfStream.new) unless cancel.cancelled?
                rescue Channel::ClosedError
                end
                ch.close
              end
            end
          end
        end

        private def dispatch_batch(
          batch : Arrow::RecordBatch,
          pool : Arrow::MemoryPool,
          cancel : CancellationToken,
        ) : Nil
          case part = @partitioning
          when Partitioning::RoundRobin
            target = (@rr_counter.add(1) % part.partition_count).to_i32
            send_to_partition(target, batch.retain, cancel)
          when Partitioning::Hash
            hash_dispatch(batch, part.exprs, part.partition_count, pool, cancel)
          else
            send_to_partition(0, batch.retain, cancel)
          end
        end

        private def hash_dispatch(
          raw_batch : Arrow::RecordBatch,
          key_exprs : Array(PhysicalExpr),
          num_partitions : Int32,
          pool : Arrow::MemoryPool,
          cancel : CancellationToken,
        ) : Nil
          dense = raw_batch.filtered? ? Arrow::Kernels.compact(raw_batch, pool) : raw_batch.retain
          key_cols = Array(Arrow::ColumnArray).new(key_exprs.size)

          begin
            key_exprs.each do |ke|
              raw = ke.evaluate(dense, pool)
              if raw.is_a?(Arrow::ConstantArray)
                begin
                  key_cols << Querious.materialize_if_constant(raw, pool)
                ensure
                  raw.release
                end
              else
                key_cols << raw
              end
            end

            encoded = Arrow::RowEncoder.encode(key_cols, dense.row_count, pool)
            begin
              buckets = Array(Array(UInt32)).new(num_partitions) { [] of UInt32 }
              dense.row_count.times do |r|
                ptr = encoded.row_ptr(r)
                len = encoded.row_len(r)
                h = Arrow::RowEncoder.hash_bytes(ptr, len)
                p = (h % num_partitions.to_u64).to_i32
                buckets[p] << r.to_u32
              end

              num_partitions.times do |p|
                rows = buckets[p]
                next if rows.empty?
                break if cancel.cancelled?

                sel = Arrow::SelectionVector.from_indices(rows, pool: pool)
                begin
                  out_cols = Array(Arrow::ColumnArray).new(dense.columns.size)
                  out_ops : Arrow::Int8Array? = nil
                  out_batch = begin
                    dense.columns.each { |c| out_cols << Arrow::Kernels.take(c, sel, pool) }
                    out_ops = dense.ops.try { |o| Arrow::Kernels.take_primitive(o, sel, pool) }
                    Arrow::RecordBatch.new(dense.schema, out_cols, rows.size, nil, out_ops)
                  rescue ex
                    out_cols.each(&.release)
                    out_ops.try(&.release)
                    raise ex
                  end
                  send_to_partition(p, out_batch, cancel)
                ensure
                  sel.release
                end
              end
            ensure
              encoded.release
            end
          ensure
            key_cols.each(&.release)
            dense.release
          end
        end

        private def send_to_partition(p : Int32, msg : StreamMessage, cancel : CancellationToken) : Nil
          if cancel.cancelled?
            msg.release if msg.is_a?(Arrow::RecordBatch)
            return
          end
          begin
            @out_channels[p].send(msg)
          rescue Channel::ClosedError
            msg.release if msg.is_a?(Arrow::RecordBatch)
          end
        end

        private def on_input_watermark(in_part : Int32, ts : Int64, suppress_if_max : Bool) : Nil
          to_emit : Watermark? = nil
          @ctrl_mutex.synchronize do
            @input_watermarks[in_part] = Math.max(@input_watermarks[in_part], ts)
            joint = @input_watermarks.min
            if joint > @emitted_wm
              @emitted_wm = joint
              to_emit = Watermark.new(joint) unless suppress_if_max && joint == Int64::MAX
            end
          end

          if wm = to_emit
            @out_channels.each do |ch|
              begin
                ch.send(wm) unless @context.cancelled?
              rescue Channel::ClosedError
              end
            end
          end
        end

        private def on_input_barrier(epoch : UInt64, total_inputs : Int32) : Nil
          emit_barrier = false
          @ctrl_mutex.synchronize do
            cnt = (@barrier_counts[epoch]? || 0) + 1
            if cnt >= total_inputs
              @barrier_counts.delete(epoch)
              emit_barrier = true
            else
              @barrier_counts[epoch] = cnt
            end
          end

          if emit_barrier
            barrier = CheckpointBarrier.new(epoch)
            @out_channels.each do |ch|
              begin
                ch.send(barrier) unless @context.cancelled?
              rescue Channel::ClosedError
              end
            end
          end
        end

        private def broadcast_error(ex : Exception) : Nil
          err = StreamError.new(ex)
          @out_channels.each do |ch|
            begin
              ch.send(err)
            rescue Channel::ClosedError
            end
          end
        end
      end
    end

    # Merges `M` parallel input partitions concurrently into a single output
    # stream, maintaining monotonic `min(input_watermarks)` and Chandy-Lamport
    # `CheckpointBarrier` alignment via `BarrierAligner`.
    #
    # ```
    # merged = Querious::Physical::CoalescePartitionsExec.new(partitioned_plan)
    # merged.output_partitions # => 1
    # batches = merged.execute(0, Querious::TaskContext.new).collect_batches
    # batches.each(&.release)
    # ```
    class CoalescePartitionsExec < ExecutionPlan
      # Upstream multi-partition `ExecutionPlan` merged into a single stream.
      getter input : ExecutionPlan

      # Creates a `CoalescePartitionsExec` merging all partitions of `input`.
      def initialize(@input : ExecutionPlan)
      end

      # Returns `#input`'s output `Arrow::Schema`.
      def schema : Arrow::Schema
        @input.schema
      end

      # Mirrors `#input`'s `Boundedness`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Always returns `Partitioning::Unknown.new(1)`.
      def output_partitioning : Partitioning
        Partitioning::Unknown.new(1)
      end

      # Returns `[#input]`.
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Rebuilds this operator with `children[0]` as its new input plan.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        CoalescePartitionsExec.new(children[0])
      end

      def with_preserve_dictionary(enabled : Bool = true) : ExecutionPlan
        new_input = @input.with_preserve_dictionary(enabled)
        new_input.same?(@input) ? self : CoalescePartitionsExec.new(new_input)
      end

      # Executes all partitions of `#input` concurrently and merges their streams
      # into output partition `0`. Raises `ArgumentError` if `partition != 0`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("CoalescePartitionsExec only has 1 partition, got #{partition}") unless partition == 0
        m = @input.output_partitions
        return @input.execute(0, context) if m == 1

        streams = Array(RecordBatchStream).new(m)
        begin
          m.times { |p| streams << @input.execute(p, context) }
        rescue ex
          streams.each(&.close)
          raise ex
        end
        mux = Channel({Int32, StreamMessage}).new(context.channel_capacity * m)
        producer_done = WaitGroup.new(m)
        active_producers = Atomic(Int32).new(m)

        m.times do |p|
          s = streams[p]
          context.execution_context.spawn do
            begin
              loop do
                break if context.cancelled?
                msg = s.next_message
                begin
                  mux.send({p, msg})
                rescue Channel::ClosedError
                  msg.release if msg.is_a?(Arrow::RecordBatch)
                  break
                end
                break if msg.is_a?(EndOfStream)
              end
            rescue ex
              begin
                mux.send({p, StreamError.new(ex)})
              rescue Channel::ClosedError
              end
            ensure
              s.close
              if active_producers.sub(1) == 1
                mux.close
              end
              producer_done.done
            end
          end
        end

        ChannelBatchStream.spawn(@input.schema, context) do |sender|
          aligner = BarrierAligner.new(m)
          watermarks = Array(Int64).new(m, Int64::MIN)
          emitted_wm = Int64::MIN
          ended_count = 0

          begin
            while ended_count < m
              break if sender.cancelled?
              item = mux.receive?
              break if item.nil?
              part_idx, msg = item

              if msg.is_a?(StreamError)
                raise msg.exception
              end

              if msg.is_a?(EndOfStream)
                ended_count += 1
                watermarks[part_idx] = Int64::MAX
                aligner.process(part_idx, msg) do |ready_msg|
                  break unless sender.send(ready_msg)
                end
                joint = watermarks.min
                if joint > emitted_wm
                  emitted_wm = joint
                  break unless sender.send(Watermark.new(joint))
                end
                next
              end

              if msg.is_a?(Watermark)
                watermarks[part_idx] = Math.max(watermarks[part_idx], msg.timestamp)
                joint = watermarks.min
                if joint > emitted_wm
                  emitted_wm = joint
                  aligner.process(part_idx, Watermark.new(joint)) do |ready_msg|
                    break unless sender.send(ready_msg)
                  end
                end
                next
              end

              stopped = false
              aligner.process(part_idx, msg) do |ready_msg|
                unless sender.send(ready_msg)
                  stopped = true
                  break
                end
              end
              break if stopped
            end
          ensure
            aligner.release
            context.cancel if ended_count < m
            mux.close
            while (rem = mux.receive?)
              m_msg = rem[1]
              m_msg.release if m_msg.is_a?(Arrow::RecordBatch)
            end
            # Wait for all producer fibers to exit cleanly; each closes its own
            # stream in its `ensure` block so `close` never races `next_message`.
            producer_done.wait
          end
        end
      end

      # Writes `"CoalescePartitionsExec"` and recursively describes `#input`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "CoalescePartitionsExec")
        @input.describe(io, indent + 1)
      end
    end
  end
end
