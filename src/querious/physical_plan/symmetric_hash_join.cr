require "./execution_plan"
require "./channel_stream"
require "../expr/stateful_plans"
require "querious-columnar"

module Querious
  module Physical
    # Dual-sided Streaming Symmetric Hash Join for unbounded stream-to-stream
    # equi-joins with optional event-time `IntervalBound`.
    #
    # Semantics:
    # - Both `left` and `right` streams are consumed concurrently via reader fibers
    #   feeding a tagged `Channel`.
    # - Incoming batches on side A immediately insert into side A's off-GC hash
    #   index AND probe side B's hash index, emitting matches incrementally.
    # - When an `IntervalBound` (`right.ts + lower_ns <= left.ts <= right.ts + upper_ns`)
    #   is present, advancing watermarks automatically evict and release expired
    #   batches on both sides, keeping streaming memory bounded!
    class SymmetricHashJoinExec < ExecutionPlan
      getter left : ExecutionPlan
      getter right : ExecutionPlan
      getter left_key_indices : Array(Int32)
      getter right_key_indices : Array(Int32)
      getter interval : IntervalBound?
      getter left_time_index : Int32?
      getter right_time_index : Int32?
      getter schema : Columnar::Schema

      def initialize(
        @left : ExecutionPlan,
        @right : ExecutionPlan,
        @left_key_indices : Array(Int32),
        @right_key_indices : Array(Int32),
        @schema : Columnar::Schema,
        @interval : IntervalBound? = nil,
      )
        if iv = @interval
          @left_time_index = @left.schema.index_of(iv.left_time_col)
          @right_time_index = @right.schema.index_of(iv.right_time_col)
        else
          @left_time_index = nil
          @right_time_index = nil
        end
      end

      def boundedness : Boundedness
        if @left.boundedness.unbounded? || @right.boundedness.unbounded?
          Boundedness::Unbounded
        else
          Boundedness::Bounded
        end
      end

      def output_partitioning : Partitioning
        @left.output_partitioning
      end

      def required_input_distribution : Array(Distribution)
        # Both sides must be co-partitioned on join keys (or single partition)
        [Distribution::SinglePartition.new, Distribution::SinglePartition.new] of Distribution
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        SymmetricHashJoinExec.new(children[0], children[1], @left_key_indices, @right_key_indices, @schema, @interval)
      end

      def children : Array(ExecutionPlan)
        [@left, @right] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        left_stream = @left.execute(partition, context)
        right_stream = @right.execute(partition, context)
        spawn_symmetric_join(left_stream, right_stream, context)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        pairs = @left_key_indices.zip(@right_key_indices).map do |li, ri|
          "#{@left.schema[li].name}@#{li} = #{@right.schema[ri].name}@#{ri}"
        end
        parts = ["SymmetricHashJoinExec: on=[#{pairs.join(" AND ")}]"]
        if iv = @interval
          parts << iv.to_s
        end
        write_line(io, indent, parts.join(' '))
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end

      private struct SideEvent
        getter is_left : Bool
        getter message : StreamMessage

        def initialize(@is_left : Bool, @message : StreamMessage)
        end
      end

      private struct StoredBatch
        getter batch : Columnar::RecordBatch
        getter max_ts : Int64

        def initialize(@batch : Columnar::RecordBatch, @max_ts : Int64)
        end
      end

      private class SideState
        getter batches = {} of Int64 => StoredBatch
        getter table : Columnar::FlatGroupTable
        getter rows_by_group = [] of Array({Int64, Int32}) # {batch_id, row_idx}
        getter time_index : Int32?
        getter evicted_batches : Int64 = 0_i64

        @next_batch_id = 0_i64

        def initialize(@time_index : Int32?, pool : Columnar::MemoryPool)
          @table = Columnar::FlatGroupTable.new(64, pool: pool)
        end

        def insert_batch(
          batch : Columnar::RecordBatch,
          encoded : Columnar::EncodedRows,
          key_cols : Array(Columnar::ColumnArray),
        ) : Int64
          bid = @next_batch_id
          @next_batch_id += 1

          max_ts = if ti = @time_index
                     Columnar::Kernels.max(batch[ti].as(Columnar::Int64Array)) || Int64::MIN
                   else
                     Int64::MAX
                   end
          @batches[bid] = StoredBatch.new(batch.retain, max_ts)

          batch.row_count.times do |r|
            next if key_cols.any? { |c| c.null?(r) }

            ptr = encoded.row_ptr(r)
            len = encoded.row_len(r)
            h = Columnar::RowEncoder.hash_bytes(ptr, len)
            gid, inserted = @table.find_or_insert(ptr, len, h)
            if inserted
              @rows_by_group << [{bid, r}]
            else
              @rows_by_group[gid] << {bid, r}
            end
          end

          bid
        end

        # Evicts and immediately releases all stored batches whose `max_ts < cutoff`.
        def evict_before(cutoff : Int64) : Int32
          return 0 unless @time_index

          expired = Set(Int64).new
          @batches.each do |bid, sb|
            expired << bid if sb.max_ts < cutoff
          end
          return 0 if expired.empty?

          expired.each do |bid|
            if sb = @batches.delete(bid)
              sb.batch.release
              @evicted_batches += 1
            end
          end

          # Prune dead batch references from group row lists
          @rows_by_group.each do |list|
            list.reject! { |entry| expired.includes?(entry[0]) }
          end

          expired.size
        end

        def release : Nil
          @batches.each_value(&.batch.release)
          @batches.clear
          @table.release
          @rows_by_group.clear
        end
      end

      private def spawn_symmetric_join(
        left_stream : RecordBatchStream,
        right_stream : RecordBatchStream,
        context : TaskContext,
      ) : RecordBatchStream
        pool = context.memory_pool
        out_schema = @schema
        left_keys = @left_key_indices
        right_keys = @right_key_indices
        iv = @interval
        l_ti = @left_time_index
        r_ti = @right_time_index

        mux = Channel(SideEvent).new(context.channel_capacity * 2)

        # Spawn lightweight reader fibers for each side
        pump = ->(stream : RecordBatchStream, is_left : Bool) do
          context.execution_context.spawn do
            begin
              loop do
                msg = stream.next_message
                begin
                  mux.send(SideEvent.new(is_left, msg))
                rescue Channel::ClosedError
                  msg.release if msg.is_a?(Columnar::RecordBatch)
                  break
                end
                break if msg.is_a?(EndOfStream)
              end
            rescue ex
              begin
                mux.send(SideEvent.new(is_left, StreamError.new(ex)))
              rescue Channel::ClosedError
              end
            ensure
              stream.close
            end
          end
        end

        pump.call(left_stream, true)
        pump.call(right_stream, false)

        ChannelBatchStream.spawn(out_schema, context) do |sender|
          left_state = SideState.new(l_ti, pool)
          right_state = SideState.new(r_ti, pool)
          left_done = false
          right_done = false
          left_wm = Int64::MIN
          right_wm = Int64::MIN
          emitted_wm = Int64::MIN

          begin
            until left_done && right_done
              break if sender.cancelled?
              ev = mux.receive?
              break if ev.nil?

              msg = ev.message
              case msg
              when StreamError
                raise msg.exception
              when EndOfStream
                if ev.is_left
                  left_done = true
                  left_wm = Int64::MAX
                else
                  right_done = true
                  right_wm = Int64::MAX
                end
                if iv
                  evict_expired(left_state, right_state, left_wm, right_wm, iv)
                end
              when Watermark
                if ev.is_left
                  left_wm = Math.max(left_wm, msg.timestamp)
                else
                  right_wm = Math.max(right_wm, msg.timestamp)
                end
                if iv
                  evict_expired(left_state, right_state, left_wm, right_wm, iv)
                end
                joint = Math.min(left_wm, right_wm)
                if joint > emitted_wm
                  emitted_wm = joint
                  break unless sender.send(Watermark.new(joint))
                end
              when CheckpointBarrier
                # Forward barrier downstream
                break unless sender.send(msg)
              when Columnar::RecordBatch
                raw_batch = msg
                begin
                  next if raw_batch.empty?
                  dense = raw_batch.filtered? ? Columnar::Kernels.compact(raw_batch, pool) : raw_batch.retain
                  begin
                    if ev.is_left
                      joined = process_side(
                        dense, true, left_keys, left_state, right_state, l_ti, r_ti, iv, out_schema, pool
                      )
                    else
                      joined = process_side(
                        dense, false, right_keys, right_state, left_state, l_ti, r_ti, iv, out_schema, pool
                      )
                    end
                    if joined
                      break unless sender.send(joined)
                    end
                  ensure
                    dense.release
                  end
                ensure
                  raw_batch.release
                end
              end
            end
          ensure
            left_state.release
            right_state.release
            mux.close
            while (rem = mux.receive?)
              m = rem.message
              m.release if m.is_a?(Columnar::RecordBatch)
            end
            left_stream.close
            right_stream.close
          end
        end
      end

      private def evict_expired(
        left_state : SideState,
        right_state : SideState,
        left_wm : Int64,
        right_wm : Int64,
        iv : IntervalBound,
      ) : Nil
        # Constraint: right.ts + lower_ns <= left.ts <= right.ts + upper_ns
        # Left row expired when left.ts < right_wm + lower_ns
        if right_wm > Int64::MIN && right_wm < Int64::MAX
          cutoff_left = right_wm &+ iv.lower_ns
          left_state.evict_before(cutoff_left)
        elsif right_wm == Int64::MAX
          left_state.evict_before(Int64::MAX)
        end

        # Right row expired when right.ts < left_wm - upper_ns
        if left_wm > Int64::MIN && left_wm < Int64::MAX
          cutoff_right = left_wm &- iv.upper_ns
          right_state.evict_before(cutoff_right)
        elsif left_wm == Int64::MAX
          right_state.evict_before(Int64::MAX)
        end
      end

      # Inserts `batch` into `own_state` and probes `other_state`, emitting any matches.
      private def process_side(
        batch : Columnar::RecordBatch,
        is_left : Bool,
        own_keys : Array(Int32),
        own_state : SideState,
        other_state : SideState,
        left_ti : Int32?,
        right_ti : Int32?,
        iv : IntervalBound?,
        out_schema : Columnar::Schema,
        pool : Columnar::MemoryPool,
      ) : Columnar::RecordBatch?
        key_cols = own_keys.map { |idx| batch[idx] }
        encoded = Columnar::RowEncoder.encode(key_cols, batch.row_count, pool)

        begin
          own_state.insert_batch(batch, encoded, key_cols)
          return nil if other_state.table.empty?

          # Group matches by other_batch_id so we can gather with Kernels.take cleanly
          matches_by_other = {} of Int64 => {Array(Int32), Array(Int32)} # other_bid -> {own_rows, other_rows}

          own_ts_arr = if is_left
                         left_ti ? batch[left_ti].as(Columnar::Int64Array) : nil
                       else
                         right_ti ? batch[right_ti].as(Columnar::Int64Array) : nil
                       end

          batch.row_count.times do |own_r|
            next if key_cols.any? { |c| c.null?(own_r) }

            ptr = encoded.row_ptr(own_r)
            len = encoded.row_len(own_r)
            h = Columnar::RowEncoder.hash_bytes(ptr, len)

            if gid = other_state.table.find(ptr, len, h)
              own_ts = own_ts_arr ? (own_ts_arr.null?(own_r) ? nil : own_ts_arr.raw_value(own_r)) : 0_i64
              next if iv && own_ts.nil?

              other_state.rows_by_group[gid].each do |other_bid, other_r|
                other_sb = other_state.batches[other_bid]?
                next unless other_sb

                if bound = iv
                  other_ti = is_left ? right_ti.not_nil! : left_ti.not_nil!
                  other_ts_arr = other_sb.batch[other_ti].as(Columnar::Int64Array)
                  next if other_ts_arr.null?(other_r)
                  other_ts = other_ts_arr.raw_value(other_r)

                  l_ts = is_left ? own_ts.not_nil! : other_ts
                  r_ts = is_left ? other_ts : own_ts.not_nil!
                  diff = l_ts &- r_ts
                  next unless diff >= bound.lower_ns && diff <= bound.upper_ns
                end

                pair = matches_by_other[other_bid] ||= {[] of Int32, [] of Int32}
                pair[0] << own_r
                pair[1] << other_r
              end
            end
          end

          return nil if matches_by_other.empty?

          piece_batches = [] of Columnar::RecordBatch
          begin
            matches_by_other.each do |other_bid, pair|
              other_batch = other_state.batches[other_bid].batch
              own_rows, other_rows = pair
              l_batch = is_left ? batch : other_batch
              r_batch = is_left ? other_batch : batch
              l_rows = is_left ? own_rows : other_rows
              r_rows = is_left ? other_rows : own_rows

              cols = Array(Columnar::ColumnArray).new(out_schema.size)
              begin
                l_batch.columns.each { |c| cols << Columnar::Kernels.take_nullable(c, l_rows, pool) }
                r_batch.columns.each { |c| cols << Columnar::Kernels.take_nullable(c, r_rows, pool) }
                piece_batches << Columnar::RecordBatch.new(out_schema, cols, l_rows.size, nil)
              rescue ex
                cols.each(&.release)
                raise ex
              end
            end

            Columnar::Kernels.concat_batches(piece_batches, out_schema, pool)
          ensure
            piece_batches.each(&.release)
          end
        ensure
          encoded.release
        end
      end
    end
  end
end
