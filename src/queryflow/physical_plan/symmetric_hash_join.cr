require "./execution_plan"
require "./channel_stream"
require "../expr/stateful_plans"
require "queryflow-common"

module QueryFlow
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
    #
    # ```
    # bound = QueryFlow::IntervalBound.between("order_ts", "pay_ts", -5.minutes, 5.minutes)
    # out_schema = Arrow::Schema.new(orders_plan.schema.fields + payments_plan.schema.fields)
    # join = QueryFlow::Physical::SymmetricHashJoinExec.new(
    #   orders_plan,
    #   payments_plan,
    #   [0],
    #   [0],
    #   out_schema,
    #   interval: bound,
    # )
    # stream = join.execute(0, QueryFlow::TaskContext.new)
    # ```
    class SymmetricHashJoinExec < ExecutionPlan
      # Little-endian 4-byte magic header (`"SHJ1"`) written at the start of
      # serialized symmetric hash join checkpoint payloads.
      CHECKPOINT_MAGIC = 0x53484A31_u32 # "SHJ1"

      # Left streaming input plan.
      getter left : ExecutionPlan

      # Right streaming input plan.
      getter right : ExecutionPlan

      # Zero-based equi-join key column indices in `left.schema`.
      getter left_key_indices : Array(Int32)

      # Zero-based equi-join key column indices in `right.schema`.
      getter right_key_indices : Array(Int32)

      # Optional event-time interval bound driving watermark-based state eviction.
      getter interval : IntervalBound?

      # Resolved column index of `interval.left_time_col` in `left.schema`, if bounded.
      getter left_time_index : Int32?

      # Resolved column index of `interval.right_time_col` in `right.schema`, if bounded.
      getter right_time_index : Int32?

      # Output Arrow schema combining left and right columns.
      getter schema : Arrow::Schema

      # Optional state store used to persist and restore Chandy-Lamport checkpoints.
      getter state_store : StateStore?

      # Unique operator identifier used to namespace checkpoint keys in `state_store`.
      getter operator_id : String

      # Checkpoint epoch scheduled to restore when `#execute` starts, if any.
      getter restore_epoch : UInt64?

      # Creates a dual-sided streaming symmetric hash join between `left` and
      # `right` on `left_key_indices` = `right_key_indices`.
      #
      # When `interval` is given, resolves `left_time_index` and `right_time_index`
      # from the input schemas to enable watermark-driven state expiration.
      def initialize(
        @left : ExecutionPlan,
        @right : ExecutionPlan,
        @left_key_indices : Array(Int32),
        @right_key_indices : Array(Int32),
        @schema : Arrow::Schema,
        @interval : IntervalBound? = nil,
        @state_store : StateStore? = nil,
        @operator_id : String = "shj",
        @restore_epoch : UInt64? = nil,
      )
        if iv = @interval
          @left_time_index = @left.schema.index_of(iv.left_time_col)
          @right_time_index = @right.schema.index_of(iv.right_time_col)
        else
          @left_time_index = nil
          @right_time_index = nil
        end
      end

      # Returns the `StateStore` key for checkpoint `epoch` under `operator_id`.
      def checkpoint_key(epoch : UInt64) : String
        "#{@operator_id}/checkpoint/#{epoch}"
      end

      # Validates and schedules checkpoint restoration for `epoch` from `StateStore`.
      # Returns `true` if a valid checkpoint snapshot was found and verified, `false` otherwise.
      # When `#execute` runs, the operator automatically loads the restored buffers and
      # watermarks into its join state with zero `MemoryPool` leaks.
      #
      # ```
      # if join_exec.restore_from_checkpoint(42_u64, Arrow::MemoryPool.default)
      #   stream = join_exec.execute(0, context)
      # end
      # ```
      def restore_from_checkpoint(
        epoch : UInt64,
        pool : Arrow::MemoryPool,
        partition : Int32 = 0,
        state_store : StateStore? = nil,
      ) : Bool
        store = state_store || @state_store
        return false unless store
        payload = store.get(epoch, checkpoint_key(epoch), partition)
        return false unless payload && !payload.empty?

        # Validate payload integrity via a dry-run decode and immediately release buffers
        tmp_left = SideState.new(@left_time_index, pool)
        tmp_right = SideState.new(@right_time_index, pool)
        begin
          decode_checkpoint_payload(payload, tmp_left, tmp_right, pool)
        ensure
          tmp_left.release
          tmp_right.release
        end

        @state_store = store if @state_store.nil?
        @restore_epoch = epoch
        true
      end

      # Returns `Boundedness::Unbounded` if either input is unbounded,
      # otherwise `Boundedness::Bounded`.
      def boundedness : Boundedness
        if @left.boundedness.unbounded? || @right.boundedness.unbounded?
          Boundedness::Unbounded
        else
          Boundedness::Bounded
        end
      end

      # Returns the output partitioning inherited from `left`.
      def output_partitioning : Partitioning
        @left.output_partitioning
      end

      # Requires both inputs to deliver single-partition (or co-partitioned) streams.
      def required_input_distribution : Array(Distribution)
        # Both sides must be co-partitioned on join keys (or single partition)
        [Distribution::SinglePartition.new, Distribution::SinglePartition.new] of Distribution
      end

      # Rebuilds this operator with replacement `[left, right]` child plans while
      # preserving keys, schema, interval bound, state store, and checkpoint settings.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        SymmetricHashJoinExec.new(
          children[0],
          children[1],
          @left_key_indices,
          @right_key_indices,
          @schema,
          @interval,
          @state_store,
          @operator_id,
          @restore_epoch,
        )
      end

      # Returns the two-element child array `[left, right]`.
      def children : Array(ExecutionPlan)
        [@left, @right] of ExecutionPlan
      end

      # Executes the symmetric hash join for `partition` under `context`,
      # consuming both input streams concurrently and aligning checkpoint barriers.
      #
      # ```
      # stream = join_exec.execute(0, context)
      # stream.each_batch do |batch|
      #   batch.release
      # end
      # ```
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        left_stream = @left.execute(partition, context)
        right_stream = @right.execute(partition, context)
        spawn_symmetric_join(left_stream, right_stream, partition, context)
      end

      # Writes a human-readable plan description to `io` at the given `indent` depth.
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

      # Tagged stream message multiplexed from either the left or right input fiber.
      private struct SideEvent
        # Returns `true` when `#message` originated from the left input stream.
        getter is_left : Bool

        # Underlying `StreamMessage` received from the tagged input stream.
        getter message : StreamMessage

        # Creates a `SideEvent` tagging `message` with its originating side (`is_left`).
        def initialize(@is_left : Bool, @message : StreamMessage)
        end
      end

      # Retained input batch paired with its maximum event-time timestamp for eviction.
      private struct StoredBatch
        # Retained `Arrow::RecordBatch` held in join state.
        getter batch : Arrow::RecordBatch

        # Maximum event-time timestamp across rows in `#batch` (or `Int64::MAX` when unbounded).
        getter max_ts : Int64

        # Creates a `StoredBatch` wrapping `batch` and its maximum timestamp `max_ts`.
        def initialize(@batch : Arrow::RecordBatch, @max_ts : Int64)
        end
      end

      # Per-side off-GC hash index and retained batch store for one side of the symmetric hash join.
      private class SideState
        # Map of monotonic batch IDs to retained `StoredBatch` entries.
        getter batches = {} of Int64 => StoredBatch

        # Off-GC hash table mapping encoded join key bytes to group IDs.
        getter table : QueryFlow::FlatGroupTable

        # Per-group list of `{batch_id, row_idx}` locations matching each hash group.
        getter rows_by_group = [] of Array({Int64, Int32}) # {batch_id, row_idx}

        # Optional column index of the event-time column used for watermark eviction.
        getter time_index : Int32?

        # Running count of batches evicted due to watermark advancement.
        getter evicted_batches : Int64 = 0_i64

        @next_batch_id = 0_i64

        # Creates an empty `SideState` backed by `pool` with optional event-time column `time_index`.
        def initialize(@time_index : Int32?, pool : Arrow::MemoryPool)
          @table = QueryFlow::FlatGroupTable.new(64, pool: pool)
        end

        # Retains `batch`, indexes all non-null join keys from `encoded`, and returns its assigned batch ID.
        def insert_batch(
          batch : Arrow::RecordBatch,
          encoded : Arrow::EncodedRows,
          key_cols : Array(Arrow::ColumnArray),
        ) : Int64
          bid = @next_batch_id
          @next_batch_id += 1

          max_ts = if ti = @time_index
                     Arrow::Kernels.max(batch[ti].as(Arrow::Int64Array)) || Int64::MIN
                   else
                     Int64::MAX
                   end
          @batches[bid] = StoredBatch.new(batch.retain, max_ts)

          batch.row_count.times do |r|
            next if key_cols.any? { |c| c.null?(r) }

            ptr = encoded.row_ptr(r)
            len = encoded.row_len(r)
            h = Arrow::RowEncoder.hash_bytes(ptr, len)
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

        # Releases all retained batches, the off-GC hash table, and group row lists.
        def release : Nil
          @batches.each_value(&.batch.release)
          @batches.clear
          @table.release
          @rows_by_group.clear
        end
      end

      # Spawns concurrent reader fibers for `left_stream` and `right_stream` feeding
      # a multiplexed join fiber with Chandy-Lamport checkpoint barrier alignment.
      private def spawn_symmetric_join(
        left_stream : RecordBatchStream,
        right_stream : RecordBatchStream,
        partition : Int32,
        context : TaskContext,
      ) : RecordBatchStream
        pool = context.memory_pool
        out_schema = @schema
        left_keys = @left_key_indices
        right_keys = @right_key_indices
        iv = @interval
        l_ti = @left_time_index
        r_ti = @right_time_index
        store = @state_store || context.state_store
        restore_ep = @restore_epoch || context.restore_epoch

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
                  msg.release if msg.is_a?(Arrow::RecordBatch)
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

          # Two-input Chandy-Lamport barrier alignment state
          active_barrier_epoch : UInt64? = nil
          left_blocked = false
          right_blocked = false
          buffered_events = Deque(SideEvent).new
          work_queue = Deque(SideEvent).new

          begin
            # Auto-restore checkpointed state if requested
            if store && restore_ep
              if payload = store.get(restore_ep, checkpoint_key(restore_ep), partition)
                unless payload.empty?
                  left_wm, right_wm, emitted_wm = decode_checkpoint_payload(payload, left_state, right_state, pool)
                end
              end
            end

            until left_done && right_done
              break if sender.cancelled?
              ev = if !work_queue.empty?
                     work_queue.shift
                   else
                     mux.receive?
                   end
              break if ev.nil?

              msg = ev.message
              if msg.is_a?(StreamError)
                raise msg.exception
              end

              if msg.is_a?(CheckpointBarrier)
                if active_ep = active_barrier_epoch
                  if msg.epoch == active_ep
                    if ev.is_left
                      left_blocked = true
                    else
                      right_blocked = true
                    end
                  elsif msg.epoch > active_ep
                    # Newer barrier on an already-blocked side: defer for the next epoch
                    buffered_events << ev
                    next
                  else
                    # Stale barrier
                    next
                  end
                else
                  active_barrier_epoch = msg.epoch
                  left_blocked = ev.is_left || left_done
                  right_blocked = !ev.is_left || right_done
                end

                if left_blocked && right_blocked
                  ep = active_barrier_epoch.not_nil!
                  active_barrier_epoch = nil
                  left_blocked = false
                  right_blocked = false

                  if store
                    payload = encode_checkpoint_payload(left_state, right_state, left_wm, right_wm, emitted_wm, pool)
                    store.put(ep, checkpoint_key(ep), partition, payload)
                  end
                  break unless sender.send(CheckpointBarrier.new(ep))

                  # Replay buffered post-barrier messages in arrival order before reading further from mux
                  replayed = Deque(SideEvent).new(buffered_events.size + work_queue.size)
                  until buffered_events.empty?
                    replayed << buffered_events.shift
                  end
                  until work_queue.empty?
                    replayed << work_queue.shift
                  end
                  work_queue = replayed
                end
                next
              end

              # If this side is currently blocked waiting for barrier alignment, buffer its message
              if ev.is_left ? left_blocked : right_blocked
                buffered_events << ev
                next
              end

              # If a barrier is active on the OTHER side and THIS side ends before delivering it,
              # unblock alignment first so the barrier completes cleanly before processing EOS.
              if msg.is_a?(EndOfStream) && active_barrier_epoch
                buffered_events << ev
                if ev.is_left
                  left_blocked = true
                else
                  right_blocked = true
                end
                if left_blocked && right_blocked
                  ep = active_barrier_epoch.not_nil!
                  active_barrier_epoch = nil
                  left_blocked = false
                  right_blocked = false

                  if store
                    payload = encode_checkpoint_payload(left_state, right_state, left_wm, right_wm, emitted_wm, pool)
                    store.put(ep, checkpoint_key(ep), partition, payload)
                  end
                  break unless sender.send(CheckpointBarrier.new(ep))

                  replayed = Deque(SideEvent).new(buffered_events.size + work_queue.size)
                  until buffered_events.empty?
                    replayed << buffered_events.shift
                  end
                  until work_queue.empty?
                    replayed << work_queue.shift
                  end
                  work_queue = replayed
                end
                next
              end

              case msg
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
              when Arrow::RecordBatch
                raw_batch = msg
                begin
                  next if raw_batch.empty?
                  dense = raw_batch.filtered? ? Arrow::Kernels.compact(raw_batch, pool) : raw_batch.retain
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
            until work_queue.empty?
              m = work_queue.shift.message
              m.release if m.is_a?(Arrow::RecordBatch)
            end
            until buffered_events.empty?
              m = buffered_events.shift.message
              m.release if m.is_a?(Arrow::RecordBatch)
            end
            left_state.release
            right_state.release
            mux.close
            while (rem = mux.receive?)
              m = rem.message
              m.release if m.is_a?(Arrow::RecordBatch)
            end
            left_stream.close
            right_stream.close
          end
        end
      end

      # Serializes watermarks and all retained left/right batches into a binary checkpoint payload.
      private def encode_checkpoint_payload(
        left_state : SideState,
        right_state : SideState,
        left_wm : Int64,
        right_wm : Int64,
        emitted_wm : Int64,
        pool : Arrow::MemoryPool,
      ) : Bytes
        io = IO::Memory.new
        io.write_bytes(CHECKPOINT_MAGIC, IO::ByteFormat::LittleEndian)
        io.write_bytes(left_wm, IO::ByteFormat::LittleEndian)
        io.write_bytes(right_wm, IO::ByteFormat::LittleEndian)
        io.write_bytes(emitted_wm, IO::ByteFormat::LittleEndian)

        left_ids = left_state.batches.keys.sort!
        io.write_bytes(left_ids.size.to_i32, IO::ByteFormat::LittleEndian)
        left_ids.each do |bid|
          ColumnarSpillCodec.write_batch(io, left_state.batches[bid].batch, pool)
        end

        right_ids = right_state.batches.keys.sort!
        io.write_bytes(right_ids.size.to_i32, IO::ByteFormat::LittleEndian)
        right_ids.each do |bid|
          ColumnarSpillCodec.write_batch(io, right_state.batches[bid].batch, pool)
        end

        io.to_slice
      end

      # Deserializes a binary checkpoint payload into `left_state` and `right_state`,
      # returning the restored `{left_wm, right_wm, emitted_wm}` watermark tuple.
      private def decode_checkpoint_payload(
        payload : Bytes,
        left_state : SideState,
        right_state : SideState,
        pool : Arrow::MemoryPool,
      ) : {Int64, Int64, Int64}
        io = IO::Memory.new(payload, writable: false)
        magic = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
        unless magic == CHECKPOINT_MAGIC
          raise Error.new("Invalid SymmetricHashJoinExec checkpoint magic: 0x#{magic.to_s(16)}")
        end

        left_wm = io.read_bytes(Int64, IO::ByteFormat::LittleEndian)
        right_wm = io.read_bytes(Int64, IO::ByteFormat::LittleEndian)
        emitted_wm = io.read_bytes(Int64, IO::ByteFormat::LittleEndian)

        left_count = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
        left_count.times do
          batch = ColumnarSpillCodec.read_batch(io, @left.schema, pool)
          next unless batch
          begin
            next if batch.empty?
            key_cols = @left_key_indices.map { |idx| batch[idx] }
            encoded = Arrow::RowEncoder.encode(key_cols, batch.row_count, pool)
            begin
              left_state.insert_batch(batch, encoded, key_cols)
            ensure
              encoded.release
            end
          ensure
            batch.release
          end
        end

        right_count = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
        right_count.times do
          batch = ColumnarSpillCodec.read_batch(io, @right.schema, pool)
          next unless batch
          begin
            next if batch.empty?
            key_cols = @right_key_indices.map { |idx| batch[idx] }
            encoded = Arrow::RowEncoder.encode(key_cols, batch.row_count, pool)
            begin
              right_state.insert_batch(batch, encoded, key_cols)
            ensure
              encoded.release
            end
          ensure
            batch.release
          end
        end

        {left_wm, right_wm, emitted_wm}
      end

      # Evicts expired batches from both sides based on `left_wm`, `right_wm`, and `iv`.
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
        batch : Arrow::RecordBatch,
        is_left : Bool,
        own_keys : Array(Int32),
        own_state : SideState,
        other_state : SideState,
        left_ti : Int32?,
        right_ti : Int32?,
        iv : IntervalBound?,
        out_schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch?
        key_cols = own_keys.map { |idx| batch[idx] }
        encoded = Arrow::RowEncoder.encode(key_cols, batch.row_count, pool)

        begin
          own_state.insert_batch(batch, encoded, key_cols)
          return nil if other_state.table.empty?

          # Group matches by other_batch_id so we can gather with Kernels.take cleanly
          matches_by_other = {} of Int64 => {Array(Int32), Array(Int32)} # other_bid -> {own_rows, other_rows}

          own_ts_arr = if is_left
                         left_ti ? batch[left_ti].as(Arrow::Int64Array) : nil
                       else
                         right_ti ? batch[right_ti].as(Arrow::Int64Array) : nil
                       end

          batch.row_count.times do |own_r|
            next if key_cols.any? { |c| c.null?(own_r) }

            ptr = encoded.row_ptr(own_r)
            len = encoded.row_len(own_r)
            h = Arrow::RowEncoder.hash_bytes(ptr, len)

            if gid = other_state.table.find(ptr, len, h)
              own_ts = own_ts_arr ? (own_ts_arr.null?(own_r) ? nil : own_ts_arr.raw_value(own_r)) : 0_i64
              next if iv && own_ts.nil?

              other_state.rows_by_group[gid].each do |other_bid, other_r|
                other_sb = other_state.batches[other_bid]?
                next unless other_sb

                if bound = iv
                  other_ti = is_left ? right_ti.not_nil! : left_ti.not_nil!
                  other_ts_arr = other_sb.batch[other_ti].as(Arrow::Int64Array)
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

          piece_batches = [] of Arrow::RecordBatch
          begin
            matches_by_other.each do |other_bid, pair|
              other_batch = other_state.batches[other_bid].batch
              own_rows, other_rows = pair
              l_batch = is_left ? batch : other_batch
              r_batch = is_left ? other_batch : batch
              l_rows = is_left ? own_rows : other_rows
              r_rows = is_left ? other_rows : own_rows

              cols = Array(Arrow::ColumnArray).new(out_schema.size)
              begin
                l_batch.columns.each { |c| cols << Arrow::Kernels.take_nullable(c, l_rows, pool) }
                r_batch.columns.each { |c| cols << Arrow::Kernels.take_nullable(c, r_rows, pool) }
                piece_batches << Arrow::RecordBatch.new(out_schema, cols, l_rows.size, nil)
              rescue ex
                cols.each(&.release)
                raise ex
              end
            end

            Arrow::Kernels.concat_batches(piece_batches, out_schema, pool)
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
