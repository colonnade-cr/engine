require "sync"
require "./execution_plan"
require "../expr/stateful_plans"
require "querious-common"

module Querious
  module Physical
    # Streaming Build-Probe Hash Join operator.
    #
    # Builds an off-GC `FlatGroupTable` from the smaller bounded build side
    # (`right` by default, or `left` when `build_left` is true for `Inner` joins),
    # then streams probe batches one-by-one without concatenating the probe side.
    # Uses zero-copy single-key probing (bypassing `RowEncoder`) and zero-copy
    # probe column retention when every probe row matches 1:1 in order.
    #
    # ```
    # out_schema = Arrow::Schema.new(left_plan.schema.fields + right_plan.schema.fields)
    # join = Querious::Physical::HashJoinExec.new(
    #   left_plan,
    #   right_plan,
    #   [0],
    #   [0],
    #   Querious::JoinType::Inner,
    #   out_schema,
    # )
    # stream = join.execute(0, Querious::TaskContext.new)
    # ```
    class HashJoinExec < ExecutionPlan
      # Left input physical plan.
      getter left : ExecutionPlan

      # Right input physical plan.
      getter right : ExecutionPlan

      # Zero-based join key column indices in `left.schema`.
      getter left_key_indices : Array(Int32)

      # Zero-based join key column indices in `right.schema`.
      getter right_key_indices : Array(Int32)

      # Join semantics (`Inner`, `Left`, `Right`, `Full`, `LeftSemi`, `LeftAnti`).
      getter join_type : JoinType

      # Unprojected join output schema prior to applying `output_projection`.
      getter full_schema : Arrow::Schema

      # Effective output schema after applying any `output_projection`.
      getter schema : Arrow::Schema

      # Returns `true` when `left` is materialized as the build side and `right` is streamed as the probe side.
      getter? build_left : Bool

      # Returns `true` when dictionary-encoded string/binary columns should be preserved in output batches.
      getter? preserve_dictionary : Bool

      # Optional list of column indices into `full_schema` fused into join output materialization.
      getter output_projection : Array(Int32)?

      @build_mutex = Sync::Mutex.new
      @shared_builds = {} of UInt64 => SharedBuildCoordinator

      # Creates a build-probe hash join operator between `left` and `right` on
      # `left_key_indices` = `right_key_indices`.
      #
      # Raises `ArgumentError` if any index in `output_projection` is out of bounds.
      def initialize(
        @left : ExecutionPlan,
        @right : ExecutionPlan,
        @left_key_indices : Array(Int32),
        @right_key_indices : Array(Int32),
        @join_type : JoinType,
        @full_schema : Arrow::Schema,
        @build_left : Bool = false,
        @preserve_dictionary : Bool = false,
        @output_projection : Array(Int32)? = nil,
      )
        if proj = @output_projection
          max_idx = (@join_type.left_semi? || @join_type.left_anti?) ? @left.schema.size : (@left.schema.size + @right.schema.size)
          limit = Math.min(max_idx, @full_schema.size)
          proj.each do |idx|
            if idx < 0 || idx >= limit
              raise ArgumentError.new("HashJoinExec output_projection index #{idx} out of range 0...#{limit}")
            end
          end
          @schema = @full_schema.project(proj)
        else
          @schema = @full_schema
        end
      end

      # Returns the boundedness of the streaming probe side.
      def boundedness : Boundedness
        @build_left ? @right.boundedness : @left.boundedness
      end

      # Returns the output partitioning inherited from the probe side.
      def output_partitioning : Partitioning
        @build_left ? @right.output_partitioning : @left.output_partitioning
      end

      # Requires the build side to be collected into a single partition while
      # allowing the probe side to stream with unspecified partitioning.
      def required_input_distribution : Array(Distribution)
        if @build_left
          [Distribution::SinglePartition.new, Distribution::Unspecified.new] of Distribution
        else
          [Distribution::Unspecified.new, Distribution::SinglePartition.new] of Distribution
        end
      end

      # Rebuilds this join operator with replacement `[left, right]` children
      # while preserving keys, join type, schema, build side, dictionary mode,
      # and output projection.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        HashJoinExec.new(
          children[0],
          children[1],
          @left_key_indices,
          @right_key_indices,
          @join_type,
          @full_schema,
          @build_left,
          preserve_dictionary: @preserve_dictionary,
          output_projection: @output_projection
        )
      end

      # Enables or disables dictionary preservation on join outputs and safely
      # propagates the hint to the probe child when probe join keys are non-string.
      def with_preserve_dictionary(enabled : Bool = true) : ExecutionPlan
        # Only propagate preserve_dictionary to the probe child when probe join
        # keys are non-string/non-binary/non-dictionary (so probe keys never
        # arrive as DictionaryArray). The build child is kept plain because
        # HashJoinExec emits small build string/binary columns as zero-copy
        # DictionaryArrays directly.
        probe_plan = @build_left ? @right : @left
        probe_keys = @build_left ? @right_key_indices : @left_key_indices
        probe_keys_safe = probe_keys.all? do |ki|
          k = probe_plan.schema[ki].data_type.kind
          !k.utf8_view? && !k.binary_view? && !k.dictionary?
        end

        new_left = if !@build_left && probe_keys_safe
                     @left.with_preserve_dictionary(enabled)
                   else
                     @left
                   end
        new_right = if @build_left && probe_keys_safe
                      @right.with_preserve_dictionary(enabled)
                    else
                      @right
                    end

        if @preserve_dictionary == enabled && new_left.same?(@left) && new_right.same?(@right)
          return self
        end
        HashJoinExec.new(
          new_left,
          new_right,
          @left_key_indices,
          @right_key_indices,
          @join_type,
          @full_schema,
          @build_left,
          preserve_dictionary: enabled,
          output_projection: @output_projection
        )
      end

      # Returns the two-element child array `[left, right]`.
      def children : Array(ExecutionPlan)
        [@left, @right] of ExecutionPlan
      end

      # Executes the hash join for probe `partition` under `context`.
      #
      # When the probe side has multiple partitions and the build side has a
      # single partition, all probe partitions automatically share one coordinated
      # build-side hash table. Raises `ArgumentError` if `partition` is out of range.
      #
      # ```
      # stream = join_exec.execute(0, context)
      # batches = stream.collect_batches
      # batches.each(&.release)
      # ```
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        probe_plan = @build_left ? @right : @left
        build_plan = @build_left ? @left : @right
        probe_parts = probe_plan.output_partitions
        build_parts = build_plan.output_partitions

        if partition < 0 || partition >= probe_parts
          raise ArgumentError.new("HashJoinExec partition #{partition} out of range 0...#{probe_parts}")
        end

        if probe_parts > 1 && build_parts == 1
          coord = @build_mutex.synchronize do
            key = context.object_id
            c = @shared_builds[key] ||= SharedBuildCoordinator.new(
              build_plan,
              @build_left ? @left_key_indices : @right_key_indices,
              probe_plan.schema,
              @build_left ? @right_key_indices : @left_key_indices,
              @join_type,
              @build_left,
              probe_parts,
              context,
              -> { @build_mutex.synchronize { @shared_builds.delete(key); nil } }
            )
            c.register_attempt!
            c
          end

          begin
            probe_stream = probe_plan.execute(partition, context)
            stream = HashJoinStream.new(
              @build_left ? nil : probe_stream,
              @build_left ? probe_stream : nil,
              @left.schema,
              @right.schema,
              @left_key_indices,
              @right_key_indices,
              @join_type,
              @schema,
              context.memory_pool,
              @build_left,
              context.cancellation,
              context.disk_manager,
              context.spill_memory_budget,
              shared_build: coord,
              preserve_dictionary: @preserve_dictionary,
              output_projection: @output_projection
            )
            coord.register_started!
            stream
          rescue ex
            coord.abort_startup!
            raise ex
          end
        else
          build_part = build_parts == 1 ? 0 : partition
          left_stream = @build_left ? @left.execute(build_part, context) : @left.execute(partition, context)
          right_stream = begin
            @build_left ? @right.execute(partition, context) : @right.execute(build_part, context)
          rescue ex
            left_stream.close
            raise ex
          end
          HashJoinStream.new(
            left_stream,
            right_stream,
            @left.schema,
            @right.schema,
            @left_key_indices,
            @right_key_indices,
            @join_type,
            @schema,
            context.memory_pool,
            @build_left,
            context.cancellation,
            context.disk_manager,
            context.spill_memory_budget,
            preserve_dictionary: @preserve_dictionary,
            output_projection: @output_projection
          )
        end
      end

      # Writes a human-readable plan description to `io` at the given `indent` depth.
      def describe(io : IO, indent : Int32 = 0) : Nil
        pairs = @left_key_indices.zip(@right_key_indices).map do |li, ri|
          "#{@left.schema[li].name}@#{li} = #{@right.schema[ri].name}@#{ri}"
        end
        side = @build_left ? " build=left" : ""
        dict_flag = @preserve_dictionary ? " dict=preserve" : ""
        proj_flag = if proj = @output_projection
                      " proj=[#{proj.join(", ")}]"
                    else
                      ""
                    end
        write_line(io, indent, "HashJoinExec: type=#{@join_type}#{side}#{dict_flag}#{proj_flag} on=[#{pairs.join(" AND ")}]")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end

      # Direct-indexed O(1) join table for single integer equi-join keys whose
      # build-side value span `(max_key - min_key) <= 65_536`.
      # Replaces hashing + open-addressed probing with a single bounds check and
      # direct array load (`head[key - min_key]`), chaining duplicate build rows
      # through `next_row` in ascending build-row order.
      private class DenseIntJoinIndex
        MAX_SPAN = 65_536_u64

        getter min_key : UInt64
        getter span : UInt64
        getter head : Array(Int32)
        getter next_row : Array(Int32)
        getter? unique_keys : Bool

        def initialize(
          @min_key : UInt64,
          @span : UInt64,
          @head : Array(Int32),
          @next_row : Array(Int32),
          @unique_keys : Bool,
        )
        end

        @[AlwaysInline]
        def self.to_u64_key(v : Int64) : UInt64
          v.to_u64!
        end

        @[AlwaysInline]
        def self.to_u64_key(v : Int32) : UInt64
          v.to_i64.to_u64!
        end

        @[AlwaysInline]
        def self.to_u64_key(v : UInt64) : UInt64
          v
        end

        @[AlwaysInline]
        def self.to_u64_key(v : UInt32) : UInt64
          v.to_u64
        end

        def self.try_build(col : Arrow::ColumnArray, row_count : Int32) : DenseIntJoinIndex?
          return nil if row_count <= 0
          case col
          when Arrow::Int64Array  then try_build_typed(col, row_count)
          when Arrow::Int32Array  then try_build_typed(col, row_count)
          when Arrow::UInt64Array then try_build_typed(col, row_count)
          when Arrow::UInt32Array then try_build_typed(col, row_count)
          else                         nil
          end
        end

        private def self.try_build_typed(col : Arrow::PrimitiveArray(T), row_count : Int32) : DenseIntJoinIndex? forall T
          ptr = col.values_ptr
          has_nulls = col.null_count > 0
          has_any = false
          min_v = uninitialized T
          max_v = uninitialized T

          r = 0
          while r < row_count
            unless has_nulls && col.null?(r)
              v = ptr[r]
              if has_any
                min_v = v if v < min_v
                max_v = v if v > max_v
              else
                min_v = v
                max_v = v
                has_any = true
              end
            end
            r += 1
          end
          return nil unless has_any

          min_u = to_u64_key(min_v)
          max_u = to_u64_key(max_v)
          span = max_u &- min_u
          return nil if span > MAX_SPAN

          head = Array(Int32).new((span + 1).to_i32, -1)
          next_row = Array(Int32).new(row_count, -1)
          head_ptr = head.to_unsafe
          next_ptr = next_row.to_unsafe
          unique = true

          # Insert in reverse order so linked chains iterate build rows in ascending order.
          r = row_count - 1
          while r >= 0
            unless has_nulls && col.null?(r)
              slot = (to_u64_key(ptr[r]) &- min_u).to_i32
              prev = head_ptr[slot]
              unique = false if prev >= 0
              next_ptr[r] = prev
              head_ptr[slot] = r
            end
            r -= 1
          end

          new(min_u, span, head, next_row, unique)
        end
      end

      # L1-resident open-addressed flat hash table for single integer equi-join
      # keys when `build.row_count <= 256` and keys are too sparse for
      # `DenseIntJoinIndex` (e.g. hashed `resource_id : UInt32` or `metric_id : UInt64`).
      # Uses Fibonacci multiply-shift hashing with power-of-2 capacity `<= 1024`
      # and chains duplicate build rows in ascending build-row order via `next_row`.
      private class SmallIntJoinIndex
        MAX_ROWS     =                      256
        MAX_CAPACITY =                     1024
        FIB_MULT     = 11400714819323198485_u64

        getter keys : Array(UInt64)
        getter heads : Array(Int32)
        getter next_row : Array(Int32)
        getter mask : Int32
        getter shift : Int32
        getter? unique_keys : Bool

        def initialize(
          @keys : Array(UInt64),
          @heads : Array(Int32),
          @next_row : Array(Int32),
          @mask : Int32,
          @shift : Int32,
          @unique_keys : Bool,
        )
        end

        def capacity : Int32
          @heads.size
        end

        @[AlwaysInline]
        def find_head(k : UInt64) : Int32
          keys_ptr = @keys.to_unsafe
          heads_ptr = @heads.to_unsafe
          mask = @mask
          slot = ((k &* FIB_MULT) >> @shift).to_i32
          loop do
            h = heads_ptr[slot]
            return -1 if h < 0
            return h if keys_ptr[slot] == k
            slot = (slot + 1) & mask
          end
        end

        def self.try_build(col : Arrow::ColumnArray, row_count : Int32) : SmallIntJoinIndex?
          return nil if row_count <= 0 || row_count > MAX_ROWS
          case col
          when Arrow::Int64Array  then try_build_typed(col, row_count)
          when Arrow::Int32Array  then try_build_typed(col, row_count)
          when Arrow::UInt64Array then try_build_typed(col, row_count)
          when Arrow::UInt32Array then try_build_typed(col, row_count)
          else                         nil
          end
        end

        private def self.try_build_typed(col : Arrow::PrimitiveArray(T), row_count : Int32) : SmallIntJoinIndex? forall T
          ptr = col.values_ptr
          has_nulls = col.null_count > 0
          non_null_count = row_count - col.null_count
          return nil if non_null_count <= 0

          # Target <= 25% load factor (<= 50% at 256 rows -> 512/1024 slots, <= 12 KiB in L1)
          cap = 16
          bits = 4
          target = Math.min(MAX_CAPACITY, non_null_count * 4)
          while cap < target && cap < MAX_CAPACITY
            cap <<= 1
            bits += 1
          end
          shift = 64 - bits
          mask = cap - 1

          keys = Array(UInt64).new(cap, 0_u64)
          heads = Array(Int32).new(cap, -1)
          next_row = Array(Int32).new(row_count, -1)
          keys_ptr = keys.to_unsafe
          heads_ptr = heads.to_unsafe
          next_ptr = next_row.to_unsafe
          unique = true

          # Insert in reverse order so duplicate chains iterate in ascending build-row order.
          r = row_count - 1
          while r >= 0
            unless has_nulls && col.null?(r)
              k = DenseIntJoinIndex.to_u64_key(ptr[r])
              slot = ((k &* FIB_MULT) >> shift).to_i32
              loop do
                h = heads_ptr[slot]
                if h < 0
                  keys_ptr[slot] = k
                  heads_ptr[slot] = r
                  break
                elsif keys_ptr[slot] == k
                  unique = false
                  next_ptr[r] = h
                  heads_ptr[slot] = r
                  break
                end
                slot = (slot + 1) & mask
              end
            end
            r -= 1
          end

          new(keys, heads, next_row, mask, shift, unique)
        end
      end

      # Coordinates a single-partition build side shared safely across `P > 1`
      # probe partitions. Executes `build_plan.execute(0, context)` exactly ONCE
      # under `@build_mutex`, exposes the read-only hash table & retained build
      # batch to all probe partitions, and deterministically releases all build
      # resources when the final probe partition finishes or closes.
      private class SharedBuildCoordinator
        getter build_batch : Arrow::RecordBatch? = nil
        getter table : Querious::FlatGroupTable? = nil
        getter dense_index : DenseIntJoinIndex? = nil
        getter small_index : SmallIntJoinIndex? = nil
        getter build_rows_by_group = [] of Array(Int32)
        getter single_build_rows = [] of UInt32
        getter? unique_build_keys = true
        getter? spilled_mode = false
        getter build_part_spills : Array(Array(SpillFile))
        getter right_matched : Array(Bool)? = nil

        @build_plan : ExecutionPlan
        @build_keys : Array(Int32)
        @join_type : JoinType
        @build_left : Bool
        @context : TaskContext
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @disk : DiskManager?
        @spill_budget : Int64?
        @on_cleanup : Proc(Nil)
        @single_raw_key : Bool = false
        @reservation : Arrow::MemoryReservation

        @build_mutex = Sync::Mutex.new
        @matched_mutex = Sync::Mutex.new
        @state_mutex = Sync::Mutex.new
        @built = false
        @build_error : Exception? = nil
        @total_partitions : Int32
        @in_flight_starts : Int32 = 0
        @started_streams : Int32 = 0
        @finished_streams : Int32 = 0
        @startup_failed : Bool = false
        @released = Atomic(Bool).new(false)

        def initialize(
          @build_plan,
          @build_keys,
          probe_schema : Arrow::Schema,
          probe_keys : Array(Int32),
          @join_type,
          @build_left,
          total_probe_partitions : Int32,
          @context,
          @on_cleanup,
        )
          @pool = @context.memory_pool
          @cancellation = @context.cancellation
          @disk = @context.disk_manager
          @spill_budget = @context.spill_memory_budget
          @reservation = Arrow::MemoryReservation.new(@pool)
          @total_partitions = total_probe_partitions
          @build_part_spills = Array(Array(SpillFile)).new(HashJoinStream::SPILL_PARTITIONS) { [] of SpillFile }

          if @build_keys.size == 1 && probe_keys.size == 1
            bt = @build_plan.schema[@build_keys[0]].data_type
            pt = probe_schema[probe_keys[0]].data_type
            @single_raw_key = (bt.kind == pt.kind) && HashJoinStream.raw_key_supported?(bt)
          end
        end

        def register_attempt! : Nil
          @state_mutex.synchronize do
            @in_flight_starts += 1
          end
        end

        def register_started! : Nil
          @state_mutex.synchronize do
            @in_flight_starts -= 1
            @started_streams += 1
          end
        end

        def abort_startup! : Nil
          should_release = @state_mutex.synchronize do
            @in_flight_starts -= 1
            @startup_failed = true
            @in_flight_starts == 0 && @finished_streams == @started_streams
          end
          release_all! if should_release
        end

        def ensure_built! : Nil
          @build_mutex.synchronize do
            if err = @build_error
              raise err
            end
            return if @built
            @built = true
            begin
              build_once!
            rescue ex
              @build_error = ex
              release_build_resources!
              raise ex
            end
          end
        end

        def mark_right_matched(build_indices : Array(Int32)) : Nil
          return unless rm = @right_matched
          @matched_mutex.synchronize do
            build_indices.each do |br|
              rm[br] = true if br >= 0
            end
          end
        end

        def finish_partition(emit_unmatched : Bool, &block : Arrow::RecordBatch, Array(Bool) -> Nil) : Nil
          is_normal_last = false
          should_release = false
          @state_mutex.synchronize do
            @finished_streams += 1
            if !@startup_failed && @finished_streams == @total_partitions
              is_normal_last = true
              should_release = true
            elsif @startup_failed && @in_flight_starts == 0 && @finished_streams == @started_streams
              should_release = true
            end
          end

          if should_release
            begin
              if is_normal_last && emit_unmatched && (bb = @build_batch) && (rm = @right_matched)
                yield bb, rm
              end
            ensure
              release_all!
            end
          end
        end

        def finalize : Nil
          # Never acquire any mutex (including HashJoinExec#@build_mutex via @on_cleanup)
          # inside a GC finalizer to avoid deadlocking the GC thread.
          return if @released.swap(true)
          release_build_resources!
        end

        private def build_once! : Nil
          bstream = @build_plan.execute(0, @context)
          chunks = [] of Arrow::RecordBatch
          build_bytes = 0_i64
          budget = @spill_budget
          # Multi-partition Grace spill is supported for joins that do not need
          # cross-partition unmatched-right tracking.
          allow_spill = !@disk.nil? && !budget.nil? && !(!@build_left && (@join_type.right? || @join_type.full?))

          begin
            bstream.each_batch do |b|
              @cancellation.check!
              if b.empty?
                b.release
                next
              end

              if @spilled_mode
                begin
                  HashJoinStream.partition_batch_to_disk(b, @build_keys, @build_part_spills, @disk.not_nil!, @pool)
                ensure
                  b.release
                end
                next
              end

              chunks << b
              build_bytes += ColumnarSpillCodec.estimate_batch_bytes(b)

              if allow_spill && build_bytes >= budget.not_nil!
                @spilled_mode = true
                chunks.each { |cb| HashJoinStream.partition_batch_to_disk(cb, @build_keys, @build_part_spills, @disk.not_nil!, @pool) }
                chunks.each(&.release)
                chunks.clear
                build_bytes = 0_i64
              end
            end

            return if @spilled_mode
            return if chunks.empty?

            dense = if chunks.size == 1 && !chunks[0].filtered?
                      chunks[0].retain
                    else
                      Arrow::Kernels.concat_batches(chunks, bstream.schema, @pool)
                    end
            build_index_from_batch!(dense)
          ensure
            chunks.each(&.release)
            bstream.close
          end
        end

        private def build_index_from_batch!(dense : Arrow::RecordBatch) : Nil
          @build_batch = dense
          if !@build_left && (@join_type.right? || @join_type.full?)
            @right_matched = Array(Bool).new(dense.row_count, false)
          end

          if @single_raw_key && (dense_idx = DenseIntJoinIndex.try_build(dense[@build_keys[0]], dense.row_count))
            meta_bytes = ((dense_idx.span + 1).to_i64 + dense.row_count.to_i64) * sizeof(Int32)
            @reservation.grow(meta_bytes) if meta_bytes > 0
            @dense_index = dense_idx
            @unique_build_keys = dense_idx.unique_keys?
            @table = nil
            return
          end

          if @single_raw_key && (small_idx = SmallIntJoinIndex.try_build(dense[@build_keys[0]], dense.row_count))
            meta_bytes = small_idx.capacity.to_i64 * (sizeof(UInt64) + sizeof(Int32)) + dense.row_count.to_i64 * sizeof(Int32)
            @reservation.grow(meta_bytes) if meta_bytes > 0
            @small_index = small_idx
            @unique_build_keys = small_idx.unique_keys?
            @table = nil
            return
          end

          meta_bytes = dense.row_count.to_i64 * 16_i64
          @reservation.grow(meta_bytes) if meta_bytes > 0

          tbl = Querious::FlatGroupTable.new(Math.max(64, dense.row_count * 2), pool: @pool)
          @table = tbl

          if @single_raw_key
            build_single_raw(dense[@build_keys[0]], dense.row_count, tbl)
          else
            key_cols = @build_keys.map { |idx| dense[idx] }
            encoded = Arrow::RowEncoder.encode(key_cols, dense.row_count, @pool)
            begin
              dense.row_count.times do |r|
                next if key_cols.any? { |c| c.null?(r) }
                ptr = encoded.row_ptr(r)
                len = encoded.row_len(r)
                h = Arrow::RowEncoder.hash_bytes(ptr, len)
                gid, inserted = tbl.find_or_insert(ptr, len, h)
                record_build_row(gid, inserted, r)
              end
            ensure
              encoded.release
            end
          end
        end

        private def build_single_raw(col : Arrow::ColumnArray, row_count : Int32, tbl : Querious::FlatGroupTable) : Nil
          has_nulls = col.null_count > 0
          case col
          when Arrow::Utf8ViewArray
            row_count.times do |r|
              next if has_nulls && col.null?(r)
              raw = col.raw_bytes(r)
              h = Arrow::RowEncoder.hash_bytes(raw.to_unsafe, raw.size)
              gid, inserted = tbl.find_or_insert(raw.to_unsafe, raw.size, h)
              record_build_row(gid, inserted, r)
            end
          when Arrow::Int64Array  then insert_prim_keys(col, row_count, tbl, has_nulls)
          when Arrow::UInt64Array then insert_prim_keys(col, row_count, tbl, has_nulls)
          when Arrow::Int32Array  then insert_prim_keys(col, row_count, tbl, has_nulls)
          when Arrow::UInt32Array then insert_prim_keys(col, row_count, tbl, has_nulls)
          end
        end

        private def insert_prim_keys(col : Arrow::PrimitiveArray(T), row_count : Int32, tbl : Querious::FlatGroupTable, has_nulls : Bool) : Nil forall T
          ptr = col.values_ptr
          row_count.times do |r|
            next if has_nulls && col.null?(r)
            p = (ptr + r).as(Pointer(UInt8))
            h = HashJoinStream.hash_prim(ptr[r])
            gid, inserted = tbl.find_or_insert(p, sizeof(T), h)
            record_build_row(gid, inserted, r)
          end
        end

        @[AlwaysInline]
        private def record_build_row(gid : Int32, inserted : Bool, row : Int32) : Nil
          if inserted
            @build_rows_by_group << [row]
            @single_build_rows << row.to_u32
          else
            @unique_build_keys = false
            @build_rows_by_group[gid] << row
          end
        end

        private def release_build_resources! : Nil
          @build_batch.try(&.release)
          @build_batch = nil
          @table.try(&.release)
          @table = nil
          @dense_index = nil
          @small_index = nil
          @build_rows_by_group.clear
          @single_build_rows.clear
          @unique_build_keys = true
          @right_matched = nil
          @reservation.release
          if disk = @disk
            @build_part_spills.each do |list|
              list.each { |sf| disk.delete_spill(sf) }
              list.clear
            end
          end
        end

        private def release_all! : Nil
          return if @released.swap(true)
          release_build_resources!
          @on_cleanup.call
        end
      end

      private class HashJoinStream < RecordBatchStream
        getter schema : Arrow::Schema

        SPILL_PARTITIONS = 8

        @left_stream : RecordBatchStream?
        @right_stream : RecordBatchStream?
        @left_schema : Arrow::Schema
        @right_schema : Arrow::Schema
        @left_keys : Array(Int32)
        @right_keys : Array(Int32)
        @join_type : JoinType
        @pool : Arrow::MemoryPool
        @build_left : Bool
        @cancellation : CancellationToken
        @disk : DiskManager?
        @spill_budget : Int64?
        @shared_build : SharedBuildCoordinator?
        @preserve_dictionary : Bool
        @output_projection : Array(Int32)?
        @out_is_build : Array(Bool)
        @out_col_idx : Array(Int32)
        @has_projected_build_cols : Bool
        @shared_released = Atomic(Bool).new(false)
        @reservation : Arrow::MemoryReservation
        @single_raw_key : Bool = false

        @built = false
        @spilled_mode = false
        @grace_part_idx = 0
        @build_part_spills = Array(Array(SpillFile)).new(SPILL_PARTITIONS) { [] of SpillFile }
        @probe_part_spills = Array(Array(SpillFile)).new(SPILL_PARTITIONS) { [] of SpillFile }
        @closed = Atomic(Bool).new(false)
        @build_batch : Arrow::RecordBatch? = nil
        @table : Querious::FlatGroupTable? = nil
        @dense_index : DenseIntJoinIndex? = nil
        @small_index : SmallIntJoinIndex? = nil
        @build_rows_by_group = [] of Array(Int32)
        @single_build_rows = [] of UInt32
        @unique_build_keys = true
        @right_matched : Array(Bool)? = nil
        @ready = Deque(StreamMessage).new

        def initialize(
          @left_stream,
          @right_stream,
          @left_schema,
          @right_schema,
          @left_keys,
          @right_keys,
          @join_type,
          @schema,
          @pool,
          @build_left = false,
          @cancellation = CancellationToken.new,
          @disk = nil,
          @spill_budget = nil,
          @shared_build = nil,
          @preserve_dictionary = false,
          @output_projection = nil,
        )
          @reservation = Arrow::MemoryReservation.new(@pool)
          if @left_keys.size == 1 && @right_keys.size == 1
            lt = @left_schema[@left_keys[0]].data_type
            rt = @right_schema[@right_keys[0]].data_type
            @single_raw_key = (lt.kind == rt.kind) && HashJoinStream.raw_key_supported?(lt)
          end

          left_width = @left_schema.size
          if proj = @output_projection
            @out_is_build = Array(Bool).new(proj.size)
            @out_col_idx = Array(Int32).new(proj.size)
            proj.each do |out_idx|
              if out_idx < left_width
                @out_is_build << @build_left
                @out_col_idx << out_idx
              else
                @out_is_build << !@build_left
                @out_col_idx << (out_idx - left_width)
              end
            end
          else
            total = (@join_type.left_semi? || @join_type.left_anti?) ? left_width : (left_width + @right_schema.size)
            @out_is_build = Array(Bool).new(total)
            @out_col_idx = Array(Int32).new(total)
            left_width.times do |li|
              @out_is_build << @build_left
              @out_col_idx << li
            end
            unless @join_type.left_semi? || @join_type.left_anti?
              @right_schema.size.times do |ri|
                @out_is_build << !@build_left
                @out_col_idx << ri
              end
            end
          end
          @has_projected_build_cols = @out_is_build.any?
        end

        def self.raw_key_supported?(dt : Arrow::DataType) : Bool
          case dt.kind
          when .utf8_view?, .int64?, .uint64?, .int32?, .uint32?, .timestamp?, .duration?, .date32?
            true
          else
            false
          end
        end

        @[AlwaysInline]
        def self.hash_prim(v : T) : UInt64 forall T
          h = v.to_u64! ^ 0x9e3779b97f4a7c15_u64
          h ^= h >> 30
          h &*= 0xbf58476d1ce4e5b9_u64
          h ^= h >> 27
          h &*= 0x94d049bb133111eb_u64
          h ^ (h >> 31)
        end

        def self.partition_batch_to_disk(
          raw_batch : Arrow::RecordBatch,
          key_indices : Array(Int32),
          dest_spills : Array(Array(SpillFile)),
          disk : DiskManager,
          pool : Arrow::MemoryPool,
          expected_schema : Arrow::Schema? = nil,
        ) : Nil
          dense = raw_batch.filtered? ? Arrow::Kernels.compact(raw_batch, pool) : raw_batch.retain
          begin
            key_cols = key_indices.map { |idx| dense[idx] }
            encoded = Arrow::RowEncoder.encode(key_cols, dense.row_count, pool)
            buckets = Array(Array(UInt32)).new(SPILL_PARTITIONS) { [] of UInt32 }
            begin
              dense.row_count.times do |r|
                if key_cols.any? { |c| c.null?(r) }
                  buckets[0] << r.to_u32
                else
                  h = Arrow::RowEncoder.hash_bytes(encoded.row_ptr(r), encoded.row_len(r))
                  buckets[(h % SPILL_PARTITIONS.to_u64).to_i32] << r.to_u32
                end
              end
            ensure
              encoded.release
            end

            target_schema = expected_schema || dense.schema
            SPILL_PARTITIONS.times do |p|
              rows = buckets[p]
              next if rows.empty?
              sel = Arrow::SelectionVector.from_indices(rows, pool: pool)
              begin
                cols = Array(Arrow::ColumnArray).new(dense.columns.size)
                begin
                  dense.columns.each_with_index do |c, ci|
                    taken = Arrow::Kernels.take(c, sel, pool)
                    if expected_schema &&
                       taken.is_a?(Arrow::DictionaryArray) &&
                       !target_schema[ci].data_type.kind.dictionary? &&
                       taken.values.is_a?(Arrow::Utf8ViewArray)
                      begin
                        cols << taken.decode_utf8(pool)
                      ensure
                        taken.release
                      end
                    else
                      cols << taken
                    end
                  end
                  part_batch = Arrow::RecordBatch.new(target_schema, cols, rows.size, nil)
                rescue ex
                  cols.each(&.release)
                  raise ex
                end
                begin
                  dest_spills[p] << disk.spill_batches([part_batch], pool)
                ensure
                  part_batch.release
                end
              ensure
                sel.release
              end
            end
          ensure
            dense.release
          end
        end

        private def probe_stream : RecordBatchStream
          (@build_left ? @right_stream : @left_stream).not_nil!
        end

        private def build_stream : RecordBatchStream
          (@build_left ? @left_stream : @right_stream).not_nil!
        end

        private def build_schema : Arrow::Schema
          @build_left ? @left_schema : @right_schema
        end

        private def probe_schema : Arrow::Schema
          @build_left ? @right_schema : @left_schema
        end

        private def build_keys : Array(Int32)
          @build_left ? @left_keys : @right_keys
        end

        private def probe_keys : Array(Int32)
          @build_left ? @right_keys : @left_keys
        end

        def next_message : StreamMessage
          return @ready.shift unless @ready.empty?
          return EndOfStream.new if @closed.get
          @cancellation.check!

          ensure_built!

          if @spilled_mode
            return next_grace_message
          end

          pstream = probe_stream
          loop do
            @cancellation.check!
            msg = pstream.next_message
            case msg
            when EndOfStream
              if coord = @shared_build
                want_unmatched = !@build_left && (@join_type.right? || @join_type.full?)
                release_shared_partition!(emit_unmatched: want_unmatched)
              else
                emit_unmatched_right if !@build_left && (@join_type.right? || @join_type.full?)
                release_build_state
              end
              @ready << EndOfStream.new
              return @ready.shift
            when Arrow::RecordBatch
              begin
                next if msg.empty?
                if joined = probe_batch(msg)
                  return joined
                end
              ensure
                msg.release
              end
            else
              # Forward Watermark / CheckpointBarrier from probe stream
              return msg
            end
          end
        end

        def close : Nil
          return if @closed.swap(true)
          release_build_state
          cleanup_grace_spills
          release_shared_partition!(emit_unmatched: false)
          until @ready.empty?
            msg = @ready.shift
            msg.release if msg.is_a?(Arrow::RecordBatch)
          end
          @left_stream.try(&.close)
          @right_stream.try(&.close)
        end

        private def release_shared_partition!(emit_unmatched : Bool) : Nil
          if coord = @shared_build
            return if @shared_released.swap(true)
            unless @spilled_mode
              @build_batch = nil
              @table = nil
              @dense_index = nil
              @small_index = nil
            end
            coord.finish_partition(emit_unmatched) do |bb, rm|
              emit_unmatched_right_from(bb, rm)
            end
          end
        end

        private def ensure_built! : Nil
          return if @built
          @built = true

          if coord = @shared_build
            coord.ensure_built!
            if coord.spilled_mode?
              @spilled_mode = true
              pkeys = probe_keys
              probe_stream.each_batch do |b|
                @cancellation.check!
                begin
                  partition_batch_to_disk(b, pkeys, @probe_part_spills, probe_schema) unless b.empty?
                ensure
                  b.release
                end
              end
            else
              @build_batch = coord.build_batch
              @table = coord.table
              @dense_index = coord.dense_index
              @small_index = coord.small_index
              @build_rows_by_group = coord.build_rows_by_group
              @single_build_rows = coord.single_build_rows
              @unique_build_keys = coord.unique_build_keys?
            end
            return
          end

          bstream = build_stream
          bkeys = build_keys
          chunks = [] of Arrow::RecordBatch
          build_bytes = 0_i64
          budget = @spill_budget
          can_spill = !@disk.nil? && !budget.nil?

          begin
            bstream.each_batch do |b|
              @cancellation.check!
              if b.empty?
                b.release
                next
              end

              if @spilled_mode
                begin
                  partition_batch_to_disk(b, bkeys, @build_part_spills)
                ensure
                  b.release
                end
                next
              end

              chunks << b
              build_bytes += ColumnarSpillCodec.estimate_batch_bytes(b)

              if can_spill && build_bytes >= budget.not_nil!
                # Switch to Grace Hash Join: hash-partition buffered + remaining build batches
                # and probe stream to disk so each partition joins within bounded RAM.
                @spilled_mode = true
                chunks.each { |cb| partition_batch_to_disk(cb, bkeys, @build_part_spills) }
                chunks.each(&.release)
                chunks.clear
                build_bytes = 0_i64
              end
            end

            if @spilled_mode
              # Partition probe stream
              pkeys = probe_keys
              probe_stream.each_batch do |b|
                @cancellation.check!
                begin
                  partition_batch_to_disk(b, pkeys, @probe_part_spills, probe_schema) unless b.empty?
                ensure
                  b.release
                end
              end
              return
            end

            return if chunks.empty?

            dense = if chunks.size == 1 && !chunks[0].filtered?
                      chunks[0].retain
                    else
                      Arrow::Kernels.concat_batches(chunks, bstream.schema, @pool)
                    end
            build_index_from_batch!(dense)
          ensure
            chunks.each(&.release)
          end
        end

        private def build_index_from_batch!(dense : Arrow::RecordBatch) : Nil
          bkeys = build_keys
          @build_batch = dense
          if !@build_left && (@join_type.right? || @join_type.full?)
            @right_matched = Array(Bool).new(dense.row_count, false)
          end

          if @single_raw_key && (dense_idx = DenseIntJoinIndex.try_build(dense[bkeys[0]], dense.row_count))
            meta_bytes = ((dense_idx.span + 1).to_i64 + dense.row_count.to_i64) * sizeof(Int32)
            @reservation.grow(meta_bytes) if meta_bytes > 0
            @dense_index = dense_idx
            @unique_build_keys = dense_idx.unique_keys?
            @table = nil
            return
          end

          if @single_raw_key && (small_idx = SmallIntJoinIndex.try_build(dense[bkeys[0]], dense.row_count))
            meta_bytes = small_idx.capacity.to_i64 * (sizeof(UInt64) + sizeof(Int32)) + dense.row_count.to_i64 * sizeof(Int32)
            @reservation.grow(meta_bytes) if meta_bytes > 0
            @small_index = small_idx
            @unique_build_keys = small_idx.unique_keys?
            @table = nil
            return
          end

          # Reserve estimated hash table metadata overhead against MemoryPool
          meta_bytes = dense.row_count.to_i64 * 16_i64
          @reservation.grow(meta_bytes) if meta_bytes > 0

          tbl = Querious::FlatGroupTable.new(Math.max(64, dense.row_count * 2), pool: @pool)
          @table = tbl

          if @single_raw_key
            build_single_raw(dense[bkeys[0]], dense.row_count, tbl)
          else
            key_cols = bkeys.map { |idx| dense[idx] }
            encoded = Arrow::RowEncoder.encode(key_cols, dense.row_count, @pool)
            begin
              dense.row_count.times do |r|
                next if any_null?(key_cols, r)
                ptr = encoded.row_ptr(r)
                len = encoded.row_len(r)
                h = Arrow::RowEncoder.hash_bytes(ptr, len)
                gid, inserted = tbl.find_or_insert(ptr, len, h)
                record_build_row(gid, inserted, r)
              end
            ensure
              encoded.release
            end
          end
        end

        private def partition_batch_to_disk(
          raw_batch : Arrow::RecordBatch,
          key_indices : Array(Int32),
          dest_spills : Array(Array(SpillFile)),
          expected_schema : Arrow::Schema? = nil,
        ) : Nil
          HashJoinStream.partition_batch_to_disk(raw_batch, key_indices, dest_spills, @disk.not_nil!, @pool, expected_schema)
        end

        private def next_grace_message : StreamMessage
          disk = @disk.not_nil!
          bschema = build_schema
          pschema = probe_schema

          while @ready.empty? && @grace_part_idx < SPILL_PARTITIONS
            @cancellation.check!
            p = @grace_part_idx
            @grace_part_idx += 1

            bspills = (coord = @shared_build) ? coord.build_part_spills[p] : @build_part_spills[p]
            pspills = @probe_part_spills[p]
            next if bspills.empty? && pspills.empty?

            # Load partition p build side
            bchunks = [] of Arrow::RecordBatch
            begin
              bspills.each do |sf|
                reader = disk.open_spill_reader(sf, bschema, @pool)
                begin
                  while (b = reader.next_batch)
                    @cancellation.check!
                    b.empty? ? b.release : (bchunks << b)
                  end
                ensure
                  reader.close
                end
              end

              unless bchunks.empty?
                dense = bchunks.size == 1 ? bchunks[0].retain : Arrow::Kernels.concat_batches(bchunks, bschema, @pool)
                build_index_from_batch!(dense)
              end
            ensure
              bchunks.each(&.release)
            end

            # Stream partition p probe side
            begin
              pspills.each do |sf|
                reader = disk.open_spill_reader(sf, pschema, @pool)
                begin
                  while (pb = reader.next_batch)
                    @cancellation.check!
                    begin
                      next if pb.empty?
                      if joined = probe_batch(pb)
                        @ready << joined
                      end
                    ensure
                      pb.release
                    end
                  end
                ensure
                  reader.close
                end
              end

              emit_unmatched_right if !@build_left && (@join_type.right? || @join_type.full?)
            ensure
              release_build_state
            end
          end

          if @ready.empty?
            cleanup_grace_spills
            release_shared_partition!(emit_unmatched: false)
            return EndOfStream.new
          end
          @ready.shift
        end

        private def cleanup_grace_spills : Nil
          if disk = @disk
            if @shared_build.nil?
              @build_part_spills.each do |list|
                list.each { |sf| disk.delete_spill(sf) }
                list.clear
              end
            end
            @probe_part_spills.each do |list|
              list.each { |sf| disk.delete_spill(sf) }
              list.clear
            end
          end
        end

        private def build_single_raw(col : Arrow::ColumnArray, row_count : Int32, tbl : Querious::FlatGroupTable) : Nil
          has_nulls = col.null_count > 0
          case col
          when Arrow::Utf8ViewArray
            row_count.times do |r|
              next if has_nulls && col.null?(r)
              raw = col.raw_bytes(r)
              h = Arrow::RowEncoder.hash_bytes(raw.to_unsafe, raw.size)
              gid, inserted = tbl.find_or_insert(raw.to_unsafe, raw.size, h)
              record_build_row(gid, inserted, r)
            end
          when Arrow::Int64Array
            insert_prim_keys(col, row_count, tbl, has_nulls)
          when Arrow::UInt64Array
            insert_prim_keys(col, row_count, tbl, has_nulls)
          when Arrow::Int32Array
            insert_prim_keys(col, row_count, tbl, has_nulls)
          when Arrow::UInt32Array
            insert_prim_keys(col, row_count, tbl, has_nulls)
          end
        end

        private def insert_prim_keys(col : Arrow::PrimitiveArray(T), row_count : Int32, tbl : Querious::FlatGroupTable, has_nulls : Bool) : Nil forall T
          ptr = col.values_ptr
          row_count.times do |r|
            next if has_nulls && col.null?(r)
            p = (ptr + r).as(Pointer(UInt8))
            h = hash_prim(ptr[r])
            gid, inserted = tbl.find_or_insert(p, sizeof(T), h)
            record_build_row(gid, inserted, r)
          end
        end

        @[AlwaysInline]
        private def record_build_row(gid : Int32, inserted : Bool, row : Int32) : Nil
          if inserted
            @build_rows_by_group << [row]
            @single_build_rows << row.to_u32
          else
            @unique_build_keys = false
            @build_rows_by_group[gid] << row
          end
        end

        @[AlwaysInline]
        private def hash_prim(v : T) : UInt64 forall T
          h = v.to_u64! ^ 0x9e3779b97f4a7c15_u64
          h ^= h >> 30
          h &*= 0xbf58476d1ce4e5b9_u64
          h ^= h >> 27
          h &*= 0x94d049bb133111eb_u64
          h ^ (h >> 31)
        end

        private def probe_batch(raw_probe : Arrow::RecordBatch) : Arrow::RecordBatch?
          probe = raw_probe.filtered? ? Arrow::Kernels.compact(raw_probe, @pool) : raw_probe.retain
          begin
            row_count = probe.row_count
            pkeys = probe_keys

            # Direct-indexed O(1) fast path for dense integer keys (span <= 65_536):
            # zero hashing, zero FlatGroupTable probing!
            if dense_idx = @dense_index
              if @join_type.inner? && dense_idx.unique_keys?
                return probe_inner_unique_dense(probe, probe[pkeys[0]], row_count, dense_idx)
              end

              probe_indices = Array(Int32).new(row_count)
              build_indices = Array(Int32).new(row_count)
              probe_is_identity = probe_dense_general(probe[pkeys[0]], row_count, dense_idx, probe_indices, build_indices)
              return nil if probe_indices.empty?
              if (coord = @shared_build) && !@spilled_mode && !@build_left && (@join_type.right? || @join_type.full?)
                coord.mark_right_matched(build_indices)
              end
              probe_is_identity = false unless probe_indices.size == row_count
              return materialize_join_output(probe, @build_batch, probe_indices, build_indices, probe_is_identity)
            end

            # L1-resident open-addressed flat hash table for sparse small integer keys (<= 256 build rows):
            # 1 multiply-shift hash + L1 flat probe, bypassing FlatGroupTable completely!
            if small_idx = @small_index
              if @join_type.inner? && small_idx.unique_keys?
                return probe_inner_unique_small(probe, probe[pkeys[0]], row_count, small_idx)
              end

              probe_indices = Array(Int32).new(row_count)
              build_indices = Array(Int32).new(row_count)
              probe_is_identity = probe_small_general(probe[pkeys[0]], row_count, small_idx, probe_indices, build_indices)
              return nil if probe_indices.empty?
              if (coord = @shared_build) && !@spilled_mode && !@build_left && (@join_type.right? || @join_type.full?)
                coord.mark_right_matched(build_indices)
              end
              probe_is_identity = false unless probe_indices.size == row_count
              return materialize_join_output(probe, @build_batch, probe_indices, build_indices, probe_is_identity)
            end

            # Fast zero-GC path for INNER JOIN with unique build keys & single raw key:
            # writes directly into off-GC SelectionVector buffers (zero GC Array(Int32)#push,
            # zero nested Array derefs, uses Kernels.take without ValidityBitmapBuilder!).
            if @join_type.inner? && @unique_build_keys && @single_raw_key
              tbl = @table
              return nil if tbl.nil? || tbl.empty?
              return probe_inner_unique_fast(probe, probe[pkeys[0]], row_count, tbl)
            end

            probe_indices = Array(Int32).new(row_count)
            build_indices = Array(Int32).new(row_count)
            probe_is_identity = true

            if (tbl = @table) && !tbl.empty?
              if @single_raw_key
                probe_is_identity = probe_single_raw(probe[pkeys[0]], row_count, tbl, probe_indices, build_indices)
              else
                key_cols = pkeys.map { |idx| probe[idx] }
                encoded = Arrow::RowEncoder.encode(key_cols, row_count, @pool)
                begin
                  row_count.times do |pr|
                    if any_null?(key_cols, pr)
                      probe_is_identity = false
                      if !@build_left && (@join_type.left? || @join_type.full?)
                        probe_indices << pr
                        build_indices << -1
                      elsif !@build_left && @join_type.left_anti?
                        probe_indices << pr
                      end
                      next
                    end

                    ptr = encoded.row_ptr(pr)
                    len = encoded.row_len(pr)
                    h = Arrow::RowEncoder.hash_bytes(ptr, len)

                    if gid = tbl.find(ptr, len, h)
                      matches = @build_rows_by_group[gid]
                      probe_is_identity = false if matches.size != 1
                      case @join_type
                      when .left_semi?
                        probe_indices << pr
                      when .left_anti?
                        probe_is_identity = false
                      else
                        matches.each do |br|
                          probe_indices << pr
                          build_indices << br
                          if rm = @right_matched
                            rm[br] = true
                          end
                        end
                      end
                    else
                      probe_is_identity = false
                      if !@build_left && (@join_type.left? || @join_type.full?)
                        probe_indices << pr
                        build_indices << -1
                      elsif !@build_left && @join_type.left_anti?
                        probe_indices << pr
                      end
                    end
                  end
                ensure
                  encoded.release
                end
              end
            else
              probe_is_identity = false
              if !@build_left && (@join_type.left? || @join_type.full?)
                row_count.times do |pr|
                  probe_indices << pr
                  build_indices << -1
                end
                probe_is_identity = true
              elsif !@build_left && @join_type.left_anti?
                row_count.times { |pr| probe_indices << pr }
                probe_is_identity = true
              end
            end

            return nil if probe_indices.empty?
            if (coord = @shared_build) && !@spilled_mode && !@build_left && (@join_type.right? || @join_type.full?)
              coord.mark_right_matched(build_indices)
            end
            probe_is_identity = false unless probe_indices.size == row_count
            materialize_join_output(probe, @build_batch, probe_indices, build_indices, probe_is_identity)
          ensure
            probe.release
          end
        end

        private def probe_inner_unique_dense(
          probe : Arrow::RecordBatch,
          col : Arrow::ColumnArray,
          row_count : Int32,
          dense_idx : DenseIntJoinIndex,
        ) : Arrow::RecordBatch?
          probe_sel_buf = Arrow::AlignedBuffer.allocate(row_count * sizeof(UInt32), pool: @pool, zero: false)
          build_sel_buf = Arrow::AlignedBuffer.allocate(row_count * sizeof(UInt32), pool: @pool, zero: false)
          probe_buf_owned = true
          build_buf_owned = true
          p_ptr = probe_sel_buf.as_ptr(UInt32)
          b_ptr = build_sel_buf.as_ptr(UInt32)
          has_nulls = col.null_count > 0

          begin
            out_n = case col
                    when Arrow::Int64Array
                      probe_inner_unique_dense_typed(col, row_count, dense_idx, p_ptr, b_ptr, has_nulls)
                    when Arrow::Int32Array
                      probe_inner_unique_dense_typed(col, row_count, dense_idx, p_ptr, b_ptr, has_nulls)
                    when Arrow::UInt64Array
                      probe_inner_unique_dense_typed(col, row_count, dense_idx, p_ptr, b_ptr, has_nulls)
                    when Arrow::UInt32Array
                      probe_inner_unique_dense_typed(col, row_count, dense_idx, p_ptr, b_ptr, has_nulls)
                    else
                      0
                    end

            if out_n == 0
              probe_sel_buf.release
              probe_buf_owned = false
              build_sel_buf.release
              build_buf_owned = false
              return nil
            end

            probe_is_identity = (out_n == row_count)
            build_sel = Arrow::SelectionVector.new(build_sel_buf, out_n)
            build_buf_owned = false
            probe_sel : Arrow::SelectionVector? = if probe_is_identity
              probe_sel_buf.release
              probe_buf_owned = false
              nil
            else
              probe_buf_owned = false
              Arrow::SelectionVector.new(probe_sel_buf, out_n)
            end

            begin
              build = @build_batch.not_nil!
              materialize_inner_from_sel(probe, build, build_sel, probe_sel, out_n)
            ensure
              build_sel.release
              probe_sel.try(&.release)
            end
          rescue ex
            probe_sel_buf.release if probe_buf_owned
            build_sel_buf.release if build_buf_owned
            raise ex
          end
        end

        private def probe_inner_unique_small(
          probe : Arrow::RecordBatch,
          col : Arrow::ColumnArray,
          row_count : Int32,
          small_idx : SmallIntJoinIndex,
        ) : Arrow::RecordBatch?
          probe_sel_buf = Arrow::AlignedBuffer.allocate(row_count * sizeof(UInt32), pool: @pool, zero: false)
          build_sel_buf = Arrow::AlignedBuffer.allocate(row_count * sizeof(UInt32), pool: @pool, zero: false)
          probe_buf_owned = true
          build_buf_owned = true
          p_ptr = probe_sel_buf.as_ptr(UInt32)
          b_ptr = build_sel_buf.as_ptr(UInt32)
          has_nulls = col.null_count > 0

          begin
            out_n = case col
                    when Arrow::Int64Array
                      probe_inner_unique_small_typed(col, row_count, small_idx, p_ptr, b_ptr, has_nulls)
                    when Arrow::Int32Array
                      probe_inner_unique_small_typed(col, row_count, small_idx, p_ptr, b_ptr, has_nulls)
                    when Arrow::UInt64Array
                      probe_inner_unique_small_typed(col, row_count, small_idx, p_ptr, b_ptr, has_nulls)
                    when Arrow::UInt32Array
                      probe_inner_unique_small_typed(col, row_count, small_idx, p_ptr, b_ptr, has_nulls)
                    else
                      0
                    end

            if out_n == 0
              probe_sel_buf.release
              probe_buf_owned = false
              build_sel_buf.release
              build_buf_owned = false
              return nil
            end

            probe_is_identity = (out_n == row_count)
            build_sel = Arrow::SelectionVector.new(build_sel_buf, out_n)
            build_buf_owned = false
            probe_sel : Arrow::SelectionVector? = if probe_is_identity
              probe_sel_buf.release
              probe_buf_owned = false
              nil
            else
              probe_buf_owned = false
              Arrow::SelectionVector.new(probe_sel_buf, out_n)
            end

            begin
              build = @build_batch.not_nil!
              materialize_inner_from_sel(probe, build, build_sel, probe_sel, out_n)
            ensure
              build_sel.release
              probe_sel.try(&.release)
            end
          rescue ex
            probe_sel_buf.release if probe_buf_owned
            build_sel_buf.release if build_buf_owned
            raise ex
          end
        end

        private def probe_inner_unique_small_typed(
          col : Arrow::PrimitiveArray(T),
          row_count : Int32,
          small_idx : SmallIntJoinIndex,
          p_ptr : Pointer(UInt32),
          b_ptr : Pointer(UInt32),
          has_nulls : Bool,
        ) : Int32 forall T
          ptr = col.values_ptr
          keys_ptr = small_idx.keys.to_unsafe
          heads_ptr = small_idx.heads.to_unsafe
          mask = small_idx.mask
          shift = small_idx.shift
          out_n = 0

          if has_nulls
            pr = 0
            while pr < row_count
              unless col.null?(pr)
                k = DenseIntJoinIndex.to_u64_key(ptr[pr])
                slot = ((k &* SmallIntJoinIndex::FIB_MULT) >> shift).to_i32
                loop do
                  br = heads_ptr[slot]
                  break if br < 0
                  if keys_ptr[slot] == k
                    p_ptr[out_n] = pr.to_u32
                    b_ptr[out_n] = br.to_u32
                    out_n += 1
                    break
                  end
                  slot = (slot + 1) & mask
                end
              end
              pr += 1
            end
          else
            pr = 0
            while pr < row_count
              k = DenseIntJoinIndex.to_u64_key(ptr[pr])
              slot = ((k &* SmallIntJoinIndex::FIB_MULT) >> shift).to_i32
              loop do
                br = heads_ptr[slot]
                break if br < 0
                if keys_ptr[slot] == k
                  p_ptr[out_n] = pr.to_u32
                  b_ptr[out_n] = br.to_u32
                  out_n += 1
                  break
                end
                slot = (slot + 1) & mask
              end
              pr += 1
            end
          end

          out_n
        end

        private def probe_small_general(
          col : Arrow::ColumnArray,
          row_count : Int32,
          small_idx : SmallIntJoinIndex,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
        ) : Bool
          has_nulls = col.null_count > 0
          case col
          when Arrow::Int64Array
            probe_small_general_typed(col, row_count, small_idx, probe_indices, build_indices, has_nulls)
          when Arrow::Int32Array
            probe_small_general_typed(col, row_count, small_idx, probe_indices, build_indices, has_nulls)
          when Arrow::UInt64Array
            probe_small_general_typed(col, row_count, small_idx, probe_indices, build_indices, has_nulls)
          when Arrow::UInt32Array
            probe_small_general_typed(col, row_count, small_idx, probe_indices, build_indices, has_nulls)
          else
            false
          end
        end

        private def probe_small_general_typed(
          col : Arrow::PrimitiveArray(T),
          row_count : Int32,
          small_idx : SmallIntJoinIndex,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
          has_nulls : Bool,
        ) : Bool forall T
          ident = true
          is_inner = @join_type.inner?
          is_left_or_full = !@build_left && (@join_type.left? || @join_type.full?)
          is_left_anti = !@build_left && @join_type.left_anti?
          ptr = col.values_ptr
          next_ptr = small_idx.next_row.to_unsafe
          rm = @right_matched

          pr = 0
          while pr < row_count
            if has_nulls && col.null?(pr)
              if is_left_or_full
                probe_indices << pr
                build_indices << -1
              elsif is_left_anti
                probe_indices << pr
              else
                ident = false
              end
              pr += 1
              next
            end

            br = small_idx.find_head(DenseIntJoinIndex.to_u64_key(ptr[pr]))
            if br >= 0
              if is_inner
                nxt = next_ptr[br]
                if nxt < 0
                  probe_indices << pr
                  build_indices << br
                else
                  ident = false
                  while br >= 0
                    probe_indices << pr
                    build_indices << br
                    br = next_ptr[br]
                  end
                end
              else
                case @join_type
                when .left_semi?
                  probe_indices << pr
                when .left_anti?
                  ident = false
                else
                  ident = false if next_ptr[br] >= 0
                  while br >= 0
                    probe_indices << pr
                    build_indices << br
                    rm[br] = true if rm
                    br = next_ptr[br]
                  end
                end
              end
            else
              if is_left_or_full
                probe_indices << pr
                build_indices << -1
              elsif is_left_anti
                probe_indices << pr
              else
                ident = false
              end
            end
            pr += 1
          end

          ident
        end

        private def materialize_inner_from_sel(
          probe : Arrow::RecordBatch,
          build : Arrow::RecordBatch,
          build_sel : Arrow::SelectionVector,
          probe_sel : Arrow::SelectionVector?,
          out_n : Int32,
        ) : Arrow::RecordBatch
          dict_eligible = @preserve_dictionary &&
                          @has_projected_build_cols &&
                          build.row_count > 0 &&
                          build.row_count <= 4096 &&
                          out_n >= build.row_count * 4
          out_n_cols = @out_is_build.size
          cols = Array(Arrow::ColumnArray).new(out_n_cols)
          begin
            i = 0
            while i < out_n_cols
              ci = @out_col_idx.unsafe_fetch(i)
              if @out_is_build.unsafe_fetch(i)
                cols << take_build_column_from_sel(build.columns.unsafe_fetch(ci), build_sel, out_n, dict_eligible)
              elsif psel = probe_sel
                cols << Arrow::Kernels.take(probe.columns.unsafe_fetch(ci), psel, @pool)
              else
                cols << probe.columns.unsafe_fetch(ci).retain
              end
              i += 1
            end
            out_schema = @preserve_dictionary ? ExecutionPlan.schema_for_columns(@schema, cols) : @schema
            Arrow::RecordBatch.new(out_schema, cols, out_n, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        end

        # Zero-copy DictionaryArray build-side emission: shares `build_sel`'s
        # off-GC UInt32/Int32 index buffer (all indices < 4096 fit identically
        # in Int32) and retains `bc` directly as dictionary values without
        # gathering `out_n` 16-byte StringViews.
        private def take_build_column_from_sel(
          bc : Arrow::ColumnArray,
          build_sel : Arrow::SelectionVector,
          out_n : Int32,
          dict_eligible : Bool,
        ) : Arrow::ColumnArray
          if dict_eligible && (bc.is_a?(Arrow::Utf8ViewArray) || bc.is_a?(Arrow::BinaryViewArray))
            return build_zero_copy_dict(bc, build_sel.indices, out_n)
          end
          Arrow::Kernels.take(bc, build_sel, @pool)
        end

        private def build_zero_copy_dict(
          bc : Arrow::ColumnArray,
          keys_buf : Arrow::AlignedBuffer,
          out_n : Int32,
        ) : Arrow::DictionaryArray
          dict_keys = Arrow::Int32Array.new(keys_buf.retain, out_n, nil)
          begin
            out_valid : Arrow::ValidityBitmap? = nil
            if bc.null_count > 0 && (bc_valid = bc.validity)
              vb = Arrow::ValidityBitmapBuilder.new(out_n, pool: @pool)
              begin
                kptr = keys_buf.as_ptr(Int32)
                i = 0
                while i < out_n
                  vb.append(bc_valid.valid?(kptr[i]))
                  i += 1
                end
                out_valid = vb.finish
              rescue ex
                vb.release
                raise ex
              end
            end
            dict_vals = begin
              bc.retain
            rescue ex
              out_valid.try(&.release)
              raise ex
            end
            begin
              Arrow::DictionaryArray.new(dict_keys, dict_vals, out_valid)
            rescue ex
              dict_vals.release
              out_valid.try(&.release)
              raise ex
            end
          rescue ex
            dict_keys.release
            raise ex
          end
        end

        private def probe_inner_unique_dense_typed(
          col : Arrow::PrimitiveArray(T),
          row_count : Int32,
          dense_idx : DenseIntJoinIndex,
          p_ptr : Pointer(UInt32),
          b_ptr : Pointer(UInt32),
          has_nulls : Bool,
        ) : Int32 forall T
          ptr = col.values_ptr
          head_ptr = dense_idx.head.to_unsafe
          min_k = dense_idx.min_key
          span_u = dense_idx.span
          out_n = 0

          if has_nulls
            pr = 0
            while pr < row_count
              unless col.null?(pr)
                u = DenseIntJoinIndex.to_u64_key(ptr[pr]) &- min_k
                if u <= span_u
                  br = head_ptr[u]
                  if br >= 0
                    p_ptr[out_n] = pr.to_u32
                    b_ptr[out_n] = br.to_u32
                    out_n += 1
                  end
                end
              end
              pr += 1
            end
          else
            pr = 0
            while pr < row_count
              u = DenseIntJoinIndex.to_u64_key(ptr[pr]) &- min_k
              if u <= span_u
                br = head_ptr[u]
                if br >= 0
                  p_ptr[out_n] = pr.to_u32
                  b_ptr[out_n] = br.to_u32
                  out_n += 1
                end
              end
              pr += 1
            end
          end

          out_n
        end

        private def probe_dense_general(
          col : Arrow::ColumnArray,
          row_count : Int32,
          dense_idx : DenseIntJoinIndex,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
        ) : Bool
          has_nulls = col.null_count > 0
          case col
          when Arrow::Int64Array
            probe_dense_general_typed(col, row_count, dense_idx, probe_indices, build_indices, has_nulls)
          when Arrow::Int32Array
            probe_dense_general_typed(col, row_count, dense_idx, probe_indices, build_indices, has_nulls)
          when Arrow::UInt64Array
            probe_dense_general_typed(col, row_count, dense_idx, probe_indices, build_indices, has_nulls)
          when Arrow::UInt32Array
            probe_dense_general_typed(col, row_count, dense_idx, probe_indices, build_indices, has_nulls)
          else
            false
          end
        end

        private def probe_dense_general_typed(
          col : Arrow::PrimitiveArray(T),
          row_count : Int32,
          dense_idx : DenseIntJoinIndex,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
          has_nulls : Bool,
        ) : Bool forall T
          ident = true
          is_inner = @join_type.inner?
          is_left_or_full = !@build_left && (@join_type.left? || @join_type.full?)
          is_left_anti = !@build_left && @join_type.left_anti?
          ptr = col.values_ptr
          head_ptr = dense_idx.head.to_unsafe
          next_ptr = dense_idx.next_row.to_unsafe
          min_k = dense_idx.min_key
          span_u = dense_idx.span
          rm = @right_matched

          pr = 0
          while pr < row_count
            if has_nulls && col.null?(pr)
              if is_left_or_full
                probe_indices << pr
                build_indices << -1
              elsif is_left_anti
                probe_indices << pr
              else
                ident = false
              end
              pr += 1
              next
            end

            u = DenseIntJoinIndex.to_u64_key(ptr[pr]) &- min_k
            br = u <= span_u ? head_ptr[u] : -1
            if br >= 0
              if is_inner
                nxt = next_ptr[br]
                if nxt < 0
                  probe_indices << pr
                  build_indices << br
                else
                  ident = false
                  while br >= 0
                    probe_indices << pr
                    build_indices << br
                    br = next_ptr[br]
                  end
                end
              else
                case @join_type
                when .left_semi?
                  probe_indices << pr
                when .left_anti?
                  ident = false
                else
                  ident = false if next_ptr[br] >= 0
                  while br >= 0
                    probe_indices << pr
                    build_indices << br
                    rm[br] = true if rm
                    br = next_ptr[br]
                  end
                end
              end
            else
              if is_left_or_full
                probe_indices << pr
                build_indices << -1
              elsif is_left_anti
                probe_indices << pr
              else
                ident = false
              end
            end
            pr += 1
          end

          ident
        end

        private def probe_inner_unique_fast(
          probe : Arrow::RecordBatch,
          col : Arrow::ColumnArray,
          row_count : Int32,
          tbl : Querious::FlatGroupTable,
        ) : Arrow::RecordBatch?
          probe_sel_buf = Arrow::AlignedBuffer.allocate(row_count * sizeof(UInt32), pool: @pool, zero: false)
          build_sel_buf = Arrow::AlignedBuffer.allocate(row_count * sizeof(UInt32), pool: @pool, zero: false)
          probe_buf_owned = true
          build_buf_owned = true
          p_ptr = probe_sel_buf.as_ptr(UInt32)
          b_ptr = build_sel_buf.as_ptr(UInt32)
          single_ptr = @single_build_rows.to_unsafe
          has_nulls = col.null_count > 0
          out_n = 0

          begin
            case col
            when Arrow::Utf8ViewArray
              vptr = col.views_ptr
              has_last = false
              last_v = Arrow::StringView.new
              last_found = false
              last_br = 0_u32
              row_count.times do |pr|
                next if has_nulls && col.null?(pr)
                sv = vptr[pr]
                if has_last && sv.length == last_v.length && sv.prefix == last_v.prefix && sv.word_a == last_v.word_a && sv.word_b == last_v.word_b
                  if last_found
                    p_ptr[out_n] = pr.to_u32
                    b_ptr[out_n] = last_br
                    out_n += 1
                  end
                  next
                end
                raw = col.raw_bytes(pr)
                h = Arrow::RowEncoder.hash_bytes(raw.to_unsafe, raw.size)
                if gid = tbl.find(raw.to_unsafe, raw.size, h)
                  br = single_ptr[gid]
                  p_ptr[out_n] = pr.to_u32
                  b_ptr[out_n] = br
                  out_n += 1
                  has_last = true
                  last_v = sv
                  last_found = true
                  last_br = br
                else
                  has_last = true
                  last_v = sv
                  last_found = false
                end
              end
            when Arrow::Int64Array
              out_n = probe_inner_unique_prim(col, row_count, tbl, single_ptr, p_ptr, b_ptr, has_nulls)
            when Arrow::UInt64Array
              out_n = probe_inner_unique_prim(col, row_count, tbl, single_ptr, p_ptr, b_ptr, has_nulls)
            when Arrow::Int32Array
              out_n = probe_inner_unique_prim(col, row_count, tbl, single_ptr, p_ptr, b_ptr, has_nulls)
            when Arrow::UInt32Array
              out_n = probe_inner_unique_prim(col, row_count, tbl, single_ptr, p_ptr, b_ptr, has_nulls)
            end

            if out_n == 0
              probe_sel_buf.release
              probe_buf_owned = false
              build_sel_buf.release
              build_buf_owned = false
              return nil
            end

            probe_is_identity = (out_n == row_count)
            build_sel = Arrow::SelectionVector.new(build_sel_buf, out_n)
            build_buf_owned = false
            probe_sel : Arrow::SelectionVector? = if probe_is_identity
              probe_sel_buf.release
              probe_buf_owned = false
              nil
            else
              probe_buf_owned = false
              Arrow::SelectionVector.new(probe_sel_buf, out_n)
            end

            begin
              build = @build_batch.not_nil!
              materialize_inner_from_sel(probe, build, build_sel, probe_sel, out_n)
            ensure
              build_sel.release
              probe_sel.try(&.release)
            end
          rescue ex
            probe_sel_buf.release if probe_buf_owned
            build_sel_buf.release if build_buf_owned
            raise ex
          end
        end

        private def probe_inner_unique_prim(
          col : Arrow::PrimitiveArray(T),
          row_count : Int32,
          tbl : Querious::FlatGroupTable,
          single_ptr : Pointer(UInt32),
          p_ptr : Pointer(UInt32),
          b_ptr : Pointer(UInt32),
          has_nulls : Bool,
        ) : Int32 forall T
          ptr = col.values_ptr
          out_n = 0
          if has_nulls
            row_count.times do |pr|
              next if col.null?(pr)
              p = (ptr + pr).as(Pointer(UInt8))
              h = hash_prim(ptr[pr])
              if gid = tbl.find(p, sizeof(T), h)
                p_ptr[out_n] = pr.to_u32
                b_ptr[out_n] = single_ptr[gid]
                out_n += 1
              end
            end
          else
            row_count.times do |pr|
              p = (ptr + pr).as(Pointer(UInt8))
              h = hash_prim(ptr[pr])
              if gid = tbl.find(p, sizeof(T), h)
                p_ptr[out_n] = pr.to_u32
                b_ptr[out_n] = single_ptr[gid]
                out_n += 1
              end
            end
          end
          out_n
        end

        private def probe_single_raw(
          col : Arrow::ColumnArray,
          row_count : Int32,
          tbl : Querious::FlatGroupTable,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
        ) : Bool
          has_nulls = col.null_count > 0
          case col
          when Arrow::Utf8ViewArray
            probe_utf8_raw(col, row_count, tbl, probe_indices, build_indices, has_nulls)
          when Arrow::Int64Array
            probe_prim_raw(col, row_count, tbl, probe_indices, build_indices, has_nulls)
          when Arrow::UInt64Array
            probe_prim_raw(col, row_count, tbl, probe_indices, build_indices, has_nulls)
          when Arrow::Int32Array
            probe_prim_raw(col, row_count, tbl, probe_indices, build_indices, has_nulls)
          when Arrow::UInt32Array
            probe_prim_raw(col, row_count, tbl, probe_indices, build_indices, has_nulls)
          else
            false
          end
        end

        private def probe_utf8_raw(
          col : Arrow::Utf8ViewArray,
          row_count : Int32,
          tbl : Querious::FlatGroupTable,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
          has_nulls : Bool,
        ) : Bool
          ident = true
          is_inner = @join_type.inner?
          row_count.times do |pr|
            if has_nulls && col.null?(pr)
              ident = false
              unless is_inner
                if !@build_left && (@join_type.left? || @join_type.full?)
                  probe_indices << pr
                  build_indices << -1
                elsif !@build_left && @join_type.left_anti?
                  probe_indices << pr
                end
              end
              next
            end

            raw = col.raw_bytes(pr)
            h = Arrow::RowEncoder.hash_bytes(raw.to_unsafe, raw.size)
            if gid = tbl.find(raw.to_unsafe, raw.size, h)
              matches = @build_rows_by_group[gid]
              if is_inner
                if matches.size == 1
                  probe_indices << pr
                  build_indices << matches[0]
                else
                  ident = false
                  matches.each do |br|
                    probe_indices << pr
                    build_indices << br
                  end
                end
              else
                ident = false if matches.size != 1
                case @join_type
                when .left_semi?
                  probe_indices << pr
                when .left_anti?
                  ident = false
                else
                  matches.each do |br|
                    probe_indices << pr
                    build_indices << br
                    if rm = @right_matched
                      rm[br] = true
                    end
                  end
                end
              end
            else
              ident = false
              unless is_inner
                if !@build_left && (@join_type.left? || @join_type.full?)
                  probe_indices << pr
                  build_indices << -1
                elsif !@build_left && @join_type.left_anti?
                  probe_indices << pr
                end
              end
            end
          end
          ident
        end

        private def probe_prim_raw(
          col : Arrow::PrimitiveArray(T),
          row_count : Int32,
          tbl : Querious::FlatGroupTable,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
          has_nulls : Bool,
        ) : Bool forall T
          ident = true
          is_inner = @join_type.inner?
          ptr = col.values_ptr
          row_count.times do |pr|
            if has_nulls && col.null?(pr)
              ident = false
              unless is_inner
                if !@build_left && (@join_type.left? || @join_type.full?)
                  probe_indices << pr
                  build_indices << -1
                elsif !@build_left && @join_type.left_anti?
                  probe_indices << pr
                end
              end
              next
            end

            p = (ptr + pr).as(Pointer(UInt8))
            h = hash_prim(ptr[pr])
            if gid = tbl.find(p, sizeof(T), h)
              matches = @build_rows_by_group[gid]
              if is_inner
                if matches.size == 1
                  probe_indices << pr
                  build_indices << matches[0]
                else
                  ident = false
                  matches.each do |br|
                    probe_indices << pr
                    build_indices << br
                  end
                end
              else
                ident = false if matches.size != 1
                case @join_type
                when .left_semi?
                  probe_indices << pr
                when .left_anti?
                  ident = false
                else
                  matches.each do |br|
                    probe_indices << pr
                    build_indices << br
                    if rm = @right_matched
                      rm[br] = true
                    end
                  end
                end
              end
            else
              ident = false
              unless is_inner
                if !@build_left && (@join_type.left? || @join_type.full?)
                  probe_indices << pr
                  build_indices << -1
                elsif !@build_left && @join_type.left_anti?
                  probe_indices << pr
                end
              end
            end
          end
          ident
        end

        private def emit_unmatched_right : Nil
          build = @build_batch
          rm = @right_matched
          return unless build && rm
          emit_unmatched_right_from(build, rm)
        end

        private def emit_unmatched_right_from(build : Arrow::RecordBatch, rm : Array(Bool)) : Nil
          right_indices = [] of Int32
          rm.each_with_index do |matched, rr|
            right_indices << rr unless matched
          end
          return if right_indices.empty?

          out_n_cols = @out_is_build.size
          cols = Array(Arrow::ColumnArray).new(out_n_cols)
          begin
            i = 0
            while i < out_n_cols
              ci = @out_col_idx.unsafe_fetch(i)
              if @out_is_build.unsafe_fetch(i)
                cols << Arrow::Kernels.take_nullable(build.columns.unsafe_fetch(ci), right_indices, @pool)
              else
                cols << null_array_for(@left_schema[ci].data_type, right_indices.size)
              end
              i += 1
            end
            @ready << Arrow::RecordBatch.new(@schema, cols, right_indices.size, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        end

        private def materialize_join_output(
          probe : Arrow::RecordBatch,
          build : Arrow::RecordBatch?,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
          probe_is_identity : Bool,
        ) : Arrow::RecordBatch
          out_len = probe_indices.size
          out_n_cols = @out_is_build.size
          cols = Array(Arrow::ColumnArray).new(out_n_cols)
          shared_build_keys : Arrow::AlignedBuffer? = nil
          can_dict_build = false
          if @preserve_dictionary && @has_projected_build_cols && (b = build) && b.row_count > 0 && b.row_count <= 4096 && out_len >= b.row_count * 4
            if !(@join_type.left_semi? || @join_type.left_anti?) &&
               (@join_type.inner? || @join_type.right? || !build_indices.includes?(-1))
              has_dict_col = false
              i = 0
              while i < out_n_cols
                if @out_is_build.unsafe_fetch(i)
                  c = b.columns.unsafe_fetch(@out_col_idx.unsafe_fetch(i))
                  if c.is_a?(Arrow::Utf8ViewArray) || c.is_a?(Arrow::BinaryViewArray)
                    has_dict_col = true
                    break
                  end
                end
                i += 1
              end
              if has_dict_col
                can_dict_build = true
                kbuf = Arrow::AlignedBuffer.allocate(out_len.to_i64 * sizeof(Int32), pool: @pool, zero: false)
                Arrow::AlignedLibC.memcpy(kbuf.data_ptr.as(Void*), build_indices.to_unsafe.as(Void*), (out_len.to_i64 * sizeof(Int32)).to_u64) if out_len > 0
                shared_build_keys = kbuf
              end
            end
          end

          begin
            i = 0
            while i < out_n_cols
              ci = @out_col_idx.unsafe_fetch(i)
              if @out_is_build.unsafe_fetch(i)
                if b = build
                  bc = b.columns.unsafe_fetch(ci)
                  if can_dict_build && (kbuf = shared_build_keys) && (bc.is_a?(Arrow::Utf8ViewArray) || bc.is_a?(Arrow::BinaryViewArray))
                    cols << build_zero_copy_dict(bc, kbuf, out_len)
                  else
                    cols << Arrow::Kernels.take_nullable(bc, build_indices, @pool)
                  end
                else
                  cols << null_array_for(build_schema[ci].data_type, out_len)
                end
              else
                pc = probe.columns.unsafe_fetch(ci)
                if probe_is_identity
                  cols << pc.retain
                else
                  cols << Arrow::Kernels.take_nullable(pc, probe_indices, @pool)
                end
              end
              i += 1
            end

            out_schema = @preserve_dictionary ? ExecutionPlan.schema_for_columns(@schema, cols) : @schema
            Arrow::RecordBatch.new(out_schema, cols, out_len, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          ensure
            shared_build_keys.try(&.release)
          end
        end

        private def null_array_for(dt : Arrow::DataType, length : Int32) : Arrow::ColumnArray
          ScalarValue.null(dt).to_array(length, @pool)
        end

        @[AlwaysInline]
        private def any_null?(cols : Array(Arrow::ColumnArray), row : Int32) : Bool
          cols.any? { |c| c.null?(row) }
        end

        private def release_build_state : Nil
          if @shared_build.nil? || @spilled_mode
            @build_batch.try(&.release)
            @table.try(&.release)
            @build_rows_by_group.clear
            @single_build_rows.clear
            @reservation.release
          end
          @build_batch = nil
          @table = nil
          @dense_index = nil
          @small_index = nil
          @unique_build_keys = true
          @right_matched = nil
        end
      end
    end
  end
end
