require "sync"
require "./execution_plan"
require "./runtime_filter"
require "../expr/stateful_plans"
require "queryflow-common"

module QueryFlow
  module Physical
    # Residual (non-equality) predicate of a `HashJoinExec`, evaluated on every
    # pair of rows whose join keys match.
    #
    # ```
    # # SELECT ... FROM l LEFT JOIN r ON l.id = r.id AND l.qty < r.qty
    # schema = Arrow::Schema.new([left_schema[1], right_schema[1]])
    # filter = QueryFlow::Physical::JoinFilter.new(qty_less_than, [1], [1], schema)
    # ```
    struct JoinFilter
      # Boolean predicate compiled against `schema`.
      getter predicate : PhysicalExpr

      # Columns of the left input that `predicate` reads, in `schema` order.
      getter left_indices : Array(Int32)

      # Columns of the right input that `predicate` reads, following the left ones in `schema`.
      getter right_indices : Array(Int32)

      # Schema of the candidate pairs passed to `predicate`.
      getter schema : Arrow::Schema

      # Compiles the filter of `join` for inputs with schemas `left` and `right`,
      # or returns `nil` if the join has none.
      #
      # ```
      # QueryFlow::Physical::JoinFilter.for(join_plan, left_exec.schema, right_exec.schema)
      # ```
      def self.for(join : Plan::Join, left : Arrow::Schema, right : Arrow::Schema) : JoinFilter?
        filter = join.filter
        return nil unless filter
        right_names = join.right_filter_names
        left_indices = [] of Int32
        right_indices = [] of Int32
        left_fields = [] of Arrow::Field
        right_fields = [] of Arrow::Field
        filter.referenced_columns.to_set.each do |name|
          if idx = left.index_of?(name)
            left_indices << idx
            left_fields << left[idx]
          elsif idx = right_names.index(name)
            right_indices << idx
            right_fields << Arrow::Field.new(name, right[idx].data_type, nullable: right[idx].nullable?)
          else
            raise SchemaError.new("Join filter column #{name.inspect} not found in either input")
          end
        end
        schema = Arrow::Schema.new(left_fields + right_fields)
        new(PhysicalExprCompiler.compile(filter, schema), left_indices, right_indices, schema)
      end

      # Creates a `JoinFilter`.
      def initialize(
        @predicate : PhysicalExpr,
        @left_indices : Array(Int32),
        @right_indices : Array(Int32),
        @schema : Arrow::Schema,
      )
      end
    end

    # Streaming Build-Probe Hash Join operator.
    #
    # Builds a hash table from the smaller bounded build side (`right` by default,
    # or `left` when `build_left` is true), then streams probe batches one-by-one
    # without concatenating the probe side. Joins that must report which build rows
    # matched, such as a `LeftSemi` join with `build_left`, emit those rows once
    # every probe partition has finished.
    # Uses zero-copy single-key probing (bypassing `RowEncoder`) and zero-copy
    # probe column retention when every probe row matches 1:1 in order.
    #
    # ```
    # out_schema = Arrow::Schema.new(left_plan.schema.fields + right_plan.schema.fields)
    # join = QueryFlow::Physical::HashJoinExec.new(
    #   left_plan,
    #   right_plan,
    #   [0],
    #   [0],
    #   QueryFlow::JoinType::Inner,
    #   out_schema,
    # )
    # stream = join.execute(0, QueryFlow::TaskContext.new)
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

      # Residual predicate that key matches must also satisfy to count as a match.
      getter filter : JoinFilter?

      # Join keys whose build side values are published to scans of the probe side.
      getter runtime_filters : Array(RuntimeFilterSource)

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
        @filter : JoinFilter? = nil,
        @runtime_filters : Array(RuntimeFilterSource) = [] of RuntimeFilterSource,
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

      # Returns the output partitioning, with as many partitions as the probe side.
      # Hash partitioning of the probe side carries over only while its columns
      # keep their positions and no build rows are emitted on their own.
      def output_partitioning : Partitioning
        probe = @build_left ? @right.output_partitioning : @left.output_partitioning
        return probe unless probe.is_a?(Partitioning::Hash)
        return probe if !@build_left && @output_projection.nil? && !tracks_build_rows?
        Partitioning::Unknown.new(probe.partition_count)
      end

      # Returns a copy that publishes its build side keys and reads `probe`, whose
      # scans use them, in place of its probe side.
      #
      # ```
      # source = QueryFlow::Physical::RuntimeFilterSource.new(key: 0)
      # join.with_runtime_filters([source], filtered_probe)
      # ```
      def with_runtime_filters(sources : Array(RuntimeFilterSource), probe : ExecutionPlan) : HashJoinExec
        HashJoinExec.new(
          @build_left ? @left : probe,
          @build_left ? probe : @right,
          @left_key_indices,
          @right_key_indices,
          @join_type,
          @full_schema,
          @build_left,
          preserve_dictionary: @preserve_dictionary,
          output_projection: @output_projection,
          filter: @filter,
          runtime_filters: @runtime_filters + sources
        )
      end

      # Whether probe rows without a match leave no trace in the output, so they
      # may be dropped early.
      #
      # ```
      # join.discards_unmatched_probe_rows? # => true for an inner join
      # ```
      def discards_unmatched_probe_rows? : Bool
        case @join_type
        when .inner?, .left_semi? then true
        when .left_anti?, .left?  then @build_left
        when .right?              then !@build_left
        else                           false
        end
      end

      # Whether the join must know which build rows matched any probe row: to emit
      # those that did not (outer and anti joins) or only those that did (semi joins).
      def tracks_build_rows? : Bool
        if @build_left
          @join_type.left? || @join_type.full? || @join_type.left_semi? || @join_type.left_anti?
        else
          @join_type.right? || @join_type.full?
        end
      end

      # Estimates output cardinality so enclosing joins and aggregates can be
      # planned, assuming that key values are spread evenly and that filters on
      # either input are independent of them. Without statistics for the keys, the
      # larger input decides. Returns `nil` when either input is unknown.
      def estimated_row_count : Int64?
        if st = statistics
          return st.row_count if st.row_count
        end
        l = @left.estimated_row_count
        r = @right.estimated_row_count
        semi = @join_type.left_semi? || @join_type.left_anti?
        return semi ? l : nil unless l && r

        keys = join_size
        if semi
          return l unless keys && keys > 0
          kept = l.to_f64 * Math.min(1.0, r / keys)
          kept = Math.max(l - kept, l * 0.1) if @join_type.left_anti?
          return kept.ceil.to_i64
        end

        matches = keys && keys > 0 ? (l.to_f64 * r / keys).clamp(0.0, 1e18).ceil.to_i64 : Math.max(l, r)
        case @join_type
        when .left?  then Math.max(l, matches)
        when .right? then Math.max(r, matches)
        when .full?  then keys ? Math.max(l + r - matches, matches) : l + r
        else              matches
        end
      end

      # Estimates how many distinct key values the joined tables hold, ignoring filters.
      private def join_size : Int64?
        size = 1.0
        rows : Int64? = nil
        @left_key_indices.each_with_index do |left_key, i|
          l = @left.column_domain(left_key)
          r = @right.column_domain(@right_key_indices[i])
          return nil unless l && r
          size *= l.join_size(r)
          rows = Math.min(rows || Int64::MAX, Math.min(l.rows, r.rows))
        end
        # Several key columns together identify a row at best.
        rows = nil if @left_key_indices.size == 1
        Math.min(size, (rows || Int64::MAX).to_f64).clamp(0.0, 1e18).to_i64
      end

      # Returns the domain of the input column behind output column `index`.
      def column_domain(index : Int32) : ColumnDomain?
        source = (proj = @output_projection) ? proj[index] : index
        width = @left.schema.size
        source < width ? @left.column_domain(source) : @right.column_domain(source - width)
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
          output_projection: @output_projection,
          filter: @filter,
          runtime_filters: @runtime_filters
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
        plain_columns = (f = @filter) ? probe_keys + (@build_left ? f.right_indices : f.left_indices) : probe_keys
        probe_keys_safe = plain_columns.all? do |ki|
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
          output_projection: @output_projection,
          filter: @filter,
          runtime_filters: @runtime_filters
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

        # Runtime filters need the build to run on its own, ahead of the probe side.
        share_build = probe_parts > 1 || (!@runtime_filters.empty? && context.disk_manager.nil?)
        if share_build && build_parts == 1
          coord = @build_mutex.synchronize do
            key = context.object_id
            c = @shared_builds[key] ||= SharedBuildCoordinator.new(
              build_plan,
              @build_left ? @left_key_indices : @right_key_indices,
              probe_plan.schema,
              @build_left ? @right_key_indices : @left_key_indices,
              tracks_build_rows?,
              probe_parts,
              context,
              @runtime_filters,
              -> { @build_mutex.synchronize { @shared_builds.delete(key); nil } }
            )
            c.register_attempt!
            c
          end

          begin
            probe_stream = probe_plan.execute(partition, coord.probe_context)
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
              output_projection: @output_projection,
              filter: @filter
            )
            coord.register_started!
            coord.start_build!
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
            output_projection: @output_projection,
            filter: @filter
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
        filter_flag = (f = @filter) ? " filter=#{f.predicate}" : ""
        write_line(io, indent, "HashJoinExec: type=#{@join_type}#{side}#{dict_flag}#{proj_flag} on=[#{pairs.join(" AND ")}]#{filter_flag}")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end

      # Direct-indexed O(1) join table for single integer equi-join keys whose
      # build-side value span `(max_key - min_key)` is at most `MIN_SPAN_LIMIT`
      # or `SPAN_PER_ROW` slots per build row, whichever is larger.
      # Replaces hashing + open-addressed probing with a single bounds check and
      # direct array load (`head[key - min_key]`), chaining duplicate build rows
      # through `next_row` in ascending build-row order.
      private class DenseIntJoinIndex
        # Minimum dense array span always permitted regardless of build row count.
        MIN_SPAN_LIMIT = 65_536_u64

        # Maximum dense array span permitted to bound memory allocation.
        MAX_SPAN_LIMIT = 268_435_456_u64

        # Maximum number of dense table slots allowed per build row.
        SPAN_PER_ROW = 8_u64

        # Smallest build-side key encoded as a `UInt64` offset origin.
        getter min_key : UInt64

        # Inclusive difference (`max_key - min_key`) covered by `#head`.
        getter span : UInt64

        # Direct-indexed table mapping `(key - min_key)` to the first matching build row, or `-1`.
        getter head : Array(Int32)

        # Next build row sharing the same key as each build row, or `-1` at chain end.
        getter next_row : Array(Int32)

        # Returns `true` if every non-null build-side key in this index is distinct.
        getter? unique_keys : Bool

        # Creates a `DenseIntJoinIndex` from prebuilt lookup tables.
        def initialize(
          @min_key : UInt64,
          @span : UInt64,
          @head : Array(Int32),
          @next_row : Array(Int32),
          @unique_keys : Bool,
        )
        end

        # Reinterprets a signed `Int64` join key as a `UInt64` for unsigned offset arithmetic.
        @[AlwaysInline]
        def self.to_u64_key(v : Int64) : UInt64
          v.to_u64!
        end

        # Sign-extends an `Int32` join key and reinterprets it as a `UInt64`.
        @[AlwaysInline]
        def self.to_u64_key(v : Int32) : UInt64
          v.to_i64.to_u64!
        end

        # Returns a `UInt64` join key unchanged.
        @[AlwaysInline]
        def self.to_u64_key(v : UInt64) : UInt64
          v
        end

        # Zero-extends a `UInt32` join key to `UInt64`.
        @[AlwaysInline]
        def self.to_u64_key(v : UInt32) : UInt64
          v.to_u64
        end

        # Attempts to build a dense direct-indexed table for integer column `col`,
        # yielding the byte reservation before allocating, or returns `nil` if
        # `col` is not a supported integer type or its span is too wide.
        def self.try_build(col : Arrow::ColumnArray, row_count : Int32, & : Int64 -> _) : DenseIntJoinIndex?
          return nil if row_count <= 0
          case col
          when Arrow::Int64Array  then try_build_typed(col, row_count) { |bytes| yield bytes }
          when Arrow::Int32Array  then try_build_typed(col, row_count) { |bytes| yield bytes }
          when Arrow::UInt64Array then try_build_typed(col, row_count) { |bytes| yield bytes }
          when Arrow::UInt32Array then try_build_typed(col, row_count) { |bytes| yield bytes }
          else                         nil
          end
        end

        # Computes key min/max for typed integer column `col` and populates the
        # direct-indexed `#head` and `#next_row` arrays when the span fits.
        private def self.try_build_typed(col : Arrow::PrimitiveArray(T), row_count : Int32, & : Int64 -> _) : DenseIntJoinIndex? forall T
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
          return nil if span > (row_count.to_u64 * SPAN_PER_ROW).clamp(MIN_SPAN_LIMIT, MAX_SPAN_LIMIT)

          yield (span.to_i64 + 1 + row_count) * sizeof(Int32)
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

      # Open-addressed flat hash table for single integer equi-join keys too sparse
      # for `DenseIntJoinIndex` (e.g. hashed `resource_id : UInt32` or `metric_id : UInt64`).
      # Uses Fibonacci multiply-shift hashing with power-of-2 capacity (L1-resident
      # at <= 25% load for up to `L1_ROWS` rows, <= 50% load beyond that)
      # and chains duplicate build rows in ascending build-row order via `next_row`.
      private class FlatIntJoinIndex
        # Build row threshold below which the table targets <= 25% load to stay L1-resident.
        L1_ROWS = 256

        # Maximum build row count supported by this flat integer hash table.
        MAX_ROWS = 268_435_456

        # 64-bit Fibonacci hashing multiplier (`floor(2^64 / phi)`).
        FIB_MULT = 11400714819323198485_u64

        # Open-addressed table of stored `UInt64` keys.
        getter keys : Array(UInt64)

        # First matching build row index for each slot, or `-1` if the slot is empty.
        getter heads : Array(Int32)

        # Next build row sharing the same key as each build row, or `-1` at chain end.
        getter next_row : Array(Int32)

        # Bitmask (`capacity - 1`) for power-of-2 linear probing wrap-around.
        getter mask : Int32

        # Right-shift amount (`64 - log2(capacity)`) extracting the top hash bits.
        getter shift : Int32

        # Returns `true` if every non-null build-side key in this index is distinct.
        getter? unique_keys : Bool

        # Creates a `FlatIntJoinIndex` from prebuilt open-addressed lookup arrays.
        def initialize(
          @keys : Array(UInt64),
          @heads : Array(Int32),
          @next_row : Array(Int32),
          @mask : Int32,
          @shift : Int32,
          @unique_keys : Bool,
        )
        end

        # Probes the open-addressed table for `k` and returns the first matching
        # build row index, or `-1` if absent.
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

        # Attempts to build a flat open-addressed integer hash table for `col`,
        # yielding the byte reservation before allocating, or returns `nil` if
        # `col` is unsupported or exceeds `MAX_ROWS`.
        def self.try_build(col : Arrow::ColumnArray, row_count : Int32, & : Int64 -> _) : FlatIntJoinIndex?
          return nil if row_count <= 0 || row_count > MAX_ROWS
          case col
          when Arrow::Int64Array  then try_build_typed(col, row_count) { |bytes| yield bytes }
          when Arrow::Int32Array  then try_build_typed(col, row_count) { |bytes| yield bytes }
          when Arrow::UInt64Array then try_build_typed(col, row_count) { |bytes| yield bytes }
          when Arrow::UInt32Array then try_build_typed(col, row_count) { |bytes| yield bytes }
          else                         nil
          end
        end

        # Populates the open-addressed flat hash table for typed integer column `col`.
        private def self.try_build_typed(col : Arrow::PrimitiveArray(T), row_count : Int32, & : Int64 -> _) : FlatIntJoinIndex? forall T
          ptr = col.values_ptr
          has_nulls = col.null_count > 0
          non_null_count = row_count - col.null_count
          return nil if non_null_count <= 0

          target = non_null_count <= L1_ROWS ? non_null_count * 4 : non_null_count * 2
          cap = 16
          bits = 4
          while cap < target
            cap <<= 1
            bits += 1
          end
          yield cap.to_i64 * (sizeof(UInt64) + sizeof(Int32)) + row_count.to_i64 * sizeof(Int32)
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

      # Maps a multi-column integer join key onto one integer, so such joins can
      # use the integer indexes rather than hashing encoded rows.
      #
      # Each column contributes its offset from the smallest build value, and the
      # offsets are combined like digits of a mixed-radix number.
      private class PackedJoinKeys
        # Marks probe rows that cannot match. Packed keys are never negative.
        NO_MATCH = -1_i64

        # Minimum value and inclusive span of one integer key column.
        private record Column, min : UInt64, span : UInt64

        # Creates a packer configured with per-column value ranges `columns`.
        def initialize(@columns : Array(Column))
        end

        # Returns `true` if `kind` is an integer-backed Arrow type eligible for key packing.
        def self.supported?(kind : Arrow::TypeKind) : Bool
          kind.int64? || kind.uint64? || kind.int32? || kind.uint32? || kind.timestamp? || kind.duration? || kind.date32?
        end

        # Returns `nil` when the value ranges of `cols` are too wide to combine.
        def self.try_new(cols : Array(Arrow::ColumnArray), row_count : Int32) : PackedJoinKeys?
          combinations = 1_u64
          columns = cols.map do |col|
            range = value_range(col, row_count) || return nil
            return nil if range.span >= Int64::MAX.to_u64 // combinations
            combinations *= range.span + 1
            range
          end
          new(columns)
        end

        # Packs `cols`, turning rows with a NULL into nulls.
        def pack_build(cols : Array(Arrow::ColumnArray), row_count : Int32, pool : Arrow::MemoryPool) : Arrow::Int64Array
          buffer = pack(cols, row_count, pool)
          return Arrow::Int64Array.new(buffer, row_count, nil) if cols.none? { |col| col.null_count > 0 }
          keys = buffer.as_ptr(Int64)
          valid = Arrow::ValidityBitmap.from_bools(Array(Bool).new(row_count) { |i| keys[i] != NO_MATCH }, pool: pool)
          Arrow::Int64Array.new(buffer, row_count, valid)
        end

        # Packs `cols`, writing `NO_MATCH` for rows with a NULL or a value outside the build range.
        def pack_probe(cols : Array(Arrow::ColumnArray), row_count : Int32, pool : Arrow::MemoryPool) : Arrow::Int64Array
          Arrow::Int64Array.new(pack(cols, row_count, pool), row_count, nil)
        end

        # Encodes `cols` across `row_count` rows into a mixed-radix `Int64` buffer,
        # writing `NO_MATCH` for rows with a NULL or out-of-range component.
        private def pack(cols : Array(Arrow::ColumnArray), row_count : Int32, pool : Arrow::MemoryPool) : Arrow::AlignedBuffer
          buffer = Arrow::AlignedBuffer.allocate(row_count.to_i64 * sizeof(Int64), pool: pool, zero: true)
          begin
            keys = buffer.as_ptr(Int64)
            cols.each_with_index do |col, i|
              dense = QueryFlow.materialize_if_constant(col, pool)
              begin
                case dense
                when Arrow::Int64Array  then append_digit(dense, row_count, @columns[i], keys)
                when Arrow::Int32Array  then append_digit(dense, row_count, @columns[i], keys)
                when Arrow::UInt64Array then append_digit(dense, row_count, @columns[i], keys)
                when Arrow::UInt32Array then append_digit(dense, row_count, @columns[i], keys)
                else                         raise UnsupportedError.new("Cannot join on #{col.class} as an integer key")
                end
              ensure
                dense.release unless dense.same?(col)
              end
            end
            buffer
          rescue ex
            buffer.release
            raise ex
          end
        end

        # Computes the min/span `Column` range of `col`, or returns `nil` if unsupported or all-null.
        private def self.value_range(col : Arrow::ColumnArray, row_count : Int32) : Column?
          case col
          when Arrow::Int64Array  then value_range_typed(col, row_count)
          when Arrow::Int32Array  then value_range_typed(col, row_count)
          when Arrow::UInt64Array then value_range_typed(col, row_count)
          when Arrow::UInt32Array then value_range_typed(col, row_count)
          end
        end

        # Scans typed integer column `col` to compute its non-null minimum and span.
        private def self.value_range_typed(col : Arrow::PrimitiveArray(T), row_count : Int32) : Column? forall T
          values = col.values_ptr
          has_nulls = col.null_count > 0
          min = T::MAX
          max = T::MIN
          row_count.times do |i|
            next if has_nulls && col.null?(i)
            value = values[i]
            min = value if value < min
            max = value if value > max
          end
          return nil if min > max
          low = DenseIntJoinIndex.to_u64_key(min)
          Column.new(low, DenseIntJoinIndex.to_u64_key(max) &- low)
        end

        # Folds one column's normalized digits into the running mixed-radix `keys` array.
        private def append_digit(col : Arrow::PrimitiveArray(T), row_count : Int32, column : Column, keys : Pointer(Int64)) : Nil forall T
          values = col.values_ptr
          has_nulls = col.null_count > 0
          min = column.min
          span = column.span
          radix = (span + 1).to_i64
          row_count.times do |i|
            digit = DenseIntJoinIndex.to_u64_key(values[i]) &- min
            if digit > span || keys[i] == NO_MATCH || (has_nulls && col.null?(i))
              keys[i] = NO_MATCH
            else
              keys[i] = keys[i] &* radix &+ digit.to_i64!
            end
          end
        end
      end

      # Hash table for join keys compared by their bytes: a string column, or encoded
      # rows. It reads the keys where they are instead of keeping a copy of them,
      # and chains the build rows of equal keys in ascending order.
      private class BytesJoinIndex
        # Returns `true` if every non-null build-side key inserted into this index is distinct.
        getter? unique_keys = true

        @keys : Arrow::Utf8ViewArray | Arrow::EncodedRows
        # The upper half of the hash of a key, and one more than its first row; 0 if free.
        @slots : Arrow::AlignedBuffer
        # The next row with the same key as each row, or -1.
        @next_rows : Arrow::AlignedBuffer
        @mask : UInt64

        # Owns `keys` if they are encoded rows, and otherwise needs the column to
        # outlive it. The block returns whether a row has a NULL key.
        def initialize(@keys, row_count : Int32, pool : Arrow::MemoryPool, & : Int32 -> Bool)
          capacity = Math.pw2ceil(Math.max(row_count.to_i64 * 2, 16_i64))
          @mask = capacity.to_u64 - 1
          @slots = Arrow::AlignedBuffer.allocate(capacity * sizeof(UInt64), pool: pool, zero: true)
          @next_rows = begin
            Arrow::AlignedBuffer.allocate(row_count.to_i64 * sizeof(Int32), pool: pool, zero: false)
          rescue ex
            @slots.release
            raise ex
          end
          # In reverse, so that a chain begins with its first row.
          (row_count - 1).downto(0) { |row| insert(row) unless yield row }
        end

        # Bytes that `row_count` rows need besides their keys.
        def self.size_bytes(row_count : Int32) : Int64
          Math.pw2ceil(Math.max(row_count.to_i64 * 2, 16_i64)) * sizeof(UInt64) + row_count.to_i64 * sizeof(Int32)
        end

        # Returns the first build row with the key `bytes`, or -1.
        @[AlwaysInline]
        def find(bytes : Bytes) : Int32
          hash = Arrow::RowEncoder.hash_bytes(bytes.to_unsafe, bytes.size)
          slots = @slots.as_ptr(UInt64)
          position = hash & @mask
          while (slot = slots[position]) != 0
            row = (slot.to_u32! &- 1).to_i32!
            return row if (slot ^ hash) >> 32 == 0 && key(row) == bytes
            position = (position &+ 1) & @mask
          end
          -1
        end

        # Returns the next build row with the same key as `row`, or -1.
        @[AlwaysInline]
        def next_row(row : Int32) : Int32
          @next_rows.as_ptr(Int32)[row]
        end

        # Releases the hash slot buffer, duplicate-chain buffer, and owned encoded keys.
        def release : Nil
          @slots.release
          @next_rows.release
          keys = @keys
          keys.release if keys.is_a?(Arrow::EncodedRows)
        end

        # Inserts build `row` at the head of its key chain in the open-addressed slot table.
        private def insert(row : Int32) : Nil
          bytes = key(row)
          hash = Arrow::RowEncoder.hash_bytes(bytes.to_unsafe, bytes.size)
          slots = @slots.as_ptr(UInt64)
          position = hash & @mask
          following = -1
          while (slot = slots[position]) != 0
            other = (slot.to_u32! &- 1).to_i32!
            if (slot ^ hash) >> 32 == 0 && key(other) == bytes
              following = other
              @unique_keys = false
              break
            end
            position = (position &+ 1) & @mask
          end
          @next_rows.as_ptr(Int32)[row] = following
          slots[position] = (hash & 0xFFFF_FFFF_0000_0000_u64) | (row.to_u64! &+ 1)
        end

        # Returns the raw byte slice representing the join key of build `row`.
        @[AlwaysInline]
        private def key(row : Int32) : Bytes
          case keys = @keys
          in Arrow::Utf8ViewArray then keys.raw_bytes(row)
          in Arrow::EncodedRows   then keys.row_bytes(row)
          end
        end
      end

      # Lookup structure from join key to build rows, choosing the cheapest
      # representation the keys allow. Exactly one of `dense`, `flat`, and
      # `bytes` is set.
      private class JoinIndex
        # Direct-indexed integer join table when keys are dense single/packed integers.
        getter dense : DenseIntJoinIndex? = nil

        # Open-addressed flat integer join table when keys are sparse single/packed integers.
        getter flat : FlatIntJoinIndex? = nil

        # Byte-oriented hash join table for string or general multi-column keys.
        getter bytes : BytesJoinIndex? = nil

        # Returns `true` if every non-null build-side key in this index is distinct.
        getter? unique_keys = true
        # Whether `bytes` holds the bytes of a single string key rather than encoded rows.
        getter? raw_key = false

        @packed : PackedJoinKeys? = nil

        # Builds the cheapest `JoinIndex` representation for `keys` in `batch`,
        # recording allocated index memory against `reservation`.
        def self.build(
          batch : Arrow::RecordBatch,
          keys : Array(Int32),
          probe_kinds : Array(Arrow::TypeKind),
          reservation : Arrow::MemoryReservation,
          pool : Arrow::MemoryPool,
        ) : JoinIndex
          index = new
          index.build(keys.map { |idx| batch[idx] }, batch.row_count, probe_kinds, reservation, pool)
          index
        end

        # Selects and constructs the dense, flat, packed-integer, or byte-based
        # index from `cols` across `row_count` build rows.
        protected def build(
          cols : Array(Arrow::ColumnArray),
          row_count : Int32,
          probe_kinds : Array(Arrow::TypeKind),
          reservation : Arrow::MemoryReservation,
          pool : Arrow::MemoryPool,
        ) : Nil
          kinds = cols.map(&.data_type.kind)
          same_kinds = kinds == probe_kinds
          if same_kinds && cols.size == 1
            return if build_integer(cols[0], row_count, reservation)
            @raw_key = kinds[0].utf8_view?
          elsif same_kinds && kinds.all? { |kind| PackedJoinKeys.supported?(kind) } && (packed = PackedJoinKeys.try_new(cols, row_count))
            packed_col = packed.pack_build(cols, row_count, pool)
            begin
              if build_integer(packed_col, row_count, reservation)
                @packed = packed
                return
              end
            ensure
              packed_col.release
            end
          end
          build_bytes(cols, row_count, reservation, pool)
        end

        # Yields the column to look up in `dense` or `flat` for the rows of `probe`.
        def with_probe_keys(probe : Arrow::RecordBatch, keys : Array(Int32), pool : Arrow::MemoryPool, &)
          packed = @packed
          return yield probe[keys[0]] unless packed
          packed_col = packed.pack_probe(keys.map { |idx| probe[idx] }, probe.row_count, pool)
          begin
            yield packed_col
          ensure
            packed_col.release
          end
        end

        # Releases any off-GC index buffers held by this `JoinIndex`.
        def release : Nil
          @bytes.try(&.release)
          @bytes = nil
          @dense = nil
          @flat = nil
        end

        # Attempts to build a dense or flat integer index for `col`, returning `true` on success.
        private def build_integer(col : Arrow::ColumnArray, row_count : Int32, reservation : Arrow::MemoryReservation) : Bool
          if dense = DenseIntJoinIndex.try_build(col, row_count) { |bytes| reservation.grow(bytes) }
            @dense = dense
            @unique_keys = dense.unique_keys?
            true
          elsif flat = FlatIntJoinIndex.try_build(col, row_count) { |bytes| reservation.grow(bytes) }
            @flat = flat
            @unique_keys = flat.unique_keys?
            true
          else
            false
          end
        end

        # Builds a `BytesJoinIndex` over either raw `Utf8ViewArray` bytes or `RowEncoder` rows.
        private def build_bytes(
          cols : Array(Arrow::ColumnArray),
          row_count : Int32,
          reservation : Arrow::MemoryReservation,
          pool : Arrow::MemoryPool,
        ) : Nil
          first = cols[0]
          keys = raw_key? && first.is_a?(Arrow::Utf8ViewArray) ? first : Arrow::RowEncoder.encode(cols, row_count, pool)
          begin
            reservation.grow(BytesJoinIndex.size_bytes(row_count))
            nullable = cols.select { |col| col.null_count > 0 }
            index = BytesJoinIndex.new(keys, row_count, pool) { |row| nullable.any?(&.null?(row)) }
          rescue ex
            keys.release if keys.is_a?(Arrow::EncodedRows)
            raise ex
          end
          @bytes = index
          @unique_keys = index.unique_keys?
        end
      end

      # Coordinates a single-partition build side shared safely across `P > 1`
      # probe partitions. Executes `build_plan.execute(0, context)` exactly ONCE
      # under `@build_mutex`, exposes the read-only hash table & retained build
      # batch to all probe partitions, and deterministically releases all build
      # resources when the final probe partition finishes or closes.
      private class SharedBuildCoordinator
        # Materialized build-side `RecordBatch` shared across all probe partitions, or `nil` when empty or spilled.
        getter build_batch : Arrow::RecordBatch? = nil

        # Read-only `JoinIndex` built over `#build_batch`, or `nil` when empty or spilled.
        getter index : JoinIndex? = nil

        # Returns `true` if the build side exceeded its memory budget and spilled into Grace partitions.
        getter? spilled_mode = false

        # Per-partition spill files written when `#spilled_mode?` is `true`.
        getter build_part_spills : Array(Array(SpillFile))
        # Whether each build row matched any probe row. Shared by all probe
        # partitions, which only ever set entries, so it needs no lock.
        getter build_matched : Array(Bool)? = nil
        # Context to execute the probe side with. The same for all of its
        # partitions, as operators identify a run by it.
        getter probe_context : TaskContext

        @runtime_filters : Array({RuntimeFilterSource, RuntimeFilterSlot})
        @build_plan : ExecutionPlan
        @build_keys : Array(Int32)
        @track_build_rows : Bool
        @context : TaskContext
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @disk : DiskManager?
        @spill_budget : Int64?
        @on_cleanup : Proc(Nil)
        @probe_kinds : Array(Arrow::TypeKind)
        @reservation : Arrow::MemoryReservation

        @build_mutex = Sync::Mutex.new
        @state_mutex = Sync::Mutex.new
        @built = false
        @build_error : Exception? = nil
        @total_partitions : Int32
        @in_flight_starts : Int32 = 0
        @started_streams : Int32 = 0
        @finished_streams : Int32 = 0
        @startup_failed : Bool = false
        @released = Atomic(Bool).new(false)
        @build_started = Atomic(Bool).new(false)

        # Creates a `SharedBuildCoordinator` that builds `build_plan` once for
        # `total_probe_partitions` probe partitions and publishes any `runtime_filters`.
        def initialize(
          @build_plan,
          @build_keys,
          probe_schema : Arrow::Schema,
          probe_keys : Array(Int32),
          @track_build_rows,
          total_probe_partitions : Int32,
          @context,
          runtime_filters : Array(RuntimeFilterSource),
          @on_cleanup,
        )
          @runtime_filters = runtime_filters.map { |source| {source, RuntimeFilterSlot.new} }
          @probe_context = if @runtime_filters.empty?
                             @context
                           else
                             @context.with_runtime_filters(@runtime_filters.to_h { |(source, slot)| {source.id, slot} })
                           end
          @pool = @context.memory_pool
          @cancellation = @context.cancellation
          @disk = @context.disk_manager
          @spill_budget = @context.spill_memory_budget
          @reservation = Arrow::MemoryReservation.new(@pool)
          @total_partitions = total_probe_partitions
          @build_part_spills = Array(Array(SpillFile)).new(HashJoinStream::SPILL_PARTITIONS) { [] of SpillFile }

          @probe_kinds = probe_keys.map { |idx| probe_schema[idx].data_type.kind }
        end

        # Records that a probe partition has begun setting up its stream.
        def register_attempt! : Nil
          @state_mutex.synchronize do
            @in_flight_starts += 1
          end
        end

        # Marks a previously registered probe partition as successfully started.
        def register_started! : Nil
          @state_mutex.synchronize do
            @in_flight_starts -= 1
            @started_streams += 1
          end
        end

        # Marks startup as failed after an exception during probe stream creation,
        # releasing shared build resources once all other in-flight and started streams finish.
        def abort_startup! : Nil
          should_release = @state_mutex.synchronize do
            @in_flight_starts -= 1
            @startup_failed = true
            @in_flight_starts == 0 && @finished_streams == @started_streams
          end
          release_all! if should_release
        end

        # Begins building in the background, so the builds of a chain of joins
        # overlap instead of each waiting for the join above it to ask for rows.
        def start_build! : Nil
          return if @build_started.swap(true)
          @context.spawn_work do
            ensure_built!
            Workers.wake(@total_partitions)
          rescue
            # Kept in `@build_error` and raised to every probe partition.
          end
        end

        # Ensures the build side has been materialized and indexed exactly once,
        # re-raising any cached build error to all calling probe partitions.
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
            ensure
              skip_runtime_filters
            end
          end
        end

        # Publishes the keys of the build side, or those of none if `batch` is `nil`.
        private def publish_runtime_filters(batch : Arrow::RecordBatch?) : Nil
          @runtime_filters.each do |source, slot|
            filter = batch ? RuntimeFilter.build(batch[@build_keys[source.key]]) : RuntimeFilter.none
            filter.try { |f| @reservation.grow(f.size_bytes) }
            slot.resolve(filter)
          end
        end

        # Lets scans that still wait for a filter go on without one.
        private def skip_runtime_filters : Nil
          @runtime_filters.each { |(_, slot)| slot.resolve(nil) }
        end

        # Records completion of one probe partition, yielding `build_batch` and
        # `build_matched` to the final partition when `emit_build_rows` is `true`
        # before releasing all shared build resources.
        def finish_partition(emit_build_rows : Bool, &block : Arrow::RecordBatch, Array(Bool) -> Nil) : Nil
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
              if is_normal_last && emit_build_rows && (bb = @build_batch) && (matched = @build_matched)
                yield bb, matched
              end
            ensure
              release_all!
            end
          end
        end

        # Safety-net GC finalizer that releases native build resources without acquiring mutexes.
        def finalize : Nil
          # Never acquire any mutex (including HashJoinExec#@build_mutex via @on_cleanup)
          # inside a GC finalizer to avoid deadlocking the GC thread.
          return if @released.swap(true)
          release_build_resources!
        end

        # Executes `#build_plan` partition 0, spilling to disk if the memory budget
        # is exceeded or otherwise concatenating and indexing the build batch.
        private def build_once! : Nil
          bstream = @build_plan.execute(0, @context)
          chunks = [] of Arrow::RecordBatch
          build_bytes = 0_i64
          budget = @spill_budget
          # Multi-partition Grace spill is supported for joins that do not need to
          # track matched build rows across partitions.
          allow_spill = !@disk.nil? && !budget.nil? && !@track_build_rows

          begin
            bstream.each_batch do |b|
              @cancellation.check!
              if b.empty?
                b.release
                next
              end
              if @released.get
                b.release
                return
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
            return publish_runtime_filters(nil) if chunks.empty?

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

        # Stores `dense` as `#build_batch`, publishes runtime filters, allocates
        # `#build_matched` if needed, and builds `#index`.
        private def build_index_from_batch!(dense : Arrow::RecordBatch) : Nil
          @build_batch = dense
          publish_runtime_filters(dense)
          @build_matched = Array(Bool).new(dense.row_count, false) if @track_build_rows
          @index = JoinIndex.build(dense, @build_keys, @probe_kinds, @reservation, @pool)
        end

        # Releases the build batch, join index, memory reservation, and any build spill files.
        private def release_build_resources! : Nil
          @build_batch.try(&.release)
          @build_batch = nil
          @index.try(&.release)
          @index = nil
          @build_matched = nil
          @reservation.release
          if disk = @disk
            @build_part_spills.each do |list|
              list.each { |sf| disk.delete_spill(sf) }
              list.clear
            end
          end
        end

        # Idempotently resolves any unresolved runtime filters, releases all build
        # resources under `@build_mutex`, and invokes `@on_cleanup`.
        private def release_all! : Nil
          return if @released.swap(true)
          skip_runtime_filters
          # Taking the mutex waits for a build that is still running, which stops
          # at its next batch, and keeps one that has not begun from starting.
          @build_mutex.synchronize do
            @built = true
            release_build_resources!
          end
          @on_cleanup.call
        end
      end

      # Build-probe hash join stream supporting in-memory shared or private builds,
      # Grace hash-join disk spilling, residual join filters, and dictionary preservation.
      private class HashJoinStream < RecordBatchStream
        # Effective output `Arrow::Schema` emitted by this join stream.
        getter schema : Arrow::Schema

        # Number of hash partitions used when spilling to disk in Grace hash-join mode.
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
        @filter : JoinFilter?
        # The join type as seen from the probe side: `Left` keeps unmatched probe
        # rows and `Right` unmatched build rows, whichever input each one is.
        @view : JoinType
        # What probing itself has to do; the rest happens in `finish_probe`.
        @probe_type : JoinType
        @track_build_rows : Bool
        # Whether only build rows are emitted, once probing has finished.
        @emit_build_only : Bool
        @out_is_build : Array(Bool)
        @out_col_idx : Array(Int32)
        @has_projected_build_cols : Bool
        @shared_released = Atomic(Bool).new(false)
        @reservation : Arrow::MemoryReservation

        @built = false
        @spilled_mode = false
        @grace_part_idx = 0
        @build_part_spills = Array(Array(SpillFile)).new(SPILL_PARTITIONS) { [] of SpillFile }
        @probe_part_spills = Array(Array(SpillFile)).new(SPILL_PARTITIONS) { [] of SpillFile }
        @closed = Atomic(Bool).new(false)
        @build_batch : Arrow::RecordBatch? = nil
        @index : JoinIndex? = nil
        @build_matched : Array(Bool)? = nil
        @ready = Deque(StreamMessage).new

        # Creates a `HashJoinStream` joining `left_stream` and `right_stream`
        # (or probing against `shared_build`) according to `join_type`.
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
          @filter = nil,
        )
          # With a filter, probing yields every key match and `apply_filter` then
          # applies the actual join semantics.
          @view = if @build_left && @join_type.left?
                    JoinType::Right
                  elsif @build_left && @join_type.right?
                    JoinType::Left
                  else
                    @join_type
                  end
          @emit_build_only = @build_left && (@join_type.left_semi? || @join_type.left_anti?)
          @track_build_rows = @emit_build_only || @view.right? || @view.full?
          @probe_type = @filter || @emit_build_only ? JoinType::Inner : @view
          @reservation = Arrow::MemoryReservation.new(@pool)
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

        # Hash-partitions `raw_batch` on `key_indices` into `SPILL_PARTITIONS`
        # buckets and spills each non-empty bucket to `disk`, appending to `dest_spills`.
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

        # Returns the streaming probe-side `RecordBatchStream`.
        private def probe_stream : RecordBatchStream
          (@build_left ? @right_stream : @left_stream).not_nil!
        end

        # Returns the build-side `RecordBatchStream`.
        private def build_stream : RecordBatchStream
          (@build_left ? @left_stream : @right_stream).not_nil!
        end

        # Returns the `Arrow::Schema` of the build side.
        private def build_schema : Arrow::Schema
          @build_left ? @left_schema : @right_schema
        end

        # Returns the `Arrow::Schema` of the probe side.
        private def probe_schema : Arrow::Schema
          @build_left ? @right_schema : @left_schema
        end

        # Returns the join key column indices on the build side.
        private def build_keys : Array(Int32)
          @build_left ? @left_keys : @right_keys
        end

        # Returns the join key column indices on the probe side.
        private def probe_keys : Array(Int32)
          @build_left ? @right_keys : @left_keys
        end

        # Builds the join index on the first call, then streams joined batches,
        # forwarded control messages, and any trailing tracked build rows.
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
                release_shared_partition!(emit_build_rows: @track_build_rows)
              else
                emit_tracked_build_rows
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

        # Closes both input streams, releases buffered and build-side resources,
        # and detaches from any `SharedBuildCoordinator`.
        def close : Nil
          return if @closed.swap(true)
          release_build_state
          cleanup_grace_spills
          release_shared_partition!(emit_build_rows: false)
          until @ready.empty?
            msg = @ready.shift
            msg.release if msg.is_a?(Arrow::RecordBatch)
          end
          @left_stream.try(&.close)
          @right_stream.try(&.close)
        end

        # Notifies `@shared_build` that this partition has finished, optionally
        # emitting tracked build rows if this is the final probe partition.
        private def release_shared_partition!(emit_build_rows : Bool) : Nil
          if coord = @shared_build
            return if @shared_released.swap(true)
            unless @spilled_mode
              @build_batch = nil
              @index = nil
              @build_matched = nil
            end
            coord.finish_partition(emit_build_rows) do |bb, matched|
              emit_build_rows(bb, matched)
            end
          end
        end

        # Materializes and indexes the build side once (or attaches to `@shared_build`),
        # switching to Grace hash-join spill mode if the memory budget is exceeded.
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
              @index = coord.index
              @build_matched = coord.build_matched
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

        # Stores `dense` as `#@build_batch`, allocates `#@build_matched` when
        # needed, and constructs `#@index`.
        private def build_index_from_batch!(dense : Arrow::RecordBatch) : Nil
          @build_batch = dense
          @build_matched = Array(Bool).new(dense.row_count, false) if @track_build_rows
          probe_kinds = probe_keys.map { |idx| probe_schema[idx].data_type.kind }
          @index = JoinIndex.build(dense, build_keys, probe_kinds, @reservation, @pool)
        end

        # Delegates batch hash-partitioning and spilling to `HashJoinStream.partition_batch_to_disk`.
        private def partition_batch_to_disk(
          raw_batch : Arrow::RecordBatch,
          key_indices : Array(Int32),
          dest_spills : Array(Array(SpillFile)),
          expected_schema : Arrow::Schema? = nil,
        ) : Nil
          HashJoinStream.partition_batch_to_disk(raw_batch, key_indices, dest_spills, @disk.not_nil!, @pool, expected_schema)
        end

        # Joins spilled Grace hash-join partitions one at a time, enqueueing joined
        # batches into `@ready` and returning the next available `StreamMessage`.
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

              emit_tracked_build_rows
            ensure
              release_build_state
            end
          end

          if @ready.empty?
            cleanup_grace_spills
            release_shared_partition!(emit_build_rows: false)
            return EndOfStream.new
          end
          @ready.shift
        end

        # Deletes any temporary Grace hash-join spill files owned by this stream.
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

        # Probes the join index with `raw_probe`, dispatching to the fastest
        # specialized index path and returning the joined `RecordBatch` or `nil`.
        private def probe_batch(raw_probe : Arrow::RecordBatch) : Arrow::RecordBatch?
          probe = raw_probe.filtered? ? Arrow::Kernels.compact(raw_probe, @pool) : raw_probe.retain
          begin
            row_count = probe.row_count
            pkeys = probe_keys
            unique_inner = @join_type.inner? && @filter.nil?

            # Direct-indexed O(1) fast path for dense integer keys:
            # zero hashing, zero FlatGroupTable probing!
            index = @index
            if index && (dense_idx = index.dense)
              if unique_inner && dense_idx.unique_keys?
                return index.with_probe_keys(probe, pkeys, @pool) do |keys|
                  probe_inner_unique_dense(probe, keys, row_count, dense_idx)
                end
              end

              probe_indices = Array(Int32).new(row_count)
              build_indices = Array(Int32).new(row_count)
              probe_is_identity = index.with_probe_keys(probe, pkeys, @pool) do |keys|
                probe_dense_general(keys, row_count, dense_idx, probe_indices, build_indices)
              end
              return finish_probe(probe, probe_indices, build_indices, probe_is_identity)
            end

            # Open-addressed flat hash table for sparse integer keys:
            # 1 multiply-shift hash + flat probe, bypassing FlatGroupTable completely!
            if index && (flat_idx = index.flat)
              if unique_inner && flat_idx.unique_keys?
                return index.with_probe_keys(probe, pkeys, @pool) do |keys|
                  probe_inner_unique_flat(probe, keys, row_count, flat_idx)
                end
              end

              probe_indices = Array(Int32).new(row_count)
              build_indices = Array(Int32).new(row_count)
              probe_is_identity = index.with_probe_keys(probe, pkeys, @pool) do |keys|
                probe_flat_general(keys, row_count, flat_idx, probe_indices, build_indices)
              end
              return finish_probe(probe, probe_indices, build_indices, probe_is_identity)
            end

            # Fast zero-GC path for INNER JOIN with unique build keys & single string key:
            # writes directly into off-GC SelectionVector buffers (zero GC Array(Int32)#push,
            # zero nested Array derefs, uses Kernels.take without ValidityBitmapBuilder!).
            if unique_inner && (index.nil? || (index.unique_keys? && index.raw_key?))
              return nil unless bytes_idx = index.try(&.bytes)
              return probe_inner_unique_utf8(probe, probe[pkeys[0]].as(Arrow::Utf8ViewArray), row_count, bytes_idx)
            end

            probe_indices = Array(Int32).new(row_count)
            build_indices = Array(Int32).new(row_count)
            probe_is_identity = true

            if index && (bytes_idx = index.bytes)
              if index.raw_key?
                keys = probe[pkeys[0]].as(Arrow::Utf8ViewArray)
                has_nulls = keys.null_count > 0
                probe_is_identity = probe_bytes_general(row_count, bytes_idx, probe_indices, build_indices) do |pr|
                  has_nulls && keys.null?(pr) ? nil : keys.raw_bytes(pr)
                end
              else
                key_cols = pkeys.map { |idx| probe[idx] }
                nullable = key_cols.select { |col| col.null_count > 0 }
                encoded = Arrow::RowEncoder.encode(key_cols, row_count, @pool)
                begin
                  probe_is_identity = probe_bytes_general(row_count, bytes_idx, probe_indices, build_indices) do |pr|
                    nullable.any?(&.null?(pr)) ? nil : encoded.row_bytes(pr)
                  end
                ensure
                  encoded.release
                end
              end
            else
              probe_is_identity = false
              if @probe_type.left? || @probe_type.full?
                row_count.times do |pr|
                  probe_indices << pr
                  build_indices << -1
                end
                probe_is_identity = true
              elsif @probe_type.left_anti?
                row_count.times { |pr| probe_indices << pr }
                probe_is_identity = true
              end
            end

            finish_probe(probe, probe_indices, build_indices, probe_is_identity)
          ensure
            probe.release
          end
        end

        # Applies the residual filter, records matched build rows, and gathers output columns.
        private def finish_probe(
          probe : Arrow::RecordBatch,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
          probe_is_identity : Bool,
        ) : Arrow::RecordBatch?
          if filter = @filter
            probe_indices, build_indices = apply_filter(filter, probe, probe_indices, build_indices)
            # Unless probe rows can repeat while others are missing, having as many
            # output rows as probe rows means each appears exactly once.
            probe_is_identity = !(@view.right? || @view.inner?)
          end
          if @emit_build_only
            if matched = @build_matched
              build_indices.each { |br| matched[br] = true }
            end
            return nil
          end
          return nil if probe_indices.empty?
          probe_is_identity = false unless probe_indices.size == probe.row_count
          materialize_join_output(probe, @build_batch, probe_indices, build_indices, probe_is_identity)
        end

        # Reduces key matches (grouped by ascending probe row) to those passing
        # `filter`, recording the build rows among them if needed, then adds or
        # drops probe rows as the join type requires.
        private def apply_filter(
          filter : JoinFilter,
          probe : Arrow::RecordBatch,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
        ) : {Array(Int32), Array(Int32)}
          passed = probe_indices.empty? ? [] of Bool : evaluate_filter(filter, probe, probe_indices, build_indices)
          semi = @view.left_semi? && !@emit_build_only
          anti = @view.left_anti? && !@emit_build_only
          keep_unmatched = @view.left? || @view.full?
          out_probe = Array(Int32).new(probe.row_count)
          out_build = Array(Int32).new(semi || anti ? 0 : probe.row_count)
          pair = 0
          probe.row_count.times do |pr|
            matched = false
            while pair < probe_indices.size && probe_indices.unsafe_fetch(pair) == pr
              if passed.unsafe_fetch(pair)
                matched = true
                unless semi || anti
                  br = build_indices.unsafe_fetch(pair)
                  out_probe << pr
                  out_build << br
                  @build_matched.try { |matched_rows| matched_rows[br] = true }
                end
              end
              pair += 1
            end
            if semi ? matched : (anti && !matched)
              out_probe << pr
            elsif keep_unmatched && !matched
              out_probe << pr
              out_build << -1
            end
          end
          {out_probe, out_build}
        end

        # Returns whether each candidate pair satisfies `filter` (NULL counts as false).
        private def evaluate_filter(
          filter : JoinFilter,
          probe : Arrow::RecordBatch,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
        ) : Array(Bool)
          build = @build_batch.not_nil!
          pairs = probe_indices.size
          cols = Array(Arrow::ColumnArray).new(filter.schema.size)
          begin
            left, left_rows, right, right_rows = probe, probe_indices, build, build_indices
            left, left_rows, right, right_rows = right, right_rows, left, left_rows if @build_left
            filter.left_indices.each { |ci| cols << Arrow::Kernels.take_nullable(left[ci], left_rows, @pool) }
            filter.right_indices.each { |ci| cols << Arrow::Kernels.take_nullable(right[ci], right_rows, @pool) }
            candidates = Arrow::RecordBatch.new(filter.schema, cols, pairs, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          end

          begin
            raw = filter.predicate.evaluate(candidates, @pool)
            begin
              dense = QueryFlow.materialize_if_constant(raw, @pool)
              begin
                mask = dense.as(Arrow::BooleanArray)
                Array(Bool).new(pairs) { |i| mask.valid?(i) && mask.raw_value(i) }
              ensure
                dense.release unless dense.same?(raw)
              end
            ensure
              raw.release
            end
          ensure
            candidates.release
          end
        end

        # Fast path for unfiltered `INNER JOIN` with unique dense integer build keys,
        # writing matching indices directly into off-GC selection buffers.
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

        # Fast path for unfiltered `INNER JOIN` with unique flat-hashed integer build keys,
        # writing matching indices directly into off-GC selection buffers.
        private def probe_inner_unique_flat(
          probe : Arrow::RecordBatch,
          col : Arrow::ColumnArray,
          row_count : Int32,
          flat_idx : FlatIntJoinIndex,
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
                      probe_inner_unique_flat_typed(col, row_count, flat_idx, p_ptr, b_ptr, has_nulls)
                    when Arrow::Int32Array
                      probe_inner_unique_flat_typed(col, row_count, flat_idx, p_ptr, b_ptr, has_nulls)
                    when Arrow::UInt64Array
                      probe_inner_unique_flat_typed(col, row_count, flat_idx, p_ptr, b_ptr, has_nulls)
                    when Arrow::UInt32Array
                      probe_inner_unique_flat_typed(col, row_count, flat_idx, p_ptr, b_ptr, has_nulls)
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

        # Typed inner loop probing `flat_idx` for unique integer matches, returning match count.
        private def probe_inner_unique_flat_typed(
          col : Arrow::PrimitiveArray(T),
          row_count : Int32,
          flat_idx : FlatIntJoinIndex,
          p_ptr : Pointer(UInt32),
          b_ptr : Pointer(UInt32),
          has_nulls : Bool,
        ) : Int32 forall T
          ptr = col.values_ptr
          keys_ptr = flat_idx.keys.to_unsafe
          heads_ptr = flat_idx.heads.to_unsafe
          mask = flat_idx.mask
          shift = flat_idx.shift
          out_n = 0

          if has_nulls
            pr = 0
            while pr < row_count
              unless col.null?(pr)
                k = DenseIntJoinIndex.to_u64_key(ptr[pr])
                slot = ((k &* FlatIntJoinIndex::FIB_MULT) >> shift).to_i32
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
              slot = ((k &* FlatIntJoinIndex::FIB_MULT) >> shift).to_i32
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

        # General probe dispatcher against `flat_idx` supporting duplicates and all join types.
        private def probe_flat_general(
          col : Arrow::ColumnArray,
          row_count : Int32,
          flat_idx : FlatIntJoinIndex,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
        ) : Bool
          has_nulls = col.null_count > 0
          case col
          when Arrow::Int64Array
            probe_flat_general_typed(col, row_count, flat_idx, probe_indices, build_indices, has_nulls)
          when Arrow::Int32Array
            probe_flat_general_typed(col, row_count, flat_idx, probe_indices, build_indices, has_nulls)
          when Arrow::UInt64Array
            probe_flat_general_typed(col, row_count, flat_idx, probe_indices, build_indices, has_nulls)
          when Arrow::UInt32Array
            probe_flat_general_typed(col, row_count, flat_idx, probe_indices, build_indices, has_nulls)
          else
            false
          end
        end

        # Typed general probe loop against `flat_idx`, returning `true` if probe rows map 1:1 in order.
        private def probe_flat_general_typed(
          col : Arrow::PrimitiveArray(T),
          row_count : Int32,
          flat_idx : FlatIntJoinIndex,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
          has_nulls : Bool,
        ) : Bool forall T
          ident = true
          is_inner = @probe_type.inner?
          is_left_or_full = @probe_type.left? || @probe_type.full?
          is_left_anti = @probe_type.left_anti?
          ptr = col.values_ptr
          next_ptr = flat_idx.next_row.to_unsafe
          rm = @build_matched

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

            br = flat_idx.find_head(DenseIntJoinIndex.to_u64_key(ptr[pr]))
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
                case @probe_type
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

        # Materializes an `INNER JOIN` output batch directly from off-GC selection vectors,
        # retaining probe columns zero-copy when `probe_sel` is `nil`.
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

        # Wraps `bc` and `keys_buf` in a zero-copy `Arrow::DictionaryArray` of length `out_n`.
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

        # Typed inner loop probing `dense_idx` for unique integer matches, returning match count.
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

        # General probe dispatcher against `dense_idx` supporting duplicates and all join types.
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

        # Typed general probe loop against `dense_idx`, returning `true` if probe rows map 1:1 in order.
        private def probe_dense_general_typed(
          col : Arrow::PrimitiveArray(T),
          row_count : Int32,
          dense_idx : DenseIntJoinIndex,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
          has_nulls : Bool,
        ) : Bool forall T
          ident = true
          is_inner = @probe_type.inner?
          is_left_or_full = @probe_type.left? || @probe_type.full?
          is_left_anti = @probe_type.left_anti?
          ptr = col.values_ptr
          head_ptr = dense_idx.head.to_unsafe
          next_ptr = dense_idx.next_row.to_unsafe
          min_k = dense_idx.min_key
          span_u = dense_idx.span
          rm = @build_matched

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
                case @probe_type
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

        # Fast path for unfiltered `INNER JOIN` on a single unique `Utf8ViewArray`
        # key, caching consecutive identical string views to skip redundant lookups.
        private def probe_inner_unique_utf8(
          probe : Arrow::RecordBatch,
          col : Arrow::Utf8ViewArray,
          row_count : Int32,
          index : BytesJoinIndex,
        ) : Arrow::RecordBatch?
          probe_sel_buf = Arrow::AlignedBuffer.allocate(row_count * sizeof(UInt32), pool: @pool, zero: false)
          build_sel_buf = Arrow::AlignedBuffer.allocate(row_count * sizeof(UInt32), pool: @pool, zero: false)
          probe_buf_owned = true
          build_buf_owned = true
          p_ptr = probe_sel_buf.as_ptr(UInt32)
          b_ptr = build_sel_buf.as_ptr(UInt32)
          has_nulls = col.null_count > 0
          out_n = 0

          begin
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
              found = index.find(col.raw_bytes(pr))
              if found >= 0
                br = found.to_u32!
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

        # Looks up the key the block returns for every probe row, `nil` if it is NULL.
        private def probe_bytes_general(
          row_count : Int32,
          index : BytesJoinIndex,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
          & : Int32 -> Bytes?
        ) : Bool
          ident = true
          matched = @filter.nil? ? @build_matched : nil
          semi = @probe_type.left_semi?
          anti = @probe_type.left_anti?
          outer = @probe_type.left? || @probe_type.full?
          row_count.times do |pr|
            key = yield pr
            br = key ? index.find(key) : -1
            if br < 0
              if outer
                probe_indices << pr
                build_indices << -1
              elsif anti
                probe_indices << pr
              else
                ident = false
              end
            elsif semi
              probe_indices << pr
            elsif anti
              ident = false
            else
              ident = false if index.next_row(br) >= 0
              while br >= 0
                probe_indices << pr
                build_indices << br
                matched[br] = true if matched
                br = index.next_row(br)
              end
            end
          end
          ident
        end

        # Emits the build rows this join still owes when it does not share its build
        # side with other partitions.
        private def emit_tracked_build_rows : Nil
          return unless @track_build_rows
          build = @build_batch
          matched = @build_matched
          emit_build_rows(build, matched) if build && matched
        end

        # Emits the matched rows of `build` for a semi join, or the unmatched ones
        # otherwise, with NULLs for any probe columns.
        private def emit_build_rows(build : Arrow::RecordBatch, matched : Array(Bool)) : Nil
          wanted = @join_type.left_semi?
          rows = [] of Int32
          matched.each_with_index { |flag, row| rows << row if flag == wanted }
          return if rows.empty?

          out_n_cols = @out_is_build.size
          cols = Array(Arrow::ColumnArray).new(out_n_cols)
          begin
            i = 0
            while i < out_n_cols
              ci = @out_col_idx.unsafe_fetch(i)
              if @out_is_build.unsafe_fetch(i)
                cols << Arrow::Kernels.take_nullable(build.columns.unsafe_fetch(ci), rows, @pool)
              else
                cols << null_array_for(probe_schema[ci].data_type, rows.size)
              end
              i += 1
            end
            @ready << Arrow::RecordBatch.new(@schema, cols, rows.size, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        end

        # Gathers probe and build columns according to `probe_indices` and
        # `build_indices`, retaining probe columns zero-copy when `probe_is_identity`
        # is `true` and emitting zero-copy dictionaries for eligible small build columns.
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
               (@view.inner? || @view.right? || !build_indices.includes?(-1))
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

        # Builds an all-null column array of type `dt` with `length` rows.
        private def null_array_for(dt : Arrow::DataType, length : Int32) : Arrow::ColumnArray
          ScalarValue.null(dt).to_array(length, @pool)
        end

        # Releases the local build batch, join index, and memory reservation when
        # not owned by a live in-memory `SharedBuildCoordinator`.
        @[AlwaysInline]
        private def release_build_state : Nil
          if @shared_build.nil? || @spilled_mode
            @build_batch.try(&.release)
            @index.try(&.release)
            @reservation.release
          end
          @build_batch = nil
          @index = nil
          @build_matched = nil
        end
      end
    end
  end
end
