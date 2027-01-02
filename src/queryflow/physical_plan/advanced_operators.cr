require "./execution_plan"
require "./sort"
require "./window"
require "../physical_expr/physical_expr"
require "queryflow-common"

module QueryFlow
  module Physical
    # Non-equi Nested Loop Join operator supporting `Inner`, `Left`, `Right`,
    # `Full`, `LeftSemi`, and `LeftAnti` joins with an arbitrary `PhysicalExpr`
    # join predicate evaluated vectorized over `[left..., right...]` columns.
    #
    # ```
    # filter = QueryFlow::PhysicalBinary.new(
    #   QueryFlow::PhysicalColumn.new("a", 0, Arrow::DataType.int64),
    #   QueryFlow::BinaryOp::Lt,
    #   QueryFlow::PhysicalColumn.new("b", 1, Arrow::DataType.int64),
    # )
    # join = QueryFlow::Physical::NestedLoopJoinExec.new(
    #   left_plan,
    #   right_plan,
    #   filter,
    #   QueryFlow::JoinType::Inner,
    #   output_schema,
    # )
    # batches = join.execute(0, ctx).collect_batches
    # ```
    class NestedLoopJoinExec < ExecutionPlan
      # Returns the left (probe-side) input execution plan.
      getter left : ExecutionPlan

      # Returns the right (build-side) input execution plan.
      getter right : ExecutionPlan

      # Returns the join predicate evaluated against combined `[left..., right...]` columns.
      getter filter : PhysicalExpr

      # Returns the join semantics (`Inner`, `Left`, `Right`, `Full`, `LeftSemi`, or `LeftAnti`).
      getter join_type : JoinType

      # Returns the output Arrow schema produced by this join operator.
      getter schema : Arrow::Schema

      # Returns the schema of the candidate batch passed to `#filter`.
      getter filter_schema : Arrow::Schema

      # Creates a new `NestedLoopJoinExec` operator.
      #
      # `filter_schema` defaults to `schema` and must describe the combined
      # `[left..., right...]` columns expected by `filter` (which differs from
      # `schema` for `LeftSemi` and `LeftAnti` joins).
      def initialize(
        @left : ExecutionPlan,
        @right : ExecutionPlan,
        @filter : PhysicalExpr,
        @join_type : JoinType,
        @schema : Arrow::Schema,
        @filter_schema : Arrow::Schema = @schema,
      )
      end

      # Returns `Boundedness::Unbounded` if either input is unbounded, otherwise `Boundedness::Bounded`.
      def boundedness : Boundedness
        if @left.boundedness.unbounded? || @right.boundedness.unbounded?
          Boundedness::Unbounded
        else
          Boundedness::Bounded
        end
      end

      # Requires a single partition for both left and right inputs.
      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new, Distribution::SinglePartition.new] of Distribution
      end

      # Returns the left and right child plans.
      def children : Array(ExecutionPlan)
        [@left, @right] of ExecutionPlan
      end

      # Returns a copy of this join operator with `children` (`[left, right]`) replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        NestedLoopJoinExec.new(children[0], children[1], @filter, @join_type, @schema, @filter_schema)
      end

      # Executes the nested loop join, materializing the right input and streaming
      # matched rows from the left input.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        left_s = @left.execute(0, context)
        right_s = begin
          @right.execute(0, context)
        rescue ex
          left_s.close
          raise ex
        end
        NestedLoopJoinStream.new(
          left_s, right_s, @left.schema, @right.schema, @filter, @join_type, @schema, @filter_schema,
          context.memory_pool, context.cancellation
        )
      end

      # Writes a human-readable representation of this operator and its children to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "NestedLoopJoinExec: type=#{@join_type} filter=#{@filter}")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end

      # Pull-based stream executing a nested-loop join by materializing the right
      # input once and probing it with each incoming left batch.
      private class NestedLoopJoinStream < RecordBatchStream
        # Returns the output `Arrow::Schema` produced by the join.
        getter schema : Arrow::Schema

        @left : RecordBatchStream
        @right : RecordBatchStream
        @left_schema : Arrow::Schema
        @right_schema : Arrow::Schema
        @filter : PhysicalExpr
        @join_type : JoinType
        @filter_schema : Arrow::Schema
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken

        @right_batch : Arrow::RecordBatch? = nil
        @right_matched : Array(Bool)? = nil
        @built = false
        @closed = false
        @ready = Deque(StreamMessage).new

        # Creates a `NestedLoopJoinStream` joining `left` and `right` under `filter`.
        def initialize(
          @left, @right, @left_schema, @right_schema, @filter, @join_type, @schema, @filter_schema,
          @pool, @cancellation,
        )
        end

        # Pulls the next joined `RecordBatch` or control message, emitting any
        # unmatched right rows for `Right`/`Full` joins upon left `EndOfStream`.
        def next_message : StreamMessage
          return @ready.shift unless @ready.empty?
          return EndOfStream.new if @closed
          @cancellation.check!

          ensure_right_loaded!

          loop do
            @cancellation.check!
            msg = @left.next_message
            case msg
            when EndOfStream
              emit_unmatched_right if @join_type.right? || @join_type.full?
              release_right
              @ready << EndOfStream.new
              return @ready.shift
            when Arrow::RecordBatch
              begin
                next if msg.empty?
                if joined = process_left_batch(msg)
                  return joined
                end
              ensure
                msg.release
              end
            else
              return msg
            end
          end
        end

        # Releases the materialized right batch, drains queued messages, and closes both inputs.
        def close : Nil
          return if @closed
          @closed = true
          release_right
          until @ready.empty?
            msg = @ready.shift
            msg.release if msg.is_a?(Arrow::RecordBatch)
          end
          @left.close
          @right.close
        end

        # Materializes and concatenates the entire right input stream once on first pull.
        private def ensure_right_loaded! : Nil
          return if @built
          @built = true
          chunks = [] of Arrow::RecordBatch
          begin
            @right.each_batch do |b|
              @cancellation.check!
              if b.empty?
                b.release
              else
                chunks << b
              end
            end
            unless chunks.empty?
              dense = Arrow::Kernels.concat_batches(chunks, @right_schema, @pool)
              @right_batch = dense
              if @join_type.right? || @join_type.full?
                @right_matched = Array(Bool).new(dense.row_count, false)
              end
            end
          ensure
            chunks.each(&.release)
          end
        end

        # Evaluates `#filter` against every left row paired with all right rows
        # and returns the resulting joined batch, or `nil` if no rows matched.
        private def process_left_batch(raw_left : Arrow::RecordBatch) : Arrow::RecordBatch?
          left_dense = raw_left.filtered? ? Arrow::Kernels.compact(raw_left, @pool) : raw_left.retain
          begin
            l_rows = left_dense.row_count
            rb = @right_batch
            if rb.nil? || rb.empty?
              if @join_type.left? || @join_type.full?
                l_idx = Array(Int32).new(l_rows) { |i| i }
                r_idx = Array(Int32).new(l_rows, -1)
                return build_output(left_dense, nil, l_idx, r_idx)
              elsif @join_type.left_anti?
                return left_dense.retain
              else
                return nil
              end
            end

            r_rows = rb.row_count
            l_indices = [] of Int32
            r_indices = [] of Int32

            l_rows.times do |lr|
              @cancellation.check!
              # Construct candidate batch: each left column sliced to 1 row wrapped as ConstantArray(r_rows) + right columns
              cand_cols = Array(Arrow::ColumnArray).new(@filter_schema.size)
              begin
                left_dense.columns.each do |lc|
                  one = lc.slice(lr, 1)
                  cand_cols << Arrow::ConstantArray.new(one, r_rows)
                end
                rb.columns.each { |rc| cand_cols << rc.retain }
                cand_batch = Arrow::RecordBatch.new(@filter_schema, cand_cols, r_rows, nil)
              rescue ex
                cand_cols.each(&.release)
                raise ex
              end

              matched_any = false
              begin
                mask_raw = @filter.evaluate(cand_batch, @pool)
                begin
                  mask_dense = QueryFlow.materialize_if_constant(mask_raw, @pool)
                  begin
                    mask = mask_dense.as(Arrow::BooleanArray)
                    r_rows.times do |rr|
                      next unless mask.valid?(rr) && mask.raw_value(rr)
                      matched_any = true
                      if rm = @right_matched
                        rm[rr] = true
                      end
                      case @join_type
                      when .left_semi?
                        l_indices << lr
                        break
                      when .left_anti?
                        break
                      else
                        l_indices << lr
                        r_indices << rr
                      end
                    end
                  ensure
                    mask_dense.release unless mask_dense.same?(mask_raw)
                  end
                ensure
                  mask_raw.release
                end
              ensure
                cand_batch.release
              end

              unless matched_any
                if @join_type.left? || @join_type.full?
                  l_indices << lr
                  r_indices << -1
                elsif @join_type.left_anti?
                  l_indices << lr
                end
              end
            end

            return nil if l_indices.empty?
            build_output(left_dense, rb, l_indices, r_indices)
          ensure
            left_dense.release
          end
        end

        # Gathers matched left and right columns by index into an output `RecordBatch`,
        # filling `-1` indices with nulls for outer joins.
        private def build_output(
          left_b : Arrow::RecordBatch,
          right_b : Arrow::RecordBatch?,
          l_indices : Array(Int32),
          r_indices : Array(Int32),
        ) : Arrow::RecordBatch
          out_len = l_indices.size
          cols = Array(Arrow::ColumnArray).new(@schema.size)
          begin
            left_b.columns.each { |lc| cols << Arrow::Kernels.take_nullable(lc, l_indices, @pool) }
            unless @join_type.left_semi? || @join_type.left_anti?
              if rb = right_b
                rb.columns.each { |rc| cols << Arrow::Kernels.take_nullable(rc, r_indices, @pool) }
              else
                @right_schema.fields.each { |rf| cols << ScalarValue.null(rf.data_type).to_array(out_len, @pool) }
              end
            end
            Arrow::RecordBatch.new(@schema, cols, out_len, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        end

        # Appends a batch of unmatched right rows paired with null left columns
        # to `@ready` for `Right` and `Full` outer joins.
        private def emit_unmatched_right : Nil
          rb = @right_batch
          rm = @right_matched
          return unless rb && rm
          unmatched = [] of Int32
          rm.each_with_index { |matched, rr| unmatched << rr unless matched }
          return if unmatched.empty?

          cols = Array(Arrow::ColumnArray).new(@schema.size)
          begin
            @left_schema.fields.each { |lf| cols << ScalarValue.null(lf.data_type).to_array(unmatched.size, @pool) }
            rb.columns.each { |rc| cols << Arrow::Kernels.take_nullable(rc, unmatched, @pool) }
            @ready << Arrow::RecordBatch.new(@schema, cols, unmatched.size, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        end

        # Releases the materialized right batch and clears right-match tracking.
        private def release_right : Nil
          @right_batch.try(&.release)
          @right_batch = nil
          @right_matched = nil
        end
      end
    end

    # Streaming Sort-Merge Equi-Join operator (`O(N + M)` over sorted inputs).
    # Declares `required_input_ordering` on both children so `EnforceSorting`
    # automatically inserts `SortExec` when inputs are not already ordered.
    #
    # ```
    # smj = QueryFlow::Physical::SortMergeJoinExec.new(
    #   left_plan,
    #   right_plan,
    #   [0],
    #   [0],
    #   QueryFlow::JoinType::Left,
    #   output_schema,
    # )
    # batches = smj.execute(0, ctx).collect_batches
    # ```
    class SortMergeJoinExec < ExecutionPlan
      # Returns the left input execution plan.
      getter left : ExecutionPlan

      # Returns the right input execution plan.
      getter right : ExecutionPlan

      # Returns the join key column indices in `#left`'s schema.
      getter left_key_indices : Array(Int32)

      # Returns the join key column indices in `#right`'s schema.
      getter right_key_indices : Array(Int32)

      # Returns the join semantics (`Inner`, `Left`, `Right`, `Full`, `LeftSemi`, or `LeftAnti`).
      getter join_type : JoinType

      # Returns the output Arrow schema produced by this join operator.
      getter schema : Arrow::Schema

      # Creates a new `SortMergeJoinExec` joining `left` and `right` on
      # `left_key_indices` = `right_key_indices`.
      def initialize(
        @left : ExecutionPlan,
        @right : ExecutionPlan,
        @left_key_indices : Array(Int32),
        @right_key_indices : Array(Int32),
        @join_type : JoinType,
        @schema : Arrow::Schema,
      )
      end

      # Returns `Boundedness::Unbounded` if either input is unbounded, otherwise `Boundedness::Bounded`.
      def boundedness : Boundedness
        if @left.boundedness.unbounded? || @right.boundedness.unbounded?
          Boundedness::Unbounded
        else
          Boundedness::Bounded
        end
      end

      # Requires a single partition for both left and right inputs.
      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new, Distribution::SinglePartition.new] of Distribution
      end

      # Requires both inputs to be sorted ascending (nulls last) on their respective join keys.
      def required_input_ordering : Array(Array(PhysicalSortExpr)?)
        l_ord = @left_key_indices.map do |idx|
          f = @left.schema[idx]
          PhysicalSortExpr.new(PhysicalColumn.new(f.name, idx, f.data_type, f.nullable?), asc: true, nulls_first: false)
        end
        r_ord = @right_key_indices.map do |idx|
          f = @right.schema[idx]
          PhysicalSortExpr.new(PhysicalColumn.new(f.name, idx, f.data_type, f.nullable?), asc: true, nulls_first: false)
        end
        [l_ord.as(Array(PhysicalSortExpr)?), r_ord.as(Array(PhysicalSortExpr)?)]
      end

      # Returns the preserved ascending key ordering on the left join keys, or `nil`
      # for `Right` and `Full` joins where unmatched right rows can break left-key order.
      def output_ordering : Array(PhysicalSortExpr)?
        return nil if @join_type.right? || @join_type.full?
        @left_key_indices.map do |idx|
          f = @schema[idx]
          PhysicalSortExpr.new(PhysicalColumn.new(f.name, idx, f.data_type, f.nullable?), asc: true, nulls_first: false)
        end
      end

      # Returns the left and right child plans.
      def children : Array(ExecutionPlan)
        [@left, @right] of ExecutionPlan
      end

      # Returns a copy of this join operator with `children` (`[left, right]`) replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        SortMergeJoinExec.new(children[0], children[1], @left_key_indices, @right_key_indices, @join_type, @schema)
      end

      # Executes the sort-merge join over the sorted left and right streams.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        left_s = @left.execute(0, context)
        right_s = begin
          @right.execute(0, context)
        rescue ex
          left_s.close
          raise ex
        end
        SortMergeJoinStream.new(
          left_s, right_s, @left.schema, @right.schema, @left_key_indices, @right_key_indices,
          @join_type, @schema, context.memory_pool, context.cancellation
        )
      end

      # Writes a human-readable representation of this operator and its children to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        pairs = @left_key_indices.zip(@right_key_indices).map do |li, ri|
          "#{@left.schema[li].name}@#{li} = #{@right.schema[ri].name}@#{ri}"
        end
        write_line(io, indent, "SortMergeJoinExec: type=#{@join_type} on=[#{pairs.join(" AND ")}]")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end

      # Pull-based stream executing a sort-merge equi-join over pre-sorted left and right streams.
      private class SortMergeJoinStream < RecordBatchStream
        # Returns the output `Arrow::Schema` produced by the join.
        getter schema : Arrow::Schema

        @left : RecordBatchStream
        @right : RecordBatchStream
        @left_schema : Arrow::Schema
        @right_schema : Arrow::Schema
        @left_keys : Array(Int32)
        @right_keys : Array(Int32)
        @join_type : JoinType
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @ready = Deque(StreamMessage).new
        @computed = false
        @closed = false

        # Creates a `SortMergeJoinStream` merging `left` and `right` on `left_keys` = `right_keys`.
        def initialize(
          @left, @right, @left_schema, @right_schema, @left_keys, @right_keys,
          @join_type, @schema, @pool, @cancellation,
        )
        end

        # Pulls the next joined `RecordBatch` or control message, running the
        # merge pass lazily on the first pull.
        def next_message : StreamMessage
          return @ready.shift unless @ready.empty?
          return EndOfStream.new if @closed
          unless @computed
            @computed = true
            run_merge
          end
          @ready.empty? ? EndOfStream.new : @ready.shift
        end

        # Drains queued messages and closes both input streams.
        def close : Nil
          return if @closed
          @closed = true
          until @ready.empty?
            msg = @ready.shift
            msg.release if msg.is_a?(Arrow::RecordBatch)
          end
          @left.close
          @right.close
        end

        # Collects both sorted inputs and performs a linear two-pointer merge
        # over equal-key runs, enqueuing the output batch and terminal markers.
        private def run_merge : Nil
          l_chunks = @left.collect_batches
          r_chunks = begin
            @right.collect_batches
          rescue ex
            l_chunks.each(&.release)
            raise ex
          end

          l_batch : Arrow::RecordBatch? = nil
          r_batch : Arrow::RecordBatch? = nil
          begin
            l_non_empty = l_chunks.reject(&.empty?)
            r_non_empty = r_chunks.reject(&.empty?)
            l_batch = l_non_empty.empty? ? nil : Arrow::Kernels.concat_batches(l_non_empty, @left_schema, @pool)
            r_batch = r_non_empty.empty? ? nil : Arrow::Kernels.concat_batches(r_non_empty, @right_schema, @pool)
          ensure
            l_chunks.each(&.release)
            r_chunks.each(&.release)
          end

          begin
            l_rows = l_batch ? l_batch.row_count : 0
            r_rows = r_batch ? r_batch.row_count : 0
            l_idx = [] of Int32
            r_idx = [] of Int32

            li = 0
            ri = 0
            while li < l_rows && ri < r_rows
              @cancellation.check!
              lb = l_batch.not_nil!
              rb = r_batch.not_nil!

              if has_null_key?(lb, @left_keys, li)
                if @join_type.left? || @join_type.full?
                  l_idx << li; r_idx << -1
                elsif @join_type.left_anti?
                  l_idx << li
                end
                li += 1
                next
              end
              if has_null_key?(rb, @right_keys, ri)
                if @join_type.right? || @join_type.full?
                  l_idx << -1; r_idx << ri
                end
                ri += 1
                next
              end

              cmp = compare_keys(lb, @left_keys, li, rb, @right_keys, ri)
              if cmp < 0
                if @join_type.left? || @join_type.full?
                  l_idx << li; r_idx << -1
                elsif @join_type.left_anti?
                  l_idx << li
                end
                li += 1
              elsif cmp > 0
                if @join_type.right? || @join_type.full?
                  l_idx << -1; r_idx << ri
                end
                ri += 1
              else
                # Find full equal-key runs [li...l_end) and [ri...r_end)
                l_end = li + 1
                while l_end < l_rows && !has_null_key?(lb, @left_keys, l_end) &&
                      compare_keys(lb, @left_keys, li, lb, @left_keys, l_end) == 0
                  l_end += 1
                end
                r_end = ri + 1
                while r_end < r_rows && !has_null_key?(rb, @right_keys, r_end) &&
                      compare_keys(rb, @right_keys, ri, rb, @right_keys, r_end) == 0
                  r_end += 1
                end

                case @join_type
                when .left_semi?
                  (li...l_end).each { |a| l_idx << a }
                when .left_anti?
                  # Matched -> exclude
                else
                  (li...l_end).each do |a|
                    (ri...r_end).each do |b|
                      l_idx << a
                      r_idx << b
                    end
                  end
                end
                li = l_end
                ri = r_end
              end
            end

            while li < l_rows
              if @join_type.left? || @join_type.full?
                l_idx << li; r_idx << -1
              elsif @join_type.left_anti?
                l_idx << li
              end
              li += 1
            end

            while ri < r_rows
              if @join_type.right? || @join_type.full?
                l_idx << -1; r_idx << ri
              end
              ri += 1
            end

            unless l_idx.empty?
              out_len = l_idx.size
              cols = Array(Arrow::ColumnArray).new(@schema.size)
              begin
                if lb = l_batch
                  lb.columns.each { |lc| cols << Arrow::Kernels.take_nullable(lc, l_idx, @pool) }
                else
                  @left_schema.fields.each { |lf| cols << ScalarValue.null(lf.data_type).to_array(out_len, @pool) }
                end
                unless @join_type.left_semi? || @join_type.left_anti?
                  if rb = r_batch
                    rb.columns.each { |rc| cols << Arrow::Kernels.take_nullable(rc, r_idx, @pool) }
                  else
                    @right_schema.fields.each { |rf| cols << ScalarValue.null(rf.data_type).to_array(out_len, @pool) }
                  end
                end
                @ready << Arrow::RecordBatch.new(@schema, cols, out_len, nil)
              rescue ex
                cols.each(&.release)
                raise ex
              end
            end

            @ready << Watermark::MAX
            @ready << EndOfStream.new
          ensure
            l_batch.try(&.release)
            r_batch.try(&.release)
          end
        end

        # Returns `true` if any join key column in `keys` is null at `row`.
        private def has_null_key?(batch : Arrow::RecordBatch, keys : Array(Int32), row : Int32) : Bool
          keys.any? { |k| batch[k].null?(row) }
        end

        # Lexicographically compares non-null join keys at `lr` in `lb` against `rr` in `rb`.
        private def compare_keys(
          lb : Arrow::RecordBatch,
          lkeys : Array(Int32),
          lr : Int32,
          rb : Arrow::RecordBatch,
          rkeys : Array(Int32),
          rr : Int32,
        ) : Int32
          lkeys.each_with_index do |lk, i|
            ca = lb[lk]
            cb = rb[rkeys[i]]
            cmp = SortMergeJoinExec.compare_non_null(ca, lr, cb, rr)
            return cmp if cmp != 0
          end
          0
        end
      end

      # Compares non-null values at row `ra` in `ca` and row `rb` in `cb`,
      # returning `-1`, `0`, or `1` (or a negative/zero/positive `Int32` for
      # lexicographic byte comparisons).
      #
      # Raises `UnsupportedError` if the column array type is not supported for comparison.
      #
      # ```
      # a = Arrow::Int64Array.from_values([10_i64, 20_i64])
      # b = Arrow::Int64Array.from_values([20_i64, 10_i64])
      # QueryFlow::Physical::SortMergeJoinExec.compare_non_null(a, 0, b, 0) # => -1
      # ```
      def self.compare_non_null(ca : Arrow::ColumnArray, ra : Int32, cb : Arrow::ColumnArray, rb : Int32) : Int32
        case ca
        when Arrow::Int8Array       then ca.raw_value(ra) <=> cb.as(Arrow::Int8Array).raw_value(rb)
        when Arrow::Int16Array      then ca.raw_value(ra) <=> cb.as(Arrow::Int16Array).raw_value(rb)
        when Arrow::Int32Array      then ca.raw_value(ra) <=> cb.as(Arrow::Int32Array).raw_value(rb)
        when Arrow::Int64Array      then ca.raw_value(ra) <=> cb.as(Arrow::Int64Array).raw_value(rb)
        when Arrow::UInt8Array      then ca.raw_value(ra) <=> cb.as(Arrow::UInt8Array).raw_value(rb)
        when Arrow::UInt16Array     then ca.raw_value(ra) <=> cb.as(Arrow::UInt16Array).raw_value(rb)
        when Arrow::UInt32Array     then ca.raw_value(ra) <=> cb.as(Arrow::UInt32Array).raw_value(rb)
        when Arrow::UInt64Array     then ca.raw_value(ra) <=> cb.as(Arrow::UInt64Array).raw_value(rb)
        when Arrow::Float32Array    then ca.raw_value(ra) < cb.as(Arrow::Float32Array).raw_value(rb) ? -1 : (ca.raw_value(ra) > cb.as(Arrow::Float32Array).raw_value(rb) ? 1 : 0)
        when Arrow::Float64Array    then ca.raw_value(ra) < cb.as(Arrow::Float64Array).raw_value(rb) ? -1 : (ca.raw_value(ra) > cb.as(Arrow::Float64Array).raw_value(rb) ? 1 : 0)
        when Arrow::BooleanArray    then (ca.raw_value(ra) ? 1 : 0) <=> (cb.as(Arrow::BooleanArray).raw_value(rb) ? 1 : 0)
        when Arrow::Decimal128Array then ca.raw_value(ra) <=> cb.as(Arrow::Decimal128Array).raw_value(rb)
        when Arrow::Utf8ViewArray
          ba = ca.raw_bytes(ra)
          bb = cb.as(Arrow::Utf8ViewArray).raw_bytes(rb)
          min_len = Math.min(ba.size, bb.size)
          c = min_len > 0 ? Arrow::AlignedLibC.memcmp(ba.to_unsafe.as(Void*), bb.to_unsafe.as(Void*), min_len.to_u64) : 0
          c != 0 ? c : (ba.size <=> bb.size)
        when Arrow::BinaryViewArray
          ba = ca.raw_bytes(ra)
          bb = cb.as(Arrow::BinaryViewArray).raw_bytes(rb)
          min_len = Math.min(ba.size, bb.size)
          c = min_len > 0 ? Arrow::AlignedLibC.memcmp(ba.to_unsafe.as(Void*), bb.to_unsafe.as(Void*), min_len.to_u64) : 0
          c != 0 ? c : (ba.size <=> bb.size)
        else
          raise UnsupportedError.new("Cannot compare #{ca.class} in SortMergeJoinExec")
        end
      end
    end

    # K-way binary min-heap merge across already-sorted input partitions,
    # coalescing them into a single globally ordered stream (`output_partitions == 1`).
    #
    # ```
    # sort_expr = QueryFlow::PhysicalSortExpr.new(
    #   QueryFlow::PhysicalColumn.new("ts", 0, Arrow::DataType.int64),
    #   asc: true,
    #   nulls_first: false,
    # )
    # merge = QueryFlow::Physical::SortPreservingMergeExec.new(sorted_input, [sort_expr])
    # batches = merge.execute(0, ctx).collect_batches
    # ```
    class SortPreservingMergeExec < ExecutionPlan
      # Returns the multi-partition sorted input execution plan.
      getter input : ExecutionPlan

      # Returns the sort expressions defining the merge order.
      getter exprs : Array(PhysicalSortExpr)

      # Returns the target number of rows per merged output batch.
      getter batch_size : Int32

      # Creates a new `SortPreservingMergeExec` merging all partitions of `input`
      # according to `exprs` into batches of up to `batch_size` rows.
      def initialize(
        @input : ExecutionPlan,
        @exprs : Array(PhysicalSortExpr),
        @batch_size : Int32 = 8_192,
      )
      end

      # Returns the output Arrow schema, identical to `#input`'s schema.
      def schema : Arrow::Schema
        @input.schema
      end

      # Returns the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns single-partition output partitioning (`Partitioning::Unknown.new(1)`).
      def output_partitioning : Partitioning
        Partitioning::Unknown.new(1)
      end

      # Returns the global sort order guaranteed by the merged output stream.
      def output_ordering : Array(PhysicalSortExpr)?
        @exprs
      end

      # Requires each partition of `#input` to be sorted by `#exprs`.
      def required_input_ordering : Array(Array(PhysicalSortExpr)?)
        [@exprs.as(Array(PhysicalSortExpr)?)]
      end

      # Returns the single child plan (`[input]`).
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Returns a copy of this operator with its child plan replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        SortPreservingMergeExec.new(children[0], @exprs, @batch_size)
      end

      # Executes the k-way sort-preserving merge for `partition` (must be `0`),
      # pulling from all partitions of `#input`.
      #
      # Raises `ArgumentError` if `partition != 0`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("SortPreservingMergeExec only has partition 0") unless partition == 0
        parts = @input.output_partitions
        streams = Array(RecordBatchStream).new(parts)
        begin
          parts.times { |p| streams << @input.execute(p, context) }
        rescue ex
          streams.each(&.close)
          raise ex
        end
        SortPreservingMergeStream.new(streams, @input.schema, @exprs, @batch_size, context.memory_pool, context.cancellation)
      end

      # Writes a human-readable representation of this operator and its input to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "SortPreservingMergeExec: [#{@exprs.map(&.to_s).join(", ")}]")
        @input.describe(io, indent + 1)
      end

      # Cursor tracking the current batch, evaluated sort keys, and row position
      # of a single sorted input partition during k-way merge.
      private class PartCursor
        # Underlying sorted partition `RecordBatchStream`.
        getter stream : RecordBatchStream

        # Currently buffered dense `RecordBatch` for this partition, if any.
        property batch : Arrow::RecordBatch? = nil

        # Evaluated sort key arrays corresponding to `#batch`.
        property key_cols = [] of Arrow::ColumnArray

        # Current row offset within `#batch`.
        property pos : Int32 = 0

        # Returns `true` once `#stream` has reached `EndOfStream`.
        property? eof : Bool = false

        # Creates a `PartCursor` wrapping `stream`.
        def initialize(@stream : RecordBatchStream)
        end

        # Returns `true` if no buffered batch is loaded or `#pos` has reached its end.
        def exhausted? : Bool
          b = @batch
          b.nil? || @pos >= b.row_count
        end

        # Releases `#key_cols` and `#batch` and resets `#pos` to `0`.
        def release_current : Nil
          @key_cols.each(&.release)
          @key_cols.clear
          @batch.try(&.release)
          @batch = nil
          @pos = 0
        end

        # Releases buffered resources, closes `#stream`, and marks the cursor EOF.
        def close : Nil
          release_current
          @stream.close
          @eof = true
        end
      end

      # Pull-based stream performing a k-way binary min-heap merge across sorted
      # partition streams into globally ordered batches.
      private class SortPreservingMergeStream < RecordBatchStream
        # Returns the merged output `Arrow::Schema`.
        getter schema : Arrow::Schema
        @cursors : Array(PartCursor)
        @exprs : Array(PhysicalSortExpr)
        @batch_size : Int32
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @initialized = false
        @finished = false
        @closed = false
        @wm_sent = false

        # Creates a `SortPreservingMergeStream` merging `streams` by `exprs`.
        def initialize(streams : Array(RecordBatchStream), @schema, @exprs, @batch_size, @pool, @cancellation)
          @cursors = streams.map { |s| PartCursor.new(s) }
        end

        # Pulls the next globally ordered `RecordBatch` of up to `@batch_size` rows
        # via a min-heap over active partition cursors.
        def next_message : StreamMessage
          return EndOfStream.new if @closed || @finished
          @cancellation.check!

          unless @initialized
            @initialized = true
            @cursors.each { |c| advance_cursor!(c) }
          end

          active = Array(Int32).new(@cursors.size)
          @cursors.each_with_index { |c, idx| active << idx unless c.exhausted? }

          if active.empty?
            unless @wm_sent
              @wm_sent = true
              return Watermark::MAX
            end
            @finished = true
            return EndOfStream.new
          end

          # Build binary min-heap over active cursors
          ((active.size // 2) - 1).downto(0) { |i| sift_down(active, i) }

          picks = Array({Int32, Int32}).new(@batch_size)
          while picks.size < @batch_size && !active.empty?
            best = active[0]
            cur = @cursors[best]
            picks << {best, cur.pos}
            cur.pos += 1
            if cur.exhausted?
              break unless cur.eof?
              last = active.pop
              unless active.empty?
                active[0] = last
                sift_down(active, 0)
              end
            else
              sift_down(active, 0)
            end
          end

          # Materialize merged batch via concat_arrays + take across active cursors
          loaded_cursors = [] of Int32
          cursor_to_slot = Array(Int32).new(@cursors.size, -1)
          offsets = [] of Int32
          acc = 0
          @cursors.each_with_index do |c, idx|
            if b = c.batch
              cursor_to_slot[idx] = loaded_cursors.size
              loaded_cursors << idx
              offsets << acc
              acc += b.row_count
            end
          end

          sel_indices = Array(UInt32).new(picks.size) do |i|
            cidx, ridx = picks[i]
            (offsets[cursor_to_slot[cidx]] + ridx).to_u32
          end
          sel = Arrow::SelectionVector.from_indices(sel_indices, pool: @pool)
          out_cols = Array(Arrow::ColumnArray).new(@schema.size)
          begin
            @schema.size.times do |col_idx|
              col_parts = loaded_cursors.map { |cidx| @cursors[cidx].batch.not_nil![col_idx] }
              merged_col = Arrow::Kernels.concat_arrays(col_parts, @pool)
              begin
                out_cols << Arrow::Kernels.take(merged_col, sel, @pool)
              ensure
                merged_col.release
              end
            end
            out_batch = Arrow::RecordBatch.new(@schema, out_cols, picks.size, nil)
          rescue ex
            out_cols.each(&.release)
            raise ex
          ensure
            sel.release
          end

          # Refill any exhausted cursors
          @cursors.each { |c| advance_cursor!(c) if c.exhausted? && !c.eof? }
          out_batch
        end

        # Closes all partition cursors and releases their buffered batches.
        def close : Nil
          return if @closed
          @closed = true
          @cursors.each(&.close)
        end

        # Pulls the next non-empty batch for `cur`, compacts it if filtered, and
        # evaluates its sort key columns.
        private def advance_cursor!(cur : PartCursor) : Nil
          cur.release_current
          loop do
            msg = cur.stream.next_message
            case msg
            when EndOfStream
              cur.eof = true
              return
            when StreamError
              raise msg.exception
            when Arrow::RecordBatch
              if msg.empty?
                msg.release
                next
              end
              dense = msg.filtered? ? Arrow::Kernels.compact(msg, @pool) : msg.retain
              msg.release
              begin
                keys = eval_keys(dense)
                cur.batch = dense
                cur.key_cols = keys
                cur.pos = 0
                return
              rescue ex
                dense.release
                raise ex
              end
            end
          end
        end

        # Evaluates all sort expressions in `@exprs` against `batch`, materializing constants.
        private def eval_keys(batch : Arrow::RecordBatch) : Array(Arrow::ColumnArray)
          cols = Array(Arrow::ColumnArray).new(@exprs.size)
          begin
            @exprs.each do |se|
              raw = se.expr.evaluate(batch, @pool)
              dense = QueryFlow.materialize_if_constant(raw, @pool)
              raw.release unless dense.same?(raw)
              cols << dense
            end
            cols
          rescue ex
            cols.each(&.release)
            raise ex
          end
        end

        # Restores the min-heap invariant in `heap` starting at index `start`.
        private def sift_down(heap : Array(Int32), start : Int32) : Nil
          size = heap.size
          pos = start
          item = heap[pos]
          loop do
            left = (pos << 1) + 1
            break if left >= size
            smallest = left
            right = left + 1
            if right < size && compare_cursors(heap[right], heap[left]) < 0
              smallest = right
            end
            break unless compare_cursors(heap[smallest], item) < 0
            heap[pos] = heap[smallest]
            pos = smallest
          end
          heap[pos] = item
        end

        # Compares the current rows of cursors `a_idx` and `b_idx` according to `@exprs`.
        private def compare_cursors(a_idx : Int32, b_idx : Int32) : Int32
          ca = @cursors[a_idx]
          cb = @cursors[b_idx]
          @exprs.each_with_index do |se, k|
            col_a = ca.key_cols[k]
            col_b = cb.key_cols[k]
            an = col_a.null?(ca.pos)
            bn = col_b.null?(cb.pos)
            if an || bn
              next if an && bn
              return an ? (se.nulls_first? ? -1 : 1) : (se.nulls_first? ? 1 : -1)
            end
            cmp = SortMergeJoinExec.compare_non_null(col_a, ca.pos, col_b, cb.pos)
            next if cmp == 0
            return se.asc? ? cmp : -cmp
          end
          0
        end
      end
    end

    # Streaming partition-at-a-time window operator for pre-sorted inputs.
    # Declares `required_input_ordering` on `partition_by + order_by`, buffers
    # only ONE partition in memory at a time, and emits immediately upon seeing
    # the next partition boundary.
    #
    # ```
    # win = QueryFlow::Physical::BoundedWindowAggExec.new(
    #   sorted_input,
    #   window_specs,
    #   output_schema,
    # )
    # batches = win.execute(0, ctx).collect_batches
    # ```
    class BoundedWindowAggExec < ExecutionPlan
      # Returns the pre-sorted input execution plan.
      getter input : ExecutionPlan

      # Returns the physical window function specifications to evaluate.
      getter specs : Array(PhysicalWindowSpec)

      # Returns the output Arrow schema including appended window columns.
      getter schema : Arrow::Schema

      # Creates a new `BoundedWindowAggExec` evaluating `specs` over `input`
      # partition-by-partition.
      def initialize(
        @input : ExecutionPlan,
        @specs : Array(PhysicalWindowSpec),
        @schema : Arrow::Schema,
      )
      end

      # Returns the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Requires a single input partition so each window partition is contiguous.
      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new] of Distribution
      end

      # Requires `#input` to be ordered by the first window specification's
      # `partition_by` keys (ascending, nulls last) followed by its `order_by` expressions.
      def required_input_ordering : Array(Array(PhysicalSortExpr)?)
        return [nil.as(Array(PhysicalSortExpr)?)] if @specs.empty?
        first = @specs[0]
        req = [] of PhysicalSortExpr
        first.partition_by.each { |pe| req << PhysicalSortExpr.new(pe, asc: true, nulls_first: false) }
        first.order_by.each { |ob| req << ob }
        req.empty? ? [nil.as(Array(PhysicalSortExpr)?)] : [req.as(Array(PhysicalSortExpr)?)]
      end

      # Returns the single child plan (`[input]`).
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Returns a copy of this operator with its child plan replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        BoundedWindowAggExec.new(children[0], @specs, @schema)
      end

      # Executes bounded-memory window evaluation on `partition`, flushing each
      # window partition as soon as a new partition key is observed.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        BoundedWindowStream.new(@input.execute(partition, context), @specs, @schema, context)
      end

      # Writes a human-readable representation of this operator and its input to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "BoundedWindowAggExec: #{@specs.map(&.output_name).join(", ")}")
        @input.describe(io, indent + 1)
      end

      # Pull-based stream buffering one pre-sorted window partition at a time and
      # flushing window results as soon as a partition boundary is crossed.
      private class BoundedWindowStream < RecordBatchStream
        # Returns the output `Arrow::Schema` including appended window columns.
        getter schema : Arrow::Schema
        @input : RecordBatchStream
        @specs : Array(PhysicalWindowSpec)
        @context : TaskContext
        @pool : Arrow::MemoryPool
        @part_exprs : Array(PhysicalExpr)
        @cur_key : Bytes? = nil
        @cur_batches = [] of Arrow::RecordBatch
        @ready = Deque(StreamMessage).new
        @eos = false
        @closed = false

        # Creates a `BoundedWindowStream` evaluating `specs` over pre-sorted `input`.
        def initialize(@input, @specs, @schema, @context)
          @pool = @context.memory_pool
          @part_exprs = @specs.empty? ? [] of PhysicalExpr : @specs[0].partition_by
        end

        # Pulls the next window-evaluated `RecordBatch` or control message,
        # flushing the final partition upon `EndOfStream`.
        def next_message : StreamMessage
          return @ready.shift unless @ready.empty?
          return EndOfStream.new if @closed || @eos

          loop do
            @context.check_cancelled!
            msg = @input.next_message
            case msg
            when EndOfStream
              flush_current_partition!
              @eos = true
              @ready << Watermark::MAX
              @ready << EndOfStream.new
              return @ready.shift
            when Arrow::RecordBatch
              begin
                process_incoming(msg) unless msg.empty?
              ensure
                msg.release
              end
              return @ready.shift unless @ready.empty?
            else
              return msg
            end
          end
        end

        # Releases buffered partition batches, drains queued messages, and closes upstream.
        def close : Nil
          return if @closed
          @closed = true
          @cur_batches.each(&.release)
          @cur_batches.clear
          until @ready.empty?
            msg = @ready.shift
            msg.release if msg.is_a?(Arrow::RecordBatch)
          end
          @input.close
        end

        # Splits `raw` at partition key boundaries, buffering slices of the active
        # partition and flushing whenever the partition key changes.
        private def process_incoming(raw : Arrow::RecordBatch) : Nil
          dense = raw.filtered? ? Arrow::Kernels.compact(raw, @pool) : raw.retain
          begin
            if @part_exprs.empty?
              @cur_batches << dense.retain
              return
            end

            part_cols = Array(Arrow::ColumnArray).new(@part_exprs.size)
            begin
              @part_exprs.each do |pe|
                r = pe.evaluate(dense, @pool)
                d = QueryFlow.materialize_if_constant(r, @pool)
                r.release unless d.same?(r)
                part_cols << d
              end
              encoded = Arrow::RowEncoder.encode(part_cols, dense.row_count, @pool)
              begin
                run_start = 0
                dense.row_count.times do |r|
                  key = encoded.row_bytes(r)
                  if (ck = @cur_key) && ck != key
                    if r > run_start
                      @cur_batches << dense.slice(run_start, r - run_start)
                    end
                    flush_current_partition!
                    @cur_key = key.dup
                    run_start = r
                  elsif @cur_key.nil?
                    @cur_key = key.dup
                  end
                end
                if dense.row_count > run_start
                  @cur_batches << dense.slice(run_start, dense.row_count - run_start)
                end
              ensure
                encoded.release
              end
            ensure
              part_cols.each(&.release)
            end
          ensure
            dense.release
          end
        end

        # Concatenates the currently buffered partition, evaluates `@specs` via
        # `WindowExec`, and enqueues the resulting batches onto `@ready`.
        private def flush_current_partition! : Nil
          return if @cur_batches.empty?
          part_batch = Arrow::Kernels.concat_batches(@cur_batches, @input.schema, @pool)
          @cur_batches.each(&.release)
          @cur_batches.clear
          begin
            # Evaluate window specs over this single bounded partition using WindowExec
            src = MemorySourceExec.new(@input.schema, [part_batch])
            win = WindowExec.new(src, @specs, @schema)
            out_batches = win.execute(0, @context).collect_batches
            out_batches.each { |b| @ready << b }
          ensure
            part_batch.release
          end
        end
      end
    end
  end
end
