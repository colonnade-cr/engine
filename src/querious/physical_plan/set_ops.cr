require "sync"
require "./execution_plan"
require "../expr/logical_plan"
require "querious-common"

module Querious
  module Physical
    # Concatenates rows from `left` and `right` (`UNION ALL` when `all: true`,
    # deduplicated `UNION` when `all: false`).
    #
    # ```
    # union = Querious::Physical::UnionExec.new(left_plan, right_plan, schema, all: true)
    # batches = union.execute(0, ctx).collect_batches
    # ```
    class UnionExec < ExecutionPlan
      # Returns the left input execution plan.
      getter left : ExecutionPlan

      # Returns the right input execution plan.
      getter right : ExecutionPlan

      # Returns `true` for `UNION ALL` (preserving duplicates), or `false` for `UNION` (deduplicating rows).
      getter? all : Bool

      # Returns the coerced output Arrow schema.
      getter schema : Arrow::Schema

      # Returns `true` if dictionary encoding should be preserved during `UNION ALL` coercion.
      getter? preserve_dictionary : Bool

      # Creates a new `UnionExec` combining rows from `left` and `right` coerced to `schema`.
      def initialize(
        @left : ExecutionPlan,
        @right : ExecutionPlan,
        @schema : Arrow::Schema,
        @all : Bool = false,
        @preserve_dictionary : Bool = false,
      )
      end

      # Returns `Boundedness::Unbounded` if either input is unbounded, otherwise `Boundedness::Bounded`.
      def boundedness : Boundedness
        (@left.boundedness.unbounded? || @right.boundedness.unbounded?) ? Boundedness::Unbounded : Boundedness::Bounded
      end

      # Requires a single partition for both left and right inputs.
      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new, Distribution::SinglePartition.new] of Distribution
      end

      # Returns the left and right child plans.
      def children : Array(ExecutionPlan)
        [@left, @right] of ExecutionPlan
      end

      # Returns a copy of this operator with `children` (`[left, right]`) replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        UnionExec.new(children[0], children[1], @schema, @all, @preserve_dictionary)
      end

      # Propagates dictionary preservation to both inputs when `#all?` is `true`.
      def with_preserve_dictionary(enabled : Bool = true) : ExecutionPlan
        return self unless @all
        new_left = @left.with_preserve_dictionary(enabled)
        new_right = @right.with_preserve_dictionary(enabled)
        if @preserve_dictionary == enabled && new_left.same?(@left) && new_right.same?(@right)
          return self
        end
        UnionExec.new(new_left, new_right, @schema, @all, enabled)
      end

      # Executes the union on `partition`, streaming `#left` then `#right` and
      # deduplicating rows when `#all?` is `false`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        UnionStream.new(
          @left.execute(partition, context),
          @right.execute(partition, context),
          @schema,
          @all,
          context.memory_pool,
          context.cancellation,
          @preserve_dictionary
        )
      end

      # Writes a human-readable representation of this operator and its children to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, @all ? "UnionExec(ALL)" : "UnionExec(DISTINCT)")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end

      private class UnionStream < RecordBatchStream
        getter schema : Arrow::Schema
        @left : RecordBatchStream
        @right : RecordBatchStream
        @all : Bool
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @preserve_dictionary : Bool
        @phase = 0 # 0=left, 1=right, 2=done
        @seen : Querious::FlatGroupTable? = nil
        @closed = false

        def initialize(@left, @right, @schema, @all, @pool, @cancellation, @preserve_dictionary = false)
          @seen = @all ? nil : Querious::FlatGroupTable.new(64, pool: @pool)
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed || @phase == 2
          @cancellation.check!

          loop do
            @cancellation.check!
            stream = @phase == 0 ? @left : @right
            msg = stream.next_message
            case msg
            when EndOfStream
              if @phase == 0
                @phase = 1
                next
              else
                @phase = 2
                release_seen
                return EndOfStream.new
              end
            when Watermark
              next # emit only at very end or skip intermediate
            when Arrow::RecordBatch
              begin
                next if msg.empty?
                coerced = SetOpHelper.coerce_batch(msg, @schema, @pool, preserve_dictionary: @preserve_dictionary && @all)
                if tbl = @seen
                  begin
                    deduped = SetOpHelper.dedup_batch(coerced, tbl, @pool)
                    return deduped if deduped
                  ensure
                    coerced.release
                  end
                else
                  return coerced
                end
              ensure
                msg.release
              end
            else
              return msg
            end
          end
        end

        def close : Nil
          return if @closed
          @closed = true
          release_seen
          @left.close
          @right.close
        end

        private def release_seen : Nil
          @seen.try(&.release)
          @seen = nil
        end
      end
    end

    # Hash-based `INTERSECT` / `INTERSECT ALL` execution operator.
    #
    # ```
    # intersect = Querious::Physical::IntersectExec.new(left_plan, right_plan, schema, all: false)
    # batches = intersect.execute(0, ctx).collect_batches
    # ```
    class IntersectExec < ExecutionPlan
      # Returns the left (probe-side) input execution plan.
      getter left : ExecutionPlan

      # Returns the right (build-side) input execution plan.
      getter right : ExecutionPlan

      # Returns `true` for multiset `INTERSECT ALL`, or `false` for deduplicated `INTERSECT`.
      getter? all : Bool

      # Returns the coerced output Arrow schema.
      getter schema : Arrow::Schema

      # Returns whether dictionary preservation was requested on this operator.
      getter? preserve_dictionary : Bool

      # Creates a new `IntersectExec` emitting rows present in both `left` and `right`.
      def initialize(
        @left : ExecutionPlan,
        @right : ExecutionPlan,
        @schema : Arrow::Schema,
        @all : Bool = false,
        @preserve_dictionary : Bool = false,
      )
      end

      # Returns `Boundedness::Bounded` because `#right` must be fully materialized before probing.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Requires a single partition for both left and right inputs.
      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new, Distribution::SinglePartition.new] of Distribution
      end

      # Returns the left and right child plans.
      def children : Array(ExecutionPlan)
        [@left, @right] of ExecutionPlan
      end

      # Returns a copy of this operator with `children` (`[left, right]`) replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        IntersectExec.new(children[0], children[1], @schema, @all)
      end

      # Executes the hash intersection on `partition`, building a hash table over
      # `#right` and probing batches from `#left`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        IntersectStream.new(
          @left.execute(partition, context),
          @right.execute(partition, context),
          @schema,
          @all,
          context.memory_pool,
          context.cancellation
        )
      end

      # Writes a human-readable representation of this operator and its children to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, @all ? "IntersectExec(ALL)" : "IntersectExec(DISTINCT)")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end

      private class IntersectStream < RecordBatchStream
        getter schema : Arrow::Schema
        @left : RecordBatchStream
        @right : RecordBatchStream
        @all : Bool
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @built = false
        @right_tbl : Querious::FlatGroupTable? = nil
        @right_counts = [] of Int64
        @emitted_tbl : Querious::FlatGroupTable? = nil
        @closed = false
        @done = false

        def initialize(@left, @right, @schema, @all, @pool, @cancellation)
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed || @done
          @cancellation.check!
          build_right unless @built

          loop do
            @cancellation.check!
            msg = @left.next_message
            case msg
            when EndOfStream
              @done = true
              release_state
              return EndOfStream.new
            when Watermark
              next
            when Arrow::RecordBatch
              begin
                next if msg.empty?
                coerced = SetOpHelper.coerce_batch(msg, @schema, @pool)
                begin
                  if result = filter_intersect(coerced)
                    return result
                  end
                ensure
                  coerced.release
                end
              ensure
                msg.release
              end
            else
              return msg
            end
          end
        end

        def close : Nil
          return if @closed
          @closed = true
          release_state
          @left.close
          @right.close
        end

        private def build_right : Nil
          @built = true
          tbl = Querious::FlatGroupTable.new(64, pool: @pool)
          @right_tbl = tbl
          @emitted_tbl = Querious::FlatGroupTable.new(64, pool: @pool) unless @all

          @right.each_batch do |b|
            @cancellation.check!
            begin
              next if b.empty?
              coerced = SetOpHelper.coerce_batch(b, @schema, @pool)
              begin
                encoded = Arrow::RowEncoder.encode(coerced.columns, coerced.row_count, @pool)
                begin
                  coerced.row_count.times do |r|
                    ptr = encoded.row_ptr(r)
                    len = encoded.row_len(r)
                    h = Arrow::RowEncoder.hash_bytes(ptr, len)
                    gid, inserted = tbl.find_or_insert(ptr, len, h)
                    if inserted
                      @right_counts << 1_i64
                    else
                      @right_counts[gid] += 1_i64
                    end
                  end
                ensure
                  encoded.release
                end
              ensure
                coerced.release
              end
            ensure
              b.release
            end
          end
        end

        private def filter_intersect(batch : Arrow::RecordBatch) : Arrow::RecordBatch?
          rtbl = @right_tbl
          return nil if rtbl.nil? || rtbl.empty?

          encoded = Arrow::RowEncoder.encode(batch.columns, batch.row_count, @pool)
          keep = [] of UInt32
          begin
            batch.row_count.times do |r|
              ptr = encoded.row_ptr(r)
              len = encoded.row_len(r)
              h = Arrow::RowEncoder.hash_bytes(ptr, len)
              if gid = rtbl.find(ptr, len, h)
                if @all
                  if @right_counts[gid] > 0_i64
                    @right_counts[gid] -= 1_i64
                    keep << r.to_u32
                  end
                else
                  if etbl = @emitted_tbl
                    _, inserted = etbl.find_or_insert(ptr, len, h)
                    keep << r.to_u32 if inserted
                  end
                end
              end
            end
          ensure
            encoded.release
          end

          return nil if keep.empty?
          sel = Arrow::SelectionVector.from_indices(keep, pool: @pool)
          begin
            cols = batch.columns.map { |c| Arrow::Kernels.take(c, sel, @pool) }
            Arrow::RecordBatch.new(@schema, cols, keep.size, nil)
          ensure
            sel.release
          end
        end

        private def release_state : Nil
          @right_tbl.try(&.release)
          @right_tbl = nil
          @emitted_tbl.try(&.release)
          @emitted_tbl = nil
        end
      end
    end

    # Hash-based `EXCEPT` / `EXCEPT ALL` execution operator.
    #
    # ```
    # except = Querious::Physical::ExceptExec.new(left_plan, right_plan, schema, all: false)
    # batches = except.execute(0, ctx).collect_batches
    # ```
    class ExceptExec < ExecutionPlan
      # Returns the left (probe-side) input execution plan.
      getter left : ExecutionPlan

      # Returns the right (exclusion-side) input execution plan.
      getter right : ExecutionPlan

      # Returns `true` for multiset `EXCEPT ALL`, or `false` for deduplicated `EXCEPT`.
      getter? all : Bool

      # Returns the coerced output Arrow schema.
      getter schema : Arrow::Schema

      # Returns whether dictionary preservation was requested on this operator.
      getter? preserve_dictionary : Bool

      # Creates a new `ExceptExec` emitting rows in `left` that are not matched in `right`.
      def initialize(
        @left : ExecutionPlan,
        @right : ExecutionPlan,
        @schema : Arrow::Schema,
        @all : Bool = false,
        @preserve_dictionary : Bool = false,
      )
      end

      # Returns `Boundedness::Bounded` because `#right` must be fully materialized before probing.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Requires a single partition for both left and right inputs.
      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new, Distribution::SinglePartition.new] of Distribution
      end

      # Returns the left and right child plans.
      def children : Array(ExecutionPlan)
        [@left, @right] of ExecutionPlan
      end

      # Returns a copy of this operator with `children` (`[left, right]`) replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        ExceptExec.new(children[0], children[1], @schema, @all)
      end

      # Executes the hash set difference on `partition`, materializing `#right`
      # and emitting unmatched rows from `#left`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        ExceptStream.new(
          @left.execute(partition, context),
          @right.execute(partition, context),
          @schema,
          @all,
          context.memory_pool,
          context.cancellation
        )
      end

      # Writes a human-readable representation of this operator and its children to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, @all ? "ExceptExec(ALL)" : "ExceptExec(DISTINCT)")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end

      private class ExceptStream < RecordBatchStream
        getter schema : Arrow::Schema
        @left : RecordBatchStream
        @right : RecordBatchStream
        @all : Bool
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @built = false
        @right_tbl : Querious::FlatGroupTable? = nil
        @right_counts = [] of Int64
        @emitted_tbl : Querious::FlatGroupTable? = nil
        @closed = false
        @done = false

        def initialize(@left, @right, @schema, @all, @pool, @cancellation)
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed || @done
          @cancellation.check!
          build_right unless @built

          loop do
            @cancellation.check!
            msg = @left.next_message
            case msg
            when EndOfStream
              @done = true
              release_state
              return EndOfStream.new
            when Watermark
              next
            when Arrow::RecordBatch
              begin
                next if msg.empty?
                coerced = SetOpHelper.coerce_batch(msg, @schema, @pool)
                begin
                  if result = filter_except(coerced)
                    return result
                  end
                ensure
                  coerced.release
                end
              ensure
                msg.release
              end
            else
              return msg
            end
          end
        end

        def close : Nil
          return if @closed
          @closed = true
          release_state
          @left.close
          @right.close
        end

        private def build_right : Nil
          @built = true
          tbl = Querious::FlatGroupTable.new(64, pool: @pool)
          @right_tbl = tbl
          @emitted_tbl = Querious::FlatGroupTable.new(64, pool: @pool) unless @all

          @right.each_batch do |b|
            @cancellation.check!
            begin
              next if b.empty?
              coerced = SetOpHelper.coerce_batch(b, @schema, @pool)
              begin
                encoded = Arrow::RowEncoder.encode(coerced.columns, coerced.row_count, @pool)
                begin
                  coerced.row_count.times do |r|
                    ptr = encoded.row_ptr(r)
                    len = encoded.row_len(r)
                    h = Arrow::RowEncoder.hash_bytes(ptr, len)
                    gid, inserted = tbl.find_or_insert(ptr, len, h)
                    if inserted
                      @right_counts << 1_i64
                    else
                      @right_counts[gid] += 1_i64
                    end
                  end
                ensure
                  encoded.release
                end
              ensure
                coerced.release
              end
            ensure
              b.release
            end
          end
        end

        private def filter_except(batch : Arrow::RecordBatch) : Arrow::RecordBatch?
          rtbl = @right_tbl
          encoded = Arrow::RowEncoder.encode(batch.columns, batch.row_count, @pool)
          keep = [] of UInt32
          begin
            batch.row_count.times do |r|
              ptr = encoded.row_ptr(r)
              len = encoded.row_len(r)
              h = Arrow::RowEncoder.hash_bytes(ptr, len)
              if rtbl && (gid = rtbl.find(ptr, len, h))
                if @all && @right_counts[gid] > 0_i64
                  @right_counts[gid] -= 1_i64
                  next
                elsif !@all
                  next
                end
              end
              if @all
                keep << r.to_u32
              elsif etbl = @emitted_tbl
                _, inserted = etbl.find_or_insert(ptr, len, h)
                keep << r.to_u32 if inserted
              end
            end
          ensure
            encoded.release
          end

          return nil if keep.empty?
          sel = Arrow::SelectionVector.from_indices(keep, pool: @pool)
          begin
            cols = batch.columns.map { |c| Arrow::Kernels.take(c, sel, @pool) }
            Arrow::RecordBatch.new(@schema, cols, keep.size, nil)
          ensure
            sel.release
          end
        end

        private def release_state : Nil
          @right_tbl.try(&.release)
          @right_tbl = nil
          @emitted_tbl.try(&.release)
          @emitted_tbl = nil
        end
      end
    end

    # Factory facade for physical set operations (`UNION`, `INTERSECT`, `EXCEPT`).
    #
    # ```
    # plan = Querious::Physical::SetOpExec.create(
    #   left_plan,
    #   right_plan,
    #   Querious::SqlParser::SetOpKind::Union,
    #   output_schema,
    #   all: true,
    # )
    # ```
    module SetOpExec
      # Instantiates the appropriate physical set operation (`UnionExec`,
      # `IntersectExec`, or `ExceptExec`) for `kind`.
      #
      # Raises `UnsupportedError` for an unrecognized `SqlParser::SetOpKind`.
      #
      # ```
      # plan = Querious::Physical::SetOpExec.create(
      #   left_plan,
      #   right_plan,
      #   Querious::SqlParser::SetOpKind::Except,
      #   output_schema,
      # )
      # ```
      def self.create(
        left : ExecutionPlan,
        right : ExecutionPlan,
        kind : SqlParser::SetOpKind,
        schema : Arrow::Schema,
        all : Bool = false,
      ) : ExecutionPlan
        case kind
        when .union?     then UnionExec.new(left, right, schema, all: all)
        when .intersect? then IntersectExec.new(left, right, schema, all: all)
        when .except?    then ExceptExec.new(left, right, schema, all: all)
        else                  raise UnsupportedError.new("Unsupported SetOpKind #{kind}")
        end
      end
    end

    # Shared helpers for set operation type coercion and deduplication.
    private module SetOpHelper
      def self.coerce_batch(
        raw : Arrow::RecordBatch,
        target_schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
        preserve_dictionary : Bool = false,
      ) : Arrow::RecordBatch
        dense = raw.filtered? ? Arrow::Kernels.compact(raw, pool) : raw.retain
        begin
          cols = Array(Arrow::ColumnArray).new(target_schema.size)
          begin
            target_schema.fields.each_with_index do |field, i|
              col = dense[i]
              if col.data_type == field.data_type ||
                 (preserve_dictionary && col.is_a?(Arrow::DictionaryArray) && col.data_type.dict_value_type == field.data_type)
                cols << col.retain
              else
                cast_expr = PhysicalCast.new(
                  PhysicalColumn.new(dense.schema[i].name, i, col.data_type, dense.schema[i].nullable?),
                  field.data_type,
                  strict: true
                )
                cols << cast_expr.evaluate(dense, pool)
              end
            end
            out_schema = preserve_dictionary ? ExecutionPlan.schema_for_columns(target_schema, cols) : target_schema
            Arrow::RecordBatch.new(out_schema, cols, dense.row_count, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        ensure
          dense.release
        end
      end

      def self.dedup_batch(
        batch : Arrow::RecordBatch,
        tbl : Querious::FlatGroupTable,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch?
        encoded = Arrow::RowEncoder.encode(batch.columns, batch.row_count, pool)
        keep = [] of UInt32
        begin
          batch.row_count.times do |r|
            ptr = encoded.row_ptr(r)
            len = encoded.row_len(r)
            h = Arrow::RowEncoder.hash_bytes(ptr, len)
            _, inserted = tbl.find_or_insert(ptr, len, h)
            keep << r.to_u32 if inserted
          end
        ensure
          encoded.release
        end

        return nil if keep.empty?
        return batch.retain if keep.size == batch.row_count
        sel = Arrow::SelectionVector.from_indices(keep, pool: pool)
        begin
          cols = batch.columns.map { |c| Arrow::Kernels.take(c, sel, pool) }
          Arrow::RecordBatch.new(batch.schema, cols, keep.size, nil)
        ensure
          sel.release
        end
      end
    end

    # Cartesian product (`CROSS JOIN`) physical operator.
    # Materializes the right side and streams the left side.
    #
    # ```
    # cross = Querious::Physical::CrossJoinExec.new(left_plan, right_plan, joined_schema)
    # batches = cross.execute(0, ctx).collect_batches
    # ```
    class CrossJoinExec < ExecutionPlan
      # Returns the left (streamed) input execution plan.
      getter left : ExecutionPlan

      # Returns the right (materialized) input execution plan.
      getter right : ExecutionPlan

      # Returns the concatenated output Arrow schema (`[left..., right...]`).
      getter schema : Arrow::Schema

      # Creates a new `CrossJoinExec` emitting the Cartesian product of `left` and `right`.
      def initialize(@left : ExecutionPlan, @right : ExecutionPlan, @schema : Arrow::Schema)
      end

      # Returns the boundedness inherited from `#left`.
      def boundedness : Boundedness
        @left.boundedness
      end

      # Returns the product of the left and right estimated row counts, or `nil` if either is unknown.
      def estimated_row_count : Int64?
        l = @left.estimated_row_count
        r = @right.estimated_row_count
        (l && r) ? (l &* r) : nil
      end

      # Allows arbitrary partitioning on `#left` and requires a single partition on `#right`.
      def required_input_distribution : Array(Distribution)
        [Distribution::Unspecified.new, Distribution::SinglePartition.new] of Distribution
      end

      # Returns the left and right child plans.
      def children : Array(ExecutionPlan)
        [@left, @right] of ExecutionPlan
      end

      # Returns a copy of this cross join with `children` (`[left, right]`) replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        CrossJoinExec.new(children[0], children[1], @schema)
      end

      # Executes the cross join on `partition` of `#left`, paired with partition `0` of `#right`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        CrossJoinStream.new(
          @left.execute(partition, context),
          @right.execute(0, context),
          @schema,
          context.memory_pool,
          context.cancellation
        )
      end

      # Writes a human-readable representation of this operator and its children to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "CrossJoinExec")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end

      private class CrossJoinStream < RecordBatchStream
        getter schema : Arrow::Schema
        @left : RecordBatchStream
        @right : RecordBatchStream
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @right_batch : Arrow::RecordBatch? = nil
        @built = false
        @closed = false

        def initialize(@left, @right, @schema, @pool, @cancellation)
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed
          @cancellation.check!
          build_right unless @built

          loop do
            @cancellation.check!
            msg = @left.next_message
            case msg
            when EndOfStream
              release_right
              return msg
            when Arrow::RecordBatch
              begin
                next if msg.empty?
                rb = @right_batch
                next if rb.nil? || rb.empty?
                return cross_batch(msg, rb)
              ensure
                msg.release
              end
            else
              return msg
            end
          end
        end

        def close : Nil
          return if @closed
          @closed = true
          release_right
          @left.close
          @right.close
        end

        private def build_right : Nil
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
              @right_batch = chunks.size == 1 && !chunks[0].filtered? ? chunks[0].retain : Arrow::Kernels.concat_batches(chunks, @right.schema, @pool)
            end
          ensure
            chunks.each(&.release)
          end
        end

        private def cross_batch(raw_left : Arrow::RecordBatch, right : Arrow::RecordBatch) : Arrow::RecordBatch
          left = raw_left.filtered? ? Arrow::Kernels.compact(raw_left, @pool) : raw_left.retain
          begin
            ln = left.row_count
            rn = right.row_count
            out_n = ln * rn
            l_idx = Array(UInt32).new(out_n)
            r_idx = Array(UInt32).new(out_n)
            ln.times do |li|
              rn.times do |ri|
                l_idx << li.to_u32
                r_idx << ri.to_u32
              end
            end
            lsel = Arrow::SelectionVector.from_indices(l_idx, pool: @pool)
            rsel = Arrow::SelectionVector.from_indices(r_idx, pool: @pool)
            cols = Array(Arrow::ColumnArray).new(@schema.size)
            begin
              left.columns.each { |c| cols << Arrow::Kernels.take(c, lsel, @pool) }
              right.columns.each { |c| cols << Arrow::Kernels.take(c, rsel, @pool) }
              Arrow::RecordBatch.new(@schema, cols, out_n, nil)
            rescue ex
              cols.each(&.release)
              raise ex
            ensure
              lsel.release
              rsel.release
            end
          ensure
            left.release
          end
        end

        private def release_right : Nil
          @right_batch.try(&.release)
          @right_batch = nil
        end
      end
    end

    # Materializes a shared CTE once per query execution (`TaskContext`) and
    # replays retained batches to every consumer referencing the same `cte_id`,
    # freeing all cached batches deterministically when the last consumer closes.
    #
    # ```
    # cte = Querious::Physical::SharedCteExec.new("active_users", cte_plan, cte_id: 1_u64, consumer_count: 2)
    # first_batches = cte.execute(0, ctx).collect_batches
    # second_batches = cte.execute(0, ctx).collect_batches
    # ```
    class SharedCteExec < ExecutionPlan
      private class CacheEntry
        getter batches : Array(Arrow::RecordBatch)
        property remaining_consumers : Int32

        def initialize(@batches : Array(Arrow::RecordBatch), @remaining_consumers : Int32)
        end

        def release_all : Nil
          @batches.each(&.release)
          @batches.clear
        end
      end

      @@cache_mutex = Sync::RWLock.new
      @@cache = {} of {UInt64, UInt64} => CacheEntry

      # Returns the logical CTE name for display and diagnostics.
      getter name : String

      # Returns the underlying CTE execution plan.
      getter input : ExecutionPlan

      # Returns the unique identifier used to share cached results across consumers in a `TaskContext`.
      getter cte_id : UInt64

      # Returns the total number of expected consumers before the cached batches are released.
      getter consumer_count : Int32

      # Creates a new `SharedCteExec` wrapping `input` under `name` and `cte_id`
      # for `consumer_count` consumers.
      def initialize(@name : String, @input : ExecutionPlan, @cte_id : UInt64, @consumer_count : Int32 = 2)
      end

      # Returns the output Arrow schema, identical to `#input`'s schema.
      def schema : Arrow::Schema
        @input.schema
      end

      # Returns the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns the estimated row count propagated from `#input`.
      def estimated_row_count : Int64?
        @input.estimated_row_count
      end

      # Requires a single input partition before materializing the CTE cache.
      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new] of Distribution
      end

      # Returns the single child plan (`[input]`).
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Returns a copy of this operator with its child plan replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        SharedCteExec.new(@name, children[0], @cte_id, @consumer_count)
      end

      # Executes the shared CTE, materializing `#input` on the first consumer in
      # `context` and replaying retained batches to subsequent consumers.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        cache_key = {context.object_id, @cte_id}
        batches = @@cache_mutex.read do
          if entry = @@cache[cache_key]?
            entry.batches.map(&.retain)
          else
            nil
          end
        end

        unless batches
          materialized = [] of Arrow::RecordBatch
          stream = @input.execute(0, context)
          begin
            stream.each_batch do |b|
              context.check_cancelled!
              if b.empty?
                b.release
              else
                materialized << b
              end
            end
          rescue ex
            materialized.each(&.release)
            raise ex
          end

          batches = @@cache_mutex.write do
            if existing = @@cache[cache_key]?
              materialized.each(&.release)
              existing.batches.map(&.retain)
            else
              if @consumer_count > 1
                @@cache[cache_key] = CacheEntry.new(materialized, @consumer_count)
                materialized.map(&.retain)
              else
                materialized
              end
            end
          end
        end

        SharedCteStream.new(@input.schema, batches, cache_key, @consumer_count > 1, context.cancellation)
      end

      # Writes a human-readable representation of this operator and its input to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "SharedCteExec: #{@name} (id=#{@cte_id}, refs=#{@consumer_count})")
        @input.describe(io, indent + 1)
      end

      # :nodoc:
      protected def self.release_consumer(cache_key : {UInt64, UInt64}) : Nil
        @@cache_mutex.write do
          if entry = @@cache[cache_key]?
            entry.remaining_consumers -= 1
            if entry.remaining_consumers <= 0
              entry.release_all
              @@cache.delete(cache_key)
            end
          end
        end
      end

      private class SharedCteStream < RecordBatchStream
        getter schema : Arrow::Schema
        @batches : Array(Arrow::RecordBatch)
        @cache_key : {UInt64, UInt64}
        @cached : Bool
        @cancellation : CancellationToken
        @index = 0
        @wm_sent = false
        @closed = false

        def initialize(@schema, @batches, @cache_key, @cached, @cancellation)
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed
          @cancellation.check!

          if @index < @batches.size
            b = @batches[@index]
            @index += 1
            return b
          end

          unless @wm_sent
            @wm_sent = true
            return Watermark::MAX
          end

          close
          EndOfStream.new
        end

        def close : Nil
          return if @closed
          @closed = true
          while @index < @batches.size
            @batches[@index].release
            @index += 1
          end
          SharedCteExec.release_consumer(@cache_key) if @cached
        end
      end
    end
  end
end
