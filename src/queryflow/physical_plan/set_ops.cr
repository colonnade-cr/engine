require "sync"
require "./execution_plan"
require "../expr/logical_plan"
require "queryflow-common"

module QueryFlow
  module Physical
    # Concatenates rows from `left` and `right` (`UNION ALL` when `all: true`,
    # deduplicated `UNION` when `all: false`).
    #
    # ```
    # union = QueryFlow::Physical::UnionExec.new(left_plan, right_plan, schema, all: true)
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

      # Accepts any partitioning for a bounded `UNION ALL`, and otherwise requires
      # a single partition for both inputs.
      def required_input_distribution : Array(Distribution)
        Array(Distribution).new(2) { parallel? ? Distribution::Unspecified.new : Distribution::SinglePartition.new }
      end

      # Returns as many partitions as the input with the most has for a bounded
      # `UNION ALL`, and otherwise one.
      def output_partitioning : Partitioning
        Partitioning::Unknown.new(parallel? ? Math.max(@left.output_partitions, @right.output_partitions) : 1)
      end

      # Returns the sum of the estimated input row counts for `UNION ALL`, or `nil`
      # for `UNION` or if either is unknown.
      def estimated_row_count : Int64?
        return nil unless @all
        left = @left.estimated_row_count
        right = @right.estimated_row_count
        left + right if left && right
      end

      # Returns `true` when this union can execute partitions in parallel (bounded `UNION ALL`).
      private def parallel? : Bool
        @all && boundedness.bounded?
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

      # Executes the union on `partition`, streaming that partition of `#left` and
      # then of `#right`, as far as they have it, and deduplicating rows when
      # `#all?` is `false`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        UnionStream.new(
          children.select { |input| partition < input.output_partitions }.map(&.execute(partition, context)),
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

      # Sequential stream that drains input streams in order, coercing each batch
      # to `#schema` and optionally deduplicating rows for `UNION` (`all == false`).
      private class UnionStream < RecordBatchStream
        # Output `Arrow::Schema` emitted by this stream.
        getter schema : Arrow::Schema
        @inputs : Array(RecordBatchStream)
        @all : Bool
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @preserve_dictionary : Bool
        # Index of the input being read.
        @current = 0
        @seen : QueryFlow::FlatGroupTable? = nil
        @closed = false

        # Creates a `UnionStream` over `inputs` producing batches with `schema`.
        def initialize(@inputs, @schema, @all, @pool, @cancellation, @preserve_dictionary = false)
          @seen = @all ? nil : QueryFlow::FlatGroupTable.new(64, pool: @pool)
        end

        # Returns the next coerced (and optionally deduplicated) batch or control message.
        def next_message : StreamMessage
          return EndOfStream.new if @closed

          loop do
            @cancellation.check!
            unless stream = @inputs[@current]?
              release_seen
              return EndOfStream.new
            end
            msg = stream.next_message
            case msg
            when EndOfStream
              @current += 1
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

        # Closes all input streams and releases any deduplication hash table.
        def close : Nil
          return if @closed
          @closed = true
          release_seen
          @inputs.each(&.close)
        end

        # Releases the deduplication hash table if allocated.
        private def release_seen : Nil
          @seen.try(&.release)
          @seen = nil
        end
      end
    end

    # Hash-based `INTERSECT` / `INTERSECT ALL` execution operator.
    #
    # ```
    # intersect = QueryFlow::Physical::IntersectExec.new(left_plan, right_plan, schema, all: false)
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

      # Requires equal rows of both inputs in the same partition: hash partitioning
      # by all columns, or a single partition if the inputs need casts.
      def required_input_distribution : Array(Distribution)
        SetOpHelper.required_distribution(@left, @right, @schema)
      end

      # Returns the partitioning of the inputs.
      def output_partitioning : Partitioning
        SetOpHelper.output_partitioning(@left, @right)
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
        SetMembershipStream.new(
          @left.execute(partition, context),
          @right.execute(partition, context),
          @schema,
          @all,
          context.memory_pool,
          context.cancellation,
          except: false
        )
      end

      # Writes a human-readable representation of this operator and its children to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, @all ? "IntersectExec(ALL)" : "IntersectExec(DISTINCT)")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end
    end

    # Hash-based `EXCEPT` / `EXCEPT ALL` execution operator.
    #
    # ```
    # except = QueryFlow::Physical::ExceptExec.new(left_plan, right_plan, schema, all: false)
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

      # Requires equal rows of both inputs in the same partition: hash partitioning
      # by all columns, or a single partition if the inputs need casts.
      def required_input_distribution : Array(Distribution)
        SetOpHelper.required_distribution(@left, @right, @schema)
      end

      # Returns the partitioning of the inputs.
      def output_partitioning : Partitioning
        SetOpHelper.output_partitioning(@left, @right)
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
        SetMembershipStream.new(
          @left.execute(partition, context),
          @right.execute(partition, context),
          @schema,
          @all,
          context.memory_pool,
          context.cancellation,
          except: true
        )
      end

      # Writes a human-readable representation of this operator and its children to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, @all ? "ExceptExec(ALL)" : "ExceptExec(DISTINCT)")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end
    end

    # Factory facade for physical set operations (`UNION`, `INTERSECT`, `EXCEPT`).
    #
    # ```
    # plan = QueryFlow::Physical::SetOpExec.create(
    #   left_plan,
    #   right_plan,
    #   SqlParser::SetOpKind::Union,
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
      # plan = QueryFlow::Physical::SetOpExec.create(
      #   left_plan,
      #   right_plan,
      #   SqlParser::SetOpKind::Except,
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
        when .union?     then create_union(left, right, schema, all)
        when .intersect? then IntersectExec.new(left, right, schema, all: all)
        when .except?    then ExceptExec.new(left, right, schema, all: all)
        else                  raise UnsupportedError.new("Unsupported SetOpKind #{kind}")
        end
      end

      # A bounded `UNION` is a `UNION ALL` with its rows grouped, which can run in
      # parallel. An unbounded one has to emit rows as they come.
      private def self.create_union(left : ExecutionPlan, right : ExecutionPlan, schema : Arrow::Schema, all : Bool) : ExecutionPlan
        union = UnionExec.new(left, right, schema, all: all)
        return union if all || schema.size == 0 || union.boundedness.unbounded?
        HashAggregateExec.new(
          UnionExec.new(left, right, schema, all: true),
          SetOpHelper.columns(schema),
          [] of PhysicalAggregateSpec,
          schema
        )
      end
    end

    # Rows of `left` that also are (`INTERSECT`), or are not (`EXCEPT`), in `right`.
    private class SetMembershipStream < RecordBatchStream
      # Coerced output `Arrow::Schema` emitted by this stream.
      getter schema : Arrow::Schema
      @left : RecordBatchStream
      @right : RecordBatchStream
      @all : Bool
      @pool : Arrow::MemoryPool
      @cancellation : CancellationToken
      @except : Bool
      # The distinct rows of `right`, and for a distinct `EXCEPT` those emitted.
      @table : QueryFlow::FlatGroupTable? = nil
      # How often each row of `table` can still be matched.
      @counts = [] of Int64
      @closed = false
      @done = false

      # Creates a stream evaluating `INTERSECT` (`except: false`) or `EXCEPT` (`except: true`).
      def initialize(@left, @right, @schema, @all, @pool, @cancellation, *, @except)
      end

      # Lazily materializes `#right` on the first call, then streams filtered batches from `#left`.
      def next_message : StreamMessage
        return EndOfStream.new if @closed || @done
        table = @table || build_right

        loop do
          @cancellation.check!
          msg = @left.next_message
          case msg
          when EndOfStream
            @done = true
            release_table
            return msg
          when Watermark
            next
          when Arrow::RecordBatch
            result = each_coerced(msg) { |batch| filter(batch, table) }
            return result if result
          else
            return msg
          end
        end
      end

      # Closes both input streams and releases the right-side hash table.
      def close : Nil
        return if @closed
        @closed = true
        release_table
        @left.close
        @right.close
      end

      # Materializes all coerced rows of `#right` into a `FlatGroupTable` with
      # multiplicity counts when needed for `ALL` or `INTERSECT` semantics.
      private def build_right : QueryFlow::FlatGroupTable
        table = QueryFlow::FlatGroupTable.new(64, pool: @pool)
        @table = table
        counted = @all || !@except
        @right.each_batch do |raw|
          @cancellation.check!
          each_coerced(raw) do |batch|
            SetOpHelper.each_row(batch, @pool) do |_, bytes, size, hash|
              group, inserted = table.find_or_insert(bytes, size, hash)
              next unless counted
              if inserted
                @counts << 1_i64
              elsif @all
                @counts[group] += 1_i64
              end
            end
          end
        end
        table
      end

      # Yields `raw`, which it releases, with the types of `schema`.
      private def each_coerced(raw : Arrow::RecordBatch, &)
        return if raw.empty?
        batch = SetOpHelper.coerce_batch(raw, @schema, @pool)
        begin
          yield batch
        ensure
          batch.release
        end
      ensure
        raw.release
      end

      # Filters `batch` against `table` according to `INTERSECT`/`EXCEPT` and `ALL`/distinct semantics.
      private def filter(batch : Arrow::RecordBatch, table : QueryFlow::FlatGroupTable) : Arrow::RecordBatch?
        return nil if table.empty? && !@except
        SetOpHelper.select_rows(batch, @pool) do |bytes, size, hash|
          if @except && !@all
            table.find_or_insert(bytes, size, hash)[1]
          else
            group = table.find(bytes, size, hash)
            matched = !group.nil? && @counts[group] > 0
            @counts[group] -= 1_i64 if group && matched
            matched != @except
          end
        end
      end

      # Releases the right-side hash table if allocated.
      private def release_table : Nil
        @table.try(&.release)
        @table = nil
      end
    end

    # Shared helpers for set operation partitioning, type coercion and deduplication.
    private module SetOpHelper
      # Builds `PhysicalColumn` expressions for every column in `schema`.
      def self.columns(schema : Arrow::Schema) : Array(PhysicalExpr)
        Array(PhysicalExpr).new(schema.size) do |i|
          field = schema[i]
          PhysicalColumn.new(field.name, i, field.data_type, field.nullable?)
        end
      end

      # Computes the required input distributions for `left` and `right`: hash
      # partitioned by all columns when schemas share identical types, or single
      # partition when type coercion is required.
      def self.required_distribution(left : ExecutionPlan, right : ExecutionPlan, schema : Arrow::Schema) : Array(Distribution)
        inputs = {left, right}
        # Equal values of different types have different hashes.
        same_types = schema.size > 0 && inputs.all? do |input|
          (0...schema.size).all? { |i| input.schema[i].data_type == schema[i].data_type }
        end
        inputs.map do |input|
          (same_types ? Distribution::HashPartitioned.new(columns(input.schema)) : Distribution::SinglePartition.new).as(Distribution)
        end.to_a
      end

      # Returns the output partitioning for a binary set operation over `left` and `right`.
      def self.output_partitioning(left : ExecutionPlan, right : ExecutionPlan) : Partitioning
        partitioning = left.output_partitioning
        return partitioning if partitioning.is_a?(Partitioning::Hash) && right.output_partitions == partitioning.partition_count
        Partitioning::Unknown.new(Math.max(left.output_partitions, right.output_partitions))
      end

      # Yields the number, encoded bytes, their size, and the hash of every row.
      def self.each_row(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool, & : Int32, Pointer(UInt8), Int32, UInt64 ->) : Nil
        encoded = Arrow::RowEncoder.encode(batch.columns, batch.row_count, pool)
        begin
          batch.row_count.times do |row|
            bytes = encoded.row_ptr(row)
            size = encoded.row_len(row)
            yield row, bytes, size, Arrow::RowEncoder.hash_bytes(bytes, size)
          end
        ensure
          encoded.release
        end
      end

      # Returns the rows that the block, given their encoded bytes, size, and
      # hash, is true for, or `nil` if there are none.
      def self.select_rows(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool, & : Pointer(UInt8), Int32, UInt64 -> Bool) : Arrow::RecordBatch?
        count = 0
        buffer = Arrow::AlignedBuffer.allocate(batch.row_count.to_i64 * sizeof(UInt32), pool: pool, zero: false)
        begin
          rows = buffer.as_ptr(UInt32)
          each_row(batch, pool) do |row, bytes, size, hash|
            next unless yield bytes, size, hash
            rows[count] = row.to_u32!
            count += 1
          end
        rescue ex
          buffer.release
          raise ex
        end

        selection = Arrow::SelectionVector.new(buffer, count)
        columns = Array(Arrow::ColumnArray).new(batch.column_count)
        begin
          return nil if count == 0
          return batch.retain if count == batch.row_count
          batch.columns.each { |column| columns << Arrow::Kernels.take(column, selection, pool) }
          Arrow::RecordBatch.new(batch.schema, columns, count, nil)
        rescue ex
          columns.each(&.release)
          raise ex
        ensure
          selection.release
        end
      end

      # Compacts `raw` if filtered and casts any columns whose types differ from
      # `target_schema`, returning a newly owned `RecordBatch`.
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

      # Inserts rows of `batch` into `tbl` and returns a new `RecordBatch`
      # containing only first-seen rows, or `nil` if all rows were duplicates.
      def self.dedup_batch(
        batch : Arrow::RecordBatch,
        tbl : QueryFlow::FlatGroupTable,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch?
        select_rows(batch, pool) { |bytes, size, hash| tbl.find_or_insert(bytes, size, hash)[1] }
      end
    end

    # Cartesian product (`CROSS JOIN`) physical operator.
    # Materializes the right side and streams the left side.
    #
    # ```
    # cross = QueryFlow::Physical::CrossJoinExec.new(left_plan, right_plan, joined_schema)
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

      # Requires single-partition inputs, matching this operator's single output partition.
      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new, Distribution::SinglePartition.new] of Distribution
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

      # Stream that materializes `#right` into a single contiguous batch and
      # computes the Cartesian product with each batch streamed from `#left`.
      private class CrossJoinStream < RecordBatchStream
        # Concatenated output `Arrow::Schema` emitted by this stream.
        getter schema : Arrow::Schema
        @left : RecordBatchStream
        @right : RecordBatchStream
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @right_batch : Arrow::RecordBatch? = nil
        @built = false
        @closed = false

        # Creates a `CrossJoinStream` pairing rows of `left` with all rows of `right`.
        def initialize(@left, @right, @schema, @pool, @cancellation)
        end

        # Materializes `#right` on the first call, then emits Cartesian-product
        # batches for each incoming batch from `#left`.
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

        # Closes both input streams and releases the materialized right-side batch.
        def close : Nil
          return if @closed
          @closed = true
          release_right
          @left.close
          @right.close
        end

        # Materializes all non-empty batches from `#right` into a single contiguous batch.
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

        # Produces the Cartesian product of `raw_left` and `right` as a newly owned `RecordBatch`.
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

        # Releases the materialized right-side batch if present.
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
    # cte = QueryFlow::Physical::SharedCteExec.new("active_users", cte_plan, cte_id: 1_u64, consumer_count: 2)
    # first_batches = cte.execute(0, ctx).collect_batches
    # second_batches = cte.execute(0, ctx).collect_batches
    # ```
    class SharedCteExec < ExecutionPlan
      # Reference-counted cache entry holding materialized CTE batches until all
      # consumers have closed.
      private class CacheEntry
        # Materialized `RecordBatch`es cached for replay across CTE consumers.
        getter batches : Array(Arrow::RecordBatch)

        # Number of consumers still expected to read and release this cache entry.
        property remaining_consumers : Int32

        # Creates a cache entry holding `batches` for `remaining_consumers` consumers.
        def initialize(@batches : Array(Arrow::RecordBatch), @remaining_consumers : Int32)
        end

        # Releases all cached batches and clears the array.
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
        cache_key = {context.query_id, @cte_id}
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

      # Decrements the remaining consumer count for `cache_key` and evicts and
      # releases cached batches once the final consumer closes.
      #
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

      # Replay stream yielding retained CTE batches to a single consumer and
      # notifying `SharedCteExec.release_consumer` on close.
      private class SharedCteStream < RecordBatchStream
        # Output `Arrow::Schema` of the replayed CTE batches.
        getter schema : Arrow::Schema
        @batches : Array(Arrow::RecordBatch)
        @cache_key : {UInt64, UInt64}
        @cached : Bool
        @cancellation : CancellationToken
        @index = 0
        @wm_sent = false
        @closed = false

        # Creates a replay stream over retained `batches` associated with `cache_key`.
        def initialize(@schema, @batches, @cache_key, @cached, @cancellation)
        end

        # Returns the next cached batch, followed by `Watermark::MAX` and `EndOfStream`.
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

        # Releases any unconsumed batches and decrements the shared cache consumer count.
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
