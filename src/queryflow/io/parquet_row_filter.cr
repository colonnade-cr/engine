require "arrow-parquet"
require "../physical_expr/physical_expr"
require "../physical_plan/runtime_filter"

module QueryFlow
  # Reopens `IOFormat` for Parquet filtered row-group reading internals.
  module IOFormat
    # Reopens `Parquet` to define `FilteredRowGroupReader`.
    module Parquet
      # Reads row groups while decoding as little as possible: filters run one
      # after another on the columns they need, each on the rows left by those
      # before it, and the remaining columns are decoded for the final rows only.
      #
      # :nodoc:
      class FilteredRowGroupReader
        # A filter with the file columns it reads and how many rows it let through.
        private class Step
          # Rows assumed to have been seen when starting from an estimate.
          ASSUMED_ROWS = 1000.0

          # Above this share of passing rows, a filter that is not required is dropped.
          USELESS = 0.9

          # File column indices read by this filter step.
          getter columns : Array(Int32)
          # Compiled physical predicate evaluated by this step, or `nil` for runtime filters.
          getter predicate : PhysicalExpr?
          # Join runtime filter evaluated by this step, or `nil` for row predicates.
          getter runtime_filter : Physical::RuntimeFilter?
          # Schema of the batches that `predicate` is evaluated on.
          getter schema : Arrow::Schema
          # Whether the filter may raise, and so must see only rows that passed the others.
          getter? fallible : Bool

          @seen = ASSUMED_ROWS
          @passed : Float64

          # Creates a filter step over `columns` seeded with an initial `selectivity` estimate.
          def initialize(@columns, @schema, @predicate, @runtime_filter, selectivity : Float64, @fallible = false)
            @passed = ASSUMED_ROWS * selectivity
          end

          # Records observed row counts to update this step's empirical selectivity.
          def record(seen : Int32, passed : Int32) : Nil
            @seen += seen
            @passed += passed
          end

          # Returns the estimated fraction of rows passing this filter step.
          def selectivity : Float64
            @passed / @seen
          end

          # Returns `true` if this optional runtime filter passes too many rows to be worth evaluating.
          def useless? : Bool
            !@runtime_filter.nil? && @seen > ASSUMED_ROWS && selectivity > USELESS
          end

          # Relative cost of discarding one row, given the bytes to decode.
          def rank(rg : Arrow::Parquet::RowGroupMeta) : Float64
            bytes = @columns.sum { |ci| rg.columns[ci].total_uncompressed_size }
            bytes / Math.max(1.0 - selectivity, 0.001)
          end
        end

        @steps = [] of Step

        # `row_filter` is compiled against `schema`, whose columns are
        # `col_indices` of the file.
        def initialize(
          @full_schema : Arrow::Schema,
          @schema : Arrow::Schema,
          @col_indices : Array(Int32),
          row_filter : PhysicalExpr?,
          @pool : Arrow::MemoryPool,
        )
          @scratch = Arrow::Parquet::Reader::Scratch.acquire
          add_predicates(row_filter) if row_filter
        end

        # Releases the reusable Parquet reader scratch buffers.
        def close : Nil
          @scratch.close
        end

        # Waits for the filters of enclosing joins and returns whether any row can
        # still match.
        def add_runtime_filters(
          targets : Array(Physical::RuntimeFilterTarget),
          context : TaskContext,
          cancellation : CancellationToken,
        ) : Bool
          targets.each do |target|
            filter = context.runtime_filter(target.id).try(&.wait(cancellation))
            next unless filter
            return false if filter.empty?
            @steps << step([@col_indices[target.column]], nil, filter, target.selectivity)
          end
          true
        end

        # Returns the matching rows of `rg`, or `nil` if there are none. Yields the
        # uncompressed size of every column chunk before reading it.
        def read(io : IO, rg : Arrow::Parquet::RowGroupMeta, & : Int64 -> _) : Arrow::RecordBatch?
          return nil if rg.num_rows == 0 || excluded?(rg)
          @steps.reject!(&.useless?)
          @steps.sort_by! { |step| {step.fallible? ? 1 : 0, step.rank(rg)} }

          count = rg.num_rows.to_i32
          # Rows still selected, or `nil` for all. The loaded columns hold only these.
          rows : Arrow::SelectionVector? = nil
          loaded = Hash(Int32, Arrow::ColumnArray).new(initial_capacity: 2 * @col_indices.size)
          begin
            @steps.each_with_index do |step, i|
              step.columns.each do |ci|
                next if loaded.has_key?(ci)
                yield rg.columns[ci].total_uncompressed_size
                loaded[ci] = read_column(io, rg, ci, rows)
              end
              selection = evaluate(step, loaded, count)
              begin
                step.record(count, selection.length)
                next if selection.length == count
                count = selection.length
                return nil if count == 0
                narrow(loaded, selection, @steps[i + 1..])
                previous = rows
                rows = previous ? pick(previous, selection) : selection.retain
                previous.try(&.release)
              ensure
                selection.release
              end
            end

            @col_indices.each do |ci|
              next if loaded.has_key?(ci)
              yield rg.columns[ci].total_uncompressed_size
              loaded[ci] = read_column(io, rg, ci, rows)
            end
            Arrow::RecordBatch.new(@schema, @col_indices.map { |ci| loaded[ci].retain }, count, nil)
          ensure
            loaded.each_value(&.release)
            rows.try(&.release)
          end
        end

        # Decodes column chunk `ci` of `rg`, restricting decoding to `rows` when a selection vector is active.
        private def read_column(io : IO, rg : Arrow::Parquet::RowGroupMeta, ci : Int32, rows : Arrow::SelectionVector?) : Arrow::ColumnArray
          Arrow::Parquet::Reader.read_column_chunk(io, rg.columns[ci], @full_schema[ci], @pool, @scratch, selection: rows.try(&.to_slice))
        end

        # Whether the key range of `rg` has nothing in common with a join's keys.
        private def excluded?(rg : Arrow::Parquet::RowGroupMeta) : Bool
          @steps.any? do |step|
            next false unless filter = step.runtime_filter
            range = Arrow::Parquet::RowGroupPruner.column_range(rg, @full_schema, step.columns[0])
            next false unless range
            min, max = range
            case {min, max}
            when {Int32, Int32}   then !filter.matches?(min..max)
            when {Int64, Int64}   then !filter.matches?(min..max)
            when {UInt32, UInt32} then !filter.matches?(min..max)
            when {UInt64, UInt64} then !filter.matches?(min..max)
            else                       false
            end
          end
        end

        # Returns the positions among the `count` loaded rows that pass `step`.
        private def evaluate(step : Step, loaded : Hash(Int32, Arrow::ColumnArray), count : Int32) : Arrow::SelectionVector
          if filter = step.runtime_filter
            return filter.select(loaded[step.columns[0]], @pool) || Arrow::SelectionVector.from_indices(0_u32...count.to_u32, pool: @pool)
          end
          predicate = step.predicate.not_nil!
          batch = Arrow::RecordBatch.new(step.schema, step.columns.map { |ci| loaded[ci].retain }, count, nil)
          begin
            if selection = predicate.eval_filter_indices(batch, nil, @pool)
              return selection
            end
            mask = predicate.evaluate(batch, @pool)
            begin
              dense = QueryFlow.materialize_if_constant(mask, @pool)
              begin
                Arrow::SelectionVector.from_boolean_array(dense.as(Arrow::BooleanArray), @pool)
              ensure
                dense.release unless dense.same?(mask)
              end
            ensure
              mask.release
            end
          ensure
            batch.release
          end
        end

        # Keeps only the rows of `selection` in the columns needed later.
        private def narrow(loaded : Hash(Int32, Arrow::ColumnArray), selection : Arrow::SelectionVector, later : Array(Step)) : Nil
          loaded.keys.each do |ci|
            old = loaded[ci]
            if @col_indices.includes?(ci) || later.any?(&.columns.includes?(ci))
              loaded[ci] = Arrow::Kernels.take(old, selection, @pool)
            else
              loaded.delete(ci)
            end
            old.release
          end
        end

        # Returns the entries of `rows` at the positions in `selection`.
        private def pick(rows : Arrow::SelectionVector, selection : Arrow::SelectionVector) : Arrow::SelectionVector
          count = selection.length
          buffer = Arrow::AlignedBuffer.allocate(count.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
          target = buffer.as_ptr(UInt32)
          source = rows.indices_ptr
          positions = selection.indices_ptr
          count.times { |i| target[i] = source[positions[i]] }
          Arrow::SelectionVector.new(buffer, count)
        end

        # Splits `predicate` into its conjuncts, joining those on the same columns.
        private def add_predicates(predicate : PhysicalExpr) : Nil
          groups = {} of Array(Int32) => PhysicalExpr
          fallible : PhysicalExpr? = nil
          each_conjunct(predicate) do |conjunct|
            if infallible?(conjunct)
              key = column_indices(conjunct)
              groups[key] = both(groups[key]?, conjunct)
            else
              fallible = both(fallible, conjunct)
            end
          end
          groups.each { |columns, expr| add_predicate(columns, expr, false) }
          fallible.try { |expr| add_predicate(column_indices(expr), expr, true) }
        end

        # Constructs a `Step` with the projected sub-schema for `columns`.
        private def step(
          columns : Array(Int32),
          predicate : PhysicalExpr?,
          runtime_filter : Physical::RuntimeFilter?,
          selectivity : Float64,
          fallible : Bool = false,
        ) : Step
          Step.new(columns, @full_schema.project(columns), predicate, runtime_filter, selectivity, fallible)
        end

        # Remaps `expr`'s column indices to a compact local schema and appends it as a filter `Step`.
        private def add_predicate(columns : Array(Int32), expr : PhysicalExpr, fallible : Bool) : Nil
          mapping = {} of Int32 => Int32
          columns.each_with_index { |column, i| mapping[column] = i }
          remapped = QueryFlow.remap_column_indices(expr, mapping) || raise UnsupportedError.new("Cannot evaluate #{expr} in a Parquet scan")
          @steps << step(columns.map { |column| @col_indices[column] }, remapped, nil, 0.3, fallible)
        end

        # Returns the sorted unique output column indices referenced by `expr`.
        private def column_indices(expr : PhysicalExpr) : Array(Int32)
          columns = Set(Int32).new
          QueryFlow.collect_column_indices(expr, columns)
          columns.to_a.sort!
        end

        # Combines `left` and `right` with `BinaryOp::And`, or returns `right` when `left` is `nil`.
        private def both(left : PhysicalExpr?, right : PhysicalExpr) : PhysicalExpr
          return right unless left
          PhysicalBinary.new(left, BinaryOp::And, right, Arrow::DataType.boolean, left.nullable? || right.nullable?)
        end

        # Yields each top-level `AND`-separated conjunct of `expr`.
        private def each_conjunct(expr : PhysicalExpr, &block : PhysicalExpr ->) : Nil
          if expr.is_a?(PhysicalBinary) && expr.op.and?
            each_conjunct(expr.left, &block)
            each_conjunct(expr.right, &block)
          else
            block.call(expr)
          end
        end

        # Whether evaluating `expr` cannot raise, whatever the row. That excludes
        # arithmetic, casts, and functions.
        private def infallible?(expr : PhysicalExpr) : Bool
          case expr
          when PhysicalColumn, PhysicalLiteral then true
          when PhysicalNot                     then infallible?(expr.expr)
          when PhysicalIsNull                  then infallible?(expr.expr)
          when PhysicalIsBool                  then infallible?(expr.expr)
          when PhysicalLike                    then infallible?(expr.expr) && infallible?(expr.pattern)
          when PhysicalInList                  then infallible?(expr.expr) && expr.list.all? { |item| infallible?(item) }
          when PhysicalBinary
            op = expr.op
            (op.and? || op.or? || op.eq? || op.neq? || op.lt? || op.lte? || op.gt? || op.gte?) &&
              infallible?(expr.left) && infallible?(expr.right)
          else false
          end
        end
      end
    end
  end
end
