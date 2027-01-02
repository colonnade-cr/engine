require "../expr/logical_plan"
require "../physical_expr/physical_expr"
require "./execution_plan"
require "./sources"

module QueryFlow
  # Mutable working-table provider used inside `RecursiveCteExec` so each
  # iteration of the recursive term reads the delta rows from the prior step.
  #
  # ```
  # schema = Arrow::Schema.new([Arrow::Field.new("n", Arrow::DataType.int64)])
  # provider = QueryFlow::WorkingTableProvider.new(schema)
  # provider.set_batches([delta_batch])
  # plan = provider.scan(nil, [] of QueryFlow::LogicalExpr, nil)
  # ```
  class WorkingTableProvider
    include TableProvider

    # Returns the Arrow schema of batches stored in this working table.
    getter schema : Arrow::Schema
    @batches = [] of Arrow::RecordBatch

    # Creates an empty `WorkingTableProvider` with the given `schema`.
    def initialize(@schema : Arrow::Schema)
    end

    # Returns `Boundedness::Bounded` because each iteration scans a finite delta.
    def boundedness : Boundedness
      Boundedness::Bounded
    end

    # Replaces the currently active delta batches exposed to subsequent scans.
    def set_batches(batches : Array(Arrow::RecordBatch)) : Nil
      @batches = batches
    end

    # Clears the active delta batches after an iteration completes.
    def clear_batches : Nil
      @batches = [] of Arrow::RecordBatch
    end

    # Creates an execution plan that scans the provider's `#current_batches`
    # with optional column `projection` and row limit `fetch`.
    def scan(
      projection : Array(Int32)?,
      filters : Array(LogicalExpr),
      fetch : Int64?,
    ) : ExecutionPlan
      WorkingTableExec.new(self, @schema, projection, fetch)
    end

    # Returns the array of delta `Arrow::RecordBatch` instances for the active iteration.
    def current_batches : Array(Arrow::RecordBatch)
      @batches
    end

    # Leaf execution plan that scans the current delta batches stored in `@provider`.
    private class WorkingTableExec < ExecutionPlan
      # Projected output Arrow schema of this scan.
      getter schema : Arrow::Schema
      @provider : WorkingTableProvider
      @full_schema : Arrow::Schema
      @projection : Array(Int32)?
      @fetch : Int64?

      # Creates a `WorkingTableExec` scanning `provider` with optional `projection` and `fetch`.
      def initialize(@provider, @full_schema, @projection, @fetch)
        @schema = @projection ? @full_schema.project(@projection.not_nil!) : @full_schema
      end

      # Always returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns an empty array because this is a leaf execution plan.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes a `MemorySourceExec` over a snapshot of `@provider.current_batches`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        Physical::MemorySourceExec.new(@full_schema, @provider.current_batches.dup, @projection, @fetch).execute(0, context)
      end

      # Writes `"WorkingTableExec"` to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "WorkingTableExec")
      end
    end
  end

  module Plan
    # Logical `VALUES (...), (...)` relation evaluating expression rows.
    #
    # ```
    # plan = QueryFlow::Plan::Values.from_rows(
    #   [[QueryFlow.lit(1_i64), QueryFlow.lit("a")]],
    #   column_names: ["id", "label"],
    # )
    # ```
    class Values < LogicalPlan
      # Returns the expression rows to materialize.
      getter rows : Array(Array(LogicalExpr))

      # Returns the output Arrow schema of the `VALUES` relation.
      getter schema : Arrow::Schema

      # Creates a new `Values` logical plan with explicit `rows` and `schema`.
      def initialize(
        @rows : Array(Array(LogicalExpr)),
        @schema : Arrow::Schema,
      )
      end

      # Builds a `Values` plan from `rows`, inferring common column types and
      # nullability across all rows and naming columns from `column_names`
      # (defaulting to `"column1"`, `"column2"`, ...).
      #
      # Raises `SchemaError` if `rows` is empty or rows have mismatched widths.
      #
      # ```
      # plan = QueryFlow::Plan::Values.from_rows(
      #   [
      #     [QueryFlow.lit(1_i64), QueryFlow.lit(1.5)],
      #     [QueryFlow.lit(2_i64), QueryFlow.lit(2.5)],
      #   ],
      #   ["x", "y"],
      # )
      # ```
      def self.from_rows(
        rows : Array(Array(LogicalExpr)),
        column_names : Array(String) = [] of String,
      ) : Values
        raise SchemaError.new("VALUES requires at least one row") if rows.empty?
        num_cols = rows[0].size
        rows.each_with_index do |r, idx|
          unless r.size == num_cols
            raise SchemaError.new("VALUES row #{idx + 1} has #{r.size} columns, expected #{num_cols}")
          end
        end
        empty_schema = Arrow::Schema.new([] of Arrow::Field)
        fields = Array(Arrow::Field).new(num_cols) do |c|
          dt = Arrow::DataType.null
          nullable = false
          rows.each do |r|
            cdt = r[c].data_type(empty_schema)
            nullable = true if r[c].nullable?(empty_schema) || cdt.kind.null?
            dt = dt.kind.null? ? cdt : (cdt.kind.null? ? dt : TypeCoercion.common_type(dt, cdt))
          end
          name = c < column_names.size ? column_names[c] : "column#{c + 1}"
          Arrow::Field.new(name, dt, nullable: nullable)
        end
        new(rows, Arrow::Schema.new(fields))
      end

      # Returns `Boundedness::Bounded` because `VALUES` contains a fixed row list.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns an empty array because `Values` is a leaf logical plan.
      def children : Array(LogicalPlan)
        [] of LogicalPlan
      end

      # Returns `self` because `Values` has no child plans.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        self
      end

      # Writes a human-readable description of this `Values` plan to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "Values: rows=#{@rows.size}")
      end
    end

    # Enforces SQL scalar subquery cardinality (0 or 1 row; >1 row raises `ExecutionError`).
    #
    # ```
    # checked = QueryFlow::Plan::ScalarSubqueryCheck.new(subquery_plan)
    # ```
    class ScalarSubqueryCheck < LogicalPlan
      # Returns the child logical plan whose output cardinality is checked.
      getter input : LogicalPlan

      # Creates a new `ScalarSubqueryCheck` wrapping `input`.
      def initialize(@input : LogicalPlan)
      end

      # Returns the output Arrow schema, identical to `#input`'s schema.
      def schema : Arrow::Schema
        @input.schema
      end

      # Returns the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns the single child logical plan (`[input]`).
      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      # Returns a copy of this plan node with its child replaced.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        ScalarSubqueryCheck.new(children[0])
      end

      # Writes a human-readable description of this plan node and its input to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "ScalarSubqueryCheck")
        @input.describe(io, indent + 1)
      end
    end

    # Logical `WITH RECURSIVE` CTE plan combining anchor + iterative recursive term.
    #
    # ```
    # cte = QueryFlow::Plan::RecursiveCte.new(
    #   "nums",
    #   anchor_plan,
    #   recursive_plan,
    #   working_table,
    #   distinct: false,
    #   max_iterations: 100,
    # )
    # ```
    class RecursiveCte < LogicalPlan
      # Returns the CTE name.
      getter name : String

      # Returns the non-recursive anchor (base case) logical plan.
      getter anchor : LogicalPlan

      # Returns the recursive term logical plan referencing `#working_table`.
      getter recursive_term : LogicalPlan

      # Returns the mutable working-table provider feeding each recursive step.
      getter working_table : WorkingTableProvider

      # Returns `true` for `UNION` (deduplicating rows across iterations), or `false` for `UNION ALL`.
      getter? distinct : Bool

      # Returns the maximum number of recursive iterations allowed before raising `ExecutionError`.
      getter max_iterations : Int32

      # Creates a new `RecursiveCte` logical plan.
      def initialize(
        @name : String,
        @anchor : LogicalPlan,
        @recursive_term : LogicalPlan,
        @working_table : WorkingTableProvider,
        @distinct : Bool = false,
        @max_iterations : Int32 = 1_000,
      )
      end

      # Returns the output Arrow schema, determined by `#anchor`.
      def schema : Arrow::Schema
        @anchor.schema
      end

      # Returns `Boundedness::Bounded` because recursive evaluation terminates at a fixed point or `#max_iterations`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns the anchor and recursive term child plans (`[anchor, recursive_term]`).
      def children : Array(LogicalPlan)
        [@anchor, @recursive_term] of LogicalPlan
      end

      # Returns a copy of this plan node with `children` (`[anchor, recursive_term]`) replaced.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        RecursiveCte.new(@name, children[0], children[1], @working_table, @distinct, @max_iterations)
      end

      # Writes a human-readable description of this recursive CTE and its branches to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "RecursiveCte: #{@name} (distinct=#{@distinct}, max_iter=#{@max_iterations})")
        @anchor.describe(io, indent + 1)
        @recursive_term.describe(io, indent + 1)
      end
    end
  end

  module Physical
    # Physical operator materializing static `VALUES` rows directly into `MemoryPool`.
    #
    # ```
    # schema = Arrow::Schema.new([Arrow::Field.new("n", Arrow::DataType.int64)])
    # rows = [[QueryFlow::PhysicalLiteral.new(QueryFlow::ScalarValue.new(42_i64)).as(QueryFlow::PhysicalExpr)]]
    # exec = QueryFlow::Physical::ValuesExec.new(schema, rows)
    # batches = exec.execute(0, ctx).collect_batches
    # ```
    class ValuesExec < ExecutionPlan
      # Returns the output Arrow schema of the materialized batch.
      getter schema : Arrow::Schema

      # Returns the physical expression rows to evaluate and materialize.
      getter rows : Array(Array(PhysicalExpr))

      # Creates a new `ValuesExec` operator producing rows matching `schema`.
      def initialize(@schema : Arrow::Schema, @rows : Array(Array(PhysicalExpr)))
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns the exact number of rows in `#rows`.
      def estimated_row_count : Int64?
        @rows.size.to_i64
      end

      # Returns table statistics populated with the exact row count of `#rows`.
      def statistics : TableStatistics?
        TableStatistics.new(row_count: @rows.size.to_i64)
      end

      # Returns an empty array because `ValuesExec` is a leaf execution plan.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes the `VALUES` operator, emitting a single materialized batch followed
      # by `Watermark::MAX` and `EndOfStream`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        ValuesStream.new(@schema, @rows, context.memory_pool)
      end

      # Writes a human-readable representation of this operator to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "ValuesExec: rows=#{@rows.size}")
      end

      # Stream materializing static `VALUES` expression rows into a single `RecordBatch`.
      private class ValuesStream < RecordBatchStream
        # Output Arrow schema of the materialized batch.
        getter schema : Arrow::Schema
        @rows : Array(Array(PhysicalExpr))
        @pool : Arrow::MemoryPool
        @state = 0

        # Creates a `ValuesStream` evaluating `rows` into `schema` using `pool`.
        def initialize(@schema, @rows, @pool)
        end

        # Emits the materialized `RecordBatch` (if non-empty), then `Watermark::MAX`, then `EndOfStream`.
        def next_message : StreamMessage
          case @state
          when 0
            @state = 1
            if @rows.empty?
              @state = 2
              return Watermark::MAX
            end
            build_batch
          when 1
            @state = 2
            Watermark::MAX
          else
            @state = 3
            EndOfStream.new
          end
        end

        # Marks the stream closed so subsequent `#next_message` calls return `EndOfStream`.
        def close : Nil
          @state = 3
        end

        # Evaluates each cell expression, casts to the target column type if needed,
        # and concatenates cell arrays into a single `RecordBatch`.
        private def build_batch : Arrow::RecordBatch
          empty_schema = Arrow::Schema.new([] of Arrow::Field)
          one_row = Arrow::RecordBatch.new(empty_schema, [] of Arrow::ColumnArray, 1, nil)
          num_cols = @schema.size
          cols = Array(Arrow::ColumnArray).new(num_cols)
          begin
            num_cols.times do |c|
              target_dt = @schema[c].data_type
              cell_arrays = Array(Arrow::ColumnArray).new(@rows.size)
              begin
                @rows.each do |row|
                  raw = row[c].evaluate(one_row, @pool)
                  dense = QueryFlow.materialize_if_constant(raw, @pool)
                  raw.release unless dense.same?(raw)
                  if dense.data_type != target_dt
                    begin
                      casted = if dense.is_a?(Arrow::NullColumnArray)
                                 ScalarValue.null(target_dt).to_array(1, @pool)
                               else
                                 tmp_batch = Arrow::RecordBatch.new(
                                   Arrow::Schema.new([Arrow::Field.new("_", dense.data_type)]),
                                   [dense.retain] of Arrow::ColumnArray
                                 )
                                 begin
                                   PhysicalCast.new(PhysicalColumn.new("_", 0, dense.data_type, true), target_dt).evaluate(tmp_batch, @pool)
                                 ensure
                                   tmp_batch.release
                                 end
                               end
                      cell_arrays << casted
                    ensure
                      dense.release
                    end
                  else
                    cell_arrays << dense
                  end
                end
                cols << Arrow::Kernels.concat_arrays(cell_arrays, @pool)
              ensure
                cell_arrays.each(&.release)
              end
            end
            Arrow::RecordBatch.new(@schema, cols, @rows.size, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          ensure
            one_row.release
          end
        end
      end
    end

    # Verifies an uncorrelated scalar subquery produces at most 1 row, raising
    # `ExecutionError` if >1 row is produced.
    #
    # ```
    # check = QueryFlow::Physical::ScalarSubqueryCheckExec.new(subquery_exec)
    # batches = check.execute(0, ctx).collect_batches
    # ```
    class ScalarSubqueryCheckExec < ExecutionPlan
      # Returns the upstream subquery execution plan.
      getter input : ExecutionPlan

      # Creates a new `ScalarSubqueryCheckExec` wrapping `input`.
      def initialize(@input : ExecutionPlan)
      end

      # Returns the output Arrow schema, identical to `#input`'s schema.
      def schema : Arrow::Schema
        @input.schema
      end

      # Returns the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Requires a single input partition: this operator only ever executes partition `0`.
      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new] of Distribution
      end

      # Returns the single child plan (`[input]`).
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Returns a copy of this operator with its child plan replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        ScalarSubqueryCheckExec.new(children[0])
      end

      # Executes the cardinality check stream on `partition`, raising
      # `ExecutionError` if `#input` yields more than one row.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        CheckStream.new(@input.execute(partition, context))
      end

      # Writes a human-readable representation of this operator and its input to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "ScalarSubqueryCheckExec")
        @input.describe(io, indent + 1)
      end

      # Stream wrapper that forwards messages from `@input` while enforcing a maximum of 1 row.
      private class CheckStream < RecordBatchStream
        @input : RecordBatchStream
        @seen_rows = 0_i64

        # Creates a `CheckStream` wrapping `input`.
        def initialize(@input : RecordBatchStream)
        end

        # Returns the output Arrow schema inherited from `@input`.
        def schema : Arrow::Schema
          @input.schema
        end

        # Returns the next message from `@input`, raising `ExecutionError` if total rows exceed 1.
        def next_message : StreamMessage
          msg = @input.next_message
          if msg.is_a?(Arrow::RecordBatch)
            @seen_rows += msg.row_count.to_i64
            if @seen_rows > 1_i64
              msg.release
              @input.close
              raise ExecutionError.new("Scalar subquery produced more than one row")
            end
          end
          msg
        end

        # Closes the underlying input stream.
        def close : Nil
          @input.close
        end
      end
    end

    # Iterative fixed-point execution operator for `WITH RECURSIVE` CTEs.
    #
    # Executes `#anchor` once, feeds each non-empty delta into `#working_table`,
    # and repeatedly executes `#recursive_term` until no new rows are produced
    # or `#max_iterations` is exceeded.
    #
    # ```
    # exec = QueryFlow::Physical::RecursiveCteExec.new(
    #   "nums",
    #   anchor_exec,
    #   recursive_exec,
    #   working_table,
    #   distinct: false,
    #   max_iterations: 100,
    # )
    # batches = exec.execute(0, ctx).collect_batches
    # ```
    class RecursiveCteExec < ExecutionPlan
      # Returns the CTE name for diagnostics and error messages.
      getter name : String

      # Returns the non-recursive anchor (base case) execution plan.
      getter anchor : ExecutionPlan

      # Returns the recursive term execution plan referencing `#working_table`.
      getter recursive_term : ExecutionPlan

      # Returns the mutable working-table provider updated with delta batches each iteration.
      getter working_table : WorkingTableProvider

      # Returns `true` for `UNION` deduplication across iterations, or `false` for `UNION ALL`.
      getter? distinct : Bool

      # Returns the maximum iteration count before raising `ExecutionError`.
      getter max_iterations : Int32

      # Creates a new `RecursiveCteExec` operator.
      def initialize(
        @name : String,
        @anchor : ExecutionPlan,
        @recursive_term : ExecutionPlan,
        @working_table : WorkingTableProvider,
        @distinct : Bool = false,
        @max_iterations : Int32 = 1_000,
      )
      end

      # Returns the output Arrow schema, determined by `#anchor`.
      def schema : Arrow::Schema
        @anchor.schema
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Requires single-partition inputs: each iteration only executes partition `0`.
      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new, Distribution::SinglePartition.new] of Distribution
      end

      # Returns the anchor and recursive term child plans (`[anchor, recursive_term]`).
      def children : Array(ExecutionPlan)
        [@anchor, @recursive_term] of ExecutionPlan
      end

      # Returns a copy of this operator with `children` (`[anchor, recursive_term]`) replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        RecursiveCteExec.new(@name, children[0], children[1], @working_table, @distinct, @max_iterations)
      end

      # Executes the fixed-point iteration and streams all accumulated batches.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        RecursiveCteStream.new(self, context)
      end

      # Writes a human-readable representation of this operator and its branches to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "RecursiveCteExec: #{@name} (distinct=#{@distinct}, max_iter=#{@max_iterations})")
        @anchor.describe(io, indent + 1)
        @recursive_term.describe(io, indent + 1)
      end

      # Stream that executes the `RecursiveCteExec` fixed-point loop on first pull
      # and then drains the accumulated batches, `Watermark::MAX`, and `EndOfStream`.
      private class RecursiveCteStream < RecordBatchStream
        @plan : RecursiveCteExec
        @context : TaskContext
        @pool : Arrow::MemoryPool
        @ready = Deque(StreamMessage).new
        @computed = false
        @closed = false

        # Creates a `RecursiveCteStream` for `plan` under `context`.
        def initialize(@plan : RecursiveCteExec, @context : TaskContext)
          @pool = @context.memory_pool
        end

        # Returns the output Arrow schema of `@plan`.
        def schema : Arrow::Schema
          @plan.schema
        end

        # Computes the fixed-point result on first call and yields queued messages thereafter.
        def next_message : StreamMessage
          return @ready.shift unless @ready.empty?
          return EndOfStream.new if @closed
          unless @computed
            @computed = true
            run_fixpoint
          end
          @ready.empty? ? EndOfStream.new : @ready.shift
        end

        # Closes the stream and releases any buffered `RecordBatch` instances.
        def close : Nil
          return if @closed
          @closed = true
          until @ready.empty?
            msg = @ready.shift
            msg.release if msg.is_a?(Arrow::RecordBatch)
          end
        end

        # Runs the anchor plan followed by iterative executions of the recursive term
        # until the delta is empty or `max_iterations` is exceeded.
        private def run_fixpoint : Nil
          seen : QueryFlow::FlatGroupTable? = @plan.distinct? ? QueryFlow::FlatGroupTable.new(64, pool: @pool) : nil
          working = [] of Arrow::RecordBatch
          accumulated = [] of Arrow::RecordBatch

          begin
            # 1. Execute anchor query
            anchor_batches = @plan.anchor.execute(0, @context).collect_batches
            begin
              anchor_batches.each do |b|
                next if b.empty?
                aligned = align_to_schema(b)
                if st = seen
                  filtered = filter_unseen(aligned, st)
                  aligned.release
                  if filtered && !filtered.empty?
                    working << filtered
                    accumulated << filtered.retain
                  else
                    filtered.try(&.release)
                  end
                else
                  working << aligned
                  accumulated << aligned.retain
                end
              end
            ensure
              anchor_batches.each(&.release)
            end

            # 2. Iterate recursive term until empty delta or max_iterations exceeded
            iter = 0
            while !working.empty?
              @context.check_cancelled!
              if iter >= @plan.max_iterations
                raise ExecutionError.new(
                  "Recursive CTE #{@plan.name.inspect} exceeded maximum iterations (#{@plan.max_iterations})"
                )
              end
              iter += 1

              @plan.working_table.set_batches(working)
              next_raw = begin
                @plan.recursive_term.execute(0, @context).collect_batches
              ensure
                @plan.working_table.clear_batches
              end

              next_working = [] of Arrow::RecordBatch
              begin
                next_raw.each do |b|
                  next if b.empty?
                  aligned = align_to_schema(b)
                  if st = seen
                    filtered = filter_unseen(aligned, st)
                    aligned.release
                    if filtered && !filtered.empty?
                      next_working << filtered
                      accumulated << filtered.retain
                    else
                      filtered.try(&.release)
                    end
                  else
                    next_working << aligned
                    accumulated << aligned.retain
                  end
                end
              ensure
                next_raw.each(&.release)
              end

              working.each(&.release)
              working = next_working
            end

            accumulated.each { |b| @ready << b }
            accumulated.clear
            @ready << Watermark::MAX
            @ready << EndOfStream.new
          rescue ex
            accumulated.each(&.release)
            raise ex
          ensure
            working.each(&.release)
            seen.try(&.release)
            @plan.working_table.clear_batches
          end
        end

        # Compacts `batch` and casts columns positionally to match `@plan.schema`.
        private def align_to_schema(batch : Arrow::RecordBatch) : Arrow::RecordBatch
          target = @plan.schema
          dense = batch.filtered? ? Arrow::Kernels.compact(batch, @pool) : batch.retain
          begin
            if dense.schema == target
              return dense.retain
            end
            # Align by column position (SQL UNION/recursive CTE matches columns positionally)
            cols = Array(Arrow::ColumnArray).new(target.size)
            begin
              target.fields.each_with_index do |tf, i|
                src = dense[i]
                if src.data_type == tf.data_type
                  cols << src.retain
                else
                  tmp_schema = Arrow::Schema.new([Arrow::Field.new("_", src.data_type)])
                  tmp_batch = Arrow::RecordBatch.new(tmp_schema, [src.retain] of Arrow::ColumnArray)
                  begin
                    cols << PhysicalCast.new(PhysicalColumn.new("_", 0, src.data_type, true), tf.data_type).evaluate(tmp_batch, @pool)
                  ensure
                    tmp_batch.release
                  end
                end
              end
              Arrow::RecordBatch.new(target, cols, dense.row_count, nil)
            rescue ex
              cols.each(&.release)
              raise ex
            end
          ensure
            dense.release
          end
        end

        # Filters `batch` to only rows not yet present in `seen`, inserting newly seen rows.
        private def filter_unseen(batch : Arrow::RecordBatch, seen : QueryFlow::FlatGroupTable) : Arrow::RecordBatch?
          rc = batch.row_count
          return nil if rc == 0
          encoded = Arrow::RowEncoder.encode(batch.columns, rc, @pool)
          keep = [] of UInt32
          begin
            rc.times do |r|
              ptr = encoded.row_ptr(r)
              len = encoded.row_len(r)
              h = Arrow::RowEncoder.hash_bytes(ptr, len)
              _, inserted = seen.find_or_insert(ptr, len, h)
              keep << r.to_u32 if inserted
            end
          ensure
            encoded.release
          end
          return nil if keep.empty?
          return batch.retain if keep.size == rc
          sel = Arrow::SelectionVector.from_indices(keep, pool: @pool)
          begin
            cols = batch.columns.map { |c| Arrow::Kernels.take(c, sel, @pool) }
            Arrow::RecordBatch.new(batch.schema, cols, keep.size, nil)
          ensure
            sel.release
          end
        end
      end
    end
  end
end
