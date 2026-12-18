require "../expr/logical_plan"
require "../physical_expr/physical_expr"
require "./execution_plan"
require "./sources"

module Querious
  # Mutable working-table provider used inside `RecursiveCteExec` so each
  # iteration of the recursive term reads the delta rows from the prior step.
  class WorkingTableProvider
    include TableProvider

    getter schema : Columnar::Schema
    @batches = [] of Columnar::RecordBatch

    def initialize(@schema : Columnar::Schema)
    end

    def boundedness : Boundedness
      Boundedness::Bounded
    end

    def set_batches(batches : Array(Columnar::RecordBatch)) : Nil
      @batches = batches
    end

    def clear_batches : Nil
      @batches = [] of Columnar::RecordBatch
    end

    def scan(
      projection : Array(Int32)?,
      filters : Array(LogicalExpr),
      fetch : Int64?,
    ) : ExecutionPlan
      WorkingTableExec.new(self, @schema, projection, fetch)
    end

    def current_batches : Array(Columnar::RecordBatch)
      @batches
    end

    private class WorkingTableExec < ExecutionPlan
      getter schema : Columnar::Schema
      @provider : WorkingTableProvider
      @full_schema : Columnar::Schema
      @projection : Array(Int32)?
      @fetch : Int64?

      def initialize(@provider, @full_schema, @projection, @fetch)
        @schema = @projection ? @full_schema.project(@projection.not_nil!) : @full_schema
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        Physical::MemorySourceExec.new(@full_schema, @provider.current_batches.dup, @projection, @fetch).execute(0, context)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "WorkingTableExec")
      end
    end
  end

  module Plan
    # Logical `VALUES (...), (...)` relation evaluating expression rows.
    class Values < LogicalPlan
      getter rows : Array(Array(LogicalExpr))
      getter schema : Columnar::Schema

      def initialize(
        @rows : Array(Array(LogicalExpr)),
        @schema : Columnar::Schema,
      )
      end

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
        empty_schema = Columnar::Schema.new([] of Columnar::Field)
        fields = Array(Columnar::Field).new(num_cols) do |c|
          dt = Columnar::DataType.null
          nullable = false
          rows.each do |r|
            cdt = r[c].data_type(empty_schema)
            nullable = true if r[c].nullable?(empty_schema) || cdt.kind.null?
            dt = dt.kind.null? ? cdt : (cdt.kind.null? ? dt : TypeCoercion.common_type(dt, cdt))
          end
          name = c < column_names.size ? column_names[c] : "column#{c + 1}"
          Columnar::Field.new(name, dt, nullable: nullable)
        end
        new(rows, Columnar::Schema.new(fields))
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def children : Array(LogicalPlan)
        [] of LogicalPlan
      end

      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        self
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "Values: rows=#{@rows.size}")
      end
    end

    # Enforces SQL scalar subquery cardinality (0 or 1 row; >1 row raises `ExecutionError`).
    class ScalarSubqueryCheck < LogicalPlan
      getter input : LogicalPlan

      def initialize(@input : LogicalPlan)
      end

      def schema : Columnar::Schema
        @input.schema
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        ScalarSubqueryCheck.new(children[0])
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "ScalarSubqueryCheck")
        @input.describe(io, indent + 1)
      end
    end

    # Logical `WITH RECURSIVE` CTE plan combining anchor + iterative recursive term.
    class RecursiveCte < LogicalPlan
      getter name : String
      getter anchor : LogicalPlan
      getter recursive_term : LogicalPlan
      getter working_table : WorkingTableProvider
      getter? distinct : Bool
      getter max_iterations : Int32

      def initialize(
        @name : String,
        @anchor : LogicalPlan,
        @recursive_term : LogicalPlan,
        @working_table : WorkingTableProvider,
        @distinct : Bool = false,
        @max_iterations : Int32 = 1_000,
      )
      end

      def schema : Columnar::Schema
        @anchor.schema
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def children : Array(LogicalPlan)
        [@anchor, @recursive_term] of LogicalPlan
      end

      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        RecursiveCte.new(@name, children[0], children[1], @working_table, @distinct, @max_iterations)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "RecursiveCte: #{@name} (distinct=#{@distinct}, max_iter=#{@max_iterations})")
        @anchor.describe(io, indent + 1)
        @recursive_term.describe(io, indent + 1)
      end
    end
  end

  module Physical
    # Physical operator materializing static `VALUES` rows directly into `MemoryPool`.
    class ValuesExec < ExecutionPlan
      getter schema : Columnar::Schema
      getter rows : Array(Array(PhysicalExpr))

      def initialize(@schema : Columnar::Schema, @rows : Array(Array(PhysicalExpr)))
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def estimated_row_count : Int64?
        @rows.size.to_i64
      end

      def statistics : TableStatistics?
        TableStatistics.new(row_count: @rows.size.to_i64)
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        ValuesStream.new(@schema, @rows, context.memory_pool)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "ValuesExec: rows=#{@rows.size}")
      end

      private class ValuesStream < RecordBatchStream
        getter schema : Columnar::Schema
        @rows : Array(Array(PhysicalExpr))
        @pool : Columnar::MemoryPool
        @state = 0

        def initialize(@schema, @rows, @pool)
        end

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

        def close : Nil
          @state = 3
        end

        private def build_batch : Columnar::RecordBatch
          empty_schema = Columnar::Schema.new([] of Columnar::Field)
          one_row = Columnar::RecordBatch.new(empty_schema, [] of Columnar::ColumnArray, 1, nil)
          num_cols = @schema.size
          cols = Array(Columnar::ColumnArray).new(num_cols)
          begin
            num_cols.times do |c|
              target_dt = @schema[c].data_type
              cell_arrays = Array(Columnar::ColumnArray).new(@rows.size)
              begin
                @rows.each do |row|
                  raw = row[c].evaluate(one_row, @pool)
                  dense = Querious.materialize_if_constant(raw, @pool)
                  raw.release unless dense.same?(raw)
                  if dense.data_type != target_dt
                    begin
                      casted = if dense.is_a?(Columnar::NullColumnArray)
                                 ScalarValue.null(target_dt).to_array(1, @pool)
                               else
                                 tmp_batch = Columnar::RecordBatch.new(
                                   Columnar::Schema.new([Columnar::Field.new("_", dense.data_type)]),
                                   [dense.retain] of Columnar::ColumnArray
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
                cols << Columnar::Kernels.concat_arrays(cell_arrays, @pool)
              ensure
                cell_arrays.each(&.release)
              end
            end
            Columnar::RecordBatch.new(@schema, cols, @rows.size, nil)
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
    class ScalarSubqueryCheckExec < ExecutionPlan
      getter input : ExecutionPlan

      def initialize(@input : ExecutionPlan)
      end

      def schema : Columnar::Schema
        @input.schema
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        ScalarSubqueryCheckExec.new(children[0])
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        CheckStream.new(@input.execute(partition, context))
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "ScalarSubqueryCheckExec")
        @input.describe(io, indent + 1)
      end

      private class CheckStream < RecordBatchStream
        @input : RecordBatchStream
        @seen_rows = 0_i64

        def initialize(@input : RecordBatchStream)
        end

        def schema : Columnar::Schema
          @input.schema
        end

        def next_message : StreamMessage
          msg = @input.next_message
          if msg.is_a?(Columnar::RecordBatch)
            @seen_rows += msg.row_count.to_i64
            if @seen_rows > 1_i64
              msg.release
              @input.close
              raise ExecutionError.new("Scalar subquery produced more than one row")
            end
          end
          msg
        end

        def close : Nil
          @input.close
        end
      end
    end

    # Iterative fixed-point execution operator for `WITH RECURSIVE` CTEs.
    class RecursiveCteExec < ExecutionPlan
      getter name : String
      getter anchor : ExecutionPlan
      getter recursive_term : ExecutionPlan
      getter working_table : WorkingTableProvider
      getter? distinct : Bool
      getter max_iterations : Int32

      def initialize(
        @name : String,
        @anchor : ExecutionPlan,
        @recursive_term : ExecutionPlan,
        @working_table : WorkingTableProvider,
        @distinct : Bool = false,
        @max_iterations : Int32 = 1_000,
      )
      end

      def schema : Columnar::Schema
        @anchor.schema
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def children : Array(ExecutionPlan)
        [@anchor, @recursive_term] of ExecutionPlan
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        RecursiveCteExec.new(@name, children[0], children[1], @working_table, @distinct, @max_iterations)
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        RecursiveCteStream.new(self, context)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "RecursiveCteExec: #{@name} (distinct=#{@distinct}, max_iter=#{@max_iterations})")
        @anchor.describe(io, indent + 1)
        @recursive_term.describe(io, indent + 1)
      end

      private class RecursiveCteStream < RecordBatchStream
        @plan : RecursiveCteExec
        @context : TaskContext
        @pool : Columnar::MemoryPool
        @ready = Deque(StreamMessage).new
        @computed = false
        @closed = false

        def initialize(@plan : RecursiveCteExec, @context : TaskContext)
          @pool = @context.memory_pool
        end

        def schema : Columnar::Schema
          @plan.schema
        end

        def next_message : StreamMessage
          return @ready.shift unless @ready.empty?
          return EndOfStream.new if @closed
          unless @computed
            @computed = true
            run_fixpoint
          end
          @ready.empty? ? EndOfStream.new : @ready.shift
        end

        def close : Nil
          return if @closed
          @closed = true
          until @ready.empty?
            msg = @ready.shift
            msg.release if msg.is_a?(Columnar::RecordBatch)
          end
        end

        private def run_fixpoint : Nil
          seen : Columnar::FlatGroupTable? = @plan.distinct? ? Columnar::FlatGroupTable.new(64, pool: @pool) : nil
          working = [] of Columnar::RecordBatch
          accumulated = [] of Columnar::RecordBatch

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

              next_working = [] of Columnar::RecordBatch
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

        private def align_to_schema(batch : Columnar::RecordBatch) : Columnar::RecordBatch
          target = @plan.schema
          dense = batch.filtered? ? Columnar::Kernels.compact(batch, @pool) : batch.retain
          begin
            if dense.schema == target
              return dense.retain
            end
            # Align by column position (SQL UNION/recursive CTE matches columns positionally)
            cols = Array(Columnar::ColumnArray).new(target.size)
            begin
              target.fields.each_with_index do |tf, i|
                src = dense[i]
                if src.data_type == tf.data_type
                  cols << src.retain
                else
                  tmp_schema = Columnar::Schema.new([Columnar::Field.new("_", src.data_type)])
                  tmp_batch = Columnar::RecordBatch.new(tmp_schema, [src.retain] of Columnar::ColumnArray)
                  begin
                    cols << PhysicalCast.new(PhysicalColumn.new("_", 0, src.data_type, true), tf.data_type).evaluate(tmp_batch, @pool)
                  ensure
                    tmp_batch.release
                  end
                end
              end
              Columnar::RecordBatch.new(target, cols, dense.row_count, nil)
            rescue ex
              cols.each(&.release)
              raise ex
            end
          ensure
            dense.release
          end
        end

        private def filter_unseen(batch : Columnar::RecordBatch, seen : Columnar::FlatGroupTable) : Columnar::RecordBatch?
          rc = batch.row_count
          return nil if rc == 0
          encoded = Columnar::RowEncoder.encode(batch.columns, rc, @pool)
          keep = [] of UInt32
          begin
            rc.times do |r|
              ptr = encoded.row_ptr(r)
              len = encoded.row_len(r)
              h = Columnar::RowEncoder.hash_bytes(ptr, len)
              _, inserted = seen.find_or_insert(ptr, len, h)
              keep << r.to_u32 if inserted
            end
          ensure
            encoded.release
          end
          return nil if keep.empty?
          return batch.retain if keep.size == rc
          sel = Columnar::SelectionVector.from_indices(keep, pool: @pool)
          begin
            cols = batch.columns.map { |c| Columnar::Kernels.take(c, sel, @pool) }
            Columnar::RecordBatch.new(batch.schema, cols, keep.size, nil)
          ensure
            sel.release
          end
        end
      end
    end
  end
end
