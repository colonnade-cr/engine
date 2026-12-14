require "querious-columnar"
require "./execution_plan"

module Querious
  module Physical
    # Streaming `UNNEST` operator: explodes a `ListArray` column at
    # `list_column_index` so each input row emits `0..N` output rows (one per
    # list element; null or empty lists emit 0 rows), repeating all non-list
    # columns via `Columnar::Kernels.take`.
    class UnnestExec < ExecutionPlan
      getter input : ExecutionPlan
      getter list_column_index : Int32
      getter output_column_name : String
      getter schema : Columnar::Schema

      def initialize(
        @input : ExecutionPlan,
        @list_column_index : Int32,
        @output_column_name : String,
      )
        in_schema = @input.schema
        if @list_column_index < 0 || @list_column_index >= in_schema.size
          raise IndexOutOfBoundsError.new(
            "UnnestExec list_column_index #{@list_column_index} out of bounds for schema width #{in_schema.size}"
          )
        end
        list_field = in_schema[@list_column_index]
        unless list_field.data_type.list?
          raise TypeError.new(
            "UnnestExec column #{list_field.name.inspect} must be List, got #{list_field.data_type}"
          )
        end

        elem_type = list_field.data_type.list_element_type
        out_fields = Array(Columnar::Field).new(in_schema.size) do |i|
          if i == @list_column_index
            Columnar::Field.new(@output_column_name, elem_type, nullable: true)
          else
            in_schema[i]
          end
        end
        @schema = Columnar::Schema.new(out_fields)
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        UnnestExec.new(children[0], @list_column_index, @output_column_name)
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        UnnestStream.new(
          @input.execute(partition, context),
          @list_column_index,
          @schema,
          context.memory_pool
        )
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "UnnestExec: col=@#{@list_column_index} AS #{@output_column_name}")
        @input.describe(io, indent + 1)
      end

      private class UnnestStream < RecordBatchStream
        getter schema : Columnar::Schema
        @input : RecordBatchStream
        @list_col_idx : Int32
        @pool : Columnar::MemoryPool

        def initialize(@input, @list_col_idx, @schema, @pool)
        end

        def next_message : StreamMessage
          loop do
            msg = @input.next_message
            return msg unless msg.is_a?(Columnar::RecordBatch)

            batch = msg
            begin
              list_col = batch[@list_col_idx].as(Columnar::ListArray)
              sel = batch.selection
              logical_rows = batch.row_count

              row_indices = [] of UInt32
              elem_indices = [] of UInt32

              logical_rows.times do |r|
                phys_row = sel ? sel[r].to_i32 : r
                next if list_col.null?(phys_row)
                start_idx, end_idx = list_col.value_range(phys_row)
                e = start_idx
                while e < end_idx
                  row_indices << phys_row.to_u32
                  elem_indices << e.to_u32
                  e += 1
                end
              end

              if row_indices.empty?
                next
              end

              row_sel = Columnar::SelectionVector.from_indices(row_indices, pool: @pool)
              elem_sel = Columnar::SelectionVector.from_indices(elem_indices, pool: @pool)
              out_cols = Array(Columnar::ColumnArray).new(batch.column_count)
              out_ops : Columnar::Int8Array? = nil

              begin
                batch.column_count.times do |c|
                  if c == @list_col_idx
                    out_cols << Columnar::Kernels.take(list_col.values, elem_sel, @pool)
                  else
                    out_cols << Columnar::Kernels.take(batch[c], row_sel, @pool)
                  end
                end
                if o = batch.ops
                  out_ops = Columnar::Kernels.take_primitive(o, row_sel, @pool)
                end
                return Columnar::RecordBatch.new(@schema, out_cols, row_indices.size, nil, out_ops)
              rescue ex
                out_cols.each(&.release)
                out_ops.try(&.release)
                raise ex
              ensure
                row_sel.release
                elem_sel.release
              end
            ensure
              batch.release
            end
          end
        end

        def close : Nil
          @input.close
        end
      end
    end
  end
end
