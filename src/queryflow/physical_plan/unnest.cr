require "queryflow-common"
require "./execution_plan"

module QueryFlow
  module Physical
    # Streaming `UNNEST` operator: explodes a `ListArray` column at
    # `list_column_index` so each input row emits `0..N` output rows (one per
    # list element; null or empty lists emit 0 rows), repeating all non-list
    # columns via `Arrow::Kernels.take`.
    #
    # ```
    # # Given an input schema [id: Int64, tags: List(Utf8View)]
    # unnest = QueryFlow::Physical::UnnestExec.new(source, 1, "tag")
    # unnest.schema.column_names # => ["id", "tag"]
    # batches = unnest.execute(0, ctx).collect_batches
    # ```
    class UnnestExec < ExecutionPlan
      # Returns the upstream execution plan containing the list column.
      getter input : ExecutionPlan

      # Returns the zero-based index of the `ListArray` column to explode.
      getter list_column_index : Int32

      # Returns the output field name replacing the exploded list column.
      getter output_column_name : String

      # Returns the output Arrow schema with the list column replaced by its nullable element type.
      getter schema : Arrow::Schema

      # Creates a new `UnnestExec` exploding column `list_column_index` of `input`
      # into scalar rows named `output_column_name`.
      #
      # Raises `IndexOutOfBoundsError` if `list_column_index` is outside `input.schema`,
      # or `TypeError` if the referenced column does not have a `List` data type.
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
        out_fields = Array(Arrow::Field).new(in_schema.size) do |i|
          if i == @list_column_index
            Arrow::Field.new(@output_column_name, elem_type, nullable: true)
          else
            in_schema[i]
          end
        end
        @schema = Arrow::Schema.new(out_fields)
      end

      # Returns the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns the output partitioning preserved from `#input`.
      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      # Returns the single child plan (`[input]`).
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Returns a copy of this unnest operator with its child plan replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        UnnestExec.new(children[0], @list_column_index, @output_column_name)
      end

      # Executes the streaming `UNNEST` expansion on `partition`.
      #
      # ```
      # batches = unnest.execute(0, ctx).collect_batches
      # ```
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        UnnestStream.new(
          @input.execute(partition, context),
          @list_column_index,
          @schema,
          context.memory_pool
        )
      end

      # Writes a human-readable representation of this operator and its input to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "UnnestExec: col=@#{@list_column_index} AS #{@output_column_name}")
        @input.describe(io, indent + 1)
      end

      # Stream implementation that expands each incoming `RecordBatch` by
      # repeating non-list columns and gathering elements from the list column.
      private class UnnestStream < RecordBatchStream
        # Output Arrow schema with the exploded element column.
        getter schema : Arrow::Schema
        @input : RecordBatchStream
        @list_col_idx : Int32
        @pool : Arrow::MemoryPool

        # Creates a new `UnnestStream` reading from `input` and exploding `@list_col_idx`.
        def initialize(@input, @list_col_idx, @schema, @pool)
        end

        # Returns the next exploded `RecordBatch` or forwards non-batch stream messages.
        def next_message : StreamMessage
          loop do
            msg = @input.next_message
            return msg unless msg.is_a?(Arrow::RecordBatch)

            batch = msg
            begin
              list_col = batch[@list_col_idx].as(Arrow::ListArray)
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

              row_sel = Arrow::SelectionVector.from_indices(row_indices, pool: @pool)
              elem_sel = Arrow::SelectionVector.from_indices(elem_indices, pool: @pool)
              out_cols = Array(Arrow::ColumnArray).new(batch.column_count)
              out_ops : Arrow::Int8Array? = nil

              begin
                batch.column_count.times do |c|
                  if c == @list_col_idx
                    out_cols << Arrow::Kernels.take(list_col.values, elem_sel, @pool)
                  else
                    out_cols << Arrow::Kernels.take(batch[c], row_sel, @pool)
                  end
                end
                if o = batch.ops
                  out_ops = Arrow::Kernels.take_primitive(o, row_sel, @pool)
                end
                return Arrow::RecordBatch.new(@schema, out_cols, row_indices.size, nil, out_ops)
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

        # Closes the underlying input stream.
        def close : Nil
          @input.close
        end
      end
    end
  end
end
