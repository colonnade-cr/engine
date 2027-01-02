require "./execution_plan"
require "../physical_expr/physical_expr"
require "queryflow-common"

module QueryFlow
  # Schema evolution alignment utilities for reconciling incoming `RecordBatch`es
  # (e.g., from historical Parquet/Vortex files or evolving streaming topics)
  # against a target `Arrow::Schema`.
  #
  # Supports:
  # - Zero-copy fast path when schema already matches (`!needs_alignment?`)
  # - Column reordering and projection (extra columns cleanly dropped)
  # - Zero-copy retention of unchanged columns matched by name + `DataType`
  # - Safe widening casts (e.g., `Int8/16/32 -> Int64`, `UInt8/16/32 -> UInt64`,
  #   `Float32 -> Float64`, `Int32/64 -> Float64`, `Timestamp` unit widening)
  # - All-null column synthesis for newly added nullable columns across every
  #   `Arrow::DataType` variant (primitives, temporal, `Utf8View`,
  #   `BinaryView`, `Decimal128`, `List`, `Struct`, `Map`, `Dictionary`, `Null`)
  #
  # ```
  # pool = Arrow::MemoryPool.new
  # if QueryFlow::SchemaEvolution.needs_alignment?(batch.schema, target_schema)
  #   aligned = QueryFlow::SchemaEvolution.align_batch(batch, target_schema, pool)
  #   aligned.release
  # end
  # ```
  module SchemaEvolution
    # Compatibility alias for `Arrow::NullColumnArray` used when synthesizing null columns.
    alias NullColumnArray = Arrow::NullColumnArray

    # Compatibility alias for `Arrow::BinaryViewArray` used when synthesizing nullable binary columns.
    alias BinaryViewNullArray = Arrow::BinaryViewArray

    # Compatibility alias for `Arrow::Decimal128Array` used when synthesizing nullable decimal columns.
    alias Decimal128NullArray = Arrow::Decimal128Array

    # Returns `false` if `source` and `target` have the exact same column count,
    # names, and `DataType`s in the exact same order; `true` otherwise.
    def self.needs_alignment?(source : Arrow::Schema, target : Arrow::Schema) : Bool
      return true unless source.size == target.size
      source.size.times do |i|
        sf = source[i]
        tf = target[i]
        return true unless sf.name == tf.name && sf.data_type == tf.data_type
      end
      false
    end

    # Returns `true` if `source_type` can be safely widened to `target_type`.
    #
    # ```
    # QueryFlow::SchemaEvolution.can_widen?(Arrow::DataType.int32, Arrow::DataType.int64) # => true
    # QueryFlow::SchemaEvolution.can_widen?(Arrow::DataType.int64, Arrow::DataType.int32) # => false
    # ```
    def self.can_widen?(source_type : Arrow::DataType, target_type : Arrow::DataType) : Bool
      return true if source_type == target_type
      return true if source_type.kind.null?

      case source_type.kind
      when .int8?
        target_type.kind.int16? || target_type.kind.int32? || target_type.kind.int64? ||
          target_type.kind.float32? || target_type.kind.float64?
      when .int16?
        target_type.kind.int32? || target_type.kind.int64? ||
          target_type.kind.float32? || target_type.kind.float64?
      when .int32?
        target_type.kind.int64? || target_type.kind.float64?
      when .int64?
        target_type.kind.float64?
      when .uint8?
        target_type.kind.uint16? || target_type.kind.uint32? || target_type.kind.uint64? ||
          target_type.kind.int16? || target_type.kind.int32? || target_type.kind.int64? ||
          target_type.kind.float32? || target_type.kind.float64?
      when .uint16?
        target_type.kind.uint32? || target_type.kind.uint64? ||
          target_type.kind.int32? || target_type.kind.int64? ||
          target_type.kind.float32? || target_type.kind.float64?
      when .uint32?
        target_type.kind.uint64? || target_type.kind.int64? || target_type.kind.float64?
      when .uint64?
        target_type.kind.float64?
      when .float32?
        target_type.kind.float64?
      when .date32?
        target_type.kind.timestamp?
      when .timestamp?
        if target_type.kind.timestamp? && source_type.timezone == target_type.timezone
          time_unit_rank(source_type.time_unit) < time_unit_rank(target_type.time_unit)
        else
          false
        end
      when .dictionary?
        target_type.kind.utf8_view? && source_type.dict_value_type.kind.utf8_view?
      else
        false
      end
    end

    # Aligns `batch` to `target_schema`, returning a newly owned `RecordBatch`
    # backed by `pool`. Does NOT release `batch`; caller remains responsible
    # for releasing both `batch` and the returned `RecordBatch`.
    def self.align_batch(
      batch : Arrow::RecordBatch,
      target_schema : Arrow::Schema,
      pool : Arrow::MemoryPool,
    ) : Arrow::RecordBatch
      unless needs_alignment?(batch.schema, target_schema)
        return batch.retain
      end

      source_schema = batch.schema
      num_rows = batch.physical_row_count
      aligned_cols = Array(Arrow::ColumnArray).new(target_schema.size)
      sel : Arrow::SelectionVector? = nil
      ops : Arrow::Int8Array? = nil

      begin
        target_schema.fields.each do |field|
          if src_idx = source_schema.index_of?(field.name)
            src_col = batch[src_idx]
            if src_col.data_type == field.data_type
              aligned_cols << src_col.retain
            else
              aligned_cols << widen_column(src_col, field, pool)
            end
          else
            if num_rows > 0 && !field.nullable?
              raise SchemaError.new(
                "Missing non-nullable column #{field.name.inspect} (#{field.data_type}) during schema evolution"
              )
            end
            aligned_cols << build_null_array(field.data_type, num_rows, pool)
          end
        end

        sel = batch.selection.try(&.retain)
        ops = batch.ops.try(&.retain)

        Arrow::RecordBatch.new(target_schema, aligned_cols, num_rows, sel, ops)
      rescue ex
        aligned_cols.each(&.release)
        sel.try(&.release)
        ops.try(&.release)
        raise ex
      end
    end

    # Synthesizes an all-null `Arrow::ColumnArray` of `data_type` with
    # `length` rows allocated from `pool`.
    def self.build_null_array(
      data_type : Arrow::DataType,
      length : Int32,
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray
      raise ArgumentError.new("Negative array length: #{length}") if length < 0
      ScalarValue.null(data_type).to_array(length, pool)
    end

    # Validates and widens `src_col` to match `field.data_type`, materializing
    # constant arrays when necessary and raising `TypeError` on incompatible types.
    private def self.widen_column(
      src_col : Arrow::ColumnArray,
      field : Arrow::Field,
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray
      src_type = src_col.data_type
      target_type = field.data_type

      unless can_widen?(src_type, target_type)
        raise TypeError.new(
          "Incompatible schema evolution for column #{field.name.inspect}: cannot widen #{src_type} to #{target_type}"
        )
      end

      return build_null_array(target_type, src_col.length, pool) if src_type.kind.null?

      if src_col.is_a?(Arrow::ConstantArray)
        materialized = QueryFlow.materialize_if_constant(src_col, pool)
        begin
          return widen_materialized(materialized, target_type, pool)
        ensure
          materialized.release
        end
      end

      widen_materialized(src_col, target_type, pool)
    end

    # Widens a non-constant `src_col` to `target_type`, dispatching dictionary
    # decoding, date-to-timestamp promotion, timestamp unit scaling, and numeric casts.
    private def self.widen_materialized(
      src_col : Arrow::ColumnArray,
      target_type : Arrow::DataType,
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray
      src_type = src_col.data_type

      if src_type.kind.dictionary? && target_type.kind.utf8_view?
        return src_col.as(Arrow::DictionaryArray).decode_utf8(pool)
      end

      if src_type.kind.date32? && target_type.kind.timestamp?
        return widen_date32_to_timestamp(src_col.as(Arrow::Int32Array), target_type, pool)
      end

      if src_type.kind.timestamp? && target_type.kind.timestamp?
        return widen_timestamp_unit(src_col.as(Arrow::Int64Array), target_type, pool)
      end

      case src_col
      when Arrow::Int8Array    then widen_primitive(src_col, target_type, pool)
      when Arrow::Int16Array   then widen_primitive(src_col, target_type, pool)
      when Arrow::Int32Array   then widen_primitive(src_col, target_type, pool)
      when Arrow::Int64Array   then widen_primitive(src_col, target_type, pool)
      when Arrow::UInt8Array   then widen_primitive(src_col, target_type, pool)
      when Arrow::UInt16Array  then widen_primitive(src_col, target_type, pool)
      when Arrow::UInt32Array  then widen_primitive(src_col, target_type, pool)
      when Arrow::UInt64Array  then widen_primitive(src_col, target_type, pool)
      when Arrow::Float32Array then widen_primitive(src_col, target_type, pool)
      else
        raise TypeError.new("Unsupported widening cast from #{src_type} to #{target_type}")
      end
    end

    # Performs a strict numeric widening cast on primitive array `src` to `target_type`.
    private def self.widen_primitive(
      src : Arrow::PrimitiveArray(S),
      target_type : Arrow::DataType,
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray forall S
      case target_type.kind
      when .int16?   then Arrow::Kernels.cast_numeric(src, Int16, pool, strict: true)
      when .int32?   then Arrow::Kernels.cast_numeric(src, Int32, pool, strict: true)
      when .int64?   then Arrow::Kernels.cast_numeric(src, Int64, pool, strict: true)
      when .uint16?  then Arrow::Kernels.cast_numeric(src, UInt16, pool, strict: true)
      when .uint32?  then Arrow::Kernels.cast_numeric(src, UInt32, pool, strict: true)
      when .uint64?  then Arrow::Kernels.cast_numeric(src, UInt64, pool, strict: true)
      when .float32? then Arrow::Kernels.cast_numeric(src, Float32, pool, strict: true)
      when .float64? then Arrow::Kernels.cast_numeric(src, Float64, pool, strict: true)
      else
        raise TypeError.new("Unsupported numeric widening cast from #{src.data_type} to #{target_type}")
      end
    end

    # Promotes a `Date32` array (days since epoch) to an `Int64` timestamp array
    # scaled to `target_type.time_unit`.
    private def self.widen_date32_to_timestamp(
      src : Arrow::Int32Array,
      target_type : Arrow::DataType,
      pool : Arrow::MemoryPool,
    ) : Arrow::Int64Array
      unit_per_sec = case (target_type.time_unit || Arrow::TimeUnit::Nanosecond)
                     when .second?      then 1_i64
                     when .millisecond? then 1_000_i64
                     when .microsecond? then 1_000_000_i64
                     else                    1_000_000_000_i64
                     end
      factor = 86_400_i64 * unit_per_sec
      len = src.length
      out_buf = Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(Int64), pool: pool, zero: false)
      begin
        src_ptr = src.values_ptr
        out_ptr = out_buf.as_ptr(Int64)
        valid = src.validity
        len.times do |i|
          out_ptr[i] = (valid && valid.null?(i)) ? 0_i64 : src_ptr[i].to_i64 * factor
        end
        Arrow::Int64Array.new(out_buf, len, valid.try(&.retain), target_type)
      rescue ex
        out_buf.release
        raise ex
      end
    end

    # Scales an `Int64` timestamp array from a coarser `Arrow::TimeUnit` to the
    # finer unit specified by `target_type`.
    private def self.widen_timestamp_unit(
      src : Arrow::Int64Array,
      target_type : Arrow::DataType,
      pool : Arrow::MemoryPool,
    ) : Arrow::Int64Array
      diff = time_unit_rank(target_type.time_unit) - time_unit_rank(src.data_type.time_unit)
      factor = 1_i64
      diff.times { factor *= 1_000_i64 }

      len = src.length
      out_buf = Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(Int64), pool: pool, zero: false)
      begin
        src_ptr = src.values_ptr
        out_ptr = out_buf.as_ptr(Int64)
        valid = src.validity
        len.times do |i|
          out_ptr[i] = (valid && valid.null?(i)) ? 0_i64 : src_ptr[i] * factor
        end
        Arrow::Int64Array.new(out_buf, len, valid.try(&.retain), target_type)
      rescue ex
        out_buf.release
        raise ex
      end
    end

    # Maps an `Arrow::TimeUnit` to its ordinal precision rank (`0` for second through `3` for nanosecond).
    private def self.time_unit_rank(unit : Arrow::TimeUnit?) : Int32
      case (unit || Arrow::TimeUnit::Nanosecond)
      when .second?      then 0
      when .millisecond? then 1
      when .microsecond? then 2
      else                    3
      end
    end
  end

  module Physical
    # Physical execution operator that aligns every `RecordBatch` emitted by its
    # child `ExecutionPlan` to `#target_schema` via `SchemaEvolution.align_batch`.
    #
    # Forwards `Watermark`, `CheckpointBarrier`, and `EndOfStream` untouched and
    # deterministically releases each source batch after alignment.
    #
    # ```
    # exec = QueryFlow::Physical::SchemaEvolutionExec.new(child_plan, target_schema)
    # batches = exec.execute(0, QueryFlow::TaskContext.new).collect_batches
    # batches.each(&.release)
    # ```
    class SchemaEvolutionExec < ExecutionPlan
      # Upstream physical plan whose batches are aligned to `#target_schema`.
      getter input : ExecutionPlan

      # Target `Arrow::Schema` to which every emitted batch is reconciled.
      getter target_schema : Arrow::Schema

      # Creates a `SchemaEvolutionExec` aligning `input` batches to `target_schema`.
      def initialize(@input : ExecutionPlan, @target_schema : Arrow::Schema)
      end

      # Returns `#target_schema`.
      def schema : Arrow::Schema
        @target_schema
      end

      # Mirrors `#input`'s `Boundedness`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Preserves `#input`'s `Partitioning`.
      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      # Returns `#input`'s table statistics unchanged.
      def statistics : TableStatistics?
        @input.statistics
      end

      # Returns `[#input]`.
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Rebuilds this operator with a single replacement child in `children`.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        unless children.size == 1
          raise ArgumentError.new("SchemaEvolutionExec expects 1 child, got #{children.size}")
        end
        SchemaEvolutionExec.new(children[0], @target_schema)
      end

      # Executes `partition` of `#input` and wraps its stream with schema alignment.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        SchemaEvolutionStream.new(
          @input.execute(partition, context),
          @target_schema,
          context.memory_pool
        )
      end

      # Writes `"SchemaEvolutionExec: <target_schema>"` and recursively describes `#input`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "SchemaEvolutionExec: #{@target_schema}")
        @input.describe(io, indent + 1)
      end

      # Streaming wrapper that aligns each incoming `RecordBatch` to `#schema`
      # while forwarding non-batch control messages untouched.
      private class SchemaEvolutionStream < RecordBatchStream
        # Target `Arrow::Schema` produced by this stream.
        getter schema : Arrow::Schema

        @input : RecordBatchStream
        @pool : Arrow::MemoryPool

        # Creates a stream aligning batches from `input` to `schema` using `pool`.
        def initialize(@input : RecordBatchStream, @schema : Arrow::Schema, @pool : Arrow::MemoryPool)
        end

        # Pulls the next message from `#input`, aligning `RecordBatch` messages
        # to `#schema` and releasing each original batch.
        def next_message : StreamMessage
          msg = @input.next_message
          return msg unless msg.is_a?(Arrow::RecordBatch)

          begin
            SchemaEvolution.align_batch(msg, @schema, @pool)
          ensure
            msg.release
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
