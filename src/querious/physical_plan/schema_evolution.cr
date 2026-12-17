require "./execution_plan"
require "../physical_expr/physical_expr"
require "querious-columnar"

module Querious
  # Schema evolution alignment utilities for reconciling incoming `RecordBatch`es
  # (e.g., from historical Parquet/Vortex files or evolving streaming topics)
  # against a target `Columnar::Schema`.
  #
  # Supports:
  # - Zero-copy fast path when schema already matches (`!needs_alignment?`)
  # - Column reordering and projection (extra columns cleanly dropped)
  # - Zero-copy retention of unchanged columns matched by name + `DataType`
  # - Safe widening casts (e.g., `Int8/16/32 -> Int64`, `UInt8/16/32 -> UInt64`,
  #   `Float32 -> Float64`, `Int32/64 -> Float64`, `Timestamp` unit widening)
  # - All-null column synthesis for newly added nullable columns across every
  #   `Columnar::DataType` variant (primitives, temporal, `Utf8View`,
  #   `BinaryView`, `Decimal128`, `List`, `Struct`, `Map`, `Dictionary`, `Null`)
  module SchemaEvolution
    # All-null `ColumnArray` representing Arrow `Null` (`DataType.null`) with
    # zero off-GC buffer allocations.
    class NullColumnArray < Columnar::ColumnArray
      getter length : Int32

      def initialize(@length : Int32)
        raise ArgumentError.new("Negative NullColumnArray length: #{@length}") if @length < 0
      end

      def data_type : Columnar::DataType
        Columnar::DataType.null
      end

      def validity : Columnar::ValidityBitmap?
        nil
      end

      def null_count : Int32
        @length
      end

      @[AlwaysInline]
      def valid?(index : Int32) : Bool
        false
      end

      @[AlwaysInline]
      def null?(index : Int32) : Bool
        true
      end

      def slice(offset : Int32, len : Int32) : NullColumnArray
        if offset < 0 || len < 0 || offset + len > @length
          raise IndexOutOfBoundsError.new(
            "NullColumnArray slice [#{offset}, #{offset + len}) out of bounds for length #{@length}"
          )
        end
        NullColumnArray.new(len)
      end

      def retain : NullColumnArray
        NullColumnArray.new(@length)
      end

      def release : Nil
      end
    end

    # BinaryView-typed `Utf8ViewArray` preserving exact `DataType.binary_view`
    # compatibility for `RecordBatch` schema validation and zero-leak refcounting.
    class BinaryViewNullArray < Columnar::Utf8ViewArray
      def data_type : Columnar::DataType
        Columnar::DataType.binary_view
      end

      def slice(offset : Int32, len : Int32) : BinaryViewNullArray
        if offset < 0 || len < 0 || offset + len > @length
          raise IndexOutOfBoundsError.new(
            "BinaryViewNullArray slice [#{offset}, #{offset + len}) out of bounds for length #{@length}"
          )
        end
        sliced_views = @views.slice(offset * sizeof(Columnar::StringView), len * sizeof(Columnar::StringView))
        retained_data = @data_buffers.map(&.retain)
        BinaryViewNullArray.new(sliced_views, retained_data, len, @validity.try(&.slice(offset, len)))
      end

      def retain : BinaryViewNullArray
        BinaryViewNullArray.new(
          @views.retain,
          @data_buffers.map(&.retain),
          @length,
          @validity.try(&.retain)
        )
      end
    end

    # Fixed 16-byte-per-row `Decimal128` column array backed by `MemoryPool`.
    class Decimal128NullArray < Columnar::ColumnArray
      BYTE_WIDTH = 16

      getter data_type : Columnar::DataType
      getter values : Columnar::AlignedBuffer
      getter validity : Columnar::ValidityBitmap?
      getter length : Int32

      def initialize(
        @values : Columnar::AlignedBuffer,
        @length : Int32,
        @validity : Columnar::ValidityBitmap? = nil,
        @data_type : Columnar::DataType = Columnar::DataType.decimal128,
      )
      end

      def slice(offset : Int32, len : Int32) : Decimal128NullArray
        if offset < 0 || len < 0 || offset + len > @length
          raise IndexOutOfBoundsError.new(
            "Decimal128NullArray slice [#{offset}, #{offset + len}) out of bounds for length #{@length}"
          )
        end
        Decimal128NullArray.new(
          @values.slice(offset * BYTE_WIDTH, len * BYTE_WIDTH),
          len,
          @validity.try(&.slice(offset, len)),
          @data_type
        )
      end

      def retain : Decimal128NullArray
        Decimal128NullArray.new(
          @values.retain,
          @length,
          @validity.try(&.retain),
          @data_type
        )
      end

      def release : Nil
        @values.release
        @validity.try(&.release)
      end
    end

    # Returns `false` if `source` and `target` have the exact same column count,
    # names, and `DataType`s in the exact same order; `true` otherwise.
    def self.needs_alignment?(source : Columnar::Schema, target : Columnar::Schema) : Bool
      return true unless source.size == target.size
      source.size.times do |i|
        sf = source[i]
        tf = target[i]
        return true unless sf.name == tf.name && sf.data_type == tf.data_type
      end
      false
    end

    # Returns `true` if `source_type` can be safely widened to `target_type`.
    def self.can_widen?(source_type : Columnar::DataType, target_type : Columnar::DataType) : Bool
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
      batch : Columnar::RecordBatch,
      target_schema : Columnar::Schema,
      pool : Columnar::MemoryPool,
    ) : Columnar::RecordBatch
      unless needs_alignment?(batch.schema, target_schema)
        return batch.retain
      end

      source_schema = batch.schema
      num_rows = batch.physical_row_count
      aligned_cols = Array(Columnar::ColumnArray).new(target_schema.size)
      sel : Columnar::SelectionVector? = nil
      ops : Columnar::Int8Array? = nil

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

        Columnar::RecordBatch.new(target_schema, aligned_cols, num_rows, sel, ops)
      rescue ex
        aligned_cols.each(&.release)
        sel.try(&.release)
        ops.try(&.release)
        raise ex
      end
    end

    # Synthesizes an all-null `Columnar::ColumnArray` of `data_type` with
    # `length` rows allocated from `pool`.
    def self.build_null_array(
      data_type : Columnar::DataType,
      length : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
      raise ArgumentError.new("Negative array length: #{length}") if length < 0

      case data_type.kind
      when .null?
        NullColumnArray.new(length)
      when .boolean?
        words = Columnar::ValidityBitmap.words_for_bits(length)
        val_buf = Columnar::AlignedBuffer.allocate(words.to_i64 * 8, pool: pool, zero: true)
        validity : Columnar::ValidityBitmap? = nil
        begin
          validity = length > 0 ? Columnar::ValidityBitmap.new_filled(length, false, pool: pool) : nil
          Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, length), validity, length)
        rescue ex
          validity.try(&.release)
          val_buf.release
          raise ex
        end
      when .int8?  then build_null_primitive(Int8, data_type, length, pool)
      when .int16? then build_null_primitive(Int16, data_type, length, pool)
      when .int32?, .date32?
        build_null_primitive(Int32, data_type, length, pool)
      when .int64?, .timestamp?, .duration?
        build_null_primitive(Int64, data_type, length, pool)
      when .uint8?   then build_null_primitive(UInt8, data_type, length, pool)
      when .uint16?  then build_null_primitive(UInt16, data_type, length, pool)
      when .uint32?  then build_null_primitive(UInt32, data_type, length, pool)
      when .uint64?  then build_null_primitive(UInt64, data_type, length, pool)
      when .float32? then build_null_primitive(Float32, data_type, length, pool)
      when .float64? then build_null_primitive(Float64, data_type, length, pool)
      when .utf8_view?
        views_buf = Columnar::AlignedBuffer.allocate(length.to_i64 * sizeof(Columnar::StringView), pool: pool, zero: true)
        validity = nil
        begin
          validity = length > 0 ? Columnar::ValidityBitmap.new_filled(length, false, pool: pool) : nil
          Columnar::Utf8ViewArray.new(views_buf, [] of Columnar::AlignedBuffer, length, validity)
        rescue ex
          validity.try(&.release)
          views_buf.release
          raise ex
        end
      when .binary_view?
        views_buf = Columnar::AlignedBuffer.allocate(length.to_i64 * sizeof(Columnar::StringView), pool: pool, zero: true)
        validity = nil
        begin
          validity = length > 0 ? Columnar::ValidityBitmap.new_filled(length, false, pool: pool) : nil
          BinaryViewNullArray.new(views_buf, [] of Columnar::AlignedBuffer, length, validity)
        rescue ex
          validity.try(&.release)
          views_buf.release
          raise ex
        end
      when .decimal128?
        val_buf = Columnar::AlignedBuffer.allocate(length.to_i64 * Decimal128NullArray::BYTE_WIDTH, pool: pool, zero: true)
        validity = nil
        begin
          validity = length > 0 ? Columnar::ValidityBitmap.new_filled(length, false, pool: pool) : nil
          Decimal128NullArray.new(val_buf, length, validity, data_type)
        rescue ex
          validity.try(&.release)
          val_buf.release
          raise ex
        end
      when .list?
        offsets = Columnar::AlignedBuffer.allocate((length + 1).to_i64 * sizeof(Int32), pool: pool, zero: true)
        elem_values : Columnar::ColumnArray? = nil
        validity = nil
        begin
          elem_values = build_null_array(data_type.list_element_type, 0, pool)
          validity = length > 0 ? Columnar::ValidityBitmap.new_filled(length, false, pool: pool) : nil
          Columnar::ListArray.new(offsets, elem_values, length, validity, 0, data_type)
        rescue ex
          validity.try(&.release)
          elem_values.try(&.release)
          offsets.release
          raise ex
        end
      when .struct?
        fields = data_type.struct_fields
        names = Array(String).new(fields.size) { |i| fields[i][0] }
        children = Array(Columnar::ColumnArray).new(fields.size)
        validity = nil
        begin
          fields.each do |_, child_dt|
            children << build_null_array(child_dt, length, pool)
          end
          validity = length > 0 ? Columnar::ValidityBitmap.new_filled(length, false, pool: pool) : nil
          Columnar::StructArray.new(names, children, length, validity, data_type)
        rescue ex
          validity.try(&.release)
          children.each(&.release)
          raise ex
        end
      when .map?
        offsets = Columnar::AlignedBuffer.allocate((length + 1).to_i64 * sizeof(Int32), pool: pool, zero: true)
        key_arr : Columnar::ColumnArray? = nil
        val_arr : Columnar::ColumnArray? = nil
        entries : Columnar::StructArray? = nil
        validity = nil
        begin
          key_arr = build_null_array(data_type.map_key_type, 0, pool)
          val_arr = build_null_array(data_type.map_value_type, 0, pool)
          entries = Columnar::StructArray.new(
            [data_type.map_key_name, data_type.map_value_name],
            [key_arr, val_arr] of Columnar::ColumnArray,
            0,
            nil
          )
          # Ownership of key_arr and val_arr has transferred into `entries`.
          key_arr = nil
          val_arr = nil
          validity = length > 0 ? Columnar::ValidityBitmap.new_filled(length, false, pool: pool) : nil
          Columnar::ListArray.new(offsets, entries, length, validity, 0, data_type)
        rescue ex
          validity.try(&.release)
          entries.try(&.release)
          key_arr.try(&.release)
          val_arr.try(&.release)
          offsets.release
          raise ex
        end
      when .dictionary?
        keys_buf = Columnar::AlignedBuffer.allocate(length.to_i64 * sizeof(Int32), pool: pool, zero: true)
        keys = Columnar::Int32Array.new(keys_buf, length, nil, data_type.dict_index_type)
        dict_values : Columnar::ColumnArray? = nil
        validity = nil
        begin
          dict_values = build_null_array(data_type.dict_value_type, 0, pool)
          validity = length > 0 ? Columnar::ValidityBitmap.new_filled(length, false, pool: pool) : nil
          Columnar::DictionaryArray.new(keys, dict_values, validity, data_type)
        rescue ex
          validity.try(&.release)
          dict_values.try(&.release)
          keys.release
          raise ex
        end
      else
        raise UnsupportedError.new("Cannot synthesize null column for unsupported DataType #{data_type}")
      end
    end

    private def self.build_null_primitive(
      type : T.class,
      data_type : Columnar::DataType,
      length : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::PrimitiveArray(T) forall T
      buf = Columnar::AlignedBuffer.allocate(length.to_i64 * sizeof(T), pool: pool, zero: true)
      validity : Columnar::ValidityBitmap? = nil
      begin
        validity = length > 0 ? Columnar::ValidityBitmap.new_filled(length, false, pool: pool) : nil
        Columnar::PrimitiveArray(T).new(buf, length, validity, data_type)
      rescue ex
        validity.try(&.release)
        buf.release
        raise ex
      end
    end

    private def self.widen_column(
      src_col : Columnar::ColumnArray,
      field : Columnar::Field,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
      src_type = src_col.data_type
      target_type = field.data_type

      unless can_widen?(src_type, target_type)
        raise TypeError.new(
          "Incompatible schema evolution for column #{field.name.inspect}: cannot widen #{src_type} to #{target_type}"
        )
      end

      return build_null_array(target_type, src_col.length, pool) if src_type.kind.null?

      if src_col.is_a?(Columnar::ConstantArray)
        materialized = Querious.materialize_if_constant(src_col, pool)
        begin
          return widen_materialized(materialized, target_type, pool)
        ensure
          materialized.release
        end
      end

      widen_materialized(src_col, target_type, pool)
    end

    private def self.widen_materialized(
      src_col : Columnar::ColumnArray,
      target_type : Columnar::DataType,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
      src_type = src_col.data_type

      if src_type.kind.dictionary? && target_type.kind.utf8_view?
        return src_col.as(Columnar::DictionaryArray).decode_utf8(pool)
      end

      if src_type.kind.date32? && target_type.kind.timestamp?
        return widen_date32_to_timestamp(src_col.as(Columnar::Int32Array), target_type, pool)
      end

      if src_type.kind.timestamp? && target_type.kind.timestamp?
        return widen_timestamp_unit(src_col.as(Columnar::Int64Array), target_type, pool)
      end

      case src_col
      when Columnar::Int8Array    then widen_primitive(src_col, target_type, pool)
      when Columnar::Int16Array   then widen_primitive(src_col, target_type, pool)
      when Columnar::Int32Array   then widen_primitive(src_col, target_type, pool)
      when Columnar::Int64Array   then widen_primitive(src_col, target_type, pool)
      when Columnar::UInt8Array   then widen_primitive(src_col, target_type, pool)
      when Columnar::UInt16Array  then widen_primitive(src_col, target_type, pool)
      when Columnar::UInt32Array  then widen_primitive(src_col, target_type, pool)
      when Columnar::UInt64Array  then widen_primitive(src_col, target_type, pool)
      when Columnar::Float32Array then widen_primitive(src_col, target_type, pool)
      else
        raise TypeError.new("Unsupported widening cast from #{src_type} to #{target_type}")
      end
    end

    private def self.widen_primitive(
      src : Columnar::PrimitiveArray(S),
      target_type : Columnar::DataType,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray forall S
      case target_type.kind
      when .int16?   then Columnar::Kernels.cast_numeric(src, Int16, pool, strict: true)
      when .int32?   then Columnar::Kernels.cast_numeric(src, Int32, pool, strict: true)
      when .int64?   then Columnar::Kernels.cast_numeric(src, Int64, pool, strict: true)
      when .uint16?  then Columnar::Kernels.cast_numeric(src, UInt16, pool, strict: true)
      when .uint32?  then Columnar::Kernels.cast_numeric(src, UInt32, pool, strict: true)
      when .uint64?  then Columnar::Kernels.cast_numeric(src, UInt64, pool, strict: true)
      when .float32? then Columnar::Kernels.cast_numeric(src, Float32, pool, strict: true)
      when .float64? then Columnar::Kernels.cast_numeric(src, Float64, pool, strict: true)
      else
        raise TypeError.new("Unsupported numeric widening cast from #{src.data_type} to #{target_type}")
      end
    end

    private def self.widen_date32_to_timestamp(
      src : Columnar::Int32Array,
      target_type : Columnar::DataType,
      pool : Columnar::MemoryPool,
    ) : Columnar::Int64Array
      unit_per_sec = case (target_type.time_unit || Columnar::TimeUnit::Nanosecond)
                     when .second?      then 1_i64
                     when .millisecond? then 1_000_i64
                     when .microsecond? then 1_000_000_i64
                     else                    1_000_000_000_i64
                     end
      factor = 86_400_i64 * unit_per_sec
      len = src.length
      out_buf = Columnar::AlignedBuffer.allocate(len.to_i64 * sizeof(Int64), pool: pool, zero: false)
      begin
        src_ptr = src.values_ptr
        out_ptr = out_buf.as_ptr(Int64)
        valid = src.validity
        len.times do |i|
          out_ptr[i] = (valid && valid.null?(i)) ? 0_i64 : src_ptr[i].to_i64 * factor
        end
        Columnar::Int64Array.new(out_buf, len, valid.try(&.retain), target_type)
      rescue ex
        out_buf.release
        raise ex
      end
    end

    private def self.widen_timestamp_unit(
      src : Columnar::Int64Array,
      target_type : Columnar::DataType,
      pool : Columnar::MemoryPool,
    ) : Columnar::Int64Array
      diff = time_unit_rank(target_type.time_unit) - time_unit_rank(src.data_type.time_unit)
      factor = 1_i64
      diff.times { factor *= 1_000_i64 }

      len = src.length
      out_buf = Columnar::AlignedBuffer.allocate(len.to_i64 * sizeof(Int64), pool: pool, zero: false)
      begin
        src_ptr = src.values_ptr
        out_ptr = out_buf.as_ptr(Int64)
        valid = src.validity
        len.times do |i|
          out_ptr[i] = (valid && valid.null?(i)) ? 0_i64 : src_ptr[i] * factor
        end
        Columnar::Int64Array.new(out_buf, len, valid.try(&.retain), target_type)
      rescue ex
        out_buf.release
        raise ex
      end
    end

    private def self.time_unit_rank(unit : Columnar::TimeUnit?) : Int32
      case (unit || Columnar::TimeUnit::Nanosecond)
      when .second?      then 0
      when .millisecond? then 1
      when .microsecond? then 2
      else                    3
      end
    end
  end

  module Physical
    # Physical execution operator that aligns every `RecordBatch` emitted by its
    # child `ExecutionPlan` to `@target_schema` via `SchemaEvolution.align_batch`.
    #
    # Forwards `Watermark`, `CheckpointBarrier`, and `EndOfStream` untouched and
    # deterministically releases each source batch after alignment.
    class SchemaEvolutionExec < ExecutionPlan
      getter input : ExecutionPlan
      getter target_schema : Columnar::Schema

      def initialize(@input : ExecutionPlan, @target_schema : Columnar::Schema)
      end

      def schema : Columnar::Schema
        @target_schema
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      def statistics : TableStatistics?
        @input.statistics
      end

      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        unless children.size == 1
          raise ArgumentError.new("SchemaEvolutionExec expects 1 child, got #{children.size}")
        end
        SchemaEvolutionExec.new(children[0], @target_schema)
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        SchemaEvolutionStream.new(
          @input.execute(partition, context),
          @target_schema,
          context.memory_pool
        )
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "SchemaEvolutionExec: #{@target_schema}")
        @input.describe(io, indent + 1)
      end

      private class SchemaEvolutionStream < RecordBatchStream
        getter schema : Columnar::Schema

        @input : RecordBatchStream
        @pool : Columnar::MemoryPool

        def initialize(@input : RecordBatchStream, @schema : Columnar::Schema, @pool : Columnar::MemoryPool)
        end

        def next_message : StreamMessage
          msg = @input.next_message
          return msg unless msg.is_a?(Columnar::RecordBatch)

          begin
            SchemaEvolution.align_batch(msg, @schema, @pool)
          ensure
            msg.release
          end
        end

        def close : Nil
          @input.close
        end
      end
    end
  end
end
