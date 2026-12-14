require "querious-columnar"
require "querious-columnar"
require "../physical_plan/execution_plan"

module Querious
  # Live Z-set materialized view consuming any `EMIT CHANGES` changelog stream
  # (`+I`, `-U`, `+U`, `-D`) and maintaining the exact current active row set.
  #
  # Thread-safe: a background fiber can continuously feed `#apply_batch` while
  # readers call `#rows` / `#row_count`.
  class MaterializedView
    getter schema : Columnar::Schema

    @mutex = Mutex.new
    @zset = {} of Array(ScalarValue) => Int64

    def initialize(@schema : Columnar::Schema)
    end

    # Applies a single changelog (or append-only) `RecordBatch` to the live view.
    # Does NOT release `batch`; caller retains ownership.
    def apply_batch(batch : Columnar::RecordBatch) : Nil
      return if batch.empty?

      ops = batch.ops
      sel = batch.selection

      @mutex.synchronize do
        if sel
          sel_ptr = sel.indices_ptr
          sel.length.times do |k|
            r = sel_ptr[k].to_i32
            weight = (ops && ops.raw_value(r) < 0_i8) ? -1_i64 : 1_i64
            apply_row(extract_row(batch, r), weight)
          end
        else
          batch.physical_row_count.times do |r|
            weight = (ops && ops.raw_value(r) < 0_i8) ? -1_i64 : 1_i64
            apply_row(extract_row(batch, r), weight)
          end
        end
      end
    end

    # Consumes all batches from `stream`, applying each batch and releasing its
    # off-GC memory immediately.
    def consume(stream : RecordBatchStream) : Nil
      stream.each_batch do |batch|
        begin
          apply_batch(batch)
        ensure
          batch.release
        end
      end
    end

    def row_count : Int64
      @mutex.synchronize do
        total = 0_i64
        @zset.each_value { |w| total += w if w > 0 }
        total
      end
    end

    # Returns a snapshot of all currently active rows as name-keyed hashes.
    def rows : Array(Hash(String, ScalarValue::RawValue))
      @mutex.synchronize do
        out = [] of Hash(String, ScalarValue::RawValue)
        @zset.each do |tuple, weight|
          next if weight <= 0
          weight.times do
            row = {} of String => ScalarValue::RawValue
            @schema.fields.each_with_index do |field, idx|
              row[field.name] = tuple[idx].value
            end
            out << row
          end
        end
        out
      end
    end

    private def apply_row(row : Array(ScalarValue), delta : Int64) : Nil
      next_w = (@zset[row]? || 0_i64) + delta
      if next_w == 0_i64
        @zset.delete(row)
      else
        @zset[row] = next_w
      end
    end

    private def extract_row(batch : Columnar::RecordBatch, r : Int32) : Array(ScalarValue)
      Array(ScalarValue).new(batch.column_count) do |c_idx|
        col = batch[c_idx]
        if col.null?(r)
          ScalarValue.null(col.data_type)
        else
          case col
          when Columnar::Int8Array    then ScalarValue.from(col.raw_value(r))
          when Columnar::Int16Array   then ScalarValue.from(col.raw_value(r))
          when Columnar::Int32Array   then ScalarValue.from(col.raw_value(r))
          when Columnar::Int64Array   then ScalarValue.new(col.data_type, col.raw_value(r))
          when Columnar::UInt8Array   then ScalarValue.from(col.raw_value(r))
          when Columnar::UInt16Array  then ScalarValue.from(col.raw_value(r))
          when Columnar::UInt32Array  then ScalarValue.from(col.raw_value(r))
          when Columnar::UInt64Array  then ScalarValue.from(col.raw_value(r))
          when Columnar::Float32Array then ScalarValue.from(col.raw_value(r))
          when Columnar::Float64Array then ScalarValue.from(col.raw_value(r))
          when Columnar::BooleanArray then ScalarValue.from(col.raw_value(r))
          when Columnar::Utf8ViewArray
            ScalarValue.from(String.new(col.raw_bytes(r)))
          else
            raise UnsupportedError.new("MaterializedView cannot extract #{col.class}")
          end
        end
      end
    end
  end
end
