require "sync"
require "queryflow-common"
require "../physical_plan/execution_plan"

module QueryFlow
  # Live Z-set materialized view consuming any `EMIT CHANGES` changelog stream
  # (`+I`, `-U`, `+U`, `-D`) and maintaining the exact current active row set.
  #
  # Thread-safe: a background fiber can continuously feed `#apply_batch` while
  # readers call `#rows` / `#row_count`.
  #
  # ```
  # stream = session.execute_stream(plan)
  # view = QueryFlow::MaterializedView.new(stream.schema)
  # view.consume(stream)
  # view.row_count
  # ```
  class MaterializedView
    # Output Arrow schema of rows maintained by this materialized view.
    getter schema : Arrow::Schema

    @mutex = Sync::RWLock.new
    @zset = {} of Array(ScalarValue) => Int64

    # Creates an empty `MaterializedView` tracking rows matching `schema`.
    def initialize(@schema : Arrow::Schema)
    end

    # Applies a single changelog (or append-only) `RecordBatch` to the live view.
    # Does NOT release `batch`; caller retains ownership.
    def apply_batch(batch : Arrow::RecordBatch) : Nil
      return if batch.empty?

      ops = batch.ops
      sel = batch.selection

      @mutex.write do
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

    # Returns the current count of active rows (sum of positive Z-set weights).
    def row_count : Int64
      @mutex.read do
        total = 0_i64
        @zset.each_value { |w| total += w if w > 0 }
        total
      end
    end

    # Returns a snapshot of all currently active rows as name-keyed hashes.
    def rows : Array(Hash(String, ScalarValue::RawValue))
      @mutex.read do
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

    # Updates the Z-set multiplicity of `row` by `delta`, removing it when weight reaches zero.
    private def apply_row(row : Array(ScalarValue), delta : Int64) : Nil
      next_w = (@zset[row]? || 0_i64) + delta
      if next_w == 0_i64
        @zset.delete(row)
      else
        @zset[row] = next_w
      end
    end

    # Materializes physical row `r` from `batch` as an array of `ScalarValue`s.
    private def extract_row(batch : Arrow::RecordBatch, r : Int32) : Array(ScalarValue)
      Array(ScalarValue).new(batch.column_count) do |c_idx|
        col = batch[c_idx]
        if col.null?(r)
          ScalarValue.null(col.data_type)
        else
          case col
          when Arrow::Int8Array    then ScalarValue.from(col.raw_value(r))
          when Arrow::Int16Array   then ScalarValue.from(col.raw_value(r))
          when Arrow::Int32Array   then ScalarValue.from(col.raw_value(r))
          when Arrow::Int64Array   then ScalarValue.new(col.data_type, col.raw_value(r))
          when Arrow::UInt8Array   then ScalarValue.from(col.raw_value(r))
          when Arrow::UInt16Array  then ScalarValue.from(col.raw_value(r))
          when Arrow::UInt32Array  then ScalarValue.from(col.raw_value(r))
          when Arrow::UInt64Array  then ScalarValue.from(col.raw_value(r))
          when Arrow::Float32Array then ScalarValue.from(col.raw_value(r))
          when Arrow::Float64Array then ScalarValue.from(col.raw_value(r))
          when Arrow::BooleanArray then ScalarValue.from(col.raw_value(r))
          when Arrow::Utf8ViewArray
            ScalarValue.from(String.new(col.raw_bytes(r)))
          else
            raise UnsupportedError.new("MaterializedView cannot extract #{col.class}")
          end
        end
      end
    end
  end
end
