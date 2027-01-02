require "../expr/logical_expr"
require "../expr/udf"
require "queryflow-common"

{% if flag?(:darwin) || flag?(:linux) %}
  lib LibC
    fun memmem(haystack : Void*, haystacklen : LibC::SizeT, needle : Void*, needlelen : LibC::SizeT) : Void*
  end
{% end %}

module QueryFlow
  # Index-bound compiled expression evaluated directly against `RecordBatch`es.
  #
  # Logical expressions (`LogicalExpr`) are compiled into `PhysicalExpr` trees via
  # `PhysicalExprCompiler.compile` once an input `Arrow::Schema` is known.
  #
  # ```
  # schema = Arrow::Schema.new([Arrow::Field.new("x", Arrow::DataType.int64)])
  # phys = QueryFlow::PhysicalExprCompiler.compile(
  #   QueryFlow::Expr.col("x") + QueryFlow::Expr.lit(1_i64),
  #   schema,
  # )
  # batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([10_i64, 20_i64])] of Arrow::ColumnArray)
  # res = phys.evaluate(batch, Arrow::MemoryPool.default).as(Arrow::Int64Array)
  # [res[0], res[1]] # => [11_i64, 21_i64]
  # ```
  abstract class PhysicalExpr
    # Returns the Arrow `DataType` of the array produced by `#evaluate`.
    abstract def data_type : Arrow::DataType

    # Returns `true` if the evaluated result may contain SQL `NULL` values.
    abstract def nullable? : Bool

    # Evaluates this expression over `batch`, returning a `ColumnArray` of length
    # `batch.row_count` (logical rows). Caller owns the returned array and must
    # `#release` it.
    abstract def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray

    # Fused filter evaluation producing matching logical row indices directly
    # (skipping intermediate `BooleanArray` allocation and supporting early
    # termination when `max_matches` is provided).
    # Returns `nil` when this expression does not have a fused index fast path.
    def eval_filter_indices(
      batch : Arrow::RecordBatch,
      max_matches : Int32? = nil,
      pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    ) : Arrow::SelectionVector?
      nil
    end

    # Formats a human-readable representation of this physical expression to `io`.
    abstract def to_s(io : IO) : Nil
  end

  # Index-bound column reference reading column `@index` from a `RecordBatch`.
  #
  # ```
  # col = QueryFlow::PhysicalColumn.new("price", 0, Arrow::DataType.float64, false)
  # col.to_s # => "price@0"
  # ```
  class PhysicalColumn < PhysicalExpr
    # Column name in the bound schema.
    getter name : String

    # Zero-based column ordinal within the input `RecordBatch`.
    getter index : Int32

    # Arrow `DataType` of the referenced column.
    getter data_type : Arrow::DataType

    # Whether the referenced column may contain nulls.
    getter? nullable : Bool

    # Creates a physical column expression bound to column `index`.
    def initialize(@name : String, @index : Int32, @data_type : Arrow::DataType, @nullable : Bool)
    end

    # Returns the bound column from `batch`, gathering via `batch.selection` if active.
    def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      col = batch[@index]
      if sel = batch.selection
        Arrow::Kernels.take(col, sel, pool)
      else
        col.retain
      end
    end

    # Formats this column reference as `name@index`.
    def to_s(io : IO) : Nil
      io << @name << '@' << @index
    end
  end

  # Constant literal expression emitting a `ConstantArray` (or `NullColumnArray`)
  # matching the row count of the evaluated `RecordBatch`.
  #
  # ```
  # lit = QueryFlow::PhysicalLiteral.new(QueryFlow::ScalarValue.from(42_i64))
  # lit.data_type # => Arrow::DataType.int64
  # ```
  class PhysicalLiteral < PhysicalExpr
    # Scalar literal value produced for every row.
    getter value : ScalarValue

    # Creates a physical literal expression holding `value`.
    def initialize(@value : ScalarValue)
    end

    # Returns `@value.data_type`.
    def data_type : Arrow::DataType
      @value.data_type
    end

    # Returns `true` if the literal value is `NULL`.
    def nullable? : Bool
      @value.null?
    end

    # Materializes a `ConstantArray` (or `NullColumnArray`) of length `batch.row_count`.
    def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      if @value.data_type.kind.null?
        return Arrow::NullColumnArray.new(batch.row_count)
      end
      @value.to_constant_array(batch.row_count, pool)
    end

    # Formats the scalar literal value to `io`.
    def to_s(io : IO) : Nil
      @value.to_s(io)
    end
  end

  # Physical boolean negation (`NOT expr`) preserving SQL three-valued NULL semantics.
  class PhysicalNot < PhysicalExpr
    # Inner boolean expression to negate.
    getter expr : PhysicalExpr

    # Creates a physical `NOT` expression wrapping `expr`.
    def initialize(@expr : PhysicalExpr)
    end

    # Returns `Arrow::DataType.boolean`.
    def data_type : Arrow::DataType
      Arrow::DataType.boolean
    end

    # Returns whether the inner expression may produce nulls.
    def nullable? : Bool
      @expr.nullable?
    end

    # Evaluates `@expr` and returns its element-wise boolean negation (`NULL` remains `NULL`).
    def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      val = @expr.evaluate(batch, pool)
      begin
        if val.is_a?(Arrow::NullColumnArray)
          return ScalarValue.null(Arrow::DataType.boolean).to_array(val.length, pool)
        end
        dense = materialize_if_constant(val, pool)
        begin
          Arrow::Kernels.not_bool(dense.as(Arrow::BooleanArray), pool)
        ensure
          dense.release unless dense.same?(val)
        end
      ensure
        val.release
      end
    end

    # Formats this negation expression as `(NOT expr)`.
    def to_s(io : IO) : Nil
      io << "(NOT " << @expr << ')'
    end
  end

  # Physical type-conversion expression (`CAST(expr AS data_type)` or `TRY_CAST`).
  #
  # When `strict` is `true` (standard `CAST`), invalid conversions raise `CastError`.
  # When `strict` is `false` (`TRY_CAST`), unparseable or overflowing rows become `NULL`.
  #
  # ```
  # cast = QueryFlow::PhysicalCast.new(
  #   QueryFlow::PhysicalColumn.new("raw", 0, Arrow::DataType.utf8_view, true),
  #   Arrow::DataType.int64,
  #   strict: false,
  # )
  # cast.nullable? # => true
  # ```
  class PhysicalCast < PhysicalExpr
    # Source expression whose output array will be converted.
    getter expr : PhysicalExpr

    # Target Arrow `DataType` produced by this cast.
    getter data_type : Arrow::DataType

    # Whether invalid values raise `CastError` (`true`) or evaluate to `NULL` (`false`).
    getter? strict : Bool

    # Creates a cast expression converting `expr` into `data_type`.
    def initialize(@expr : PhysicalExpr, @data_type : Arrow::DataType, @strict : Bool = true)
    end

    # Returns `true` if non-strict (`TRY_CAST`) or if the source expression is nullable.
    def nullable? : Bool
      @strict ? @expr.nullable? : true
    end

    # Evaluates `@expr` and converts the resulting array to `@data_type`.
    def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      src = @expr.evaluate(batch, pool)
      begin
        if src.data_type == @data_type
          return src.retain
        end
        dense = materialize_if_constant(src, pool)
        begin
          cast_array(dense, @data_type, pool, @strict)
        ensure
          dense.release unless dense.same?(src)
        end
      ensure
        src.release
      end
    end

    # Formats this cast expression as `CAST(expr AS data_type)`.
    def to_s(io : IO) : Nil
      io << "CAST(" << @expr << " AS " << @data_type << ')'
    end

    # Dispatches array casting from `arr`'s runtime type to `target`.
    private def cast_array(
      arr : Arrow::ColumnArray,
      target : Arrow::DataType,
      pool : Arrow::MemoryPool,
      strict : Bool,
    ) : Arrow::ColumnArray
      case arr
      when Arrow::NullColumnArray
        ScalarValue.null(target).to_array(arr.length, pool)
      when Arrow::Int32Array
        cast_from_primitive(arr, target, pool, strict)
      when Arrow::Int64Array
        cast_from_primitive(arr, target, pool, strict)
      when Arrow::Float32Array
        cast_from_primitive(arr, target, pool, strict)
      when Arrow::Float64Array
        cast_from_primitive(arr, target, pool, strict)
      when Arrow::Int8Array
        cast_from_primitive(arr, target, pool, strict)
      when Arrow::Int16Array
        cast_from_primitive(arr, target, pool, strict)
      when Arrow::UInt8Array
        cast_from_primitive(arr, target, pool, strict)
      when Arrow::UInt16Array
        cast_from_primitive(arr, target, pool, strict)
      when Arrow::UInt32Array
        cast_from_primitive(arr, target, pool, strict)
      when Arrow::UInt64Array
        cast_from_primitive(arr, target, pool, strict)
      when Arrow::Utf8ViewArray
        cast_from_utf8(arr, target, pool, strict)
      when Arrow::BinaryViewArray
        cast_from_binary(arr, target, pool, strict)
      when Arrow::BooleanArray
        cast_from_boolean(arr, target, pool, strict)
      when Arrow::Decimal128Array
        cast_from_decimal128(arr, target, pool, strict)
      when Arrow::IntervalArray
        cast_from_interval(arr, target, pool, strict)
      when Arrow::DictionaryArray
        if target.kind.utf8_view? && arr.data_type.dict_value_type.kind.utf8_view?
          arr.decode_utf8(pool)
        else
          raise UnsupportedError.new("PhysicalCast from #{arr.data_type} to #{target} not supported yet")
        end
      else
        raise UnsupportedError.new("PhysicalCast from #{arr.data_type} to #{target} not supported yet")
      end
    end

    # Converts an `Arrow::BinaryViewArray` to `target` (currently `Utf8View`).
    private def cast_from_binary(
      arr : Arrow::BinaryViewArray,
      target : Arrow::DataType,
      pool : Arrow::MemoryPool,
      strict : Bool,
    ) : Arrow::ColumnArray
      case target.kind
      when .utf8_view?
        len = arr.length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if arr.null?(i)
              builder.append_null
            else
              builder.append_bytes(arr.raw_bytes(i))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      else
        raise UnsupportedError.new("PhysicalCast from BinaryView to #{target} not supported yet")
      end
    end

    # Converts an `Arrow::IntervalArray` to `target` (currently `Utf8View`).
    private def cast_from_interval(
      arr : Arrow::IntervalArray,
      target : Arrow::DataType,
      pool : Arrow::MemoryPool,
      strict : Bool,
    ) : Arrow::ColumnArray
      case target.kind
      when .utf8_view?
        len = arr.length
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if v = arr[i]
              builder.append(v.to_s)
            else
              builder.append_null
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      else
        raise UnsupportedError.new("PhysicalCast from #{arr.data_type} to #{target} not supported yet")
      end
    end

    # Converts an `Arrow::Decimal128Array` to another `Decimal128`, float, integer, or `Utf8View`.
    private def cast_from_decimal128(
      arr : Arrow::Decimal128Array,
      target : Arrow::DataType,
      pool : Arrow::MemoryPool,
      strict : Bool,
    ) : Arrow::ColumnArray
      len = arr.length
      src_scale = arr.scale.to_i32
      ptr = arr.values_ptr
      valid = arr.validity

      case target.kind
      when .decimal128?
        dst_p = target.decimal_precision.to_i32
        dst_s = target.decimal_scale.to_i32
        max_mag = Arrow::Decimal128Array::POW10_U128[dst_p]
        builder = Arrow::Decimal128ArrayBuilder.new(target, len, pool: pool)
        begin
          len.times do |i|
            if valid && valid.null?(i)
              builder.append_null
            else
              rescaled = PhysicalCast.rescale_decimal128(ptr[i], src_scale, dst_s, max_mag)
              if rescaled
                builder.append(rescaled)
              elsif !strict
                builder.append_null
              else
                raise CastError.new("Decimal128 overflow casting row #{i} from #{arr.data_type} to #{target}")
              end
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      when .float64?
        divisor = 10.0 ** src_scale
        builder = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
        begin
          len.times do |i|
            if valid && valid.null?(i)
              builder.append_null
            else
              builder.append(ptr[i].to_f64 / divisor)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      when .float32?
        divisor = 10.0 ** src_scale
        builder = Arrow::PrimitiveArrayBuilder(Float32).new(len, pool: pool)
        begin
          len.times do |i|
            if valid && valid.null?(i)
              builder.append_null
            else
              builder.append((ptr[i].to_f64 / divisor).to_f32)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      when .int64?
        cast_decimal128_to_int(arr, Int64, target, pool, strict)
      when .int32?
        cast_decimal128_to_int(arr, Int32, target, pool, strict)
      when .int16?
        cast_decimal128_to_int(arr, Int16, target, pool, strict)
      when .int8?
        cast_decimal128_to_int(arr, Int8, target, pool, strict)
      when .utf8_view?
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if valid && valid.null?(i)
              builder.append_null
            else
              builder.append(Arrow::Decimal128Array.format_i128(ptr[i], src_scale))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      else
        raise UnsupportedError.new("PhysicalCast from #{arr.data_type} to #{target} not supported yet")
      end
    end

    # Truncates and converts `Decimal128` elements to signed integer type `T`.
    private def cast_decimal128_to_int(
      arr : Arrow::Decimal128Array,
      type : T.class,
      target : Arrow::DataType,
      pool : Arrow::MemoryPool,
      strict : Bool,
    ) : Arrow::PrimitiveArray(T) forall T
      len = arr.length
      sc = arr.scale.to_i32
      ptr = arr.values_ptr
      valid = arr.validity
      builder = Arrow::PrimitiveArrayBuilder(T).new(len, pool: pool, data_type: target)
      begin
        len.times do |i|
          if valid && valid.null?(i)
            builder.append_null
          else
            raw = ptr[i]
            scaled = sc > 0 ? raw.tdiv(Arrow::Decimal128Array::POW10_U128[sc].to_i128!) : (sc < 0 ? raw * Arrow::Decimal128Array::POW10_U128[-sc].to_i128! : raw)
            if scaled >= T::MIN && scaled <= T::MAX
              builder.append(T.new(scaled))
            elsif !strict
              builder.append_null
            else
              raise CastError.new("Decimal128 value #{raw} overflows #{target}")
            end
          end
        end
        builder.finish
      rescue ex
        builder.release
        raise ex
      end
    end

    # Converts an `Arrow::BooleanArray` to `Utf8View`, `Int64`, or `Int32`.
    private def cast_from_boolean(
      arr : Arrow::BooleanArray,
      target : Arrow::DataType,
      pool : Arrow::MemoryPool,
      strict : Bool,
    ) : Arrow::ColumnArray
      len = arr.length
      valid = arr.validity
      case target.kind
      when .utf8_view?
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if valid && valid.null?(i)
              builder.append_null
            else
              builder.append(arr.raw_value(i) ? "true" : "false")
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      when .int64?
        builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
        begin
          len.times do |i|
            if valid && valid.null?(i)
              builder.append_null
            else
              builder.append(arr.raw_value(i) ? 1_i64 : 0_i64)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      when .int32?
        builder = Arrow::PrimitiveArrayBuilder(Int32).new(len, pool: pool)
        begin
          len.times do |i|
            if valid && valid.null?(i)
              builder.append_null
            else
              builder.append(arr.raw_value(i) ? 1_i32 : 0_i32)
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      else
        raise UnsupportedError.new("PhysicalCast from Boolean to #{target} not supported yet")
      end
    end

    # Parses an `Arrow::Utf8ViewArray` into numeric, boolean, temporal, decimal, binary, or interval types.
    private def cast_from_utf8(
      arr : Arrow::Utf8ViewArray,
      target : Arrow::DataType,
      pool : Arrow::MemoryPool,
      strict : Bool,
    ) : Arrow::ColumnArray
      len = arr.length
      case target.kind
      when .int8?   then parse_utf8_int(arr, Int8, target, pool, strict) { |s| s.to_i8? }
      when .int16?  then parse_utf8_int(arr, Int16, target, pool, strict) { |s| s.to_i16? }
      when .int32?  then parse_utf8_int(arr, Int32, target, pool, strict) { |s| s.to_i32? }
      when .int64?  then parse_utf8_int(arr, Int64, target, pool, strict) { |s| s.to_i64? }
      when .uint8?  then parse_utf8_int(arr, UInt8, target, pool, strict) { |s| s.to_u8? }
      when .uint16? then parse_utf8_int(arr, UInt16, target, pool, strict) { |s| s.to_u16? }
      when .uint32? then parse_utf8_int(arr, UInt32, target, pool, strict) { |s| s.to_u32? }
      when .uint64? then parse_utf8_int(arr, UInt64, target, pool, strict) { |s| s.to_u64? }
      when .float32?
        parse_utf8_int(arr, Float32, target, pool, strict) { |s| s.to_f32? }
      when .float64?
        parse_utf8_int(arr, Float64, target, pool, strict) { |s| s.to_f64? }
      when .boolean?
        words = Arrow::ValidityBitmap.words_for_bits(len)
        val_buf = Arrow::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
        val_ptr = val_buf.data_ptr
        vb = Arrow::ValidityBitmapBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if arr.null?(i)
              vb.append(false)
            else
              s = String.new(arr.raw_bytes(i)).strip.downcase
              parsed = PhysicalCast.parse_bool_str(s)
              if parsed.nil?
                raise CastError.new("Cannot cast #{s.inspect} to Boolean") if strict
                vb.append(false)
              else
                val_ptr[i >> 3] |= (1_u8 << (i & 7)) if parsed
                vb.append(true)
              end
            end
          end
          Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), vb.finish, len)
        rescue ex
          val_buf.release
          vb.release
          raise ex
        end
      when .date32?
        parse_utf8_int(arr, Int32, target, pool, strict) { |s| PhysicalCast.parse_date32_str(s) }
      when .timestamp?
        unit = target.time_unit || Arrow::TimeUnit::Nanosecond
        parse_utf8_int(arr, Int64, target, pool, strict) { |s| PhysicalCast.parse_timestamp_str(s, unit) }
      when .decimal128?
        dst_p = target.decimal_precision.to_i32
        dst_s = target.decimal_scale.to_i32
        builder = Arrow::Decimal128ArrayBuilder.new(target, len, pool: pool)
        begin
          len.times do |i|
            if arr.null?(i)
              builder.append_null
            else
              s = String.new(arr.raw_bytes(i)).strip
              begin
                builder.append(Arrow::Decimal128Array.parse(s, dst_p, dst_s))
              rescue ex : CastError | ArgumentError
                raise CastError.new("Cannot cast #{s.inspect} to #{target}: #{ex.message}") if strict
                builder.append_null
              end
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      when .binary_view?
        builder = Arrow::BinaryViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if arr.null?(i)
              builder.append_null
            else
              builder.append(arr.raw_bytes(i))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      when .interval?
        unit = target.interval_unit || Arrow::IntervalUnit::MonthDayNano
        builder = Arrow::IntervalArrayBuilder.new(unit, len, pool: pool)
        begin
          len.times do |i|
            if arr.null?(i)
              builder.append_null
            else
              s = String.new(arr.raw_bytes(i)).strip
              if iv = PhysicalCast.parse_interval_str(s)
                builder.append(iv)
              elsif strict
                raise CastError.new("Cannot cast #{s.inspect} to #{target}")
              else
                builder.append_null
              end
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      else
        raise UnsupportedError.new("PhysicalCast from Utf8View to #{target} not supported yet")
      end
    end

    # Parses each non-null string in `arr` via `&block` into a `PrimitiveArray(T)`.
    private def parse_utf8_int(
      arr : Arrow::Utf8ViewArray,
      type : T.class,
      target : Arrow::DataType,
      pool : Arrow::MemoryPool,
      strict : Bool,
      & : String -> T?
    ) : Arrow::PrimitiveArray(T) forall T
      len = arr.length
      builder = Arrow::PrimitiveArrayBuilder(T).new(len, pool: pool, data_type: target)
      begin
        len.times do |i|
          if arr.null?(i)
            builder.append_null
          else
            s = String.new(arr.raw_bytes(i)).strip
            if v = yield(s)
              builder.append(v)
            elsif strict
              raise CastError.new("Cannot cast #{s.inspect} to #{target}")
            else
              builder.append_null
            end
          end
        end
        builder.finish
      rescue ex
        builder.release
        raise ex
      end
    end

    # Parses a lowercased boolean literal string (`"true"`, `"t"`, `"1"`, `"yes"`,
    # `"false"`, `"f"`, `"0"`, `"no"`, etc.), returning `nil` if unrecognized.
    def self.parse_bool_str(s : String) : Bool?
      case s
      when "true", "t", "1", "yes", "y", "on"  then true
      when "false", "f", "0", "no", "n", "off" then false
      else                                          nil
      end
    end

    # Parses an epoch integer or ISO-8601 / RFC-3339 / SQL timestamp string into
    # integer ticks in `unit`, returning `nil` if parsing fails.
    def self.parse_timestamp_str(s : String, unit : Arrow::TimeUnit = Arrow::TimeUnit::Nanosecond) : Int64?
      if epoch = s.to_i64?
        return epoch
      end
      t : Time? = nil
      begin
        t = Time.parse_rfc3339(s)
      rescue Time::Format::Error
        begin
          t = Time.parse_iso8601(s)
        rescue Time::Format::Error
          ["%Y-%m-%d %H:%M:%S.%N", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"].each do |fmt|
            begin
              t = Time.parse_utc(s, fmt)
              break
            rescue Time::Format::Error
            end
          end
        end
      end
      return nil unless t
      case unit
      when .second?      then t.to_unix
      when .millisecond? then t.to_unix_ms
      when .microsecond? then t.to_unix_ms * 1_000_i64 + (t.nanosecond % 1_000_000) // 1_000
      when .nanosecond?  then t.to_unix_ns.to_i64
      else                    t.to_unix_ns.to_i64
      end
    end

    # Parses a day count or date/timestamp string into days since the Unix epoch
    # (`Date32`), returning `nil` if parsing fails.
    def self.parse_date32_str(s : String) : Int32?
      if days = s.to_i32?
        return days
      end
      t : Time? = nil
      ["%Y-%m-%d", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S"].each do |fmt|
        begin
          t = Time.parse_utc(s, fmt)
          break
        rescue Time::Format::Error
        end
      end
      unless t
        begin
          t = Time.parse_rfc3339(s)
        rescue Time::Format::Error
          begin
            t = Time.parse_iso8601(s)
          rescue Time::Format::Error
          end
        end
      end
      return nil unless t
      (t.to_unix // 86_400_i64).to_i32
    end

    # Formats a `Date32` day offset since the Unix epoch as `"YYYY-MM-DD"`.
    def self.format_date32(days : Int32) : String
      Time.unix(days.to_i64 * 86_400_i64).to_s("%Y-%m-%d")
    end

    # Parses an interval string such as `"1 year 2 days 3 hours"` into an
    # `Arrow::IntervalMonthDayNano`, returning `nil` on invalid syntax.
    def self.parse_interval_str(s : String) : Arrow::IntervalMonthDayNano?
      parts = s.strip.split(/\s+/)
      return nil if parts.empty? || parts.size.odd?
      months = 0_i32
      days = 0_i32
      nanos = 0_i64
      i = 0
      while i < parts.size
        amount = parts[i].to_i64?
        return nil unless amount
        case parts[i + 1].upcase
        when "Y", "YR", "YRS", "YEAR", "YEARS"       then months += (amount * 12_i64).to_i32
        when "MON", "MONS", "MONTH", "MONTHS"        then months += amount.to_i32
        when "W", "WK", "WKS", "WEEK", "WEEKS"       then days += (amount * 7_i64).to_i32
        when "D", "DAY", "DAYS"                      then days += amount.to_i32
        when "H", "HR", "HRS", "HOUR", "HOURS"       then nanos += amount * 3_600_000_000_000_i64
        when "M", "MIN", "MINS", "MINUTE", "MINUTES" then nanos += amount * 60_000_000_000_i64
        when "S", "SEC", "SECS", "SECOND", "SECONDS" then nanos += amount * 1_000_000_000_i64
        when "MS", "MSEC", "MILLISECOND", "MILLISECONDS"
          nanos += amount * 1_000_000_i64
        when "US", "USEC", "MICROSECOND", "MICROSECONDS"
          nanos += amount * 1_000_i64
        when "NS", "NSEC", "NANOSECOND", "NANOSECONDS"
          nanos += amount
        else
          return nil
        end
        i += 2
      end
      Arrow::IntervalMonthDayNano.new(months, days, nanos)
    end

    # Returns the number of ticks per second for `unit` (`1`, `1_000`, `1_000_000`,
    # or `1_000_000_000`).
    def self.time_unit_tps(unit : Arrow::TimeUnit) : Int64
      case unit
      when .second?      then 1_i64
      when .millisecond? then 1_000_i64
      when .microsecond? then 1_000_000_i64
      else                    1_000_000_000_i64
      end
    end

    # Rescales a timestamp/duration tick value `val` from `src_unit` to `dst_unit`,
    # returning `nil` if scaling up would overflow `Int64`.
    def self.rescale_time_unit(val : Int64, src_unit : Arrow::TimeUnit, dst_unit : Arrow::TimeUnit) : Int64?
      return val if src_unit == dst_unit
      src_tps = time_unit_tps(src_unit)
      dst_tps = time_unit_tps(dst_unit)
      if dst_tps > src_tps
        factor = dst_tps.tdiv(src_tps)
        return nil if val > Int64::MAX.tdiv(factor) || val < Int64::MIN.tdiv(factor)
        val * factor
      else
        factor = src_tps.tdiv(dst_tps)
        val.tdiv(factor)
      end
    end

    # Rescales an unscaled `Decimal128` value from `src_scale` to `dst_scale`,
    # returning `nil` if the magnitude reaches or exceeds `max_mag`.
    def self.rescale_decimal128(val : Int128, src_scale : Int32, dst_scale : Int32, max_mag : UInt128) : Int128?
      neg = val < 0
      mag = neg ? (0_u128 &- val.to_u128!) : val.to_u128!
      diff = dst_scale - src_scale
      if diff > 0
        return nil if diff > 38
        factor = Arrow::Decimal128Array::POW10_U128[diff]
        return nil if mag > (max_mag - 1_u128) // factor
        mag = mag * factor
      elsif diff < 0
        shift = -diff
        mag = shift > 38 ? 0_u128 : (mag // Arrow::Decimal128Array::POW10_U128[shift])
      end
      return nil if mag >= max_mag
      neg ? (0_u128 &- mag).to_i128! : mag.to_i128!
    end

    # Casts a UTF-8 `ScalarValue` to `target` at compile time, raising `CastError`
    # when `strict` is `true` and parsing fails, or returning a typed `NULL` otherwise.
    def self.cast_utf8_scalar(sv : ScalarValue, target : Arrow::DataType, strict : Bool) : ScalarValue
      return ScalarValue.null(target) if sv.null?
      s = sv.value.as(String).strip
      case target.kind
      when .int8?    then wrap_parsed(s.to_i8?, s, target, strict)
      when .int16?   then wrap_parsed(s.to_i16?, s, target, strict)
      when .int32?   then wrap_parsed(s.to_i32?, s, target, strict)
      when .int64?   then wrap_parsed(s.to_i64?, s, target, strict)
      when .uint8?   then wrap_parsed(s.to_u8?, s, target, strict)
      when .uint16?  then wrap_parsed(s.to_u16?, s, target, strict)
      when .uint32?  then wrap_parsed(s.to_u32?, s, target, strict)
      when .uint64?  then wrap_parsed(s.to_u64?, s, target, strict)
      when .float32? then wrap_parsed(s.to_f32?, s, target, strict)
      when .float64? then wrap_parsed(s.to_f64?, s, target, strict)
      when .boolean? then wrap_parsed(parse_bool_str(s.downcase), s, target, strict)
      when .date32?
        if v = parse_date32_str(s)
          ScalarValue.date32(v)
        elsif !strict
          ScalarValue.null(target)
        else
          raise CastError.new("Cannot cast #{s.inspect} to #{target}")
        end
      when .timestamp?
        unit = target.time_unit || Arrow::TimeUnit::Nanosecond
        if v = parse_timestamp_str(s, unit)
          ScalarValue.new(target, v)
        elsif !strict
          ScalarValue.null(target)
        else
          raise CastError.new("Cannot cast #{s.inspect} to #{target}")
        end
      when .interval?
        if iv = parse_interval_str(s)
          ScalarValue.interval(iv, target.interval_unit || Arrow::IntervalUnit::MonthDayNano)
        elsif !strict
          ScalarValue.null(target)
        else
          raise CastError.new("Cannot cast #{s.inspect} to #{target}")
        end
      else
        sv.cast_to(target, strict)
      end
    end

    # Wraps a parsed scalar value `v` or handles parse failure according to `strict`.
    private def self.wrap_parsed(v, raw : String, target : Arrow::DataType, strict : Bool) : ScalarValue
      if !v.nil?
        ScalarValue.from(v)
      elsif !strict
        ScalarValue.null(target)
      else
        raise CastError.new("Cannot cast #{raw.inspect} to #{target}")
      end
    end

    # Converts a `PrimitiveArray(S)` (including temporal `Date32`/`Timestamp`/`Duration`)
    # to `target`.
    private def cast_from_primitive(
      arr : Arrow::PrimitiveArray(S),
      target : Arrow::DataType,
      pool : Arrow::MemoryPool,
      strict : Bool,
    ) : Arrow::ColumnArray forall S
      src_dt = arr.data_type
      len = arr.length
      ptr = arr.values_ptr
      valid = arr.validity

      # Timestamp(src_u) -> Timestamp(dst_u) or Duration(src_u) -> Duration(dst_u) rescaling
      {% if S == Int64 %}
        if (src_dt.kind.timestamp? && target.kind.timestamp?) || (src_dt.kind.duration? && target.kind.duration?)
          src_u = src_dt.time_unit || Arrow::TimeUnit::Nanosecond
          dst_u = target.time_unit || Arrow::TimeUnit::Nanosecond
          builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool, data_type: target)
          begin
            len.times do |i|
              if valid && valid.null?(i)
                builder.append_null
              else
                rescaled = PhysicalCast.rescale_time_unit(ptr[i], src_u, dst_u)
                if rescaled
                  builder.append(rescaled)
                elsif !strict
                  builder.append_null
                else
                  raise CastError.new("Timestamp/Duration overflow casting #{ptr[i]} from #{src_dt} to #{target}")
                end
              end
            end
            return builder.finish
          rescue ex
            builder.release
            raise ex
          end
        end

        # Timestamp(src_u) -> Date32 (floor division by ticks per day)
        if src_dt.kind.timestamp? && target.kind.date32?
          src_u = src_dt.time_unit || Arrow::TimeUnit::Nanosecond
          ticks_per_day = 86_400_i64 * PhysicalCast.time_unit_tps(src_u)
          builder = Arrow::PrimitiveArrayBuilder(Int32).new(len, pool: pool, data_type: target)
          begin
            len.times do |i|
              if valid && valid.null?(i)
                builder.append_null
              else
                days = ptr[i] // ticks_per_day
                if days >= Int32::MIN && days <= Int32::MAX
                  builder.append(days.to_i32)
                elsif !strict
                  builder.append_null
                else
                  raise CastError.new("Timestamp #{ptr[i]} out of Date32 range")
                end
              end
            end
            return builder.finish
          rescue ex
            builder.release
            raise ex
          end
        end
      {% end %}

      # Date32 -> Timestamp(dst_u)
      {% if S == Int32 %}
        if src_dt.kind.date32? && target.kind.timestamp?
          dst_u = target.time_unit || Arrow::TimeUnit::Nanosecond
          mult = 86_400_i64 * PhysicalCast.time_unit_tps(dst_u)
          builder = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool, data_type: target)
          begin
            len.times do |i|
              if valid && valid.null?(i)
                builder.append_null
              else
                days = ptr[i].to_i64
                if days > Int64::MAX.tdiv(mult) || days < Int64::MIN.tdiv(mult)
                  if strict
                    raise CastError.new("Date32 overflow casting #{days} to #{target}")
                  else
                    builder.append_null
                  end
                else
                  builder.append(days * mult)
                end
              end
            end
            return builder.finish
          rescue ex
            builder.release
            raise ex
          end
        end
      {% end %}

      case target.kind
      when .int8?  then Arrow::Kernels.cast_numeric(arr, Int8, pool, strict)
      when .int16? then Arrow::Kernels.cast_numeric(arr, Int16, pool, strict)
      when .int32? then Arrow::Kernels.cast_numeric(arr, Int32, pool, strict)
      when .date32?
        casted = Arrow::Kernels.cast_numeric(arr, Int32, pool, strict)
        Arrow::Int32Array.new(casted.values, casted.length, casted.validity, target)
      when .int64?   then Arrow::Kernels.cast_numeric(arr, Int64, pool, strict)
      when .uint8?   then Arrow::Kernels.cast_numeric(arr, UInt8, pool, strict)
      when .uint16?  then Arrow::Kernels.cast_numeric(arr, UInt16, pool, strict)
      when .uint32?  then Arrow::Kernels.cast_numeric(arr, UInt32, pool, strict)
      when .uint64?  then Arrow::Kernels.cast_numeric(arr, UInt64, pool, strict)
      when .float32? then Arrow::Kernels.cast_numeric(arr, Float32, pool, strict)
      when .float64? then Arrow::Kernels.cast_numeric(arr, Float64, pool, strict)
      when .timestamp?, .duration?
        casted = Arrow::Kernels.cast_numeric(arr, Int64, pool, strict)
        Arrow::Int64Array.new(casted.values, casted.length, casted.validity, target)
      when .boolean?
        words = Arrow::ValidityBitmap.words_for_bits(len)
        val_buf = Arrow::AlignedBuffer.allocate(words.to_i64 * 8, pool: pool, zero: true)
        val_ptr = val_buf.data_ptr
        len.times do |i|
          next if valid && valid.null?(i)
          val_ptr[i >> 3] |= (1_u8 << (i & 7)) if ptr[i] != S.zero
        end
        Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), valid.try(&.retain), len)
      when .decimal128?
        dst_p = target.decimal_precision.to_i32
        dst_s = target.decimal_scale.to_i32
        max_mag = Arrow::Decimal128Array::POW10_U128[dst_p]
        builder = Arrow::Decimal128ArrayBuilder.new(target, len, pool: pool)
        begin
          len.times do |i|
            if valid && valid.null?(i)
              builder.append_null
            else
              {% if S == Float32 || S == Float64 %}
                v = ptr[i].to_f64
                if v.nan? || v.infinite?
                  if strict
                    raise CastError.new("Cannot cast #{v} to #{target}")
                  else
                    builder.append_null
                  end
                else
                  scaled = (v * (10.0 ** dst_s)).round
                  if scaled.abs >= max_mag.to_f64
                    if strict
                      raise CastError.new("Float #{v} overflows #{target}")
                    else
                      builder.append_null
                    end
                  else
                    builder.append(scaled.to_i128)
                  end
                end
              {% else %}
                rescaled = PhysicalCast.rescale_decimal128(ptr[i].to_i128, 0, dst_s, max_mag)
                if rescaled
                  builder.append(rescaled)
                elsif !strict
                  builder.append_null
                else
                  raise CastError.new("Integer #{ptr[i]} overflows #{target}")
                end
              {% end %}
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      when .utf8_view?
        builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if valid && valid.null?(i)
              builder.append_null
            else
              {% if S == Int32 %}
                if src_dt.kind.date32?
                  builder.append(PhysicalCast.format_date32(ptr[i]))
                else
                  builder.append(ptr[i].to_s)
                end
              {% elsif S == Int64 %}
                if src_dt.kind.timestamp?
                  builder.append(PhysicalCast.format_timestamp(ptr[i], src_dt.time_unit || Arrow::TimeUnit::Nanosecond))
                else
                  builder.append(ptr[i].to_s)
                end
              {% else %}
                builder.append(ptr[i].to_s)
              {% end %}
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      else
        raise UnsupportedError.new("PhysicalCast from #{arr.data_type} to #{target} not supported yet")
      end
    end

    # Formats a raw epoch timestamp tick value `raw` in `unit` as `"YYYY-MM-DD HH:MM:SS[.fff]"`.
    def self.format_timestamp(raw : Int64, unit : Arrow::TimeUnit) : String
      tps = time_unit_tps(unit)
      secs = raw // tps
      sub = raw - secs * tps
      if sub < 0
        secs -= 1
        sub += tps
      end
      nanos = case unit
              when .second?      then 0
              when .millisecond? then (sub * 1_000_000_i64).to_i32
              when .microsecond? then (sub * 1_000_i64).to_i32
              else                    sub.to_i32
              end
      t = Time.unix(secs) + Time::Span.new(nanoseconds: nanos)
      if nanos == 0
        t.to_s("%Y-%m-%d %H:%M:%S")
      else
        t.to_s("%Y-%m-%d %H:%M:%S.%9N").rstrip('0').rstrip('.')
      end
    end
  end

  # :nodoc:
  # Precomputed 16-byte Arrow `StringView` match signature for single-`UInt64`
  # `(length, prefix4)` fast rejection and 2-`UInt64` inline equality.
  struct ViewEqTarget
    # Packed first 8 bytes of the `StringView` (`length` + 4-byte prefix).
    getter header : UInt64
    # Packed second 8 bytes of an inline `StringView` (or `0` for outline views).
    getter tail : UInt64
    # Raw target bytes for full comparison on outline views.
    getter bytes : Bytes
    # Returns `true` if `bytes` fits inline inside a 16-byte `StringView`.
    getter? inline : Bool

    # Precomputes the `StringView` header and tail words for `bytes`.
    def initialize(@bytes : Bytes)
      len = @bytes.size
      @inline = len <= Arrow::StringView::INLINE_MAX_LEN
      @header = 0_u64
      @tail = 0_u64
      {% unless flag?(:big_endian) %}
        if @inline
          sv = Arrow::StringView.make_inline(@bytes.to_unsafe, len)
          p = pointerof(sv).as(Pointer(UInt64))
          @header = p[0]
          @tail = p[1]
        else
          sv = Arrow::StringView.make_outline(@bytes.to_unsafe, len, 0, 0)
          p = pointerof(sv).as(Pointer(UInt64))
          @header = p[0]
        end
      {% end %}
    end
  end

  # :nodoc:
  # Zero-allocation membership matcher for `Utf8ViewArray` / `BinaryViewArray`
  # against a constant `IN (...)` literal list using packed `(length, prefix4)`
  # headers and inline 16-byte view comparison.
  class ViewInSet
    # Maximum deduplicated literal count that uses linear header scanning instead of a hash map.
    SMALL_THRESHOLD = 16

    # Deduplicated 8-byte `(length, prefix4)` headers for each literal.
    getter headers : Array(UInt64)
    # Deduplicated second 8-byte words for inline literals.
    getter tails : Array(UInt64)
    # Deduplicated raw byte slices for all literals.
    getter bytes_list : Array(Bytes)
    # Returns `true` if every literal fits inline in a 16-byte `StringView`.
    getter? all_inline : Bool
    # Returns `true` if the set size is at most `SMALL_THRESHOLD`.
    getter? small : Bool
    # Optional map from packed header word to literal index (or negative collision bucket index).
    getter header_map : Hash(UInt64, Int32)?
    # Collision buckets storing literal indices that share the same packed header word.
    getter collisions : Array(Array(Int32))

    # Builds a deduplicated view matcher from `literals`.
    def initialize(literals : Array(Bytes))
      @headers = Array(UInt64).new
      @tails = Array(UInt64).new
      @bytes_list = Array(Bytes).new
      @collisions = Array(Array(Int32)).new
      @all_inline = true
      seen = Set(Bytes).new

      literals.each do |b|
        next unless seen.add?(b)
        t = ViewEqTarget.new(b)
        @headers << t.header
        @tails << t.tail
        @bytes_list << b
        @all_inline = false unless t.inline?
      end

      @small = @headers.size <= SMALL_THRESHOLD
      if !@small
        {% unless flag?(:big_endian) %}
          map = Hash(UInt64, Int32).new(@headers.size)
          @headers.each_with_index do |h, idx|
            if existing = map[h]?
              if existing >= 0
                bucket_idx = @collisions.size
                @collisions << [existing, idx]
                map[h] = -(bucket_idx + 1)
              else
                @collisions[-(existing + 1)] << idx
              end
            else
              map[h] = idx
            end
          end
          @header_map = map
        {% else %}
          @header_map = nil
        {% end %}
      else
        @header_map = nil
      end
    end

    # Returns `true` if the matcher contains no literals.
    def empty? : Bool
      @bytes_list.empty?
    end

    # Returns `true` if the view element at physical index `phys` in `col` matches any literal.
    @[AlwaysInline]
    def includes_at?(col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray, phys : Int32) : Bool
      return false if @bytes_list.empty?
      {% unless flag?(:big_endian) %}
        u64_ptr = col.views_ptr.as(Pointer(UInt64))
        base = phys << 1
        hdr = u64_ptr[base]

        if @small
          n = @headers.size
          h_ptr = @headers.to_unsafe
          t_ptr = @tails.to_unsafe
          if @all_inline
            tail = u64_ptr[base | 1]
            k = 0
            while k < n
              return true if hdr == h_ptr[k] && tail == t_ptr[k]
              k += 1
            end
            false
          else
            b_ptr = @bytes_list.to_unsafe
            k = 0
            while k < n
              if hdr == h_ptr[k]
                b = b_ptr[k]
                if b.size <= Arrow::StringView::INLINE_MAX_LEN
                  return true if u64_ptr[base | 1] == t_ptr[k]
                else
                  return true if outline_tail_matches?(col, phys, b)
                end
              end
              k += 1
            end
            false
          end
        else
          map = @header_map.not_nil!
          idx = map.fetch(hdr, Int32::MIN)
          return false if idx == Int32::MIN
          t_ptr = @tails.to_unsafe
          b_ptr = @bytes_list.to_unsafe
          if idx >= 0
            b = b_ptr[idx]
            if b.size <= Arrow::StringView::INLINE_MAX_LEN
              u64_ptr[base | 1] == t_ptr[idx]
            else
              outline_tail_matches?(col, phys, b)
            end
          else
            bucket = @collisions[-(idx + 1)]
            k = 0
            bn = bucket.size
            tail = u64_ptr[base | 1]
            while k < bn
              ci = bucket[k]
              b = b_ptr[ci]
              if b.size <= Arrow::StringView::INLINE_MAX_LEN
                return true if tail == t_ptr[ci]
              else
                return true if outline_tail_matches?(col, phys, b)
              end
              k += 1
            end
            false
          end
        end
      {% else %}
        @bytes_list.each do |b|
          return true if col.equals_bytes?(phys, b)
        end
        false
      {% end %}
    end

    # Compares the remaining bytes past the 4-byte prefix for an outline `StringView`.
    @[AlwaysInline]
    private def outline_tail_matches?(
      col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray,
      phys : Int32,
      target : Bytes,
    ) : Bool
      return false if col.data_buffers.empty?
      v = col.views_ptr[phys]
      rem_len = target.size - 4
      src = col.data_buffers.to_unsafe[v.buffer_index].data_ptr + v.buffer_offset + 4
      tptr = target.to_unsafe + 4
      src[rem_len - 1] == tptr[rem_len - 1] &&
        LibC.memcmp(src.as(Void*), tptr.as(Void*), (rem_len - 1).to_u64) == 0
    end
  end

  # Physical binary expression (`+`, `-`, `*`, `/`, `=`, `!=`, `<`, `<=`, `>`, `>=`,
  # `AND`, `OR`) with vectorized scalar fast paths and fused filter evaluation.
  #
  # ```
  # col = QueryFlow::PhysicalColumn.new("age", 0, Arrow::DataType.int64, false)
  # lit = QueryFlow::PhysicalLiteral.new(QueryFlow::ScalarValue.from(18_i64))
  # pred = QueryFlow::PhysicalBinary.new(col, QueryFlow::BinaryOp::Gte, lit, Arrow::DataType.boolean, false)
  # pred.to_s # => "(age@0 >= 18)"
  # ```
  class PhysicalBinary < PhysicalExpr
    # Left-hand operand expression.
    getter left : PhysicalExpr

    # Binary operator to apply.
    getter op : BinaryOp

    # Right-hand operand expression.
    getter right : PhysicalExpr

    # Resulting Arrow `DataType` of the binary operation.
    getter data_type : Arrow::DataType

    # Whether evaluation may produce SQL `NULL` values.
    getter? nullable : Bool

    @right_view_target : ViewEqTarget? = nil
    @left_view_target : ViewEqTarget? = nil

    # Creates a binary expression and precomputes string/binary view equality
    # signatures when comparing against a constant literal.
    def initialize(
      @left : PhysicalExpr,
      @op : BinaryOp,
      @right : PhysicalExpr,
      @data_type : Arrow::DataType,
      @nullable : Bool,
    )
      if @op.eq? || @op.neq?
        if (rlit = @right.as?(PhysicalLiteral)) && !rlit.value.null?
          case rv = rlit.value.value
          when String then @right_view_target = ViewEqTarget.new(rv.to_slice)
          when Bytes  then @right_view_target = ViewEqTarget.new(rv)
          end
        end
        if (llit = @left.as?(PhysicalLiteral)) && !llit.value.null?
          case lv = llit.value.value
          when String then @left_view_target = ViewEqTarget.new(lv.to_slice)
          when Bytes  then @left_view_target = ViewEqTarget.new(lv)
          end
        end
      end
    end

    # Evaluates the binary operation over `batch`, using scalar fast paths when
    # either operand is a non-null literal.
    def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      # Scalar fast path: avoids broadcasting right-hand literal into an N-row buffer.
      if (rlit = @right.as?(PhysicalLiteral)) && !rlit.value.null?
        if result = eval_array_scalar(@left, rlit.value, @op, batch, pool, @right_view_target)
          return result
        end
      end

      # Flipped scalar fast path for commutative / reversible ops.
      if (llit = @left.as?(PhysicalLiteral)) && !llit.value.null?
        if flipped = flip_op(@op)
          if result = eval_array_scalar(@right, llit.value, flipped, batch, pool, @left_view_target)
            return result
          end
        end
      end

      l_raw = @left.evaluate(batch, pool)
      begin
        r_raw = @right.evaluate(batch, pool)
        begin
          l = materialize_if_constant(l_raw, pool)
          begin
            r = materialize_if_constant(r_raw, pool)
            begin
              eval_array_array(l, r, @op, pool)
            ensure
              r.release unless r.same?(r_raw)
            end
          ensure
            l.release unless l.same?(l_raw)
          end
        ensure
          r_raw.release
        end
      ensure
        l_raw.release
      end
    end

    # Fused filter evaluation producing matching logical row indices directly
    # without allocating intermediate `BooleanArray`s, honoring `max_matches`
    # early termination for pushed-down `LIMIT`s.
    def eval_filter_indices(
      batch : Arrow::RecordBatch,
      max_matches : Int32? = nil,
      pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    ) : Arrow::SelectionVector?
      len = batch.row_count
      if len == 0 || (max_matches && max_matches <= 0)
        if @op.and? || @op.comparison?
          return Arrow::SelectionVector.new(Arrow::AlignedBuffer.allocate(0, pool: pool, zero: false), 0)
        end
        return nil
      end

      cap = max_matches ? Math.min(len, max_matches) : len

      if @op.and?
        return eval_and_filter_indices(batch, max_matches, len, cap, pool)
      end

      return nil unless @op.comparison?

      # Column op Literal (or flipped Literal op Column)
      if (lcol = @left.as?(PhysicalColumn)) && (rlit = @right.as?(PhysicalLiteral))
        return eval_col_lit_filter_indices(batch, lcol.index, rlit.value, @op, @right_view_target, len, cap, pool)
      elsif (rcol = @right.as?(PhysicalColumn)) && (llit = @left.as?(PhysicalLiteral))
        if flipped = flip_op(@op)
          return eval_col_lit_filter_indices(batch, rcol.index, llit.value, flipped, @left_view_target, len, cap, pool)
        end
      elsif (lcol = @left.as?(PhysicalColumn)) && (rcol = @right.as?(PhysicalColumn))
        return eval_col_col_filter_indices(batch, lcol.index, rcol.index, @op, len, cap, pool)
      end

      nil
    end

    # Formats this binary expression as `(left op right)`.
    def to_s(io : IO) : Nil
      io << '(' << @left << ' ' << @op.symbol << ' ' << @right << ')'
    end

    # Returns the equivalent operator with swapped operands, or `nil` if non-reversible.
    private def flip_op(op : BinaryOp) : BinaryOp?
      case op
      when .add?, .mul?, .eq?, .neq?, .and?, .or? then op
      when .lt?                                   then BinaryOp::Gt
      when .lte?                                  then BinaryOp::Gte
      when .gt?                                   then BinaryOp::Lt
      when .gte?                                  then BinaryOp::Lte
      else                                             nil
      end
    end

    # Evaluates `expr op scalar` directly against a scalar kernel when supported,
    # returning `nil` to fall back to general array-vs-array evaluation.
    private def eval_array_scalar(
      expr : PhysicalExpr,
      scalar : ScalarValue,
      op : BinaryOp,
      batch : Arrow::RecordBatch,
      pool : Arrow::MemoryPool,
      view_target : ViewEqTarget? = nil,
    ) : Arrow::ColumnArray?
      return nil if op.logical? || op.div?

      arr = expr.evaluate(batch, pool)
      begin
        return nil if arr.is_a?(Arrow::ConstantArray)

        case arr
        when Arrow::Int8Array
          sv = scalar.value.as?(Int8)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Arrow::Int16Array
          sv = scalar.value.as?(Int16)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Arrow::Int32Array
          sv = scalar.value.as?(Int32)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Arrow::Int64Array
          sv = scalar.value.as?(Int64)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Arrow::UInt8Array
          sv = scalar.value.as?(UInt8)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Arrow::UInt16Array
          sv = scalar.value.as?(UInt16)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Arrow::UInt32Array
          sv = scalar.value.as?(UInt32)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Arrow::UInt64Array
          sv = scalar.value.as?(UInt64)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Arrow::Float64Array
          sv = scalar.value.as?(Float64)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Arrow::Float32Array
          sv = scalar.value.as?(Float32)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Arrow::Utf8ViewArray
          sv = scalar.value.as?(String)
          return nil unless sv && op.comparison?
          if op.eq? || op.neq?
            target = view_target || ViewEqTarget.new(sv.to_slice)
            compare_view_eq_scalar(arr, target, op.neq?, pool)
          else
            Arrow::Kernels.compare_utf8_scalar(arr, sv, to_cmp_op(op), pool)
          end
        when Arrow::BinaryViewArray
          sv = scalar.value.as?(Bytes)
          return nil unless sv && op.comparison?
          if op.eq? || op.neq?
            target = view_target || ViewEqTarget.new(sv)
            compare_view_eq_scalar(arr, target, op.neq?, pool)
          else
            Arrow::Kernels.compare_binary_scalar(arr, sv, to_cmp_op(op), pool)
          end
        when Arrow::BooleanArray
          sv = scalar.value.as?(Bool)
          return nil unless !sv.nil? && op.comparison?
          Arrow::Kernels.compare_scalar(arr, sv, to_cmp_op(op), pool)
        when Arrow::Decimal128Array
          sv = scalar.value.as?(Int128)
          return nil unless sv && op.comparison? && scalar.data_type.decimal128? && scalar.data_type.decimal_scale == arr.scale
          Arrow::Kernels.compare_scalar(arr, sv, to_cmp_op(op), pool)
        else
          nil
        end
      ensure
        arr.release
      end
    end

    # Evaluates arithmetic or comparison of a primitive array `arr` against scalar `sv`.
    private def eval_prim_scalar(
      arr : Arrow::PrimitiveArray(T),
      sv : T,
      op : BinaryOp,
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray? forall T
      case op
      when .add? then Arrow::Kernels.add_scalar(arr, sv, pool)
      when .sub? then Arrow::Kernels.sub_scalar(arr, sv, pool)
      when .mul? then Arrow::Kernels.mul_scalar(arr, sv, pool)
      when .eq?, .neq?, .lt?, .lte?, .gt?, .gte?
        compare_prim_scalar_packed(arr, sv, op, pool)
      else
        nil
      end
    end

    # Evaluates a binary operation between two materialized `Arrow::ColumnArray`s.
    private def eval_array_array(
      l : Arrow::ColumnArray,
      r : Arrow::ColumnArray,
      op : BinaryOp,
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray
      if op.logical?
        lb_owned = false
        rb_owned = false
        lb = if l.is_a?(Arrow::NullColumnArray)
               lb_owned = true
               ScalarValue.null(Arrow::DataType.boolean).to_array(l.length, pool).as(Arrow::BooleanArray)
             else
               l.as(Arrow::BooleanArray)
             end
        begin
          rb = if r.is_a?(Arrow::NullColumnArray)
                 rb_owned = true
                 ScalarValue.null(Arrow::DataType.boolean).to_array(r.length, pool).as(Arrow::BooleanArray)
               else
                 r.as(Arrow::BooleanArray)
               end
          begin
            return op.and? ? Arrow::Kernels.and_kleene(lb, rb, pool) : Arrow::Kernels.or_kleene(lb, rb, pool)
          ensure
            rb.release if rb_owned
          end
        ensure
          lb.release if lb_owned
        end
      end

      # SQL NULL propagation when either operand is a NullColumnArray (`col = NULL`, `col + NULL`)
      if l.is_a?(Arrow::NullColumnArray) || r.is_a?(Arrow::NullColumnArray)
        return ScalarValue.null(@data_type).to_array(l.length, pool)
      end

      # Temporal +/- Interval arithmetic
      if (op.add? || op.sub?) && r.is_a?(Arrow::IntervalArray)
        if l.data_type.kind.timestamp? && l.is_a?(Arrow::Int64Array)
          return eval_timestamp_interval(l, r, op.sub?, pool)
        elsif l.data_type.kind.date32? && l.is_a?(Arrow::Int32Array)
          return eval_date32_interval(l, r, op.sub?, pool)
        elsif l.is_a?(Arrow::IntervalArray)
          return eval_interval_interval(l, r, op, pool)
        end
      elsif op.add? && l.is_a?(Arrow::IntervalArray)
        if r.data_type.kind.timestamp? && r.is_a?(Arrow::Int64Array)
          return eval_timestamp_interval(r, l, false, pool)
        elsif r.data_type.kind.date32? && r.is_a?(Arrow::Int32Array)
          return eval_date32_interval(r, l, false, pool)
        end
      end

      case l
      when Arrow::Int8Array
        eval_prim_pair(l, r.as(Arrow::Int8Array), op, pool)
      when Arrow::Int16Array
        eval_prim_pair(l, r.as(Arrow::Int16Array), op, pool)
      when Arrow::Int32Array
        eval_prim_pair(l, r.as(Arrow::Int32Array), op, pool)
      when Arrow::Int64Array
        eval_prim_pair(l, r.as(Arrow::Int64Array), op, pool)
      when Arrow::UInt8Array
        eval_prim_pair(l, r.as(Arrow::UInt8Array), op, pool)
      when Arrow::UInt16Array
        eval_prim_pair(l, r.as(Arrow::UInt16Array), op, pool)
      when Arrow::UInt32Array
        eval_prim_pair(l, r.as(Arrow::UInt32Array), op, pool)
      when Arrow::UInt64Array
        eval_prim_pair(l, r.as(Arrow::UInt64Array), op, pool)
      when Arrow::Float64Array
        eval_prim_pair(l, r.as(Arrow::Float64Array), op, pool)
      when Arrow::Float32Array
        eval_prim_pair(l, r.as(Arrow::Float32Array), op, pool)
      when Arrow::BooleanArray
        raise UnsupportedError.new("Binary op #{op} not supported for Boolean") unless op.comparison?
        Arrow::Kernels.compare(l, r.as(Arrow::BooleanArray), to_cmp_op(op), pool)
      when Arrow::Utf8ViewArray
        raise UnsupportedError.new("Binary op #{op} not supported for Utf8View") unless op.comparison?
        if op.eq? || op.neq?
          compare_view_pair_eq(l, r.as(Arrow::Utf8ViewArray), op.neq?, pool)
        else
          Arrow::Kernels.compare(l, r.as(Arrow::Utf8ViewArray), to_cmp_op(op), pool)
        end
      when Arrow::BinaryViewArray
        raise UnsupportedError.new("Binary op #{op} not supported for BinaryView") unless op.comparison?
        if op.eq? || op.neq?
          compare_view_pair_eq(l, r.as(Arrow::BinaryViewArray), op.neq?, pool)
        else
          Arrow::Kernels.compare(l, r.as(Arrow::BinaryViewArray), to_cmp_op(op), pool)
        end
      when Arrow::Decimal128Array
        eval_decimal128_pair(l, r.as(Arrow::Decimal128Array), op, pool)
      when Arrow::IntervalArray
        eval_interval_interval(l, r.as(Arrow::IntervalArray), op, pool)
      else
        raise UnsupportedError.new("Binary op #{op} not supported for #{l.data_type} and #{r.data_type}")
      end
    end

    # Evaluates arithmetic or comparison between two `Arrow::Decimal128Array`s.
    private def eval_decimal128_pair(
      l : Arrow::Decimal128Array,
      r : Arrow::Decimal128Array,
      op : BinaryOp,
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray
      case op
      when .add? then Arrow::Kernels.add(l, r, pool)
      when .sub? then Arrow::Kernels.sub(l, r, pool)
      when .mul? then Arrow::Kernels.mul(l, r, pool)
      when .div? then Arrow::Kernels.div(l, r, pool)
      when .eq?, .neq?, .lt?, .lte?, .gt?, .gte?
        Arrow::Kernels.compare(l, r, to_cmp_op(op), pool)
      else
        raise UnsupportedError.new("Unsupported Decimal128 binary op #{op}")
      end
    end

    # Shifts each timestamp in `ts_arr` by the corresponding interval in `iv_arr`.
    private def eval_timestamp_interval(
      ts_arr : Arrow::Int64Array,
      iv_arr : Arrow::IntervalArray,
      subtract : Bool,
      pool : Arrow::MemoryPool,
    ) : Arrow::Int64Array
      len = ts_arr.length
      dt = ts_arr.data_type
      unit = dt.time_unit || Arrow::TimeUnit::Nanosecond
      out_valid = Arrow::ValidityBitmap.combine(ts_arr.validity, iv_arr.validity, pool)
      out_buf = begin
        Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(Int64), pool: pool, zero: true)
      rescue ex
        out_valid.try(&.release)
        raise ex
      end
      out_ptr = out_buf.as_ptr(Int64)
      ts_ptr = ts_arr.values_ptr
      len.times do |i|
        next if out_valid && out_valid.null?(i)
        if iv = iv_arr[i]
          out_ptr[i] = PhysicalBinary.shift_timestamp(ts_ptr[i], unit, iv, subtract)
        end
      end
      Arrow::Int64Array.new(out_buf, len, out_valid, dt)
    end

    # Shifts each `Date32` value in `d_arr` by the corresponding interval in `iv_arr`.
    private def eval_date32_interval(
      d_arr : Arrow::Int32Array,
      iv_arr : Arrow::IntervalArray,
      subtract : Bool,
      pool : Arrow::MemoryPool,
    ) : Arrow::Int32Array
      len = d_arr.length
      dt = d_arr.data_type
      out_valid = Arrow::ValidityBitmap.combine(d_arr.validity, iv_arr.validity, pool)
      out_buf = begin
        Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(Int32), pool: pool, zero: true)
      rescue ex
        out_valid.try(&.release)
        raise ex
      end
      out_ptr = out_buf.as_ptr(Int32)
      d_ptr = d_arr.values_ptr
      len.times do |i|
        next if out_valid && out_valid.null?(i)
        if iv = iv_arr[i]
          out_ptr[i] = PhysicalBinary.shift_date32(d_ptr[i], iv, subtract)
        end
      end
      Arrow::Int32Array.new(out_buf, len, out_valid, dt)
    end

    # Evaluates addition, subtraction, or comparison between two `Arrow::IntervalArray`s.
    private def eval_interval_interval(
      l : Arrow::IntervalArray,
      r : Arrow::IntervalArray,
      op : BinaryOp,
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray
      len = l.length
      if op.add? || op.sub?
        builder = Arrow::IntervalArrayBuilder.new(Arrow::IntervalUnit::MonthDayNano, len, pool: pool)
        begin
          len.times do |i|
            lv = l[i]
            rv = r[i]
            if lv.nil? || rv.nil?
              builder.append_null
            else
              builder.append(op.add? ? (lv + rv) : (lv - rv))
            end
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      elsif op.comparison?
        words = Arrow::ValidityBitmap.words_for_bits(len)
        val_buf = Arrow::AlignedBuffer.allocate(words.to_i64 * 8, pool: pool, zero: true)
        val_ptr = val_buf.data_ptr
        out_valid = Arrow::ValidityBitmap.combine(l.validity, r.validity, pool)
        len.times do |i|
          next if out_valid && out_valid.null?(i)
          lv = l[i].not_nil!
          rv = r[i].not_nil!
          cmp = lv <=> rv
          matched = case op
                    when .eq?  then cmp == 0
                    when .neq? then cmp != 0
                    when .lt?  then cmp < 0
                    when .lte? then cmp <= 0
                    when .gt?  then cmp > 0
                    else            cmp >= 0
                    end
          val_ptr[i >> 3] |= (1_u8 << (i & 7)) if matched
        end
        Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), out_valid, len)
      else
        raise UnsupportedError.new("Binary op #{op} not supported for Interval")
      end
    end

    # Shifts a calendar date `(year, month, day)` by `delta_months`, clamping the
    # day to the last valid day of the destination month.
    def self.shift_calendar_months(year : Int32, month : Int32, day : Int32, delta_months : Int32) : {Int32, Int32, Int32}
      total = (year - 1) * 12 + (month - 1) + delta_months
      new_year = total // 12 + 1
      new_month = total % 12 + 1
      max_day = Time.days_in_month(new_year, new_month)
      {new_year, new_month, Math.min(day, max_day)}
    end

    # Adds (or subtracts when `subtract` is `true`) an `Arrow::IntervalMonthDayNano`
    # to a `Date32` epoch-day count.
    def self.shift_date32(days : Int32, iv : Arrow::IntervalMonthDayNano, subtract : Bool) : Int32
      months = subtract ? -iv.months : iv.months
      extra_days = (subtract ? -iv.days : iv.days).to_i64 +
                   (subtract ? -iv.nanoseconds : iv.nanoseconds).tdiv(86_400_000_000_000_i64)
      if months == 0
        return (days.to_i64 + extra_days).to_i32
      end
      t = Time.unix(days.to_i64 * 86_400_i64)
      ny, nm, nd = shift_calendar_months(t.year, t.month, t.day, months)
      shifted = Time.utc(ny, nm, nd)
      ((shifted.to_unix // 86_400_i64) + extra_days).to_i32
    end

    # Adds (or subtracts when `subtract` is `true`) an `Arrow::IntervalMonthDayNano`
    # to a timestamp tick value `ts` in `unit`.
    def self.shift_timestamp(ts : Int64, unit : Arrow::TimeUnit, iv : Arrow::IntervalMonthDayNano, subtract : Bool) : Int64
      months = subtract ? -iv.months : iv.months
      days = (subtract ? -iv.days : iv.days).to_i64
      nanos = subtract ? -iv.nanoseconds : iv.nanoseconds
      tps = PhysicalCast.time_unit_tps(unit)

      base_ts = ts
      if months != 0
        # Split ts into whole seconds + subsecond remainder (floor-normalized)
        secs = base_ts // tps
        rem = base_ts - secs * tps
        t = Time.unix(secs)
        ny, nm, nd = shift_calendar_months(t.year, t.month, t.day, months)
        shifted = Time.utc(ny, nm, nd, t.hour, t.minute, t.second)
        base_ts = shifted.to_unix * tps + rem
      end

      day_ticks = days * 86_400_i64 * tps
      nano_ticks = case unit
                   when .second?      then nanos.tdiv(1_000_000_000_i64)
                   when .millisecond? then nanos.tdiv(1_000_000_i64)
                   when .microsecond? then nanos.tdiv(1_000_i64)
                   else                    nanos
                   end
      base_ts &+ day_ticks &+ nano_ticks
    end

    # Dispatches arithmetic or packed comparison between two `Arrow::PrimitiveArray(T)`s.
    private def eval_prim_pair(
      l : Arrow::PrimitiveArray(T),
      r : Arrow::PrimitiveArray(T),
      op : BinaryOp,
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray forall T
      case op
      when .add? then Arrow::Kernels.add(l, r, pool)
      when .sub? then Arrow::Kernels.sub(l, r, pool)
      when .mul? then Arrow::Kernels.mul(l, r, pool)
      when .div? then Arrow::Kernels.div(l, r, pool)
      when .eq?, .neq?, .lt?, .lte?, .gt?, .gte?
        compare_prim_pair_packed(l, r, op, pool)
      else
        raise UnsupportedError.new("Unsupported binary op #{op}")
      end
    end

    # Branchless 64-row packed `UInt64` bitmask comparison (8-way unrolled per byte)
    # directly into a `BooleanArray`'s `AlignedBuffer`.
    private macro pack_64_cmp_scalar(len, out_words, ptr, scalar, cmp_op)
      %full = {{len}} >> 6
      %rem = {{len}} & 63
      %w = 0
      while %w < %full
        %base = %w << 6
        %word = 0_u64
        %b = 0
        while %b < 64
          %i = %base + %b
          %byte = (({{ptr}}[%i] {{cmp_op.id}} {{scalar}}) ? 1_u64 : 0_u64) |
                  ((({{ptr}}[%i + 1] {{cmp_op.id}} {{scalar}}) ? 1_u64 : 0_u64) << 1) |
                  ((({{ptr}}[%i + 2] {{cmp_op.id}} {{scalar}}) ? 1_u64 : 0_u64) << 2) |
                  ((({{ptr}}[%i + 3] {{cmp_op.id}} {{scalar}}) ? 1_u64 : 0_u64) << 3) |
                  ((({{ptr}}[%i + 4] {{cmp_op.id}} {{scalar}}) ? 1_u64 : 0_u64) << 4) |
                  ((({{ptr}}[%i + 5] {{cmp_op.id}} {{scalar}}) ? 1_u64 : 0_u64) << 5) |
                  ((({{ptr}}[%i + 6] {{cmp_op.id}} {{scalar}}) ? 1_u64 : 0_u64) << 6) |
                  ((({{ptr}}[%i + 7] {{cmp_op.id}} {{scalar}}) ? 1_u64 : 0_u64) << 7)
          %word |= (%byte << %b)
          %b += 8
        end
        {{out_words}}[%w] = %word
        %w += 1
      end
      if %rem > 0
        %base = %full << 6
        %word = 0_u64
        %b = 0
        while %b < %rem
          %word |= (({{ptr}}[%base + %b] {{cmp_op.id}} {{scalar}}) ? (1_u64 << %b) : 0_u64)
          %b += 1
        end
        {{out_words}}[%full] = %word
      end
    end

    # Branchless 64-row packed `UInt64` bitmask comparison between two primitive arrays
    # directly into a `BooleanArray`'s `AlignedBuffer`.
    private macro pack_64_cmp_pair(len, out_words, l_ptr, r_ptr, cmp_op)
      %full = {{len}} >> 6
      %rem = {{len}} & 63
      %w = 0
      while %w < %full
        %base = %w << 6
        %word = 0_u64
        %b = 0
        while %b < 64
          %i = %base + %b
          %byte = (({{l_ptr}}[%i] {{cmp_op.id}} {{r_ptr}}[%i]) ? 1_u64 : 0_u64) |
                  ((({{l_ptr}}[%i + 1] {{cmp_op.id}} {{r_ptr}}[%i + 1]) ? 1_u64 : 0_u64) << 1) |
                  ((({{l_ptr}}[%i + 2] {{cmp_op.id}} {{r_ptr}}[%i + 2]) ? 1_u64 : 0_u64) << 2) |
                  ((({{l_ptr}}[%i + 3] {{cmp_op.id}} {{r_ptr}}[%i + 3]) ? 1_u64 : 0_u64) << 3) |
                  ((({{l_ptr}}[%i + 4] {{cmp_op.id}} {{r_ptr}}[%i + 4]) ? 1_u64 : 0_u64) << 4) |
                  ((({{l_ptr}}[%i + 5] {{cmp_op.id}} {{r_ptr}}[%i + 5]) ? 1_u64 : 0_u64) << 5) |
                  ((({{l_ptr}}[%i + 6] {{cmp_op.id}} {{r_ptr}}[%i + 6]) ? 1_u64 : 0_u64) << 6) |
                  ((({{l_ptr}}[%i + 7] {{cmp_op.id}} {{r_ptr}}[%i + 7]) ? 1_u64 : 0_u64) << 7)
          %word |= (%byte << %b)
          %b += 8
        end
        {{out_words}}[%w] = %word
        %w += 1
      end
      if %rem > 0
        %base = %full << 6
        %word = 0_u64
        %b = 0
        while %b < %rem
          %word |= (({{l_ptr}}[%base + %b] {{cmp_op.id}} {{r_ptr}}[%base + %b]) ? (1_u64 << %b) : 0_u64)
          %b += 1
        end
        {{out_words}}[%full] = %word
      end
    end

    # Compares a primitive array against `scalar` into a packed `Arrow::BooleanArray`.
    private def compare_prim_scalar_packed(
      arr : Arrow::PrimitiveArray(T),
      scalar : T,
      op : BinaryOp,
      pool : Arrow::MemoryPool,
    ) : Arrow::BooleanArray forall T
      len = arr.length
      words = Arrow::ValidityBitmap.words_for_bits(len)
      val_buf = Arrow::AlignedBuffer.allocate(words.to_i64 * 8, pool: pool, zero: false)
      out_words = val_buf.as_ptr(UInt64)
      ptr = arr.values_ptr

      case op
      when .eq?  then pack_64_cmp_scalar(len, out_words, ptr, scalar, :==)
      when .neq? then pack_64_cmp_scalar(len, out_words, ptr, scalar, :!=)
      when .lt?  then pack_64_cmp_scalar(len, out_words, ptr, scalar, :<)
      when .lte? then pack_64_cmp_scalar(len, out_words, ptr, scalar, :<=)
      when .gt?  then pack_64_cmp_scalar(len, out_words, ptr, scalar, :>)
      when .gte? then pack_64_cmp_scalar(len, out_words, ptr, scalar, :>=)
      else
        val_buf.release
        raise UnsupportedError.new("Not a comparison op: #{op}")
      end

      out_valid = arr.validity.try(&.retain)
      Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), out_valid, len)
    end

    # Compares two primitive arrays element-wise into a packed `Arrow::BooleanArray`.
    private def compare_prim_pair_packed(
      l : Arrow::PrimitiveArray(T),
      r : Arrow::PrimitiveArray(T),
      op : BinaryOp,
      pool : Arrow::MemoryPool,
    ) : Arrow::BooleanArray forall T
      raise ArgumentError.new("Array length mismatch: #{l.length} vs #{r.length}") unless l.length == r.length

      len = l.length
      words = Arrow::ValidityBitmap.words_for_bits(len)
      val_buf = Arrow::AlignedBuffer.allocate(words.to_i64 * 8, pool: pool, zero: false)
      out_words = val_buf.as_ptr(UInt64)
      l_ptr = l.values_ptr
      r_ptr = r.values_ptr

      case op
      when .eq?  then pack_64_cmp_pair(len, out_words, l_ptr, r_ptr, :==)
      when .neq? then pack_64_cmp_pair(len, out_words, l_ptr, r_ptr, :!=)
      when .lt?  then pack_64_cmp_pair(len, out_words, l_ptr, r_ptr, :<)
      when .lte? then pack_64_cmp_pair(len, out_words, l_ptr, r_ptr, :<=)
      when .gt?  then pack_64_cmp_pair(len, out_words, l_ptr, r_ptr, :>)
      when .gte? then pack_64_cmp_pair(len, out_words, l_ptr, r_ptr, :>=)
      else
        val_buf.release
        raise UnsupportedError.new("Not a comparison op: #{op}")
      end

      out_valid = begin
        Arrow::ValidityBitmap.combine(l.validity, r.validity, pool)
      rescue ex
        val_buf.release
        raise ex
      end
      Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), out_valid, len)
    end

    # Single-`UInt64` `(len, prefix4)` fast rejection + 64-row packed bitmask
    # for `Utf8ViewArray` / `BinaryViewArray` `=` and `!=` against a literal.
    private def compare_view_eq_scalar(
      col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray,
      target : ViewEqTarget,
      negated : Bool,
      pool : Arrow::MemoryPool,
    ) : Arrow::BooleanArray
      len = col.length
      if !target.inline? && col.data_buffers.empty?
        bm = Arrow::ValidityBitmap.new_filled(len, negated, pool: pool)
        return Arrow::BooleanArray.new(bm, col.validity.try(&.retain), len)
      end

      words = Arrow::ValidityBitmap.words_for_bits(len)
      val_buf = Arrow::AlignedBuffer.allocate(words.to_i64 * 8, pool: pool, zero: false)
      out_words = val_buf.as_ptr(UInt64)
      full_words = len >> 6
      rem = len & 63

      {% unless flag?(:big_endian) %}
        u64_ptr = col.views_ptr.as(Pointer(UInt64))
        th = target.header

        if target.inline?
          tt = target.tail
          w = 0
          while w < full_words
            base = w << 6
            word = 0_u64
            b = 0
            while b < 64
              i0 = (base + b) << 1
              byte = ((((u64_ptr[i0] ^ th) | (u64_ptr[i0 | 1] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) |
                     (((((u64_ptr[i0 + 2] ^ th) | (u64_ptr[i0 + 3] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) << 1) |
                     (((((u64_ptr[i0 + 4] ^ th) | (u64_ptr[i0 + 5] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) << 2) |
                     (((((u64_ptr[i0 + 6] ^ th) | (u64_ptr[i0 + 7] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) << 3) |
                     (((((u64_ptr[i0 + 8] ^ th) | (u64_ptr[i0 + 9] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) << 4) |
                     (((((u64_ptr[i0 + 10] ^ th) | (u64_ptr[i0 + 11] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) << 5) |
                     (((((u64_ptr[i0 + 12] ^ th) | (u64_ptr[i0 + 13] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) << 6) |
                     (((((u64_ptr[i0 + 14] ^ th) | (u64_ptr[i0 + 15] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) << 7)
              word |= (byte << b)
              b += 8
            end
            out_words[w] = negated ? ~word : word
            w += 1
          end
          if rem > 0
            base = full_words << 6
            word = 0_u64
            b = 0
            while b < rem
              idx = (base + b) << 1
              if ((u64_ptr[idx] ^ th) | (u64_ptr[idx | 1] ^ tt)) == 0_u64
                word |= (1_u64 << b)
              end
              b += 1
            end
            out_words[full_words] = negated ? ((~word) & ((1_u64 << rem) - 1_u64)) : word
          end
        else
          # Outline (> 12B): 1-instruction UInt64 `(len, prefix4)` fast rejection!
          views_ptr = col.views_ptr
          bufs_ptr = col.data_buffers.to_unsafe
          tbytes = target.bytes
          rem_len = tbytes.size - 4
          rem_ptr = tbytes.to_unsafe + 4
          rem_last = rem_ptr[rem_len - 1]
          rem_prefix_len = (rem_len - 1).to_u64
          valid = col.validity
          has_nulls = !valid.nil? && !valid.all_valid?

          w = 0
          while w < full_words
            base = w << 6
            word = 0_u64
            b = 0
            while b < 64
              row = base + b
              if u64_ptr[row << 1] == th
                if !has_nulls || valid.not_nil!.valid?(row)
                  v = views_ptr[row]
                  src = bufs_ptr[v.buffer_index].data_ptr + v.buffer_offset + 4
                  if src[rem_len - 1] == rem_last && LibC.memcmp(src.as(Void*), rem_ptr.as(Void*), rem_prefix_len) == 0
                    word |= (1_u64 << b)
                  end
                end
              end
              b += 1
            end
            out_words[w] = negated ? ~word : word
            w += 1
          end
          if rem > 0
            base = full_words << 6
            word = 0_u64
            b = 0
            while b < rem
              row = base + b
              if u64_ptr[row << 1] == th
                if !has_nulls || valid.not_nil!.valid?(row)
                  v = views_ptr[row]
                  src = bufs_ptr[v.buffer_index].data_ptr + v.buffer_offset + 4
                  if src[rem_len - 1] == rem_last && LibC.memcmp(src.as(Void*), rem_ptr.as(Void*), rem_prefix_len) == 0
                    word |= (1_u64 << b)
                  end
                end
              end
              b += 1
            end
            out_words[full_words] = negated ? ((~word) & ((1_u64 << rem) - 1_u64)) : word
          end
        end
      {% else %}
        tbytes = target.bytes
        valid = col.validity
        has_nulls = !valid.nil? && !valid.all_valid?
        w = 0
        while w < full_words
          base = w << 6
          word = 0_u64
          b = 0
          while b < 64
            row = base + b
            if (!has_nulls || valid.not_nil!.valid?(row)) && col.equals_bytes?(row, tbytes)
              word |= (1_u64 << b)
            end
            b += 1
          end
          out_words[w] = negated ? ~word : word
          w += 1
        end
        if rem > 0
          base = full_words << 6
          word = 0_u64
          b = 0
          while b < rem
            row = base + b
            if (!has_nulls || valid.not_nil!.valid?(row)) && col.equals_bytes?(row, tbytes)
              word |= (1_u64 << b)
            end
            b += 1
          end
          out_words[full_words] = negated ? ((~word) & ((1_u64 << rem) - 1_u64)) : word
        end
      {% end %}

      Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), col.validity.try(&.retain), len)
    end

    # Single-`UInt64` `(len, prefix4)` fast rejection + 64-row packed bitmask
    # for `Utf8ViewArray`/`BinaryViewArray` column-vs-column `=` and `!=`.
    private def compare_view_pair_eq(
      l : Arrow::Utf8ViewArray | Arrow::BinaryViewArray,
      r : Arrow::Utf8ViewArray | Arrow::BinaryViewArray,
      negated : Bool,
      pool : Arrow::MemoryPool,
    ) : Arrow::BooleanArray
      raise ArgumentError.new("Array length mismatch: #{l.length} vs #{r.length}") unless l.length == r.length

      len = l.length
      words = Arrow::ValidityBitmap.words_for_bits(len)
      val_buf = Arrow::AlignedBuffer.allocate(words.to_i64 * 8, pool: pool, zero: false)
      out_words = val_buf.as_ptr(UInt64)
      full_words = len >> 6
      rem = len & 63
      lv_valid = l.validity
      rv_valid = r.validity
      has_nulls = (!lv_valid.nil? && !lv_valid.all_valid?) || (!rv_valid.nil? && !rv_valid.all_valid?)

      {% unless flag?(:big_endian) %}
        lu = l.views_ptr.as(Pointer(UInt64))
        ru = r.views_ptr.as(Pointer(UInt64))
        lv_ptr = l.views_ptr
        rv_ptr = r.views_ptr
        lbufs = l.data_buffers.to_unsafe
        rbufs = r.data_buffers.to_unsafe

        w = 0
        while w < full_words
          base = w << 6
          word = 0_u64
          b = 0
          while b < 64
            row = base + b
            idx = row << 1
            if lu[idx] == ru[idx]
              if !has_nulls || ((lv_valid.nil? || lv_valid.valid?(row)) && (rv_valid.nil? || rv_valid.valid?(row)))
                slen = lv_ptr[row].length
                if slen <= Arrow::StringView::INLINE_MAX_LEN
                  word |= (1_u64 << b) if lu[idx | 1] == ru[idx | 1]
                else
                  lv = lv_ptr[row]
                  rv = rv_ptr[row]
                  lsrc = lbufs[lv.buffer_index].data_ptr + lv.buffer_offset + 4
                  rsrc = rbufs[rv.buffer_index].data_ptr + rv.buffer_offset + 4
                  if LibC.memcmp(lsrc.as(Void*), rsrc.as(Void*), (slen - 4).to_u64) == 0
                    word |= (1_u64 << b)
                  end
                end
              end
            end
            b += 1
          end
          out_words[w] = negated ? ~word : word
          w += 1
        end
        if rem > 0
          base = full_words << 6
          word = 0_u64
          b = 0
          while b < rem
            row = base + b
            idx = row << 1
            if lu[idx] == ru[idx]
              if !has_nulls || ((lv_valid.nil? || lv_valid.valid?(row)) && (rv_valid.nil? || rv_valid.valid?(row)))
                slen = lv_ptr[row].length
                if slen <= Arrow::StringView::INLINE_MAX_LEN
                  word |= (1_u64 << b) if lu[idx | 1] == ru[idx | 1]
                else
                  lv = lv_ptr[row]
                  rv = rv_ptr[row]
                  lsrc = lbufs[lv.buffer_index].data_ptr + lv.buffer_offset + 4
                  rsrc = rbufs[rv.buffer_index].data_ptr + rv.buffer_offset + 4
                  if LibC.memcmp(lsrc.as(Void*), rsrc.as(Void*), (slen - 4).to_u64) == 0
                    word |= (1_u64 << b)
                  end
                end
              end
            end
            b += 1
          end
          out_words[full_words] = negated ? ((~word) & ((1_u64 << rem) - 1_u64)) : word
        end
      {% else %}
        val_buf.release
        return Arrow::Kernels.compare(l, r, negated ? Arrow::Kernels::ComparisonOp::Neq : Arrow::Kernels::ComparisonOp::Eq, pool)
      {% end %}

      out_valid = begin
        Arrow::ValidityBitmap.combine(lv_valid, rv_valid, pool)
      rescue ex
        val_buf.release
        raise ex
      end
      Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), out_valid, len)
    end

    # ---- Fused FilterExec index-producing fast paths ----

    # Fused evaluation for `AND` predicates using same-column range scans or
    # two-stage selection narrowing.
    private def eval_and_filter_indices(
      batch : Arrow::RecordBatch,
      max_matches : Int32?,
      len : Int32,
      cap : Int32,
      pool : Arrow::MemoryPool,
    ) : Arrow::SelectionVector?
      # Fast path 1: same-column primitive range/dual predicate (e.g. `ts >= lo AND ts < hi`)
      if (lp = extract_col_lit_cmp(@left)) && (rp = extract_col_lit_cmp(@right)) && lp[0] == rp[0]
        if res = eval_same_col_prim_and_indices(batch, lp[0], lp[1], lp[2], rp[1], rp[2], len, cap, pool)
          return res
        end
      end

      # Fast path 2: two-stage selection narrowing (supports arbitrary nested AND,
      # view eq/neq, primitive comparisons, IN lists, LIKE, and even `fused AND non-fused`!).
      first, second = choose_and_order(@left, @right)
      sel1 = first.eval_filter_indices(batch, nil, pool)
      other = second
      unless sel1
        sel1 = second.eval_filter_indices(batch, nil, pool)
        other = first
      end
      return nil unless sel1

      begin
        if sel1.empty?
          empty_sel = sel1
          sel1 = nil
          return empty_sel
        end

        if sel1.length == len
          # Every row in `batch` passed the first predicate: `sel1` is the identity
          # mapping `[0, 1, ..., len - 1]`, so skip selection composition and remapping!
          sel2 = other.eval_filter_indices(batch, max_matches, pool)
          unless sel2
            sel2 = eval_expr_to_indices(other, batch, max_matches, pool)
          end
          return sel2
        end

        sub_batch = batch.with_selection(sel1, pool)
        begin
          sel2 = other.eval_filter_indices(sub_batch, max_matches, pool)
          unless sel2
            sel2 = eval_expr_to_indices(other, sub_batch, max_matches, pool)
          end

          # Remap sel2 indices (logical into sub_batch) -> logical into batch via sel1 in-place
          s1_ptr = sel1.indices_ptr
          s2_ptr = sel2.indices_ptr
          n = sel2.length
          k = 0
          while k < n
            s2_ptr[k] = s1_ptr[s2_ptr[k]]
            k += 1
          end
          sel2
        ensure
          sub_batch.release
        end
      ensure
        sel1.try(&.release)
      end
    end

    # Evaluates an arbitrary boolean `expr` over `batch` and converts matching rows
    # into a `SelectionVector` (truncated to `max_matches` if specified).
    private def eval_expr_to_indices(
      expr : PhysicalExpr,
      batch : Arrow::RecordBatch,
      max_matches : Int32?,
      pool : Arrow::MemoryPool,
    ) : Arrow::SelectionVector
      raw = expr.evaluate(batch, pool)
      begin
        if raw.is_a?(Arrow::NullColumnArray)
          return Arrow::SelectionVector.new(Arrow::AlignedBuffer.allocate(0, pool: pool, zero: false), 0)
        end
        if raw.is_a?(Arrow::ConstantArray)
          if raw.null?(0) || !raw.value.as(Arrow::BooleanArray).raw_value(0)
            return Arrow::SelectionVector.new(Arrow::AlignedBuffer.allocate(0, pool: pool, zero: false), 0)
          end
          cnt = max_matches ? Math.min(batch.row_count, max_matches) : batch.row_count
          buf = Arrow::AlignedBuffer.allocate(cnt.to_i64 * sizeof(UInt32), pool: pool, zero: false)
          ptr = buf.as_ptr(UInt32)
          i = 0
          while i < cnt
            ptr[i] = i.to_u32
            i += 1
          end
          return Arrow::SelectionVector.new(buf, cnt)
        end
        sv = Arrow::SelectionVector.from_boolean_array(raw.as(Arrow::BooleanArray), pool)
        if max_matches && sv.length > max_matches
          begin
            sliced = sv.slice(0, max_matches)
            sv.release
            return sliced
          rescue ex
            sv.release
            raise ex
          end
        end
        sv
      ensure
        raw.release
      end
    end

    # Orders two `AND` operands so the cheaper / more selective predicate runs first.
    private def choose_and_order(a : PhysicalExpr, b : PhysicalExpr) : {PhysicalExpr, PhysicalExpr}
      and_priority(a) <= and_priority(b) ? {a, b} : {b, a}
    end

    # Assigns a heuristic evaluation priority (lower runs first) to an `AND` branch.
    private def and_priority(expr : PhysicalExpr) : Int32
      case expr
      when PhysicalBinary
        if expr.op.eq? && ((expr.left.is_a?(PhysicalColumn) && expr.right.is_a?(PhysicalLiteral)) ||
           (expr.right.is_a?(PhysicalColumn) && expr.left.is_a?(PhysicalLiteral)))
          1
        elsif expr.op.comparison? && ((expr.left.is_a?(PhysicalColumn) && expr.right.is_a?(PhysicalLiteral)) ||
              (expr.right.is_a?(PhysicalColumn) && expr.left.is_a?(PhysicalLiteral)))
          expr.op.neq? ? 4 : 3
        elsif expr.op.and?
          5
        else
          8
        end
      when PhysicalInList
        expr.negated? ? 5 : 2
      when PhysicalLike
        6
      else
        10
      end
    end

    # Extracts `{col_index, op, literal}` if `expr` is a column-vs-non-null-literal comparison.
    private def extract_col_lit_cmp(expr : PhysicalExpr) : {Int32, BinaryOp, ScalarValue}?
      return nil unless expr.is_a?(PhysicalBinary) && expr.op.comparison?
      if (lcol = expr.left.as?(PhysicalColumn)) && (rlit = expr.right.as?(PhysicalLiteral)) && !rlit.value.null?
        {lcol.index, expr.op, rlit.value}
      elsif (rcol = expr.right.as?(PhysicalColumn)) && (llit = expr.left.as?(PhysicalLiteral)) && !llit.value.null?
        if flipped = flip_op(expr.op)
          {rcol.index, flipped, llit.value}
        else
          nil
        end
      else
        nil
      end
    end

    # Dispatches a fused single-pass range scan for two comparisons on the same primitive column.
    private def eval_same_col_prim_and_indices(
      batch : Arrow::RecordBatch,
      col_idx : Int32,
      op1 : BinaryOp,
      sv1 : ScalarValue,
      op2 : BinaryOp,
      sv2 : ScalarValue,
      len : Int32,
      cap : Int32,
      pool : Arrow::MemoryPool,
    ) : Arrow::SelectionVector?
      raw_col = batch[col_idx]
      sel = batch.selection
      case raw_col
      when Arrow::Int8Array
        v1 = sv1.value.as?(Int8); v2 = sv2.value.as?(Int8)
        return nil unless v1 && v2
        scan_same_col_prim_and(raw_col, op1, v1, op2, v2, len, cap, sel, pool)
      when Arrow::Int16Array
        v1 = sv1.value.as?(Int16); v2 = sv2.value.as?(Int16)
        return nil unless v1 && v2
        scan_same_col_prim_and(raw_col, op1, v1, op2, v2, len, cap, sel, pool)
      when Arrow::Int32Array
        v1 = sv1.value.as?(Int32); v2 = sv2.value.as?(Int32)
        return nil unless v1 && v2
        scan_same_col_prim_and(raw_col, op1, v1, op2, v2, len, cap, sel, pool)
      when Arrow::Int64Array
        v1 = sv1.value.as?(Int64); v2 = sv2.value.as?(Int64)
        return nil unless v1 && v2
        scan_same_col_prim_and(raw_col, op1, v1, op2, v2, len, cap, sel, pool)
      when Arrow::UInt8Array
        v1 = sv1.value.as?(UInt8); v2 = sv2.value.as?(UInt8)
        return nil unless v1 && v2
        scan_same_col_prim_and(raw_col, op1, v1, op2, v2, len, cap, sel, pool)
      when Arrow::UInt16Array
        v1 = sv1.value.as?(UInt16); v2 = sv2.value.as?(UInt16)
        return nil unless v1 && v2
        scan_same_col_prim_and(raw_col, op1, v1, op2, v2, len, cap, sel, pool)
      when Arrow::UInt32Array
        v1 = sv1.value.as?(UInt32); v2 = sv2.value.as?(UInt32)
        return nil unless v1 && v2
        scan_same_col_prim_and(raw_col, op1, v1, op2, v2, len, cap, sel, pool)
      when Arrow::UInt64Array
        v1 = sv1.value.as?(UInt64); v2 = sv2.value.as?(UInt64)
        return nil unless v1 && v2
        scan_same_col_prim_and(raw_col, op1, v1, op2, v2, len, cap, sel, pool)
      when Arrow::Float32Array
        v1 = sv1.value.as?(Float32); v2 = sv2.value.as?(Float32)
        return nil unless v1 && v2
        scan_same_col_prim_and(raw_col, op1, v1, op2, v2, len, cap, sel, pool)
      when Arrow::Float64Array
        v1 = sv1.value.as?(Float64); v2 = sv2.value.as?(Float64)
        return nil unless v1 && v2
        scan_same_col_prim_and(raw_col, op1, v1, op2, v2, len, cap, sel, pool)
      else
        nil
      end
    end

    # Emits set bit positions from a 64-bit match `word` as `UInt32` indices into `out_ptr`.
    private macro emit_word_indices(word, base, out_ptr, count, has_limit, cap)
      if {{word}} == 0_u64
        # skip 64 non-matching rows in 1 cycle
      elsif {{word}} == UInt64::MAX && (!{{has_limit}} || {{count}} + 64 <= {{cap}})
        %k = 0
        while %k < 64
          {{out_ptr}}[{{count}} + %k] = ({{base}} + %k).to_u32
          %k += 1
        end
        {{count}} += 64
      elsif {{word}}.popcount <= 12_u64
        while {{word}} != 0_u64
          %tz = {{word}}.trailing_zeros_count
          {{out_ptr}}[{{count}}] = ({{base}} + %tz).to_u32
          {{count}} += 1
          break if {{has_limit}} && {{count}} == {{cap}}
          {{word}} &= {{word}} - 1_u64
        end
      else
        %k = 0
        while %k < 64
          {{out_ptr}}[{{count}}] = ({{base}} + %k).to_u32
          {{count}} += (({{word}} >> %k) & 1_u64).to_i32
          break if {{has_limit}} && {{count}} == {{cap}}
          %k += 1
        end
      end
    end

    # Scans a primitive column against two range bounds `cmp1 v1` and `cmp2 v2`
    # in a single pass, emitting matching logical row indices into `out_ptr`.
    private macro scan_range_loop(ptr, v1, cmp1, v2, cmp2, len, cap, has_limit, has_sel, sel_ptr, has_nulls, valid, out_ptr, count)
      if !{{has_sel}} && !{{has_nulls}}
        %full = {{len}} >> 6
        %rem = {{len}} & 63
        %w = 0
        while %w < %full
          %base = %w << 6
          %word = 0_u64
          %b = 0
          while %b < 64
            %i = %base + %b
            %x0 = {{ptr}}[%i]
            %x1 = {{ptr}}[%i + 1]
            %x2 = {{ptr}}[%i + 2]
            %x3 = {{ptr}}[%i + 3]
            %x4 = {{ptr}}[%i + 4]
            %x5 = {{ptr}}[%i + 5]
            %x6 = {{ptr}}[%i + 6]
            %x7 = {{ptr}}[%i + 7]
            %byte = (((%x0 {{cmp1.id}} {{v1}}) & (%x0 {{cmp2.id}} {{v2}})) ? 1_u64 : 0_u64) |
                    ((((%x1 {{cmp1.id}} {{v1}}) & (%x1 {{cmp2.id}} {{v2}})) ? 1_u64 : 0_u64) << 1) |
                    ((((%x2 {{cmp1.id}} {{v1}}) & (%x2 {{cmp2.id}} {{v2}})) ? 1_u64 : 0_u64) << 2) |
                    ((((%x3 {{cmp1.id}} {{v1}}) & (%x3 {{cmp2.id}} {{v2}})) ? 1_u64 : 0_u64) << 3) |
                    ((((%x4 {{cmp1.id}} {{v1}}) & (%x4 {{cmp2.id}} {{v2}})) ? 1_u64 : 0_u64) << 4) |
                    ((((%x5 {{cmp1.id}} {{v1}}) & (%x5 {{cmp2.id}} {{v2}})) ? 1_u64 : 0_u64) << 5) |
                    ((((%x6 {{cmp1.id}} {{v1}}) & (%x6 {{cmp2.id}} {{v2}})) ? 1_u64 : 0_u64) << 6) |
                    ((((%x7 {{cmp1.id}} {{v1}}) & (%x7 {{cmp2.id}} {{v2}})) ? 1_u64 : 0_u64) << 7)
            %word |= (%byte << %b)
            %b += 8
          end
          emit_word_indices(%word, %base, {{out_ptr}}, {{count}}, {{has_limit}}, {{cap}})
          break if {{has_limit}} && {{count}} == {{cap}}
          %w += 1
        end
        if %rem > 0 && (!{{has_limit}} || {{count}} < {{cap}})
          %base = %full << 6
          %b = 0
          while %b < %rem
            %x = {{ptr}}[%base + %b]
            {{out_ptr}}[{{count}}] = (%base + %b).to_u32
            {{count}} += ((%x {{cmp1.id}} {{v1}}) & (%x {{cmp2.id}} {{v2}})) ? 1 : 0
            break if {{has_limit}} && {{count}} == {{cap}}
            %b += 1
          end
        end
      elsif !{{has_sel}}
        %v = {{valid}}.not_nil!
        %i = 0
        while %i < {{len}}
          if %v.valid?(%i)
            %x = {{ptr}}[%i]
            {{out_ptr}}[{{count}}] = %i.to_u32
            {{count}} += ((%x {{cmp1.id}} {{v1}}) & (%x {{cmp2.id}} {{v2}})) ? 1 : 0
            break if {{has_limit}} && {{count}} == {{cap}}
          end
          %i += 1
        end
      elsif !{{has_nulls}}
        %i = 0
        while %i < {{len}}
          %x = {{ptr}}[{{sel_ptr}}[%i].to_i32]
          {{out_ptr}}[{{count}}] = %i.to_u32
          {{count}} += ((%x {{cmp1.id}} {{v1}}) & (%x {{cmp2.id}} {{v2}})) ? 1 : 0
          break if {{has_limit}} && {{count}} == {{cap}}
          %i += 1
        end
      else
        %v = {{valid}}.not_nil!
        %i = 0
        while %i < {{len}}
          %phys = {{sel_ptr}}[%i].to_i32
          if %v.valid?(%phys)
            %x = {{ptr}}[%phys]
            {{out_ptr}}[{{count}}] = %i.to_u32
            {{count}} += ((%x {{cmp1.id}} {{v1}}) & (%x {{cmp2.id}} {{v2}})) ? 1 : 0
            break if {{has_limit}} && {{count}} == {{cap}}
          end
          %i += 1
        end
      end
    end

    # Evaluates comparison `val op sv` for a single primitive element.
    @[AlwaysInline]
    private def eval_prim_op(val : T, op : BinaryOp, sv : T) : Bool forall T
      case op
      when .eq?  then val == sv
      when .neq? then val != sv
      when .lt?  then val < sv
      when .lte? then val <= sv
      when .gt?  then val > sv
      else            val >= sv
      end
    end

    # Scans a primitive column against two predicates `(op1, v1)` and `(op2, v2)`
    # in one pass, returning a `SelectionVector` of matching logical row indices.
    private def scan_same_col_prim_and(
      col : Arrow::PrimitiveArray(T),
      op1 : BinaryOp,
      v1 : T,
      op2 : BinaryOp,
      v2 : T,
      len : Int32,
      cap : Int32,
      sel : Arrow::SelectionVector?,
      pool : Arrow::MemoryPool,
    ) : Arrow::SelectionVector forall T
      # Normalize upper/lower range order so `x < hi AND x >= lo` hits the specialized range loop
      if (op1.lt? || op1.lte?) && (op2.gt? || op2.gte?)
        op1, op2 = op2, op1
        v1, v2 = v2, v1
      end

      buf = Arrow::AlignedBuffer.allocate(cap.to_i64 * sizeof(UInt32), pool: pool, zero: false)
      out_ptr = buf.as_ptr(UInt32)
      ptr = col.values_ptr
      valid = col.validity
      has_nulls = !valid.nil? && !valid.all_valid?
      has_sel = !sel.nil?
      sel_ptr = sel ? sel.indices_ptr : Pointer(UInt32).null
      has_limit = cap < len
      count = 0

      if op1.gte? && op2.lt?
        scan_range_loop(ptr, v1, :>=, v2, :<, len, cap, has_limit, has_sel, sel_ptr, has_nulls, valid, out_ptr, count)
      elsif op1.gte? && op2.lte?
        scan_range_loop(ptr, v1, :>=, v2, :<=, len, cap, has_limit, has_sel, sel_ptr, has_nulls, valid, out_ptr, count)
      elsif op1.gt? && op2.lt?
        scan_range_loop(ptr, v1, :>, v2, :<, len, cap, has_limit, has_sel, sel_ptr, has_nulls, valid, out_ptr, count)
      elsif op1.gt? && op2.lte?
        scan_range_loop(ptr, v1, :>, v2, :<=, len, cap, has_limit, has_sel, sel_ptr, has_nulls, valid, out_ptr, count)
      else
        i = 0
        while i < len
          phys = has_sel ? sel_ptr[i].to_i32 : i
          if !has_nulls || valid.not_nil!.valid?(phys)
            x = ptr[phys]
            out_ptr[count] = i.to_u32
            count += (eval_prim_op(x, op1, v1) && eval_prim_op(x, op2, v2)) ? 1 : 0
            break if has_limit && count == cap
          end
          i += 1
        end
      end

      Arrow::SelectionVector.new(buf, count)
    end

    # Fused index-producing scan for `column op literal` predicates.
    private def eval_col_lit_filter_indices(
      batch : Arrow::RecordBatch,
      col_idx : Int32,
      scalar : ScalarValue,
      op : BinaryOp,
      view_target : ViewEqTarget?,
      len : Int32,
      cap : Int32,
      pool : Arrow::MemoryPool,
    ) : Arrow::SelectionVector?
      # SQL: any comparison with NULL evaluates to NULL (0 matches in WHERE)
      if scalar.null?
        return Arrow::SelectionVector.new(Arrow::AlignedBuffer.allocate(0, pool: pool, zero: false), 0)
      end

      raw_col = batch[col_idx]
      sel = batch.selection

      case raw_col
      when Arrow::Utf8ViewArray
        return nil unless (op.eq? || op.neq?) && scalar.value.is_a?(String)
        target = view_target || ViewEqTarget.new(scalar.value.as(String).to_slice)
        scan_view_eq_indices(raw_col, target, op.neq?, len, cap, sel, pool)
      when Arrow::BinaryViewArray
        return nil unless (op.eq? || op.neq?) && scalar.value.is_a?(Bytes)
        target = view_target || ViewEqTarget.new(scalar.value.as(Bytes))
        scan_view_eq_indices(raw_col, target, op.neq?, len, cap, sel, pool)
      when Arrow::Int8Array
        sv = scalar.value.as?(Int8)
        return nil unless sv
        scan_prim_scalar_indices(raw_col, sv, op, len, cap, sel, pool)
      when Arrow::Int16Array
        sv = scalar.value.as?(Int16)
        return nil unless sv
        scan_prim_scalar_indices(raw_col, sv, op, len, cap, sel, pool)
      when Arrow::Int32Array
        sv = scalar.value.as?(Int32)
        return nil unless sv
        scan_prim_scalar_indices(raw_col, sv, op, len, cap, sel, pool)
      when Arrow::Int64Array
        sv = scalar.value.as?(Int64)
        return nil unless sv
        scan_prim_scalar_indices(raw_col, sv, op, len, cap, sel, pool)
      when Arrow::UInt8Array
        sv = scalar.value.as?(UInt8)
        return nil unless sv
        scan_prim_scalar_indices(raw_col, sv, op, len, cap, sel, pool)
      when Arrow::UInt16Array
        sv = scalar.value.as?(UInt16)
        return nil unless sv
        scan_prim_scalar_indices(raw_col, sv, op, len, cap, sel, pool)
      when Arrow::UInt32Array
        sv = scalar.value.as?(UInt32)
        return nil unless sv
        scan_prim_scalar_indices(raw_col, sv, op, len, cap, sel, pool)
      when Arrow::UInt64Array
        sv = scalar.value.as?(UInt64)
        return nil unless sv
        scan_prim_scalar_indices(raw_col, sv, op, len, cap, sel, pool)
      when Arrow::Float32Array
        sv = scalar.value.as?(Float32)
        return nil unless sv
        scan_prim_scalar_indices(raw_col, sv, op, len, cap, sel, pool)
      when Arrow::Float64Array
        sv = scalar.value.as?(Float64)
        return nil unless sv
        scan_prim_scalar_indices(raw_col, sv, op, len, cap, sel, pool)
      else
        nil
      end
    end

    # Fused index-producing scan for `left_col op right_col` primitive comparisons.
    private def eval_col_col_filter_indices(
      batch : Arrow::RecordBatch,
      l_idx : Int32,
      r_idx : Int32,
      op : BinaryOp,
      len : Int32,
      cap : Int32,
      pool : Arrow::MemoryPool,
    ) : Arrow::SelectionVector?
      lc = batch[l_idx]
      rc = batch[r_idx]
      sel = batch.selection

      case {lc, rc}
      when {Arrow::Int8Array, Arrow::Int8Array}
        scan_prim_pair_indices(lc, rc, op, len, cap, sel, pool)
      when {Arrow::Int16Array, Arrow::Int16Array}
        scan_prim_pair_indices(lc, rc, op, len, cap, sel, pool)
      when {Arrow::Int32Array, Arrow::Int32Array}
        scan_prim_pair_indices(lc, rc, op, len, cap, sel, pool)
      when {Arrow::Int64Array, Arrow::Int64Array}
        scan_prim_pair_indices(lc, rc, op, len, cap, sel, pool)
      when {Arrow::UInt8Array, Arrow::UInt8Array}
        scan_prim_pair_indices(lc, rc, op, len, cap, sel, pool)
      when {Arrow::UInt16Array, Arrow::UInt16Array}
        scan_prim_pair_indices(lc, rc, op, len, cap, sel, pool)
      when {Arrow::UInt32Array, Arrow::UInt32Array}
        scan_prim_pair_indices(lc, rc, op, len, cap, sel, pool)
      when {Arrow::UInt64Array, Arrow::UInt64Array}
        scan_prim_pair_indices(lc, rc, op, len, cap, sel, pool)
      when {Arrow::Float32Array, Arrow::Float32Array}
        scan_prim_pair_indices(lc, rc, op, len, cap, sel, pool)
      when {Arrow::Float64Array, Arrow::Float64Array}
        scan_prim_pair_indices(lc, rc, op, len, cap, sel, pool)
      else
        nil
      end
    end

    # Branchless inner loop scanning a primitive array against `scalar` into `out_ptr`.
    private macro scan_prim_scalar_loop(ptr, scalar, cmp_op, len, cap, has_limit, has_sel, sel_ptr, has_nulls, valid, out_ptr, count)
      if !{{has_sel}} && !{{has_nulls}} && !{{has_limit}}
        # Branchless single-pass index writer (zero branch mispredictions at any selectivity)
        %i = 0
        while %i < {{len}}
          {{out_ptr}}[{{count}}] = %i.to_u32
          {{count}} += ({{ptr}}[%i] {{cmp_op.id}} {{scalar}}) ? 1 : 0
          %i += 1
        end
      elsif !{{has_sel}} && !{{has_nulls}}
        %i = 0
        while %i < {{len}}
          {{out_ptr}}[{{count}}] = %i.to_u32
          {{count}} += ({{ptr}}[%i] {{cmp_op.id}} {{scalar}}) ? 1 : 0
          break if {{count}} == {{cap}}
          %i += 1
        end
      elsif !{{has_sel}}
        %v = {{valid}}.not_nil!
        if {{has_limit}}
          %i = 0
          while %i < {{len}}
            if %v.valid?(%i)
              {{out_ptr}}[{{count}}] = %i.to_u32
              {{count}} += ({{ptr}}[%i] {{cmp_op.id}} {{scalar}}) ? 1 : 0
              break if {{count}} == {{cap}}
            end
            %i += 1
          end
        else
          %i = 0
          while %i < {{len}}
            if %v.valid?(%i)
              {{out_ptr}}[{{count}}] = %i.to_u32
              {{count}} += ({{ptr}}[%i] {{cmp_op.id}} {{scalar}}) ? 1 : 0
            end
            %i += 1
          end
        end
      elsif !{{has_nulls}}
        if {{has_limit}}
          %i = 0
          while %i < {{len}}
            %phys = {{sel_ptr}}[%i].to_i32
            {{out_ptr}}[{{count}}] = %i.to_u32
            {{count}} += ({{ptr}}[%phys] {{cmp_op.id}} {{scalar}}) ? 1 : 0
            break if {{count}} == {{cap}}
            %i += 1
          end
        else
          %i = 0
          while %i < {{len}}
            %phys = {{sel_ptr}}[%i].to_i32
            {{out_ptr}}[{{count}}] = %i.to_u32
            {{count}} += ({{ptr}}[%phys] {{cmp_op.id}} {{scalar}}) ? 1 : 0
            %i += 1
          end
        end
      else
        %v = {{valid}}.not_nil!
        if {{has_limit}}
          %i = 0
          while %i < {{len}}
            %phys = {{sel_ptr}}[%i].to_i32
            if %v.valid?(%phys)
              {{out_ptr}}[{{count}}] = %i.to_u32
              {{count}} += ({{ptr}}[%phys] {{cmp_op.id}} {{scalar}}) ? 1 : 0
              break if {{count}} == {{cap}}
            end
            %i += 1
          end
        else
          %i = 0
          while %i < {{len}}
            %phys = {{sel_ptr}}[%i].to_i32
            if %v.valid?(%phys)
              {{out_ptr}}[{{count}}] = %i.to_u32
              {{count}} += ({{ptr}}[%phys] {{cmp_op.id}} {{scalar}}) ? 1 : 0
            end
            %i += 1
          end
        end
      end
    end

    # Scans `col` against `scalar` using `op`, returning a `SelectionVector` of matching rows.
    private def scan_prim_scalar_indices(
      col : Arrow::PrimitiveArray(T),
      scalar : T,
      op : BinaryOp,
      len : Int32,
      cap : Int32,
      sel : Arrow::SelectionVector?,
      pool : Arrow::MemoryPool,
    ) : Arrow::SelectionVector forall T
      buf = Arrow::AlignedBuffer.allocate(cap.to_i64 * sizeof(UInt32), pool: pool, zero: false)
      out_ptr = buf.as_ptr(UInt32)
      ptr = col.values_ptr
      valid = col.validity
      has_nulls = !valid.nil? && !valid.all_valid?
      has_sel = !sel.nil?
      sel_ptr = sel ? sel.indices_ptr : Pointer(UInt32).null
      has_limit = cap < len
      count = 0

      case op
      when .eq?  then scan_prim_scalar_loop(ptr, scalar, :==, len, cap, has_limit, has_sel, sel_ptr, has_nulls, valid, out_ptr, count)
      when .neq? then scan_prim_scalar_loop(ptr, scalar, :!=, len, cap, has_limit, has_sel, sel_ptr, has_nulls, valid, out_ptr, count)
      when .lt?  then scan_prim_scalar_loop(ptr, scalar, :<, len, cap, has_limit, has_sel, sel_ptr, has_nulls, valid, out_ptr, count)
      when .lte? then scan_prim_scalar_loop(ptr, scalar, :<=, len, cap, has_limit, has_sel, sel_ptr, has_nulls, valid, out_ptr, count)
      when .gt?  then scan_prim_scalar_loop(ptr, scalar, :>, len, cap, has_limit, has_sel, sel_ptr, has_nulls, valid, out_ptr, count)
      when .gte? then scan_prim_scalar_loop(ptr, scalar, :>=, len, cap, has_limit, has_sel, sel_ptr, has_nulls, valid, out_ptr, count)
      else
        buf.release
        raise UnsupportedError.new("Not a comparison op: #{op}")
      end

      Arrow::SelectionVector.new(buf, count)
    end

    # Branchless inner loop comparing two primitive arrays into matching row indices in `out_ptr`.
    private macro scan_prim_pair_loop(l_ptr, r_ptr, cmp_op, len, cap, has_limit, has_sel, sel_ptr, has_nulls, lv, rv, out_ptr, count)
      if !{{has_sel}} && !{{has_nulls}} && !{{has_limit}}
        %i = 0
        while %i < {{len}}
          {{out_ptr}}[{{count}}] = %i.to_u32
          {{count}} += ({{l_ptr}}[%i] {{cmp_op.id}} {{r_ptr}}[%i]) ? 1 : 0
          %i += 1
        end
      elsif !{{has_sel}} && !{{has_nulls}}
        %i = 0
        while %i < {{len}}
          {{out_ptr}}[{{count}}] = %i.to_u32
          {{count}} += ({{l_ptr}}[%i] {{cmp_op.id}} {{r_ptr}}[%i]) ? 1 : 0
          break if {{count}} == {{cap}}
          %i += 1
        end
      else
        %i = 0
        while %i < {{len}}
          %phys = {{has_sel}} ? {{sel_ptr}}[%i].to_i32 : %i
          if !{{has_nulls}} || (({{lv}}.nil? || {{lv}}.valid?(%phys)) && ({{rv}}.nil? || {{rv}}.valid?(%phys)))
            {{out_ptr}}[{{count}}] = %i.to_u32
            {{count}} += ({{l_ptr}}[%phys] {{cmp_op.id}} {{r_ptr}}[%phys]) ? 1 : 0
            break if {{has_limit}} && {{count}} == {{cap}}
          end
          %i += 1
        end
      end
    end

    # Scans two primitive columns `lc` and `rc` with `op`, returning matching row indices.
    private def scan_prim_pair_indices(
      lc : Arrow::PrimitiveArray(T),
      rc : Arrow::PrimitiveArray(T),
      op : BinaryOp,
      len : Int32,
      cap : Int32,
      sel : Arrow::SelectionVector?,
      pool : Arrow::MemoryPool,
    ) : Arrow::SelectionVector forall T
      buf = Arrow::AlignedBuffer.allocate(cap.to_i64 * sizeof(UInt32), pool: pool, zero: false)
      out_ptr = buf.as_ptr(UInt32)
      l_ptr = lc.values_ptr
      r_ptr = rc.values_ptr
      lv = lc.validity
      rv = rc.validity
      has_nulls = (!lv.nil? && !lv.all_valid?) || (!rv.nil? && !rv.all_valid?)
      has_sel = !sel.nil?
      sel_ptr = sel ? sel.indices_ptr : Pointer(UInt32).null
      has_limit = cap < len
      count = 0

      case op
      when .eq?  then scan_prim_pair_loop(l_ptr, r_ptr, :==, len, cap, has_limit, has_sel, sel_ptr, has_nulls, lv, rv, out_ptr, count)
      when .neq? then scan_prim_pair_loop(l_ptr, r_ptr, :!=, len, cap, has_limit, has_sel, sel_ptr, has_nulls, lv, rv, out_ptr, count)
      when .lt?  then scan_prim_pair_loop(l_ptr, r_ptr, :<, len, cap, has_limit, has_sel, sel_ptr, has_nulls, lv, rv, out_ptr, count)
      when .lte? then scan_prim_pair_loop(l_ptr, r_ptr, :<=, len, cap, has_limit, has_sel, sel_ptr, has_nulls, lv, rv, out_ptr, count)
      when .gt?  then scan_prim_pair_loop(l_ptr, r_ptr, :>, len, cap, has_limit, has_sel, sel_ptr, has_nulls, lv, rv, out_ptr, count)
      when .gte? then scan_prim_pair_loop(l_ptr, r_ptr, :>=, len, cap, has_limit, has_sel, sel_ptr, has_nulls, lv, rv, out_ptr, count)
      else
        buf.release
        raise UnsupportedError.new("Not a comparison op: #{op}")
      end

      Arrow::SelectionVector.new(buf, count)
    end

    # Fused single-pass `Utf8ViewArray` / `BinaryViewArray` `=` / `!=` literal scan
    # directly into a `SelectionVector` using single-`UInt64` `(len, prefix4)`
    # fast rejection (outline) or branchless 2-`UInt64` XOR compare (inline).
    private def scan_view_eq_indices(
      col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray,
      target : ViewEqTarget,
      negated : Bool,
      len : Int32,
      cap : Int32,
      sel : Arrow::SelectionVector?,
      pool : Arrow::MemoryPool,
    ) : Arrow::SelectionVector
      valid = col.validity
      has_nulls = !valid.nil? && !valid.all_valid?
      has_sel = !sel.nil?
      sel_ptr = sel ? sel.indices_ptr : Pointer(UInt32).null
      has_limit = cap < len

      # O(1) fast path: outline literal against all-inline column can never match!
      if !target.inline? && col.data_buffers.empty?
        unless negated
          return Arrow::SelectionVector.new(Arrow::AlignedBuffer.allocate(0, pool: pool, zero: false), 0)
        end
        buf = Arrow::AlignedBuffer.allocate(cap.to_i64 * sizeof(UInt32), pool: pool, zero: false)
        out_ptr = buf.as_ptr(UInt32)
        count = 0
        if !has_nulls
          i = 0
          while i < cap
            out_ptr[i] = i.to_u32
            i += 1
          end
          count = cap
        else
          v = valid.not_nil!
          i = 0
          while i < len
            phys = has_sel ? sel_ptr[i].to_i32 : i
            if v.valid?(phys)
              out_ptr[count] = i.to_u32
              count += 1
              break if has_limit && count == cap
            end
            i += 1
          end
        end
        return Arrow::SelectionVector.new(buf, count)
      end

      buf = Arrow::AlignedBuffer.allocate(cap.to_i64 * sizeof(UInt32), pool: pool, zero: false)
      out_ptr = buf.as_ptr(UInt32)
      count = 0

      {% unless flag?(:big_endian) %}
        u64_ptr = col.views_ptr.as(Pointer(UInt64))
        th = target.header

        if target.inline?
          tt = target.tail
          if !has_sel && !has_nulls
            full = len >> 6
            rem = len & 63
            w = 0
            while w < full
              base = w << 6
              word = 0_u64
              b = 0
              while b < 64
                i0 = (base + b) << 1
                byte = ((((u64_ptr[i0] ^ th) | (u64_ptr[i0 | 1] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) |
                       (((((u64_ptr[i0 + 2] ^ th) | (u64_ptr[i0 + 3] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) << 1) |
                       (((((u64_ptr[i0 + 4] ^ th) | (u64_ptr[i0 + 5] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) << 2) |
                       (((((u64_ptr[i0 + 6] ^ th) | (u64_ptr[i0 + 7] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) << 3) |
                       (((((u64_ptr[i0 + 8] ^ th) | (u64_ptr[i0 + 9] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) << 4) |
                       (((((u64_ptr[i0 + 10] ^ th) | (u64_ptr[i0 + 11] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) << 5) |
                       (((((u64_ptr[i0 + 12] ^ th) | (u64_ptr[i0 + 13] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) << 6) |
                       (((((u64_ptr[i0 + 14] ^ th) | (u64_ptr[i0 + 15] ^ tt)) == 0_u64) ? 1_u64 : 0_u64) << 7)
                word |= (byte << b)
                b += 8
              end
              word = ~word if negated
              emit_word_indices(word, base, out_ptr, count, has_limit, cap)
              break if has_limit && count == cap
              w += 1
            end
            if rem > 0 && (!has_limit || count < cap)
              base = full << 6
              b = 0
              while b < rem
                idx = (base + b) << 1
                eq = ((u64_ptr[idx] ^ th) | (u64_ptr[idx | 1] ^ tt)) == 0_u64
                out_ptr[count] = (base + b).to_u32
                count += (negated ? !eq : eq) ? 1 : 0
                break if has_limit && count == cap
                b += 1
              end
            end
          elsif !negated
            i = 0
            while i < len
              phys = has_sel ? sel_ptr[i].to_i32 : i
              if !has_nulls || valid.not_nil!.valid?(phys)
                idx = phys << 1
                out_ptr[count] = i.to_u32
                count += (((u64_ptr[idx] ^ th) | (u64_ptr[idx | 1] ^ tt)) == 0_u64) ? 1 : 0
                break if has_limit && count == cap
              end
              i += 1
            end
          else
            i = 0
            while i < len
              phys = has_sel ? sel_ptr[i].to_i32 : i
              if !has_nulls || valid.not_nil!.valid?(phys)
                idx = phys << 1
                out_ptr[count] = i.to_u32
                count += (((u64_ptr[idx] ^ th) | (u64_ptr[idx | 1] ^ tt)) != 0_u64) ? 1 : 0
                break if has_limit && count == cap
              end
              i += 1
            end
          end
        else
          # Outline (> 12B): 1-instruction UInt64 `(len, prefix4)` fast rejection!
          views_ptr = col.views_ptr
          bufs_ptr = col.data_buffers.to_unsafe
          tbytes = target.bytes
          rem_len = tbytes.size - 4
          rem_ptr = tbytes.to_unsafe + 4
          rem_last = rem_ptr[rem_len - 1]
          rem_prefix_len = (rem_len - 1).to_u64

          if !negated
            if !has_sel && !has_nulls
              i = 0
              while i < len
                if u64_ptr[i << 1] == th
                  v = views_ptr[i]
                  src = bufs_ptr[v.buffer_index].data_ptr + v.buffer_offset + 4
                  if src[rem_len - 1] == rem_last && LibC.memcmp(src.as(Void*), rem_ptr.as(Void*), rem_prefix_len) == 0
                    out_ptr[count] = i.to_u32
                    count += 1
                    break if has_limit && count == cap
                  end
                end
                i += 1
              end
            else
              i = 0
              while i < len
                phys = has_sel ? sel_ptr[i].to_i32 : i
                if u64_ptr[phys << 1] == th
                  if !has_nulls || valid.not_nil!.valid?(phys)
                    v = views_ptr[phys]
                    src = bufs_ptr[v.buffer_index].data_ptr + v.buffer_offset + 4
                    if src[rem_len - 1] == rem_last && LibC.memcmp(src.as(Void*), rem_ptr.as(Void*), rem_prefix_len) == 0
                      out_ptr[count] = i.to_u32
                      count += 1
                      break if has_limit && count == cap
                    end
                  end
                end
                i += 1
              end
            end
          else
            if !has_sel && !has_nulls
              i = 0
              while i < len
                if u64_ptr[i << 1] != th
                  out_ptr[count] = i.to_u32
                  count += 1
                  break if has_limit && count == cap
                else
                  v = views_ptr[i]
                  src = bufs_ptr[v.buffer_index].data_ptr + v.buffer_offset + 4
                  unless src[rem_len - 1] == rem_last && LibC.memcmp(src.as(Void*), rem_ptr.as(Void*), rem_prefix_len) == 0
                    out_ptr[count] = i.to_u32
                    count += 1
                    break if has_limit && count == cap
                  end
                end
                i += 1
              end
            else
              i = 0
              while i < len
                phys = has_sel ? sel_ptr[i].to_i32 : i
                if !has_nulls || valid.not_nil!.valid?(phys)
                  if u64_ptr[phys << 1] != th
                    out_ptr[count] = i.to_u32
                    count += 1
                    break if has_limit && count == cap
                  else
                    v = views_ptr[phys]
                    src = bufs_ptr[v.buffer_index].data_ptr + v.buffer_offset + 4
                    unless src[rem_len - 1] == rem_last && LibC.memcmp(src.as(Void*), rem_ptr.as(Void*), rem_prefix_len) == 0
                      out_ptr[count] = i.to_u32
                      count += 1
                      break if has_limit && count == cap
                    end
                  end
                end
                i += 1
              end
            end
          end
        end
      {% else %}
        tbytes = target.bytes
        i = 0
        while i < len
          phys = has_sel ? sel_ptr[i].to_i32 : i
          if !has_nulls || valid.not_nil!.valid?(phys)
            matched = col.equals_bytes?(phys, tbytes)
            matched = !matched if negated
            if matched
              out_ptr[count] = i.to_u32
              count += 1
              break if has_limit && count == cap
            end
          end
          i += 1
        end
      {% end %}

      Arrow::SelectionVector.new(buf, count)
    end

    # Converts a `BinaryOp` comparison operator into an `Arrow::Kernels::ComparisonOp`.
    private def to_cmp_op(op : BinaryOp) : Arrow::Kernels::ComparisonOp
      case op
      when .eq?  then Arrow::Kernels::ComparisonOp::Eq
      when .neq? then Arrow::Kernels::ComparisonOp::Neq
      when .lt?  then Arrow::Kernels::ComparisonOp::Lt
      when .lte? then Arrow::Kernels::ComparisonOp::Lte
      when .gt?  then Arrow::Kernels::ComparisonOp::Gt
      when .gte? then Arrow::Kernels::ComparisonOp::Gte
      else            raise UnsupportedError.new("Not a comparison op: #{op}")
      end
    end
  end

  # Helper for expanding `ConstantArray` to a dense array when required by a kernel.
  protected def self.materialize_if_constant(
    arr : Arrow::ColumnArray,
    pool : Arrow::MemoryPool,
  ) : Arrow::ColumnArray
    return arr unless arr.is_a?(Arrow::ConstantArray)

    len = arr.length
    value = arr.value
    case value
    when Arrow::Float64Array then return repeat(value, len, pool) if value.valid?(0)
    when Arrow::Int64Array   then return repeat(value, len, pool) if value.valid?(0)
    when Arrow::Int32Array   then return repeat(value, len, pool) if value.valid?(0)
    end

    zeros = Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(UInt32), pool: pool, zero: true)
    sel = Arrow::SelectionVector.new(zeros, len)
    begin
      Arrow::Kernels.take(arr.value, sel, pool)
    ensure
      sel.release
    end
  end

  # Allocates a dense `PrimitiveArray(T)` of length `count` filled with `value[0]`.
  private def self.repeat(value : Arrow::PrimitiveArray(T), count : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray forall T
    buffer = Arrow::AlignedBuffer.allocate(count.to_i64 * sizeof(T), pool: pool, zero: false)
    Slice.new(buffer.as_ptr(T), count).fill(value.values_ptr[0])
    Arrow::PrimitiveArray(T).new(buffer, count, nil, value.data_type)
  end

  # Reopens `PhysicalExpr` to expose `QueryFlow.materialize_if_constant` to subclasses.
  class PhysicalExpr
    # Expands `arr` to a dense array if it is an `Arrow::ConstantArray`; otherwise returns `arr`.
    protected def materialize_if_constant(arr : Arrow::ColumnArray, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      QueryFlow.materialize_if_constant(arr, pool)
    end
  end

  # Physical scalar user-defined function invocation wrapping a `ScalarUDF` and
  # its compiled argument expressions.
  #
  # ```
  # udf_expr = QueryFlow::PhysicalScalarUdf.new(udf, [col_expr], Arrow::DataType.int64, true)
  # ```
  class PhysicalScalarUdf < PhysicalExpr
    # Scalar UDF implementation invoked on evaluated argument columns.
    getter udf : ScalarUDF

    # Compiled physical argument expressions passed to `@udf`.
    getter args : Array(PhysicalExpr)

    # Output Arrow `DataType` returned by this function call.
    getter data_type : Arrow::DataType

    # Whether the function output may contain SQL `NULL` values.
    getter? nullable : Bool

    # Creates a physical scalar UDF invocation expression.
    def initialize(
      @udf : ScalarUDF,
      @args : Array(PhysicalExpr),
      @data_type : Arrow::DataType,
      @nullable : Bool,
    )
    end

    # Evaluates argument expressions and invokes `@udf`, handling zero-arg volatile/constant
    # functions and fused `LENGTH(CONCAT(...))` fast paths.
    def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      if @args.empty?
        rc = batch.row_count
        if @udf.volatile?
          if rc == 0
            res = @udf.invoke([] of Arrow::ColumnArray, pool)
            begin
              return res.slice(0, 0)
            ensure
              res.release
            end
          elsif rc == 1
            return @udf.invoke([] of Arrow::ColumnArray, pool)
          else
            parts = Array(Arrow::ColumnArray).new(rc)
            begin
              rc.times do
                r = @udf.invoke([] of Arrow::ColumnArray, pool)
                if r.length == 1
                  parts << r
                else
                  begin
                    parts << r.slice(0, 1)
                  ensure
                    r.release
                  end
                end
              end
              return Arrow::Kernels.concat_arrays(parts, pool)
            ensure
              parts.each(&.release)
            end
          end
        else
          res = @udf.invoke([] of Arrow::ColumnArray, pool)
          if res.length == 1 && rc != 1
            if rc == 0
              begin
                return res.slice(0, 0)
              ensure
                res.release
              end
            end
            return Arrow::ConstantArray.new(res, rc)
          end
          return res
        end
      end

      # Exact algebraic fast path: `LENGTH(CONCAT(u1, u2, ...))` over UTF-8 arguments
      # equals `sum_k (u_k.null? ? 0 : char_length(u_k))` without allocating or copying
      # the concatenated strings (UTF-8 is self-synchronizing so code-point count is additive).
      if @args.size == 1 &&
         (@udf.name == "length" || @udf.name == "char_length" || @udf.name == "character_length") &&
         (inner = @args[0].as?(PhysicalScalarUdf)) &&
         inner.udf.name == "concat" &&
         !inner.args.empty? &&
         inner.args.all? { |a| a.data_type.kind.utf8_view? || a.data_type.kind.null? }
        if fast = eval_length_of_concat(inner.args, batch, pool)
          return fast
        end
      end

      evaluated = Array(Arrow::ColumnArray).new(@args.size)
      accepts_const = @udf.accepts_constants?
      begin
        @args.each do |arg|
          raw = arg.evaluate(batch, pool)
          if !accepts_const && raw.is_a?(Arrow::ConstantArray)
            begin
              evaluated << QueryFlow.materialize_if_constant(raw, pool)
            ensure
              raw.release
            end
          else
            evaluated << raw
          end
        end
        @udf.invoke(evaluated, pool)
      ensure
        evaluated.each(&.release)
      end
    end

    # Formats this scalar UDF call as `name(arg1, arg2, ...)`.
    def to_s(io : IO) : Nil
      io << @udf.name << '(' << @args.map(&.to_s).join(", ") << ')'
    end

    # Computes `LENGTH(CONCAT(u1, u2, ...))` by summing per-argument UTF-8 character
    # lengths directly without allocating concatenated strings.
    private def eval_length_of_concat(
      concat_args : Array(PhysicalExpr),
      batch : Arrow::RecordBatch,
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray?
      len = batch.row_count
      evaluated = Array(Arrow::ColumnArray).new(concat_args.size)
      begin
        const_sum = 0_i64
        var_cols = Array(Arrow::Utf8ViewArray).new(concat_args.size)

        concat_args.each do |arg|
          raw = arg.evaluate(batch, pool)
          evaluated << raw
          cur = raw
          is_const = false
          while cur.is_a?(Arrow::ConstantArray)
            cur = cur.value
            is_const = true
          end
          if cur.is_a?(Arrow::NullColumnArray)
            next
          elsif cur.is_a?(Arrow::Utf8ViewArray)
            if is_const
              unless cur.null?(0)
                bytes = cur.raw_bytes(0)
                const_sum += utf8_char_len(bytes.to_unsafe, bytes.size)
              end
            else
              var_cols << cur
            end
          else
            return nil
          end
        end

        out_buf = Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(Int64), pool: pool, zero: false)
        begin
          out_ptr = out_buf.as_ptr(Int64)
          i = 0
          while i < len
            out_ptr[i] = const_sum
            i += 1
          end

          var_cols.each do |col|
            vptr = col.views_ptr
            valid = col.validity
            has_nulls = !valid.nil? && col.null_count > 0
            r = 0
            while r < len
              unless has_nulls && valid.not_nil!.null?(r)
                sv = vptr[r]
                blen = sv.length
                if blen <= Arrow::StringView::INLINE_MAX_LEN
                  if ((sv.prefix | sv.word_a.to_u32! | sv.word_b.to_u32!) & 0x8080_8080_u32) == 0_u32
                    out_ptr[r] &+= blen.to_i64
                  else
                    out_ptr[r] &+= utf8_char_len((vptr + r).as(Pointer(UInt8)) + 4, blen)
                  end
                else
                  raw_b = col.raw_bytes(r)
                  out_ptr[r] &+= utf8_char_len(raw_b.to_unsafe, blen)
                end
              end
              r += 1
            end
          end

          Arrow::Int64Array.new(out_buf, len, nil)
        rescue ex
          out_buf.release
          raise ex
        end
      ensure
        evaluated.each(&.release)
      end
    end

    # Counts UTF-8 Unicode code points in `byte_len` bytes starting at `ptr`.
    @[AlwaysInline]
    private def utf8_char_len(ptr : Pointer(UInt8), byte_len : Int32) : Int64
      return byte_len.to_i64 if PhysicalLike.bytes_all_ascii?(ptr, byte_len)
      chars = 0_i64
      i = 0
      while i < byte_len
        chars += 1_i64 if (ptr[i] & 0xC0_u8) != 0x80_u8
        i += 1
      end
      chars
    end
  end

  # Physical `IS NULL` / `IS NOT NULL` predicate (never evaluates to `NULL`).
  class PhysicalIsNull < PhysicalExpr
    # Expression tested for nullness.
    getter expr : PhysicalExpr

    # `false` for `IS NULL`, `true` for `IS NOT NULL`.
    getter? negated : Bool

    # Creates an `IS [NOT] NULL` expression over `expr`.
    def initialize(@expr : PhysicalExpr, @negated : Bool = false)
    end

    # Returns `Arrow::DataType.boolean`.
    def data_type : Arrow::DataType
      Arrow::DataType.boolean
    end

    # Always returns `false` because `IS [NOT] NULL` never yields SQL `NULL`.
    def nullable? : Bool
      false
    end

    # Evaluates `@expr` and returns a non-null `Arrow::BooleanArray` indicating
    # whether each row is `NULL` (or non-`NULL` when `@negated` is `true`).
    def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      arr = @expr.evaluate(batch, pool)
      begin
        len = arr.length
        if v = arr.validity
          bm = @negated ? v.retain : v.bitwise_not(pool)
          Arrow::BooleanArray.new(bm, nil, len)
        elsif arr.is_a?(Arrow::ConstantArray)
          val = @negated ? arr.valid?(0) : arr.null?(0)
          Arrow::BooleanArray.new(Arrow::ValidityBitmap.new_filled(len, val, pool: pool), nil, len)
        elsif arr.null_count == len && len > 0
          # All-null array without validity bitmap (e.g. NullColumnArray)
          Arrow::BooleanArray.new(Arrow::ValidityBitmap.new_filled(len, !@negated, pool: pool), nil, len)
        else
          # No validity bitmap -> all non-null
          Arrow::BooleanArray.new(Arrow::ValidityBitmap.new_filled(len, @negated, pool: pool), nil, len)
        end
      ensure
        arr.release
      end
    end

    # Formats this null check as `(expr IS [NOT] NULL)`.
    def to_s(io : IO) : Nil
      io << '(' << @expr << (@negated ? " IS NOT NULL)" : " IS NULL)")
    end
  end

  # Physical `CASE WHEN cond THEN val ... [ELSE default] END` expression with
  # short-circuiting per-branch sub-batch evaluation.
  #
  # ```
  # case_expr = QueryFlow::PhysicalCase.new(
  #   [{cond_expr, then_expr}],
  #   else_expr,
  #   Arrow::DataType.int64,
  #   true,
  # )
  # ```
  class PhysicalCase < PhysicalExpr
    # Ordered `{condition, result}` pairs evaluated sequentially for unmatched rows.
    getter branches : Array({PhysicalExpr, PhysicalExpr})

    # Optional `ELSE` fallback expression for rows matching no `WHEN` branch.
    getter else_expr : PhysicalExpr?

    # Unified Arrow `DataType` produced by all branches and the `ELSE` clause.
    getter data_type : Arrow::DataType

    # Whether the `CASE` expression can return `NULL`.
    getter? nullable : Bool

    # Creates a physical `CASE` expression from compiled `branches` and optional `else_expr`.
    def initialize(
      @branches : Array({PhysicalExpr, PhysicalExpr}),
      @else_expr : PhysicalExpr?,
      @data_type : Arrow::DataType,
      @nullable : Bool,
    )
    end

    # Evaluates `WHEN` branches sequentially on unmatched rows, falling back to
    # `@else_expr` (or `NULL`), and scatters branch results into one output column.
    def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      len = batch.row_count
      # The array that has the result of every row, or -1, and where in that it is.
      sources = [] of Arrow::ColumnArray
      buffers = Array.new(4) { Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(Int32), pool: pool, zero: false) }
      owners, positions, remaining, matched = buffers.map(&.as_ptr(Int32))
      len.times do |row|
        owners[row] = -1
        remaining[row] = row
      end

      begin
        count = len
        @branches.each do |condition, value|
          break if count == 0
          hits = split_matches(condition, batch, remaining, count, matched, pool)
          count -= hits
          assign(value, batch, matched, hits, sources, owners, positions, pool) if hits > 0
        end
        if count > 0 && (value = @else_expr)
          assign(value, batch, remaining, count, sources, owners, positions, pool)
          count = 0
        end
        scatter_rows(sources, owners, positions, len, count == 0, pool)
      ensure
        sources.each(&.release)
        buffers.each(&.release)
      end
    end

    # Moves those of the `count` rows in `rows` that `condition` is true for to
    # `matched`, and returns their number.
    private def split_matches(
      condition : PhysicalExpr,
      batch : Arrow::RecordBatch,
      rows : Pointer(Int32),
      count : Int32,
      matched : Pointer(Int32),
      pool : Arrow::MemoryPool,
    ) : Int32
      hits = 0
      with_dense_result(condition, batch, rows, count, pool) do |result|
        next unless result.is_a?(Arrow::BooleanArray)
        kept = 0
        count.times do |i|
          row = rows[i]
          if result.valid?(i) && result.raw_value(i)
            matched[hits] = row
            hits += 1
          else
            rows[kept] = row
            kept += 1
          end
        end
      end
      hits
    end

    # Makes `value` the result of the `count` rows in `rows`.
    private def assign(
      value : PhysicalExpr,
      batch : Arrow::RecordBatch,
      rows : Pointer(Int32),
      count : Int32,
      sources : Array(Arrow::ColumnArray),
      owners : Pointer(Int32),
      positions : Pointer(Int32),
      pool : Arrow::MemoryPool,
    ) : Nil
      owner = sources.size
      column = value.is_a?(PhysicalColumn) ? batch[value.index] : nil
      if column && !column.is_a?(Arrow::ConstantArray | Arrow::DictionaryArray)
        # Read where it is, without copying the rows first.
        sources << column.retain
        selection = batch.selection
        count.times do |i|
          row = rows[i]
          owners[row] = owner
          positions[row] = selection ? selection[row].to_i32! : row
        end
      elsif value.is_a?(PhysicalLiteral) && (constant = value.evaluate(batch, pool)).is_a?(Arrow::ConstantArray)
        begin
          sources << constant.value.retain
        ensure
          constant.release
        end
        count.times do |i|
          owners[rows[i]] = owner
          positions[rows[i]] = 0
        end
      else
        with_dense_result(value, batch, rows, count, pool) { |result| sources << result.retain }
        count.times do |i|
          owners[rows[i]] = owner
          positions[rows[i]] = i
        end
      end
    end

    # Yields the results of `expr` for the `count` rows in `rows`.
    private def with_dense_result(expr : PhysicalExpr, batch : Arrow::RecordBatch, rows : Pointer(Int32), count : Int32, pool : Arrow::MemoryPool, & : Arrow::ColumnArray ->) : Nil
      input = count == batch.row_count ? batch.retain : take_rows(expr, batch, rows, count, pool)
      begin
        result = expr.evaluate(input, pool)
        begin
          dense = QueryFlow.materialize_if_constant(result, pool)
          begin
            yield dense
          ensure
            dense.release unless dense.same?(result)
          end
        ensure
          result.release
        end
      ensure
        input.release
      end
    end

    # Formats a short summary of this `CASE` expression to `io`.
    def to_s(io : IO) : Nil
      io << "CASE ..."
    end

    # Copies the columns that `expr` reads for the `count` rows in `rows`.
    private def take_rows(expr : PhysicalExpr, batch : Arrow::RecordBatch, rows : Pointer(Int32), count : Int32, pool : Arrow::MemoryPool) : Arrow::RecordBatch
      needed = Set(Int32).new
      all = !QueryFlow.collect_column_indices(expr, needed)
      buffer = Arrow::AlignedBuffer.allocate(count.to_i64 * sizeof(UInt32), pool: pool, zero: false)
      indices = buffer.as_ptr(UInt32)
      selection = batch.selection
      count.times { |i| indices[i] = selection ? selection[rows[i]] : rows[i].to_u32! }
      taken = Arrow::SelectionVector.new(buffer, count)
      columns = Array(Arrow::ColumnArray).new(batch.column_count)
      fields = Array(Arrow::Field).new(batch.column_count)
      begin
        batch.columns.each_with_index do |column, i|
          field = batch.schema[i]
          if all || needed.includes?(i)
            columns << Arrow::Kernels.take(column, taken, pool)
            fields << field
          else
            # Keeps the indices of the other columns the same.
            columns << Arrow::NullColumnArray.new(count)
            fields << Arrow::Field.new(field.name, Arrow::DataType.null, nullable: true)
          end
        end
        Arrow::RecordBatch.new(Arrow::Schema.new(fields), columns, count, nil)
      rescue ex
        columns.each(&.release)
        raise ex
      ensure
        taken.release
      end
    end

    # Scatters per-branch result arrays into a single output array of `@data_type`.
    private def scatter_rows(
      vals : Array(Arrow::ColumnArray),
      row_owner : Pointer(Int32),
      row_pos : Pointer(Int32),
      len : Int32,
      complete : Bool,
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray
      case @data_type.kind
      when .int8?
        scatter_primitive(Int8, vals, row_owner, row_pos, len, complete, pool)
      when .int16?
        scatter_primitive(Int16, vals, row_owner, row_pos, len, complete, pool)
      when .int32?, .date32?
        scatter_primitive(Int32, vals, row_owner, row_pos, len, complete, pool)
      when .int64?, .timestamp?, .duration?
        scatter_primitive(Int64, vals, row_owner, row_pos, len, complete, pool)
      when .uint8?
        scatter_primitive(UInt8, vals, row_owner, row_pos, len, complete, pool)
      when .uint16?
        scatter_primitive(UInt16, vals, row_owner, row_pos, len, complete, pool)
      when .uint32?
        scatter_primitive(UInt32, vals, row_owner, row_pos, len, complete, pool)
      when .uint64?
        scatter_primitive(UInt64, vals, row_owner, row_pos, len, complete, pool)
      when .float64?
        scatter_primitive(Float64, vals, row_owner, row_pos, len, complete, pool)
      when .float32?
        scatter_primitive(Float32, vals, row_owner, row_pos, len, complete, pool)
      when .boolean?
        scatter_boolean(vals, row_owner, row_pos, len, pool)
      when .utf8_view?
        scatter_utf8(vals, row_owner, row_pos, len, pool)
      when .binary_view?
        scatter_binary(vals, row_owner, row_pos, len, pool)
      when .decimal128?
        scatter_decimal128(vals, row_owner, row_pos, len, pool)
      when .interval?
        scatter_interval(vals, row_owner, row_pos, len, pool)
      when .null?
        Arrow::NullColumnArray.new(len)
      else
        raise UnsupportedError.new("CASE not implemented for #{@data_type}")
      end
    end

    # Scatters per-branch `Arrow::BinaryViewArray` results into a single `BinaryViewArray`.
    private def scatter_binary(
      vals : Array(Arrow::ColumnArray),
      row_owner : Pointer(Int32),
      row_pos : Pointer(Int32),
      len : Int32,
      pool : Arrow::MemoryPool,
    ) : Arrow::BinaryViewArray
      builder = Arrow::BinaryViewArrayBuilder.new(len, pool: pool)
      begin
        len.times do |r|
          owner = row_owner[r]
          if owner >= 0
            src = vals[owner]
            pos = row_pos[r]
            if src.is_a?(Arrow::BinaryViewArray) && src.valid?(pos)
              builder.append(src.raw_bytes(pos))
            else
              builder.append_null
            end
          else
            builder.append_null
          end
        end
        builder.finish
      rescue ex
        builder.release
        raise ex
      end
    end

    # Scatters per-branch `Arrow::Decimal128Array` results into a single `Decimal128Array`.
    private def scatter_decimal128(
      vals : Array(Arrow::ColumnArray),
      row_owner : Pointer(Int32),
      row_pos : Pointer(Int32),
      len : Int32,
      pool : Arrow::MemoryPool,
    ) : Arrow::Decimal128Array
      builder = Arrow::Decimal128ArrayBuilder.new(@data_type, len, pool: pool)
      begin
        len.times do |r|
          owner = row_owner[r]
          if owner >= 0
            src = vals[owner]
            pos = row_pos[r]
            if src.is_a?(Arrow::Decimal128Array) && src.valid?(pos)
              builder.append(src.raw_value(pos))
            else
              builder.append_null
            end
          else
            builder.append_null
          end
        end
        builder.finish
      rescue ex
        builder.release
        raise ex
      end
    end

    # Scatters per-branch `Arrow::IntervalArray` results into a single `IntervalArray`.
    private def scatter_interval(
      vals : Array(Arrow::ColumnArray),
      row_owner : Pointer(Int32),
      row_pos : Pointer(Int32),
      len : Int32,
      pool : Arrow::MemoryPool,
    ) : Arrow::IntervalArray
      unit = @data_type.interval_unit || Arrow::IntervalUnit::MonthDayNano
      builder = Arrow::IntervalArrayBuilder.new(unit, len, pool: pool)
      begin
        len.times do |r|
          owner = row_owner[r]
          if owner >= 0
            src = vals[owner]
            pos = row_pos[r]
            if src.is_a?(Arrow::IntervalArray) && (v = src[pos])
              builder.append(v)
            else
              builder.append_null
            end
          else
            builder.append_null
          end
        end
        builder.finish
      rescue ex
        builder.release
        raise ex
      end
    end

    # `complete` tells that no row is without an owner.
    private def scatter_primitive(
      type : T.class,
      vals : Array(Arrow::ColumnArray),
      row_owner : Pointer(Int32),
      row_pos : Pointer(Int32),
      len : Int32,
      complete : Bool,
      pool : Arrow::MemoryPool,
    ) : Arrow::PrimitiveArray(T) forall T
      out_buf = Arrow::AlignedBuffer.allocate(len.to_i64 * sizeof(T), pool: pool, zero: true)
      out_ptr = out_buf.as_ptr(T)
      arrays = vals.map(&.as?(Arrow::PrimitiveArray(T)))
      data = arrays.map { |array| array ? array.values_ptr : Pointer(T).null }

      if complete && arrays.all? { |array| array && array.null_count == 0 }
        len.times { |r| out_ptr[r] = data.unsafe_fetch(row_owner[r])[row_pos[r]] }
        return Arrow::PrimitiveArray(T).new(out_buf, len, nil, @data_type)
      end

      vb = Arrow::ValidityBitmapBuilder.new(len, pool: pool)
      len.times do |r|
        owner = row_owner[r]
        array = owner >= 0 ? arrays[owner] : nil
        if array && array.valid?(row_pos[r])
          out_ptr[r] = data[owner][row_pos[r]]
          vb.append(true)
        else
          vb.append(false)
        end
      end
      Arrow::PrimitiveArray(T).new(out_buf, len, vb.finish, @data_type)
    end

    # Scatters per-branch `Arrow::BooleanArray` results into a single `BooleanArray`.
    private def scatter_boolean(
      vals : Array(Arrow::ColumnArray),
      row_owner : Pointer(Int32),
      row_pos : Pointer(Int32),
      len : Int32,
      pool : Arrow::MemoryPool,
    ) : Arrow::BooleanArray
      words = Arrow::ValidityBitmap.words_for_bits(len)
      val_buf = Arrow::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
      val_ptr = val_buf.data_ptr
      vb = Arrow::ValidityBitmapBuilder.new(len, pool: pool)

      len.times do |r|
        owner = row_owner[r]
        if owner >= 0
          src = vals[owner]
          pos = row_pos[r]
          if src.is_a?(Arrow::BooleanArray) && src.valid?(pos)
            val_ptr[r >> 3] |= (1_u8 << (r & 7)) if src.raw_value(pos)
            vb.append(true)
          else
            vb.append(false)
          end
        else
          vb.append(false)
        end
      end

      Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), vb.finish, len)
    end

    # Scatters per-branch `Arrow::Utf8ViewArray` results into a single `Utf8ViewArray`.
    private def scatter_utf8(
      vals : Array(Arrow::ColumnArray),
      row_owner : Pointer(Int32),
      row_pos : Pointer(Int32),
      len : Int32,
      pool : Arrow::MemoryPool,
    ) : Arrow::Utf8ViewArray
      builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)

      begin
        len.times do |r|
          owner = row_owner[r]
          if owner >= 0
            src = vals[owner]
            pos = row_pos[r]
            if src.is_a?(Arrow::Utf8ViewArray) && src.valid?(pos)
              builder.append_bytes(src.raw_bytes(pos))
            else
              builder.append_null
            end
          else
            builder.append_null
          end
        end
        builder.finish
      rescue ex
        builder.release
        raise ex
      end
    end
  end

  # Case-sensitive `LIKE` pattern made of literal segments separated by `%`
  # (e.g. `'%special%requests%'` or `'a%b%c'`), matched by searching for each
  # segment in order instead of running a regex.
  #
  # :nodoc:
  class LikeSegments
    # Creates a segmented matcher with required `prefix`, ordered `middle` segments, and `suffix`.
    def initialize(@prefix : Bytes, @middle : Array(Bytes), @suffix : Bytes)
    end

    # Returns `nil` for patterns containing `_` or fewer than one `%`.
    def self.parse?(pattern : String, escape : Char?) : LikeSegments?
      parts = [String::Builder.new]
      chars = pattern.chars
      i = 0
      while i < chars.size
        ch = chars[i]
        if escape && ch == escape && i + 1 < chars.size
          parts.last << chars[i + 1]
          i += 2
          next
        elsif ch == '_'
          return nil
        elsif ch == '%'
          parts << String::Builder.new
        else
          parts.last << ch
        end
        i += 1
      end
      return nil if parts.size < 2

      segments = parts.map(&.to_s.to_slice)
      new(segments.first, segments[1...-1].reject(&.empty?), segments.last)
    end

    # Returns `true` if `value` starts with `@prefix`, ends with `@suffix`, and
    # contains each segment of `@middle` in order without overlap.
    def matches?(value : Bytes) : Bool
      return false if value.size < @prefix.size + @suffix.size
      return false unless value[0, @prefix.size] == @prefix
      stop = value.size - @suffix.size
      return false unless value[stop, @suffix.size] == @suffix

      pos = @prefix.size
      @middle.each do |segment|
        found = LikeSegments.index(value.to_unsafe + pos, stop - pos, segment)
        return false if found < 0
        pos += found + segment.size
      end
      true
    end

    # Returns the offset of the first occurrence of `needle` in `hay`, or `-1`.
    protected def self.index(hay : Pointer(UInt8), hlen : Int32, needle : Bytes) : Int32
      return -1 if hlen < needle.size
      {% if flag?(:darwin) || flag?(:linux) %}
        hit = LibC.memmem(hay.as(Void*), LibC::SizeT.new(hlen), needle.to_unsafe.as(Void*), LibC::SizeT.new(needle.size))
        hit.null? ? -1 : (hit.as(Pointer(UInt8)) - hay).to_i32
      {% else %}
        (0..hlen - needle.size).each do |at|
          return at if (hay + at).memcmp(needle.to_unsafe, needle.size) == 0
        end
        -1
      {% end %}
    end
  end

  # Physical `[NOT] LIKE` / `[NOT] ILIKE` expression with cached pattern compilation
  # and zero-allocation SIMD-friendly byte-slice fast paths for common LIKE/ILIKE patterns
  # (`%literal%`, `literal%`, `%literal`, `literal`, `%`).
  #
  # ```
  # col = QueryFlow::PhysicalColumn.new("name", 0, Arrow::DataType.utf8_view, true)
  # pat = QueryFlow::PhysicalLiteral.new(QueryFlow::ScalarValue.from("prod_%"))
  # like = QueryFlow::PhysicalLike.new(col, pat, case_insensitive: true)
  # like.to_s # => "(name@0 ILIKE \"prod_%\")"
  # ```
  class PhysicalLike < PhysicalExpr
    # Classification of a constant `LIKE`/`ILIKE` pattern into a specialized
    # byte-matching fast path or `RegexFallback`.
    enum FastKind
      # General pattern requiring compiled `Regex` evaluation.
      RegexFallback
      # Wildcard-only pattern (`%`) matching every non-null string.
      MatchAll
      # Exact case-sensitive literal match (`'abc'`).
      Exact
      # Case-sensitive prefix match (`'abc%'`).
      StartsWith
      # Case-sensitive suffix match (`'%abc'`).
      EndsWith
      # Case-sensitive substring match (`'%abc%'`).
      Contains
      # Exact ASCII case-insensitive literal match (`ILIKE 'abc'`).
      ExactAsciiCI
      # ASCII case-insensitive prefix match (`ILIKE 'abc%'`).
      StartsWithAsciiCI
      # ASCII case-insensitive suffix match (`ILIKE '%abc'`).
      EndsWithAsciiCI
      # ASCII case-insensitive substring match (`ILIKE '%abc%'`).
      ContainsAsciiCI
      # Multi-segment case-sensitive pattern (`'a%b%c'`) matched via `LikeSegments`.
      Segments
    end

    # Input string expression matched against `@pattern`.
    getter expr : PhysicalExpr

    # Pattern expression (constant literal or per-row string column).
    getter pattern : PhysicalExpr

    # `true` for `ILIKE` (case-insensitive), `false` for `LIKE`.
    getter? case_insensitive : Bool

    # `true` for `NOT LIKE` / `NOT ILIKE`.
    getter? negated : Bool

    # Optional escape character for wildcards (`%` and `_`), defaulting to `'\\'`.
    getter escape : Char?

    @const_pattern : String? = nil
    @const_regex : Regex? = nil
    @fast_kind : FastKind = FastKind::RegexFallback
    @fast_needle : Bytes = Bytes.empty
    @segments : LikeSegments? = nil

    # Creates a physical `LIKE`/`ILIKE` expression, preclassifying constant
    # patterns for fast byte-slice matching or compiling a fallback `Regex`.
    def initialize(
      @expr : PhysicalExpr,
      @pattern : PhysicalExpr,
      @case_insensitive : Bool = false,
      @negated : Bool = false,
      @escape : Char? = '\\',
    )
      if (plit = @pattern.as?(PhysicalLiteral)) && !plit.value.null? && plit.value.value.is_a?(String)
        p = plit.value.value.as(String)
        @const_pattern = p
        @fast_kind, @fast_needle = PhysicalLike.classify_fast_pattern(p, @case_insensitive, @escape)
        if @fast_kind.regex_fallback? && !@case_insensitive && (segs = LikeSegments.parse?(p, @escape))
          @fast_kind = FastKind::Segments
          @segments = segs
        end
        if @fast_kind.regex_fallback?
          @const_regex = PhysicalLike.compile_like_regex(p, @case_insensitive, @escape)
        end
      end
    end

    # Returns `Arrow::DataType.boolean`.
    def data_type : Arrow::DataType
      Arrow::DataType.boolean
    end

    # Returns `true` if either the input expression or pattern is nullable.
    def nullable? : Bool
      @expr.nullable? || @pattern.nullable?
    end

    # Fused filter evaluation producing matching logical row indices directly
    # for constant fast-path `LIKE`/`ILIKE` patterns.
    def eval_filter_indices(
      batch : Arrow::RecordBatch,
      max_matches : Int32? = nil,
      pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    ) : Arrow::SelectionVector?
      return nil unless @const_pattern && !@fast_kind.regex_fallback?
      limit = max_matches ? max_matches.to_i64 : batch.row_count.to_i64
      eval_like_indices(batch, limit, pool)
    end

    # Early-termination selection fast path for `FilterExec` with pushed-down `LIMIT`:
    # evaluates only until `max_matches` logical rows satisfy the LIKE/ILIKE predicate,
    # avoiding full-batch evaluation and `BooleanArray` allocation.
    # Returns `nil` when the predicate cannot use a constant fast-path matcher.
    def eval_like_indices(
      batch : Arrow::RecordBatch,
      max_matches : Int64,
      pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    ) : Arrow::SelectionVector?
      return nil unless @const_pattern && !@fast_kind.regex_fallback?

      len = batch.row_count
      if max_matches <= 0_i64 || len == 0
        buf = Arrow::AlignedBuffer.allocate(0, pool: pool, zero: false)
        return Arrow::SelectionVector.new(buf, 0)
      end

      cap = Math.min(len.to_i64, max_matches).to_i32
      if @fast_kind.match_all? && @negated
        buf = Arrow::AlignedBuffer.allocate(0, pool: pool, zero: false)
        return Arrow::SelectionVector.new(buf, 0)
      end

      if (col_expr = @expr.as?(PhysicalColumn)) && (raw_col = batch[col_expr.index]).is_a?(Arrow::Utf8ViewArray)
        return scan_like_indices(raw_col, len, cap, batch.selection, pool)
      end

      # Fused `LOWER(col) LIKE 'ascii_pattern'` fast path: avoid allocating an
      # intermediate lowercased Utf8ViewArray when matching pure-ASCII lowercase
      # prefix/exact/suffix/contains patterns (exact Unicode fallback on non-ASCII bytes).
      if !@case_insensitive &&
         (udf_expr = @expr.as?(PhysicalScalarUdf)) &&
         udf_expr.udf.name == "lower" &&
         udf_expr.args.size == 1 &&
         (inner_col = udf_expr.args[0].as?(PhysicalColumn)) &&
         (raw_col = batch[inner_col.index]).is_a?(Arrow::Utf8ViewArray) &&
         (@fast_kind.starts_with? || @fast_kind.exact? || @fast_kind.ends_with? || @fast_kind.contains?) &&
         PhysicalLike.ascii_no_upper?(@fast_needle)
        return scan_lower_like_indices(raw_col, len, cap, batch.selection, pool)
      end

      val_raw = @expr.evaluate(batch, pool)
      begin
        val_dense = QueryFlow.materialize_if_constant(val_raw, pool)
        begin
          return nil unless val_dense.is_a?(Arrow::Utf8ViewArray)
          scan_like_indices(val_dense, len, cap, nil, pool)
        ensure
          val_dense.release unless val_dense.same?(val_raw)
        end
      ensure
        val_raw.release
      end
    end

    # Scans `str_col` using `@fast_kind` and writes up to `cap` matching logical row indices.
    private def scan_like_indices(
      str_col : Arrow::Utf8ViewArray,
      len : Int32,
      cap : Int32,
      sel : Arrow::SelectionVector?,
      pool : Arrow::MemoryPool,
    ) : Arrow::SelectionVector
      buf = Arrow::AlignedBuffer.allocate(cap.to_i64 * sizeof(UInt32), pool: pool, zero: false)
      out_ptr = buf.as_ptr(UInt32)
      count = 0

      needle = @fast_needle
      nptr = needle.to_unsafe
      nlen = needle.size
      neg = @negated
      has_nulls = !str_col.validity.nil? && str_col.null_count > 0
      sel_ptr = sel ? sel.indices_ptr : Pointer(UInt32).null
      has_sel = !sel.nil?

      begin
        case @fast_kind
        when .match_all?
          unless neg
            i = 0
            while i < len
              phys = has_sel ? sel_ptr[i].to_i32 : i
              unless has_nulls && str_col.null?(phys)
                out_ptr[count] = i.to_u32
                count += 1
                break if count >= cap
              end
              i += 1
            end
          end
        when .exact?
          i = 0
          while i < len
            phys = has_sel ? sel_ptr[i].to_i32 : i
            unless has_nulls && str_col.null?(phys)
              raw = str_col.raw_bytes(phys)
              matched = raw.size == nlen && (nlen == 0 || LibC.memcmp(raw.to_unsafe.as(Void*), nptr.as(Void*), nlen.to_u64) == 0)
              matched = !matched if neg
              if matched
                out_ptr[count] = i.to_u32
                count += 1
                break if count >= cap
              end
            end
            i += 1
          end
        when .starts_with?
          if nlen == 4 && !has_sel && !has_nulls && !neg && cap == len
            target_pfx = 0_u32
            Intrinsics.memcpy(pointerof(target_pfx).as(Void*), nptr.as(Void*), 4_u64, false)
            vptr = str_col.views_ptr
            i = 0
            while i < len
              sv = vptr[i]
              if sv.length >= 4 && sv.prefix == target_pfx
                out_ptr[count] = i.to_u32
                count += 1
              end
              i += 1
            end
          else
            i = 0
            while i < len
              phys = has_sel ? sel_ptr[i].to_i32 : i
              unless has_nulls && str_col.null?(phys)
                raw = str_col.raw_bytes(phys)
                matched = raw.size >= nlen && (nlen == 0 || LibC.memcmp(raw.to_unsafe.as(Void*), nptr.as(Void*), nlen.to_u64) == 0)
                matched = !matched if neg
                if matched
                  out_ptr[count] = i.to_u32
                  count += 1
                  break if count >= cap
                end
              end
              i += 1
            end
          end
        when .ends_with?
          i = 0
          while i < len
            phys = has_sel ? sel_ptr[i].to_i32 : i
            unless has_nulls && str_col.null?(phys)
              raw = str_col.raw_bytes(phys)
              matched = raw.size >= nlen && (nlen == 0 || LibC.memcmp((raw.to_unsafe + (raw.size - nlen)).as(Void*), nptr.as(Void*), nlen.to_u64) == 0)
              matched = !matched if neg
              if matched
                out_ptr[count] = i.to_u32
                count += 1
                break if count >= cap
              end
            end
            i += 1
          end
        when .contains?
          i = 0
          while i < len
            phys = has_sel ? sel_ptr[i].to_i32 : i
            unless has_nulls && str_col.null?(phys)
              raw = str_col.raw_bytes(phys)
              matched = PhysicalLike.contains_bytes?(raw.to_unsafe, raw.size, nptr, nlen)
              matched = !matched if neg
              if matched
                out_ptr[count] = i.to_u32
                count += 1
                break if count >= cap
              end
            end
            i += 1
          end
        when .segments?
          segs = @segments.not_nil!
          i = 0
          while i < len
            phys = has_sel ? sel_ptr[i].to_i32 : i
            unless has_nulls && str_col.null?(phys)
              matched = segs.matches?(str_col.raw_bytes(phys))
              matched = !matched if neg
              if matched
                out_ptr[count] = i.to_u32
                count += 1
                break if count >= cap
              end
            end
            i += 1
          end
        when .exact_ascii_ci?
          i = 0
          while i < len
            phys = has_sel ? sel_ptr[i].to_i32 : i
            unless has_nulls && str_col.null?(phys)
              raw = str_col.raw_bytes(phys)
              matched = raw.size == nlen && PhysicalLike.ascii_ci_eq?(raw.to_unsafe, nptr, nlen)
              matched = !matched if neg
              if matched
                out_ptr[count] = i.to_u32
                count += 1
                break if count >= cap
              end
            end
            i += 1
          end
        when .starts_with_ascii_ci?
          i = 0
          while i < len
            phys = has_sel ? sel_ptr[i].to_i32 : i
            unless has_nulls && str_col.null?(phys)
              raw = str_col.raw_bytes(phys)
              matched = raw.size >= nlen && PhysicalLike.ascii_ci_eq?(raw.to_unsafe, nptr, nlen)
              matched = !matched if neg
              if matched
                out_ptr[count] = i.to_u32
                count += 1
                break if count >= cap
              end
            end
            i += 1
          end
        when .ends_with_ascii_ci?
          i = 0
          while i < len
            phys = has_sel ? sel_ptr[i].to_i32 : i
            unless has_nulls && str_col.null?(phys)
              raw = str_col.raw_bytes(phys)
              matched = raw.size >= nlen && PhysicalLike.ascii_ci_eq?(raw.to_unsafe + (raw.size - nlen), nptr, nlen)
              matched = !matched if neg
              if matched
                out_ptr[count] = i.to_u32
                count += 1
                break if count >= cap
              end
            end
            i += 1
          end
        when .contains_ascii_ci?
          i = 0
          while i < len
            phys = has_sel ? sel_ptr[i].to_i32 : i
            unless has_nulls && str_col.null?(phys)
              raw = str_col.raw_bytes(phys)
              matched = PhysicalLike.contains_ascii_ci?(raw.to_unsafe, raw.size, nptr, nlen)
              matched = !matched if neg
              if matched
                out_ptr[count] = i.to_u32
                count += 1
                break if count >= cap
              end
            end
            i += 1
          end
        end

        Arrow::SelectionVector.new(buf, count)
      rescue ex
        buf.release
        raise ex
      end
    end

    # Returns `true` if every byte in `bytes` is 7-bit ASCII and not an uppercase
    # letter (`'A'..'Z'`).
    def self.ascii_no_upper?(bytes : Bytes) : Bool
      ptr = bytes.to_unsafe
      n = bytes.size
      i = 0
      while i < n
        b = ptr[i]
        return false if b >= 0x80_u8 || (b >= 'A'.ord.to_u8 && b <= 'Z'.ord.to_u8)
        i += 1
      end
      true
    end

    # Returns `true` if all `len` bytes starting at `ptr` are 7-bit ASCII (`< 0x80`),
    # scanning 8 bytes at a time via SWAR bitmasks.
    @[AlwaysInline]
    def self.bytes_all_ascii?(ptr : Pointer(UInt8), len : Int32) : Bool
      i = 0
      while i + 8 <= len
        w = 0_u64
        Intrinsics.memcpy(pointerof(w).as(Void*), (ptr + i).as(Void*), 8_u64, false)
        return false if (w & 0x8080_8080_8080_8080_u64) != 0_u64
        i += 8
      end
      while i < len
        return false if ptr[i] >= 0x80_u8
        i += 1
      end
      true
    end

    # Scans `str_col` for fused `LOWER(col) LIKE 'ascii_pattern'` without allocating
    # an intermediate lowercased column, falling back to Unicode `.downcase` on non-ASCII rows.
    private def scan_lower_like_indices(
      str_col : Arrow::Utf8ViewArray,
      len : Int32,
      cap : Int32,
      sel : Arrow::SelectionVector?,
      pool : Arrow::MemoryPool,
    ) : Arrow::SelectionVector
      buf = Arrow::AlignedBuffer.allocate(cap.to_i64 * sizeof(UInt32), pool: pool, zero: false)
      out_ptr = buf.as_ptr(UInt32)
      count = 0

      needle = @fast_needle
      nptr = needle.to_unsafe
      nlen = needle.size
      neg = @negated
      has_nulls = !str_col.validity.nil? && str_col.null_count > 0
      sel_ptr = sel ? sel.indices_ptr : Pointer(UInt32).null
      has_sel = !sel.nil?
      vptr = str_col.views_ptr

      begin
        case @fast_kind
        when .starts_with?
          if nlen <= 4 && !has_sel && !has_nulls && !neg && cap == len
            # Ultra-fast inline 4-byte prefix check: rejects/accepts ASCII rows without touching data buffers!
            i = 0
            while i < len
              sv = vptr[i]
              if sv.length >= nlen
                pfx = sv.prefix
                if (pfx & 0x8080_8080_u32) == 0_u32
                  # All 4 prefix bytes are ASCII -> compare lowercased directly
                  matched = true
                  k = 0
                  while k < nlen
                    b = ((pfx >> (k * 8)) & 0xFF_u32).to_u8
                    b = b | 0x20_u8 if b >= 'A'.ord.to_u8 && b <= 'Z'.ord.to_u8
                    if b != nptr[k]
                      matched = false
                      break
                    end
                    k += 1
                  end
                  if matched
                    out_ptr[count] = i.to_u32
                    count += 1
                  end
                else
                  low = String.new(str_col.raw_bytes(i)).downcase
                  if low.bytesize >= nlen && (nlen == 0 || LibC.memcmp(low.to_unsafe.as(Void*), nptr.as(Void*), nlen.to_u64) == 0)
                    out_ptr[count] = i.to_u32
                    count += 1
                  end
                end
              elsif sv.length > 0
                raw = str_col.raw_bytes(i)
                unless PhysicalLike.bytes_all_ascii?(raw.to_unsafe, raw.size)
                  low = String.new(raw).downcase
                  if low.bytesize >= nlen && (nlen == 0 || LibC.memcmp(low.to_unsafe.as(Void*), nptr.as(Void*), nlen.to_u64) == 0)
                    out_ptr[count] = i.to_u32
                    count += 1
                  end
                end
              end
              i += 1
            end
          else
            i = 0
            while i < len
              phys = has_sel ? sel_ptr[i].to_i32 : i
              unless has_nulls && str_col.null?(phys)
                raw = str_col.raw_bytes(phys)
                matched = if raw.size >= nlen && PhysicalLike.bytes_all_ascii?(raw.to_unsafe, nlen)
                            PhysicalLike.ascii_ci_eq?(raw.to_unsafe, nptr, nlen)
                          elsif PhysicalLike.bytes_all_ascii?(raw.to_unsafe, raw.size)
                            false
                          else
                            low = String.new(raw).downcase
                            low.bytesize >= nlen && (nlen == 0 || LibC.memcmp(low.to_unsafe.as(Void*), nptr.as(Void*), nlen.to_u64) == 0)
                          end
                matched = !matched if neg
                if matched
                  out_ptr[count] = i.to_u32
                  count += 1
                  break if count >= cap
                end
              end
              i += 1
            end
          end
        when .exact?
          i = 0
          while i < len
            phys = has_sel ? sel_ptr[i].to_i32 : i
            unless has_nulls && str_col.null?(phys)
              raw = str_col.raw_bytes(phys)
              matched = if PhysicalLike.bytes_all_ascii?(raw.to_unsafe, raw.size)
                          raw.size == nlen && PhysicalLike.ascii_ci_eq?(raw.to_unsafe, nptr, nlen)
                        else
                          low = String.new(raw).downcase
                          low.bytesize == nlen && (nlen == 0 || LibC.memcmp(low.to_unsafe.as(Void*), nptr.as(Void*), nlen.to_u64) == 0)
                        end
              matched = !matched if neg
              if matched
                out_ptr[count] = i.to_u32
                count += 1
                break if count >= cap
              end
            end
            i += 1
          end
        when .ends_with?
          i = 0
          while i < len
            phys = has_sel ? sel_ptr[i].to_i32 : i
            unless has_nulls && str_col.null?(phys)
              raw = str_col.raw_bytes(phys)
              matched = if PhysicalLike.bytes_all_ascii?(raw.to_unsafe, raw.size)
                          raw.size >= nlen && PhysicalLike.ascii_ci_eq?(raw.to_unsafe + (raw.size - nlen), nptr, nlen)
                        else
                          low = String.new(raw).downcase
                          low.bytesize >= nlen && (nlen == 0 || LibC.memcmp((low.to_unsafe + (low.bytesize - nlen)).as(Void*), nptr.as(Void*), nlen.to_u64) == 0)
                        end
              matched = !matched if neg
              if matched
                out_ptr[count] = i.to_u32
                count += 1
                break if count >= cap
              end
            end
            i += 1
          end
        when .contains?
          i = 0
          while i < len
            phys = has_sel ? sel_ptr[i].to_i32 : i
            unless has_nulls && str_col.null?(phys)
              raw = str_col.raw_bytes(phys)
              matched = if PhysicalLike.bytes_all_ascii?(raw.to_unsafe, raw.size)
                          PhysicalLike.contains_ascii_ci?(raw.to_unsafe, raw.size, nptr, nlen)
                        else
                          low = String.new(raw).downcase
                          PhysicalLike.contains_bytes?(low.to_unsafe, low.bytesize, nptr, nlen)
                        end
              matched = !matched if neg
              if matched
                out_ptr[count] = i.to_u32
                count += 1
                break if count >= cap
              end
            end
            i += 1
          end
        end

        Arrow::SelectionVector.new(buf, count)
      rescue ex
        buf.release
        raise ex
      end
    end

    # Evaluates the `LIKE`/`ILIKE` predicate over `batch` into an `Arrow::BooleanArray`.
    def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      len = batch.row_count
      val_raw = @expr.evaluate(batch, pool)
      begin
        val_dense = QueryFlow.materialize_if_constant(val_raw, pool)
        begin
          str_col = val_dense.as(Arrow::Utf8ViewArray)
          words = Arrow::ValidityBitmap.words_for_bits(len)
          val_buf = Arrow::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
          val_ptr = val_buf.data_ptr
          has_nulls = !str_col.validity.nil? && str_col.null_count > 0

          if @const_pattern
            begin
              out_validity : Arrow::ValidityBitmap? = has_nulls ? str_col.validity.not_nil!.retain : nil
              begin
                if !@fast_kind.regex_fallback?
                  eval_fast_const(str_col, len, has_nulls, val_ptr)
                else
                  const_re = @const_regex.not_nil!
                  neg = @negated
                  i = 0
                  while i < len
                    unless has_nulls && str_col.null?(i)
                      s = String.new(str_col.raw_bytes(i))
                      matched = const_re.matches?(s)
                      matched = !matched if neg
                      val_ptr[i >> 3] |= (1_u8 << (i & 7)) if matched
                    end
                    i += 1
                  end
                end
                return Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), out_validity, len)
              rescue ex
                out_validity.try(&.release)
                raise ex
              end
            rescue ex
              val_buf.release
              raise ex
            end
          end

          vb = Arrow::ValidityBitmapBuilder.new(len, pool: pool)
          pat_raw = @pattern.evaluate(batch, pool)
          begin
            pat_dense = QueryFlow.materialize_if_constant(pat_raw, pool)
            begin
              pat_col = pat_dense.as(Arrow::Utf8ViewArray)
              last_p : String? = nil
              last_re : Regex? = nil
              begin
                len.times do |i|
                  if str_col.null?(i) || pat_col.null?(i)
                    vb.append(false)
                  else
                    p = String.new(pat_col.raw_bytes(i))
                    if p != last_p
                      last_p = p
                      last_re = PhysicalLike.compile_like_regex(p, @case_insensitive, @escape)
                    end
                    s = String.new(str_col.raw_bytes(i))
                    matched = last_re.not_nil!.matches?(s)
                    matched = !matched if @negated
                    val_ptr[i >> 3] |= (1_u8 << (i & 7)) if matched
                    vb.append(true)
                  end
                end
                Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), vb.finish, len)
              rescue ex
                val_buf.release
                vb.release
                raise ex
              end
            ensure
              pat_dense.release unless pat_dense.same?(pat_raw)
            end
          ensure
            pat_raw.release
          end
        ensure
          val_dense.release unless val_dense.same?(val_raw)
        end
      ensure
        val_raw.release
      end
    end

    # Evaluates a constant fast-path `LIKE`/`ILIKE` pattern into the packed bit buffer `val_ptr`.
    private def eval_fast_const(
      str_col : Arrow::Utf8ViewArray,
      len : Int32,
      has_nulls : Bool,
      val_ptr : Pointer(UInt8),
    ) : Nil
      needle = @fast_needle
      nptr = needle.to_unsafe
      nlen = needle.size
      neg = @negated

      case @fast_kind
      when .match_all?
        unless neg
          # Fill all valid bits
          if !has_nulls
            full_bytes = len >> 3
            Intrinsics.memset(val_ptr.as(Void*), 0xFF_u8, full_bytes.to_u64, false) if full_bytes > 0
            rem = len & 7
            val_ptr[full_bytes] = ((1_u8 << rem) - 1_u8) if rem > 0
          else
            i = 0
            while i < len
              val_ptr[i >> 3] |= (1_u8 << (i & 7)) unless str_col.null?(i)
              i += 1
            end
          end
        end
      when .exact?
        i = 0
        while i < len
          unless has_nulls && str_col.null?(i)
            raw = str_col.raw_bytes(i)
            matched = raw.size == nlen && (nlen == 0 || LibC.memcmp(raw.to_unsafe.as(Void*), nptr.as(Void*), nlen.to_u64) == 0)
            matched = !matched if neg
            val_ptr[i >> 3] |= (1_u8 << (i & 7)) if matched
          end
          i += 1
        end
      when .starts_with?
        i = 0
        while i < len
          unless has_nulls && str_col.null?(i)
            raw = str_col.raw_bytes(i)
            matched = raw.size >= nlen && (nlen == 0 || LibC.memcmp(raw.to_unsafe.as(Void*), nptr.as(Void*), nlen.to_u64) == 0)
            matched = !matched if neg
            val_ptr[i >> 3] |= (1_u8 << (i & 7)) if matched
          end
          i += 1
        end
      when .ends_with?
        i = 0
        while i < len
          unless has_nulls && str_col.null?(i)
            raw = str_col.raw_bytes(i)
            matched = raw.size >= nlen && (nlen == 0 || LibC.memcmp((raw.to_unsafe + (raw.size - nlen)).as(Void*), nptr.as(Void*), nlen.to_u64) == 0)
            matched = !matched if neg
            val_ptr[i >> 3] |= (1_u8 << (i & 7)) if matched
          end
          i += 1
        end
      when .contains?
        i = 0
        while i < len
          unless has_nulls && str_col.null?(i)
            raw = str_col.raw_bytes(i)
            matched = PhysicalLike.contains_bytes?(raw.to_unsafe, raw.size, nptr, nlen)
            matched = !matched if neg
            val_ptr[i >> 3] |= (1_u8 << (i & 7)) if matched
          end
          i += 1
        end
      when .segments?
        segs = @segments.not_nil!
        i = 0
        while i < len
          unless has_nulls && str_col.null?(i)
            matched = segs.matches?(str_col.raw_bytes(i))
            matched = !matched if neg
            val_ptr[i >> 3] |= (1_u8 << (i & 7)) if matched
          end
          i += 1
        end
      when .exact_ascii_ci?
        i = 0
        while i < len
          unless has_nulls && str_col.null?(i)
            raw = str_col.raw_bytes(i)
            matched = raw.size == nlen && PhysicalLike.ascii_ci_eq?(raw.to_unsafe, nptr, nlen)
            matched = !matched if neg
            val_ptr[i >> 3] |= (1_u8 << (i & 7)) if matched
          end
          i += 1
        end
      when .starts_with_ascii_ci?
        i = 0
        while i < len
          unless has_nulls && str_col.null?(i)
            raw = str_col.raw_bytes(i)
            matched = raw.size >= nlen && PhysicalLike.ascii_ci_eq?(raw.to_unsafe, nptr, nlen)
            matched = !matched if neg
            val_ptr[i >> 3] |= (1_u8 << (i & 7)) if matched
          end
          i += 1
        end
      when .ends_with_ascii_ci?
        i = 0
        while i < len
          unless has_nulls && str_col.null?(i)
            raw = str_col.raw_bytes(i)
            matched = raw.size >= nlen && PhysicalLike.ascii_ci_eq?(raw.to_unsafe + (raw.size - nlen), nptr, nlen)
            matched = !matched if neg
            val_ptr[i >> 3] |= (1_u8 << (i & 7)) if matched
          end
          i += 1
        end
      when .contains_ascii_ci?
        i = 0
        while i < len
          unless has_nulls && str_col.null?(i)
            raw = str_col.raw_bytes(i)
            matched = PhysicalLike.contains_ascii_ci?(raw.to_unsafe, raw.size, nptr, nlen)
            matched = !matched if neg
            val_ptr[i >> 3] |= (1_u8 << (i & 7)) if matched
          end
          i += 1
        end
      end
    end

    # Returns `true` if `hay[0...hlen]` contains the byte sequence `nptr[0...nlen]`.
    @[AlwaysInline]
    protected def self.contains_bytes?(
      hay : Pointer(UInt8),
      hlen : Int32,
      nptr : Pointer(UInt8),
      nlen : Int32,
    ) : Bool
      return true if nlen == 0
      return false if hlen < nlen
      return !LibC.memchr(hay.as(Void*), nptr[0].to_i32, hlen.to_u64).null? if nlen == 1
      if hlen == nlen
        return hay[0] == nptr[0] && hay[nlen - 1] == nptr[nlen - 1] &&
          (nlen <= 2 || LibC.memcmp((hay + 1).as(Void*), (nptr + 1).as(Void*), (nlen - 2).to_u64) == 0)
      end
      {% if flag?(:darwin) || flag?(:linux) %}
        !LibC.memmem(hay.as(Void*), LibC::SizeT.new(hlen), nptr.as(Void*), LibC::SizeT.new(nlen)).null?
      {% else %}
        first_byte = nptr[0].to_i32
        last_byte = nptr[nlen - 1]
        tail_ptr = nptr + 1
        tail_len = (nlen - 1).to_u64
        limit = hlen - nlen + 1
        pos = 0
        while pos < limit
          hit = LibC.memchr((hay + pos).as(Void*), first_byte, (limit - pos).to_u64)
          return false if hit.null?
          hit_u8 = hit.as(Pointer(UInt8))
          if hit_u8[nlen - 1] == last_byte && (nlen <= 2 || LibC.memcmp((hit_u8 + 1).as(Void*), tail_ptr.as(Void*), tail_len - 1) == 0)
            return true
          end
          pos = (hit_u8 - hay).to_i32 + 1
        end
        false
      {% end %}
    end

    # Converts an ASCII uppercase byte (`'A'..'Z'`) to lowercase, leaving other bytes unchanged.
    @[AlwaysInline]
    protected def self.ascii_lower(b : UInt8) : UInt8
      (b >= 65_u8 && b <= 90_u8) ? (b &+ 32_u8) : b
    end

    # Returns `true` if `hay[0...len]` equals `lower_needle[0...len]` under ASCII case folding.
    @[AlwaysInline]
    protected def self.ascii_ci_eq?(hay : Pointer(UInt8), lower_needle : Pointer(UInt8), len : Int32) : Bool
      k = 0
      while k < len
        return false if ascii_lower(hay[k]) != lower_needle[k]
        k += 1
      end
      true
    end

    # Returns `true` if `hay[0...hlen]` contains `lower_needle[0...nlen]` under ASCII case folding.
    @[AlwaysInline]
    protected def self.contains_ascii_ci?(hay : Pointer(UInt8), hlen : Int32, lower_needle : Pointer(UInt8), nlen : Int32) : Bool
      return true if nlen == 0
      return false if hlen < nlen
      first = lower_needle[0]
      last = lower_needle[nlen - 1]
      limit = hlen - nlen + 1
      i = 0
      while i < limit
        if ascii_lower(hay[i]) == first
          return true if nlen == 1
          if ascii_lower(hay[i + nlen - 1]) == last
            return true if nlen == 2 || ascii_ci_eq?(hay + i + 1, lower_needle + 1, nlen - 2)
          end
        end
        i += 1
      end
      false
    end

    # Classifies a SQL `LIKE`/`ILIKE` `pattern` into a `{FastKind, needle_bytes}`
    # pair for direct byte matching, or `{FastKind::RegexFallback, Bytes.empty}`
    # when general wildcard matching is required.
    def self.classify_fast_pattern(
      pattern : String,
      case_insensitive : Bool,
      escape : Char? = '\\',
    ) : {FastKind, Bytes}
      # Parse pattern into tokens: :pct, :any_char, or literal Char
      chars = pattern.chars
      lead_pct = false
      trail_pct = false
      lit = String::Builder.new
      has_lit = false
      saw_trail_pct = false
      i = 0
      while i < chars.size
        ch = chars[i]
        if escape && ch == escape && i + 1 < chars.size
          return {FastKind::RegexFallback, Bytes.empty} if saw_trail_pct
          lit << chars[i + 1]
          has_lit = true
          i += 2
        elsif ch == '_'
          return {FastKind::RegexFallback, Bytes.empty}
        elsif ch == '%'
          if !has_lit
            lead_pct = true
          else
            trail_pct = true
            saw_trail_pct = true
          end
          i += 1
        else
          return {FastKind::RegexFallback, Bytes.empty} if saw_trail_pct
          lit << ch
          has_lit = true
          i += 1
        end
      end

      if !has_lit
        return lead_pct ? {FastKind::MatchAll, Bytes.empty} : {FastKind::Exact, Bytes.empty}
      end

      needle_str = lit.to_s
      if case_insensitive
        return {FastKind::RegexFallback, Bytes.empty} unless needle_str.ascii_only?
        needle_bytes = needle_str.downcase.to_slice
        kind = if lead_pct && trail_pct
                 FastKind::ContainsAsciiCI
               elsif lead_pct
                 FastKind::EndsWithAsciiCI
               elsif trail_pct
                 FastKind::StartsWithAsciiCI
               else
                 FastKind::ExactAsciiCI
               end
        {kind, needle_bytes}
      else
        needle_bytes = needle_str.to_slice
        kind = if lead_pct && trail_pct
                 FastKind::Contains
               elsif lead_pct
                 FastKind::EndsWith
               elsif trail_pct
                 FastKind::StartsWith
               else
                 FastKind::Exact
               end
        {kind, needle_bytes}
      end
    end

    # Formats this pattern predicate as `(expr [NOT] LIKE|ILIKE pattern)`.
    def to_s(io : IO) : Nil
      op = @case_insensitive ? "ILIKE" : "LIKE"
      io << '(' << @expr << (@negated ? " NOT " : " ") << op << ' ' << @pattern << ')'
    end

    # Translates a SQL `LIKE`/`ILIKE` `pattern` with optional `escape` character
    # into an anchored `Regex`.
    def self.compile_like_regex(pattern : String, case_insensitive : Bool, escape : Char? = '\\') : Regex
      sb = String::Builder.new
      sb << "\\A"
      chars = pattern.chars
      i = 0
      while i < chars.size
        ch = chars[i]
        if escape && ch == escape && i + 1 < chars.size
          sb << Regex.escape(chars[i + 1].to_s)
          i += 2
        elsif ch == '%'
          sb << ".*"
          i += 1
        elsif ch == '_'
          sb << '.'
          i += 1
        else
          sb << Regex.escape(ch.to_s)
          i += 1
        end
      end
      sb << "\\z"
      opts = Regex::Options::MULTILINE
      opts |= Regex::Options::IGNORE_CASE if case_insensitive
      Regex.new(sb.to_s, opts)
    end
  end

  # Physical `expr [NOT] IN (e1, e2, ...)` expression preserving SQL three-valued NULL semantics.
  #
  # Prebuilds hash/view lookup sets when all list elements are `PhysicalLiteral`s
  # for constant-time membership testing and fused filter evaluation.
  #
  # ```
  # col = QueryFlow::PhysicalColumn.new("status", 0, Arrow::DataType.int64, false)
  # list = [1_i64, 2_i64].map { |v| QueryFlow::PhysicalLiteral.new(QueryFlow::ScalarValue.from(v)).as(QueryFlow::PhysicalExpr) }
  # expr = QueryFlow::PhysicalInList.new(col, list)
  # ```
  class PhysicalInList < PhysicalExpr
    # Left-hand expression tested for membership in `@list`.
    getter expr : PhysicalExpr

    # Candidate expressions inside the `IN (...)` list.
    getter list : Array(PhysicalExpr)

    # `true` for `NOT IN`, `false` for `IN`.
    getter? negated : Bool

    # Whether the predicate can produce SQL `NULL` values.
    getter? nullable : Bool

    @const_set_i64 : Set(Int64)? = nil
    @const_set_f64 : Set(Float64)? = nil
    @const_view_set : ViewInSet? = nil
    @const_set_bool : Set(Bool)? = nil
    @const_has_null : Bool = false

    # Creates an `IN` / `NOT IN` physical expression and precomputes constant
    # membership tables when all items in `list` are literals.
    def initialize(
      @expr : PhysicalExpr,
      @list : Array(PhysicalExpr),
      @negated : Bool = false,
      @nullable : Bool = true,
    )
      if @list.all?(&.is_a?(PhysicalLiteral))
        dt = @expr.data_type
        if dt.kind.int8? || dt.kind.int16? || dt.kind.int32? || dt.kind.int64? ||
           dt.kind.uint8? || dt.kind.uint16? || dt.kind.uint32? || dt.kind.uint64? ||
           dt.kind.timestamp? || dt.kind.duration? || dt.kind.date32?
          s = Set(Int64).new
          @list.each do |e|
            sv = e.as(PhysicalLiteral).value
            if sv.null?
              @const_has_null = true
            elsif iv = extract_i64(sv)
              s << iv
            end
          end
          @const_set_i64 = s
        elsif dt.float?
          s = Set(Float64).new
          @list.each do |e|
            sv = e.as(PhysicalLiteral).value
            if sv.null?
              @const_has_null = true
            elsif fv = extract_f64(sv)
              s << fv
            end
          end
          @const_set_f64 = s
        elsif dt.string?
          lits = Array(Bytes).new(@list.size)
          @list.each do |e|
            sv = e.as(PhysicalLiteral).value
            if sv.null?
              @const_has_null = true
            elsif sv.value.is_a?(String)
              lits << sv.value.as(String).to_slice
            end
          end
          @const_view_set = ViewInSet.new(lits)
        elsif dt.kind.binary_view?
          lits = Array(Bytes).new(@list.size)
          @list.each do |e|
            sv = e.as(PhysicalLiteral).value
            if sv.null?
              @const_has_null = true
            elsif sv.value.is_a?(Bytes)
              lits << sv.value.as(Bytes)
            end
          end
          @const_view_set = ViewInSet.new(lits)
        elsif dt.boolean?
          s = Set(Bool).new
          @list.each do |e|
            sv = e.as(PhysicalLiteral).value
            if sv.null?
              @const_has_null = true
            elsif sv.value.is_a?(Bool)
              s << sv.value.as(Bool)
            end
          end
          @const_set_bool = s
        end
      end
    end

    # Returns `Arrow::DataType.boolean`.
    def data_type : Arrow::DataType
      Arrow::DataType.boolean
    end

    # Fused filter evaluation producing matching logical row indices directly
    # for constant `IN` / `NOT IN` lists over view and integer columns.
    def eval_filter_indices(
      batch : Arrow::RecordBatch,
      max_matches : Int32? = nil,
      pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    ) : Arrow::SelectionVector?
      len = batch.row_count
      cap = max_matches ? Math.min(len, max_matches) : len
      if len == 0 || cap <= 0
        return Arrow::SelectionVector.new(Arrow::AlignedBuffer.allocate(0, pool: pool, zero: false), 0)
      end

      if @list.empty?
        unless @negated
          return Arrow::SelectionVector.new(Arrow::AlignedBuffer.allocate(0, pool: pool, zero: false), 0)
        end
        buf = Arrow::AlignedBuffer.allocate(cap.to_i64 * sizeof(UInt32), pool: pool, zero: false)
        ptr = buf.as_ptr(UInt32)
        i = 0
        while i < cap
          ptr[i] = i.to_u32
          i += 1
        end
        return Arrow::SelectionVector.new(buf, cap)
      end

      if vs = @const_view_set
        # SQL 3VL: `x NOT IN (..., NULL)` never evaluates to true!
        if @negated && @const_has_null
          return Arrow::SelectionVector.new(Arrow::AlignedBuffer.allocate(0, pool: pool, zero: false), 0)
        end
        if col_expr = @expr.as?(PhysicalColumn)
          raw_col = batch[col_expr.index]
          if raw_col.is_a?(Arrow::Utf8ViewArray) || raw_col.is_a?(Arrow::BinaryViewArray)
            return scan_view_in_indices(raw_col, vs, len, cap, batch.selection, pool)
          end
        end
      elsif si = @const_set_i64
        if @negated && @const_has_null
          return Arrow::SelectionVector.new(Arrow::AlignedBuffer.allocate(0, pool: pool, zero: false), 0)
        end
        if col_expr = @expr.as?(PhysicalColumn)
          raw_col = batch[col_expr.index]
          if raw_col.is_a?(Arrow::Int8Array) || raw_col.is_a?(Arrow::Int16Array) ||
             raw_col.is_a?(Arrow::Int32Array) || raw_col.is_a?(Arrow::Int64Array) ||
             raw_col.is_a?(Arrow::UInt8Array) || raw_col.is_a?(Arrow::UInt16Array) ||
             raw_col.is_a?(Arrow::UInt32Array) || raw_col.is_a?(Arrow::UInt64Array)
            return scan_i64_in_indices(raw_col, si, len, cap, batch.selection, pool)
          end
        end
      end

      nil
    end

    # Evaluates `expr [NOT] IN (...)` over `batch` into an `Arrow::BooleanArray`,
    # honoring SQL three-valued NULL logic.
    def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      len = batch.row_count
      if @list.empty?
        bm = Arrow::ValidityBitmap.new_filled(len, @negated, pool: pool)
        return Arrow::BooleanArray.new(bm, nil, len)
      end

      raw = @expr.evaluate(batch, pool)
      begin
        dense = QueryFlow.materialize_if_constant(raw, pool)
        begin
          if @const_set_i64 || @const_set_f64 || @const_view_set || @const_set_bool
            return eval_const_set(dense, len, pool)
          end
          eval_dynamic_list(dense, batch, len, pool)
        ensure
          dense.release unless dense.same?(raw)
        end
      ensure
        raw.release
      end
    end

    # Formats this membership predicate as `(expr [NOT] IN (e1, e2, ...))`.
    def to_s(io : IO) : Nil
      io << '(' << @expr << (@negated ? " NOT IN (" : " IN (") << @list.map(&.to_s).join(", ") << "))"
    end

    # Scans a `Utf8ViewArray` or `BinaryViewArray` against `vs` directly into a `SelectionVector`.
    private def scan_view_in_indices(
      col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray,
      vs : ViewInSet,
      len : Int32,
      cap : Int32,
      sel : Arrow::SelectionVector?,
      pool : Arrow::MemoryPool,
    ) : Arrow::SelectionVector
      buf = Arrow::AlignedBuffer.allocate(cap.to_i64 * sizeof(UInt32), pool: pool, zero: false)
      out_ptr = buf.as_ptr(UInt32)
      valid = col.validity
      has_nulls = !valid.nil? && !valid.all_valid?
      has_sel = !sel.nil?
      sel_ptr = sel ? sel.indices_ptr : Pointer(UInt32).null
      has_limit = cap < len
      neg = @negated
      count = 0

      {% unless flag?(:big_endian) %}
        if !has_sel && !has_nulls && vs.small? && vs.all_inline? && !vs.empty?
          u64_ptr = col.views_ptr.as(Pointer(UInt64))
          h_ptr = vs.headers.to_unsafe
          t_ptr = vs.tails.to_unsafe
          n = vs.headers.size
          if n <= 4
            h0 = h_ptr[0]; t0 = t_ptr[0]
            h1 = n > 1 ? h_ptr[1] : h0; t1 = n > 1 ? t_ptr[1] : t0
            h2 = n > 2 ? h_ptr[2] : h0; t2 = n > 2 ? t_ptr[2] : t0
            h3 = n > 3 ? h_ptr[3] : h0; t3 = n > 3 ? t_ptr[3] : t0
            i = 0
            while i < len
              idx = i << 1
              hdr = u64_ptr[idx]
              tail = u64_ptr[idx | 1]
              hit = (((hdr ^ h0) | (tail ^ t0)) == 0_u64) |
                    (((hdr ^ h1) | (tail ^ t1)) == 0_u64) |
                    (((hdr ^ h2) | (tail ^ t2)) == 0_u64) |
                    (((hdr ^ h3) | (tail ^ t3)) == 0_u64)
              out_ptr[count] = i.to_u32
              count += (neg ? !hit : hit) ? 1 : 0
              break if has_limit && count == cap
              i += 1
            end
            return Arrow::SelectionVector.new(buf, count)
          end
          i = 0
          while i < len
            idx = i << 1
            hdr = u64_ptr[idx]
            tail = u64_ptr[idx | 1]
            hit = false
            k = 0
            while k < n
              if ((hdr ^ h_ptr[k]) | (tail ^ t_ptr[k])) == 0_u64
                hit = true
                break
              end
              k += 1
            end
            out_ptr[count] = i.to_u32
            count += (neg ? !hit : hit) ? 1 : 0
            break if has_limit && count == cap
            i += 1
          end
          return Arrow::SelectionVector.new(buf, count)
        end
      {% end %}

      if !has_sel && !has_nulls
        i = 0
        while i < len
          matched = vs.includes_at?(col, i)
          matched = !matched if neg
          out_ptr[count] = i.to_u32
          count += matched ? 1 : 0
          break if has_limit && count == cap
          i += 1
        end
      else
        i = 0
        while i < len
          phys = has_sel ? sel_ptr[i].to_i32 : i
          if !has_nulls || valid.not_nil!.valid?(phys)
            matched = vs.includes_at?(col, phys)
            matched = !matched if neg
            out_ptr[count] = i.to_u32
            count += matched ? 1 : 0
            break if has_limit && count == cap
          end
          i += 1
        end
      end

      Arrow::SelectionVector.new(buf, count)
    end

    # Scans an integer column against constant `Int64` set `si` directly into a `SelectionVector`.
    private def scan_i64_in_indices(
      col : Arrow::ColumnArray,
      si : Set(Int64),
      len : Int32,
      cap : Int32,
      sel : Arrow::SelectionVector?,
      pool : Arrow::MemoryPool,
    ) : Arrow::SelectionVector
      buf = Arrow::AlignedBuffer.allocate(cap.to_i64 * sizeof(UInt32), pool: pool, zero: false)
      out_ptr = buf.as_ptr(UInt32)
      valid = col.validity
      has_nulls = !valid.nil? && !valid.all_valid?
      has_sel = !sel.nil?
      sel_ptr = sel ? sel.indices_ptr : Pointer(UInt32).null
      has_limit = cap < len
      neg = @negated
      count = 0

      i = 0
      while i < len
        phys = has_sel ? sel_ptr[i].to_i32 : i
        if !has_nulls || valid.not_nil!.valid?(phys)
          matched = si.includes?(read_col_i64(col, phys))
          matched = !matched if neg
          out_ptr[count] = i.to_u32
          count += matched ? 1 : 0
          break if has_limit && count == cap
        end
        i += 1
      end

      Arrow::SelectionVector.new(buf, count)
    end

    # Evaluates membership against a precomputed constant literal set.
    private def eval_const_set(col : Arrow::ColumnArray, len : Int32, pool : Arrow::MemoryPool) : Arrow::BooleanArray
      if (vs = @const_view_set) && (col.is_a?(Arrow::Utf8ViewArray) || col.is_a?(Arrow::BinaryViewArray))
        return eval_const_view_set(col, vs, len, pool)
      end

      words = Arrow::ValidityBitmap.words_for_bits(len)
      val_buf = Arrow::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
      val_ptr = val_buf.data_ptr
      vb = Arrow::ValidityBitmapBuilder.new(len, pool: pool)

      begin
        len.times do |i|
          if col.null?(i)
            vb.append(false)
            next
          end
          found = if si = @const_set_i64
                    si.includes?(read_col_i64(col, i))
                  elsif sf = @const_set_f64
                    sf.includes?(read_col_f64(col, i))
                  elsif sb = @const_set_bool
                    sb.includes?(col.as(Arrow::BooleanArray).raw_value(i))
                  else
                    false
                  end

          if found
            res = !@negated
            val_ptr[i >> 3] |= (1_u8 << (i & 7)) if res
            vb.append(true)
          elsif @const_has_null
            vb.append(false)
          else
            res = @negated
            val_ptr[i >> 3] |= (1_u8 << (i & 7)) if res
            vb.append(true)
          end
        end
        Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), vb.finish, len)
      rescue ex
        val_buf.release
        vb.release
        raise ex
      end
    end

    # Evaluates constant `ViewInSet` membership into a 64-row packed `Arrow::BooleanArray`.
    private def eval_const_view_set(
      col : Arrow::Utf8ViewArray | Arrow::BinaryViewArray,
      vs : ViewInSet,
      len : Int32,
      pool : Arrow::MemoryPool,
    ) : Arrow::BooleanArray
      words = Arrow::ValidityBitmap.words_for_bits(len)
      valid = col.validity
      has_nulls = !valid.nil? && !valid.all_valid?

      if !@const_has_null
        # Fast 64-row packed UInt64 bitmask with zero ValidityBitmapBuilder overhead!
        val_buf = Arrow::AlignedBuffer.allocate(words.to_i64 * 8, pool: pool, zero: false)
        out_words = val_buf.as_ptr(UInt64)
        full_words = len >> 6
        rem = len & 63
        neg = @negated

        {% unless flag?(:big_endian) %}
          if vs.small? && vs.all_inline? && !vs.empty?
            u64_ptr = col.views_ptr.as(Pointer(UInt64))
            h_ptr = vs.headers.to_unsafe
            t_ptr = vs.tails.to_unsafe
            n = vs.headers.size

            if n <= 4
              h0 = h_ptr[0]; t0 = t_ptr[0]
              h1 = n > 1 ? h_ptr[1] : h0; t1 = n > 1 ? t_ptr[1] : t0
              h2 = n > 2 ? h_ptr[2] : h0; t2 = n > 2 ? t_ptr[2] : t0
              h3 = n > 3 ? h_ptr[3] : h0; t3 = n > 3 ? t_ptr[3] : t0

              w = 0
              while w < full_words
                base = w << 6
                word = 0_u64
                b = 0
                while b < 64
                  idx = (base + b) << 1
                  hdr = u64_ptr[idx]
                  tail = u64_ptr[idx | 1]
                  hit = (((hdr ^ h0) | (tail ^ t0)) == 0_u64) |
                        (((hdr ^ h1) | (tail ^ t1)) == 0_u64) |
                        (((hdr ^ h2) | (tail ^ t2)) == 0_u64) |
                        (((hdr ^ h3) | (tail ^ t3)) == 0_u64)
                  word |= (hit ? (1_u64 << b) : 0_u64)
                  b += 1
                end
                out_words[w] = neg ? ~word : word
                w += 1
              end
              if rem > 0
                base = full_words << 6
                word = 0_u64
                b = 0
                while b < rem
                  idx = (base + b) << 1
                  hdr = u64_ptr[idx]
                  tail = u64_ptr[idx | 1]
                  hit = (((hdr ^ h0) | (tail ^ t0)) == 0_u64) |
                        (((hdr ^ h1) | (tail ^ t1)) == 0_u64) |
                        (((hdr ^ h2) | (tail ^ t2)) == 0_u64) |
                        (((hdr ^ h3) | (tail ^ t3)) == 0_u64)
                  word |= (hit ? (1_u64 << b) : 0_u64)
                  b += 1
                end
                out_words[full_words] = neg ? ((~word) & ((1_u64 << rem) - 1_u64)) : word
              end
              return Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), valid.try(&.retain), len)
            end

            w = 0
            while w < full_words
              base = w << 6
              word = 0_u64
              b = 0
              while b < 64
                idx = (base + b) << 1
                hdr = u64_ptr[idx]
                tail = u64_ptr[idx | 1]
                hit = false
                k = 0
                while k < n
                  if ((hdr ^ h_ptr[k]) | (tail ^ t_ptr[k])) == 0_u64
                    hit = true
                    break
                  end
                  k += 1
                end
                word |= (1_u64 << b) if hit
                b += 1
              end
              out_words[w] = neg ? ~word : word
              w += 1
            end
            if rem > 0
              base = full_words << 6
              word = 0_u64
              b = 0
              while b < rem
                idx = (base + b) << 1
                hdr = u64_ptr[idx]
                tail = u64_ptr[idx | 1]
                hit = false
                k = 0
                while k < n
                  if ((hdr ^ h_ptr[k]) | (tail ^ t_ptr[k])) == 0_u64
                    hit = true
                    break
                  end
                  k += 1
                end
                word |= (1_u64 << b) if hit
                b += 1
              end
              out_words[full_words] = neg ? ((~word) & ((1_u64 << rem) - 1_u64)) : word
            end
            return Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), valid.try(&.retain), len)
          end
        {% end %}

        w = 0
        while w < full_words
          base = w << 6
          word = 0_u64
          b = 0
          while b < 64
            row = base + b
            if (!has_nulls || valid.not_nil!.valid?(row)) && vs.includes_at?(col, row)
              word |= (1_u64 << b)
            end
            b += 1
          end
          out_words[w] = neg ? ~word : word
          w += 1
        end
        if rem > 0
          base = full_words << 6
          word = 0_u64
          b = 0
          while b < rem
            row = base + b
            if (!has_nulls || valid.not_nil!.valid?(row)) && vs.includes_at?(col, row)
              word |= (1_u64 << b)
            end
            b += 1
          end
          out_words[full_words] = neg ? ((~word) & ((1_u64 << rem) - 1_u64)) : word
        end
        return Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), valid.try(&.retain), len)
      end

      # Three-valued NULL semantics when the IN list itself contains NULL
      val_buf = Arrow::AlignedBuffer.allocate(words.to_i64 * 8, pool: pool, zero: true)
      val_ptr = val_buf.data_ptr
      vb = Arrow::ValidityBitmapBuilder.new(len, pool: pool)
      begin
        i = 0
        while i < len
          if has_nulls && valid.not_nil!.null?(i)
            vb.append(false)
          elsif vs.includes_at?(col, i)
            val_ptr[i >> 3] |= (1_u8 << (i & 7)) unless @negated
            vb.append(true)
          else
            vb.append(false)
          end
          i += 1
        end
        Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), vb.finish, len)
      rescue ex
        val_buf.release
        vb.release
        raise ex
      end
    end

    # Evaluates `IN` / `NOT IN` when the candidate list contains non-literal expressions.
    private def eval_dynamic_list(col : Arrow::ColumnArray, batch : Arrow::RecordBatch, len : Int32, pool : Arrow::MemoryPool) : Arrow::BooleanArray
      list_cols = Array(Arrow::ColumnArray).new(@list.size)
      begin
        @list.each do |e|
          r = e.evaluate(batch, pool)
          d = QueryFlow.materialize_if_constant(r, pool)
          r.release unless d.same?(r)
          list_cols << d
        end

        words = Arrow::ValidityBitmap.words_for_bits(len)
        val_buf = Arrow::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
        val_ptr = val_buf.data_ptr
        vb = Arrow::ValidityBitmapBuilder.new(len, pool: pool)

        begin
          len.times do |i|
            if col.null?(i)
              vb.append(false)
              next
            end
            found = false
            saw_null = false
            list_cols.each do |lc|
              if lc.null?(i)
                saw_null = true
              elsif cells_equal?(col, i, lc, i)
                found = true
                break
              end
            end

            if found
              res = !@negated
              val_ptr[i >> 3] |= (1_u8 << (i & 7)) if res
              vb.append(true)
            elsif saw_null
              vb.append(false)
            else
              res = @negated
              val_ptr[i >> 3] |= (1_u8 << (i & 7)) if res
              vb.append(true)
            end
          end
          Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), vb.finish, len)
        rescue ex
          val_buf.release
          vb.release
          raise ex
        end
      ensure
        list_cols.each(&.release)
      end
    end

    # Compares cell `ra` of `a` with cell `rb` of `b` for equality.
    private def cells_equal?(a : Arrow::ColumnArray, ra : Int32, b : Arrow::ColumnArray, rb : Int32) : Bool
      case a
      when Arrow::Utf8ViewArray
        a.raw_bytes(ra) == b.as(Arrow::Utf8ViewArray).raw_bytes(rb)
      when Arrow::BinaryViewArray
        a.raw_bytes(ra) == b.as(Arrow::BinaryViewArray).raw_bytes(rb)
      when Arrow::BooleanArray
        a.raw_value(ra) == b.as(Arrow::BooleanArray).raw_value(rb)
      when Arrow::Float64Array, Arrow::Float32Array
        read_col_f64(a, ra) == read_col_f64(b, rb)
      else
        read_col_i64(a, ra) == read_col_i64(b, rb)
      end
    end

    # Reads an integer value at `row` from `col` widened to `Int64`.
    private def read_col_i64(col : Arrow::ColumnArray, row : Int32) : Int64
      case col
      when Arrow::Int8Array   then col.raw_value(row).to_i64
      when Arrow::Int16Array  then col.raw_value(row).to_i64
      when Arrow::Int32Array  then col.raw_value(row).to_i64
      when Arrow::Int64Array  then col.raw_value(row)
      when Arrow::UInt8Array  then col.raw_value(row).to_i64
      when Arrow::UInt16Array then col.raw_value(row).to_i64
      when Arrow::UInt32Array then col.raw_value(row).to_i64
      when Arrow::UInt64Array then col.raw_value(row).to_i64!
      else                         raise TypeError.new("Cannot read Int64 from #{col.class}")
      end
    end

    # Reads a numeric value at `row` from `col` widened to `Float64`.
    private def read_col_f64(col : Arrow::ColumnArray, row : Int32) : Float64
      case col
      when Arrow::Float64Array then col.raw_value(row)
      when Arrow::Float32Array then col.raw_value(row).to_f64
      else                          read_col_i64(col, row).to_f64
      end
    end

    # Extracts an `Int64` from an integer `ScalarValue`, or returns `nil`.
    private def extract_i64(sv : ScalarValue) : Int64?
      case v = sv.value
      when Int8   then v.to_i64
      when Int16  then v.to_i64
      when Int32  then v.to_i64
      when Int64  then v
      when UInt8  then v.to_i64
      when UInt16 then v.to_i64
      when UInt32 then v.to_i64
      when UInt64 then v.to_i64!
      else             nil
      end
    end

    # Extracts a `Float64` from a numeric `ScalarValue`, or returns `nil`.
    private def extract_f64(sv : ScalarValue) : Float64?
      case v = sv.value
      when Float64 then v
      when Float32 then v.to_f64
      else              extract_i64(sv).try(&.to_f64)
      end
    end
  end

  # Physical extended binary expression (`%`, `||`, `&`, `|`, `^`, `<<`, `>>`,
  # `IS DISTINCT FROM`, `IS NOT DISTINCT FROM`).
  class PhysicalExtendedBinary < PhysicalExpr
    # Left-hand operand expression.
    getter left : PhysicalExpr

    # Extended binary operator to apply.
    getter op : ExtendedBinaryOp

    # Right-hand operand expression.
    getter right : PhysicalExpr

    # Resulting Arrow `DataType`.
    getter data_type : Arrow::DataType

    # Whether evaluation may produce SQL `NULL` values.
    getter? nullable : Bool

    # Creates an extended binary physical expression.
    def initialize(
      @left : PhysicalExpr,
      @op : ExtendedBinaryOp,
      @right : PhysicalExpr,
      @data_type : Arrow::DataType,
      @nullable : Bool,
    )
    end

    # Evaluates the extended binary operator over `batch`.
    def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      l_raw = @left.evaluate(batch, pool)
      begin
        r_raw = @right.evaluate(batch, pool)
        begin
          if @op.is_distinct_from?
            return Arrow::Kernels.is_distinct_from(l_raw, r_raw, pool)
          elsif @op.is_not_distinct_from?
            return Arrow::Kernels.is_not_distinct_from(l_raw, r_raw, pool)
          end

          l = QueryFlow.materialize_if_constant(l_raw, pool)
          begin
            r = QueryFlow.materialize_if_constant(r_raw, pool)
            begin
              eval_op(l, r, pool)
            ensure
              r.release unless r.same?(r_raw)
            end
          ensure
            l.release unless l.same?(l_raw)
          end
        ensure
          r_raw.release
        end
      ensure
        l_raw.release
      end
    end

    # Formats this extended binary expression as `(left op right)`.
    def to_s(io : IO) : Nil
      io << '(' << @left << ' ' << @op.symbol << ' ' << @right << ')'
    end

    # Dispatches `@op` over materialized operand arrays `l` and `r`.
    private def eval_op(l : Arrow::ColumnArray, r : Arrow::ColumnArray, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      if l.is_a?(Arrow::NullColumnArray) || r.is_a?(Arrow::NullColumnArray)
        return ScalarValue.null(@data_type).to_array(l.length, pool)
      end

      case @op
      when .concat?
        if l.is_a?(Arrow::ListArray) && r.is_a?(Arrow::ListArray)
          return eval_list_concat(l, r, pool)
        end
        eval_string_concat(l, r, pool)
      when .mod?
        eval_mod(l, r, pool)
      when .bit_and?, .bit_or?, .bit_xor?, .shift_left?, .shift_right?
        eval_bitwise(l, r, pool)
      else
        raise UnsupportedError.new("Unsupported extended binary op #{@op}")
      end
    end

    # Concatenates corresponding UTF-8 strings from `l` and `r` (`l || r`), propagating nulls.
    private def eval_string_concat(l : Arrow::ColumnArray, r : Arrow::ColumnArray, pool : Arrow::MemoryPool) : Arrow::Utf8ViewArray
      len = l.length
      la = l.as(Arrow::Utf8ViewArray)
      ra = r.as(Arrow::Utf8ViewArray)
      builder = Arrow::Utf8ViewArrayBuilder.new(len, pool: pool)
      begin
        len.times do |i|
          if la.null?(i) || ra.null?(i)
            builder.append_null
          else
            lb = la.raw_bytes(i)
            rb = ra.raw_bytes(i)
            combined = Bytes.new(lb.size + rb.size)
            lb.copy_to(combined.to_unsafe, lb.size) if lb.size > 0
            rb.copy_to(combined.to_unsafe + lb.size, rb.size) if rb.size > 0
            builder.append_bytes(combined)
          end
        end
        builder.finish
      rescue ex
        builder.release
        raise ex
      end
    end

    # Concatenates corresponding list elements from `l` and `r` (`l || r`), propagating nulls.
    private def eval_list_concat(l : Arrow::ListArray, r : Arrow::ListArray, pool : Arrow::MemoryPool) : Arrow::ListArray
      len = l.length
      list_builder = Arrow::ListArrayBuilder.new(len, pool: pool)
      parts = [] of Arrow::ColumnArray
      begin
        len.times do |i|
          if l.null?(i) || r.null?(i)
            list_builder.append_null
          else
            ls, le = l.value_range(i)
            rs, re = r.value_range(i)
            parts << l.values.slice(ls, le - ls) if le > ls
            parts << r.values.slice(rs, re - rs) if re > rs
            list_builder.append_list((le - ls) + (re - rs))
          end
        end
        child = if parts.empty?
                  ScalarValue.null(@data_type.list_element_type).to_array(0, pool)
                else
                  Arrow::Kernels.concat_arrays(parts, pool)
                end
        begin
          list_builder.finish(child, @data_type)
        rescue ex
          child.release
          raise ex
        end
      rescue ex
        list_builder.release
        raise ex
      ensure
        parts.each(&.release)
      end
    end

    # Evaluates element-wise remainder (`%`) over numeric arrays `l` and `r`.
    private def eval_mod(l : Arrow::ColumnArray, r : Arrow::ColumnArray, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      case l
      when Arrow::Int8Array    then Arrow::Kernels.rem(l, r.as(Arrow::Int8Array), pool)
      when Arrow::Int16Array   then Arrow::Kernels.rem(l, r.as(Arrow::Int16Array), pool)
      when Arrow::Int32Array   then Arrow::Kernels.rem(l, r.as(Arrow::Int32Array), pool)
      when Arrow::Int64Array   then Arrow::Kernels.rem(l, r.as(Arrow::Int64Array), pool)
      when Arrow::UInt8Array   then Arrow::Kernels.rem(l, r.as(Arrow::UInt8Array), pool)
      when Arrow::UInt16Array  then Arrow::Kernels.rem(l, r.as(Arrow::UInt16Array), pool)
      when Arrow::UInt32Array  then Arrow::Kernels.rem(l, r.as(Arrow::UInt32Array), pool)
      when Arrow::UInt64Array  then Arrow::Kernels.rem(l, r.as(Arrow::UInt64Array), pool)
      when Arrow::Float32Array then Arrow::Kernels.rem(l, r.as(Arrow::Float32Array), pool)
      when Arrow::Float64Array then Arrow::Kernels.rem(l, r.as(Arrow::Float64Array), pool)
      else
        raise UnsupportedError.new("Modulo % not supported for #{l.data_type}")
      end
    end

    # Dispatches bitwise AND, OR, XOR, and bit-shift operations over integer arrays.
    private def eval_bitwise(l : Arrow::ColumnArray, r : Arrow::ColumnArray, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      case l
      when Arrow::Int8Array   then dispatch_bitwise(l, r.as(Arrow::Int8Array), pool)
      when Arrow::Int16Array  then dispatch_bitwise(l, r.as(Arrow::Int16Array), pool)
      when Arrow::Int32Array  then dispatch_bitwise(l, r.as(Arrow::Int32Array), pool)
      when Arrow::Int64Array  then dispatch_bitwise(l, r.as(Arrow::Int64Array), pool)
      when Arrow::UInt8Array  then dispatch_bitwise(l, r.as(Arrow::UInt8Array), pool)
      when Arrow::UInt16Array then dispatch_bitwise(l, r.as(Arrow::UInt16Array), pool)
      when Arrow::UInt32Array then dispatch_bitwise(l, r.as(Arrow::UInt32Array), pool)
      when Arrow::UInt64Array then dispatch_bitwise(l, r.as(Arrow::UInt64Array), pool)
      else
        raise UnsupportedError.new("Bitwise op #{@op.symbol} not supported for #{l.data_type}")
      end
    end

    # Invokes the matching `Arrow::Kernels` bitwise kernel on primitive integer arrays `l` and `r`.
    private def dispatch_bitwise(
      l : Arrow::PrimitiveArray(T),
      r : Arrow::PrimitiveArray(T),
      pool : Arrow::MemoryPool,
    ) : Arrow::PrimitiveArray(T) forall T
      case @op
      when .bit_and?     then Arrow::Kernels.bit_and(l, r, pool)
      when .bit_or?      then Arrow::Kernels.bit_or(l, r, pool)
      when .bit_xor?     then Arrow::Kernels.bit_xor(l, r, pool)
      when .shift_left?  then Arrow::Kernels.shl(l, r, pool)
      when .shift_right? then Arrow::Kernels.shr(l, r, pool)
      else                    raise UnsupportedError.new("Not a bitwise op: #{@op}")
      end
    end
  end

  # Physical `IS [NOT] TRUE` / `IS [NOT] FALSE` (never returns NULL).
  class PhysicalIsBool < PhysicalExpr
    # Boolean expression being tested.
    getter expr : PhysicalExpr

    # Expected boolean truth value (`true` for `IS TRUE`, `false` for `IS FALSE`).
    getter? expected : Bool

    # `true` for `IS NOT TRUE` / `IS NOT FALSE`.
    getter? negated : Bool

    # Creates an `IS [NOT] TRUE/FALSE` expression over `expr`.
    def initialize(@expr : PhysicalExpr, @expected : Bool, @negated : Bool = false)
    end

    # Returns `Arrow::DataType.boolean`.
    def data_type : Arrow::DataType
      Arrow::DataType.boolean
    end

    # Always returns `false` because `IS [NOT] TRUE/FALSE` never yields SQL `NULL`.
    def nullable? : Bool
      false
    end

    # Evaluates `@expr` and returns a non-null `Arrow::BooleanArray` testing whether
    # each row equals `@expected` (or does not when `@negated` is `true`).
    def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      raw = @expr.evaluate(batch, pool)
      begin
        len = raw.length
        if raw.is_a?(Arrow::NullColumnArray)
          # NULL IS TRUE => false; NULL IS NOT TRUE => true
          bm = Arrow::ValidityBitmap.new_filled(len, @negated, pool: pool)
          return Arrow::BooleanArray.new(bm, nil, len)
        end
        dense = QueryFlow.materialize_if_constant(raw, pool)
        begin
          barr = dense.as(Arrow::BooleanArray)
          words = Arrow::ValidityBitmap.words_for_bits(len)
          val_buf = Arrow::AlignedBuffer.allocate(words.to_i64 * 8, pool: pool, zero: true)
          val_ptr = val_buf.data_ptr
          len.times do |i|
            matched = if barr.null?(i)
                        false
                      else
                        barr.raw_value(i) == @expected
                      end
            res = @negated ? !matched : matched
            val_ptr[i >> 3] |= (1_u8 << (i & 7)) if res
          end
          Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, len), nil, len)
        ensure
          dense.release unless dense.same?(raw)
        end
      ensure
        raw.release
      end
    end

    # Formats this boolean test as `(expr IS [NOT] TRUE|FALSE)`.
    def to_s(io : IO) : Nil
      io << '(' << @expr << (@negated ? " IS NOT " : " IS ") << (@expected ? "TRUE" : "FALSE") << ')'
    end
  end

  # Physical `ARRAY[e1, e2, ...]` constructor building a `ListArray`.
  class PhysicalArrayLiteral < PhysicalExpr
    # Compiled element expressions concatenated row-wise into each output list.
    getter elements : Array(PhysicalExpr)

    # Target `Arrow::DataType.list(...)` output type.
    getter data_type : Arrow::DataType

    # Creates a physical array literal expression producing `data_type`.
    def initialize(@elements : Array(PhysicalExpr), @data_type : Arrow::DataType)
    end

    # Always returns `false` (individual list elements may be null, but the array itself is not).
    def nullable? : Bool
      false
    end

    # Evaluates each element expression and interleaves them row-wise into an `Arrow::ListArray`.
    def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      row_count = batch.row_count
      elem_type = @data_type.list_element_type
      k = @elements.size
      if k == 0
        list_builder = Arrow::ListArrayBuilder.new(row_count, pool: pool)
        begin
          row_count.times { list_builder.append_list(0) }
          child = ScalarValue.null(elem_type).to_array(0, pool)
          begin
            return list_builder.finish(child, @data_type)
          rescue ex
            child.release
            raise ex
          end
        rescue ex
          list_builder.release
          raise ex
        end
      end

      eval_cols = Array(Arrow::ColumnArray).new(k)
      begin
        @elements.each do |e|
          raw = e.evaluate(batch, pool)
          dense = QueryFlow.materialize_if_constant(raw, pool)
          raw.release unless dense.same?(raw)
          eval_cols << dense
        end

        # Interleave row-by-row: for each row r, append element columns 0...k at row r
        # Using concat_arrays of per-element columns + single SelectionVector gather!
        total = row_count * k
        concat_all = Arrow::Kernels.concat_arrays(eval_cols, pool)
        begin
          indices = Array(UInt32).new(total)
          row_count.times do |r|
            k.times do |c|
              indices << (c * row_count + r).to_u32
            end
          end
          sel = Arrow::SelectionVector.from_indices(indices, pool: pool)
          begin
            flat_values = Arrow::Kernels.take(concat_all, sel, pool)
            list_builder = Arrow::ListArrayBuilder.new(row_count, pool: pool)
            begin
              row_count.times { list_builder.append_list(k) }
              list_builder.finish(flat_values, @data_type)
            rescue ex
              list_builder.release
              flat_values.release
              raise ex
            end
          ensure
            sel.release
          end
        ensure
          concat_all.release
        end
      ensure
        eval_cols.each(&.release)
      end
    end

    # Formats this array literal as `ARRAY[e1, e2, ...]`.
    def to_s(io : IO) : Nil
      io << "ARRAY[" << @elements.map(&.to_s).join(", ") << ']'
    end
  end

  # Physical 1-based subscript `expr[index]` on `ListArray` or `MapArray`.
  class PhysicalSubscript < PhysicalExpr
    # Source `ListArray` or `MapArray` expression.
    getter expr : PhysicalExpr

    # One-based integer index (for lists) or key expression (for maps).
    getter index : PhysicalExpr

    # Element or map-value Arrow `DataType`.
    getter data_type : Arrow::DataType

    # Creates a physical subscript expression.
    def initialize(@expr : PhysicalExpr, @index : PhysicalExpr, @data_type : Arrow::DataType)
    end

    # Always returns `true` because out-of-bounds indices or missing keys yield `NULL`.
    def nullable? : Bool
      true
    end

    # Evaluates `@expr` and `@index` and extracts the 1-based list element or matching map value.
    def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      row_count = batch.row_count
      src_raw = @expr.evaluate(batch, pool)
      begin
        idx_raw = @index.evaluate(batch, pool)
        begin
          src = QueryFlow.materialize_if_constant(src_raw, pool)
          begin
            idx = QueryFlow.materialize_if_constant(idx_raw, pool)
            begin
              case src
              when Arrow::ListArray
                eval_list_subscript(src, idx, row_count, pool)
              when Arrow::MapArray
                eval_map_subscript(src, idx, row_count, pool)
              else
                raise UnsupportedError.new("Subscript [] not supported for #{src.data_type}")
              end
            ensure
              idx.release unless idx.same?(idx_raw)
            end
          ensure
            src.release unless src.same?(src_raw)
          end
        ensure
          idx_raw.release
        end
      ensure
        src_raw.release
      end
    end

    # Formats this subscript expression as `expr[index]`.
    def to_s(io : IO) : Nil
      io << @expr << '[' << @index << ']'
    end

    # Extracts 1-based elements from `list_arr` using integer indices in `idx_arr`.
    private def eval_list_subscript(
      list_arr : Arrow::ListArray,
      idx_arr : Arrow::ColumnArray,
      row_count : Int32,
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray
      gather = Array(Int32).new(row_count, -1)
      row_count.times do |r|
        next if list_arr.null?(r) || idx_arr.null?(r)
        one_based = read_idx_i64(idx_arr, r)
        next if one_based < 1_i64
        s, e = list_arr.value_range(r)
        pos = s.to_i64 + (one_based - 1_i64)
        gather[r] = pos.to_i32 if pos < e.to_i64
      end
      Arrow::Kernels.take_nullable(list_arr.values, gather, pool)
    end

    # Looks up matching keys from `key_arr` inside each row of `map_arr`.
    private def eval_map_subscript(
      map_arr : Arrow::MapArray,
      key_arr : Arrow::ColumnArray,
      row_count : Int32,
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray
      keys_col = map_arr.keys
      vals_col = map_arr.values
      gather = Array(Int32).new(row_count, -1)
      row_count.times do |r|
        next if map_arr.null?(r) || key_arr.null?(r)
        s, e = map_arr.entry_range(r)
        k = s
        while k < e
          if !keys_col.null?(k) && key_equals?(keys_col, k, key_arr, r)
            gather[r] = k
            break
          end
          k += 1
        end
      end
      Arrow::Kernels.take_nullable(vals_col, gather, pool)
    end

    # Returns `true` if map key `a[ai]` equals lookup key `b[bi]`.
    private def key_equals?(a : Arrow::ColumnArray, ai : Int32, b : Arrow::ColumnArray, bi : Int32) : Bool
      case {a, b}
      when {Arrow::Utf8ViewArray, Arrow::Utf8ViewArray}
        a.raw_bytes(ai) == b.raw_bytes(bi)
      when {Arrow::Int64Array, Arrow::Int64Array}
        a.raw_value(ai) == b.raw_value(bi)
      when {Arrow::Int32Array, Arrow::Int32Array}
        a.raw_value(ai) == b.raw_value(bi)
      when {Arrow::Int32Array, Arrow::Int64Array}
        a.raw_value(ai).to_i64 == b.raw_value(bi)
      when {Arrow::Int64Array, Arrow::Int32Array}
        a.raw_value(ai) == b.raw_value(bi).to_i64
      else
        false
      end
    end

    # Reads an integer subscript index at `row` from `col` as `Int64`.
    private def read_idx_i64(col : Arrow::ColumnArray, row : Int32) : Int64
      case col
      when Arrow::Int64Array  then col.raw_value(row)
      when Arrow::Int32Array  then col.raw_value(row).to_i64
      when Arrow::Int16Array  then col.raw_value(row).to_i64
      when Arrow::Int8Array   then col.raw_value(row).to_i64
      when Arrow::UInt64Array then col.raw_value(row).to_i64!
      when Arrow::UInt32Array then col.raw_value(row).to_i64
      when Arrow::UInt16Array then col.raw_value(row).to_i64
      when Arrow::UInt8Array  then col.raw_value(row).to_i64
      else                         raise TypeError.new("Array subscript index must be integer, got #{col.data_type}")
      end
    end
  end

  # Physical struct field extraction `s.field` on a `StructArray`.
  class PhysicalGetField < PhysicalExpr
    # Source `StructArray` expression.
    getter expr : PhysicalExpr

    # Name of the extracted struct field.
    getter field_name : String

    # Zero-based child ordinal of the extracted field inside the `StructArray`.
    getter field_index : Int32

    # Arrow `DataType` of the extracted field.
    getter data_type : Arrow::DataType

    # Creates a physical struct field extraction expression.
    def initialize(
      @expr : PhysicalExpr,
      @field_name : String,
      @field_index : Int32,
      @data_type : Arrow::DataType,
    )
    end

    # Always returns `true` to account for struct-level or child-level nulls.
    def nullable? : Bool
      true
    end

    # Evaluates `@expr` as an `Arrow::StructArray` and returns child `@field_index`,
    # propagating struct-level nulls when present.
    def evaluate(batch : Arrow::RecordBatch, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      raw = @expr.evaluate(batch, pool)
      begin
        dense = QueryFlow.materialize_if_constant(raw, pool)
        begin
          st = dense.as(Arrow::StructArray)
          child = st.child(@field_index)
          if sv = st.validity
            # Propagate struct-level nulls onto the extracted field via take_nullable
            gather = Array(Int32).new(st.length) { |i| sv.valid?(i) ? i : -1 }
            Arrow::Kernels.take_nullable(child, gather, pool)
          else
            child.retain
          end
        ensure
          dense.release unless dense.same?(raw)
        end
      ensure
        raw.release
      end
    end

    # Formats this field access as `expr.field_name`.
    def to_s(io : IO) : Nil
      io << @expr << '.' << @field_name
    end
  end

  # Compiles a `LogicalExpr` into an index-bound `PhysicalExpr` against `schema`,
  # inserting automatic numeric coercions and folding literal casts at compile time.
  #
  # ```
  # schema = Arrow::Schema.new([Arrow::Field.new("a", Arrow::DataType.int32)])
  # phys = QueryFlow::PhysicalExprCompiler.compile(
  #   QueryFlow::Expr.col("a") > QueryFlow::Expr.lit(10_i64),
  #   schema,
  # )
  # phys.data_type # => Arrow::DataType.boolean
  # ```
  module PhysicalExprCompiler
    extend self

    # Compiles `expr` against `schema`, resolving column names to zero-based
    # indices, folding constant casts/null checks, and inserting type coercions.
    #
    # ```
    # schema = Arrow::Schema.new([Arrow::Field.new("score", Arrow::DataType.float64)])
    # phys = QueryFlow::PhysicalExprCompiler.compile(QueryFlow::Expr.col("score"), schema)
    # phys.as(QueryFlow::PhysicalColumn).index # => 0
    # ```
    def compile(expr : LogicalExpr, schema : Arrow::Schema) : PhysicalExpr
      case expr
      when AliasExpr
        compile(expr.expr, schema)
      when ColumnExpr
        idx = schema.index_of(expr.name)
        field = schema[idx]
        PhysicalColumn.new(field.name, idx, field.data_type, field.nullable?)
      when LiteralExpr
        PhysicalLiteral.new(expr.value)
      when NotExpr
        PhysicalNot.new(compile(expr.expr, schema))
      when IsNullExpr
        compiled = compile(expr.expr, schema)
        if compiled.is_a?(PhysicalLiteral)
          PhysicalLiteral.new(ScalarValue.from(expr.negated? ? !compiled.value.null? : compiled.value.null?))
        else
          PhysicalIsNull.new(compiled, expr.negated?)
        end
      when LikeExpr
        PhysicalLike.new(compile(expr.expr, schema), compile(expr.pattern, schema), expr.case_insensitive?, expr.negated?, expr.escape)
      when InListExpr
        compiled_val = compile(expr.expr, schema)
        compiled_list = expr.list.map do |item|
          c = compile(item, schema)
          if c.data_type != compiled_val.data_type && !c.data_type.kind.null? && !compiled_val.data_type.kind.null?
            target = TypeCoercion.common_type(compiled_val.data_type, c.data_type)
            c = coerce_operand(c, target) if c.data_type != target
          end
          c
        end
        PhysicalInList.new(compiled_val, compiled_list, expr.negated?, expr.nullable?(schema))
      when ScalarUdfExpr
        compiled_args = expr.args.map { |a| compile(a, schema) }
        dt = expr.udf.return_type_for_args(expr.args, schema)
        nullable = expr.udf.nullable?(compiled_args.map(&.nullable?))
        PhysicalScalarUdf.new(expr.udf, compiled_args, dt, nullable)
      when CaseExpr
        target = expr.data_type(schema)
        compiled_branches = Array({PhysicalExpr, PhysicalExpr}).new(expr.branches.size)
        expr.branches.each do |c, v|
          compiled_branches << {compile(c, schema).as(PhysicalExpr), coerce_operand(compile(v, schema), target).as(PhysicalExpr)}
        end
        compiled_else = expr.else_expr.try { |e| coerce_operand(compile(e, schema), target).as(PhysicalExpr) }
        PhysicalCase.new(compiled_branches, compiled_else, target, expr.nullable?(schema))
      when CastExpr
        compiled = compile(expr.expr, schema)
        if compiled.is_a?(PhysicalLiteral)
          if compiled.value.data_type.string? && !expr.target_type.string?
            PhysicalLiteral.new(PhysicalCast.cast_utf8_scalar(compiled.value, expr.target_type, expr.strict?))
          elsif expr.target_type.kind.utf8_view? && !compiled.value.null? &&
                (compiled.value.data_type.kind.date32? || compiled.value.data_type.kind.timestamp? || compiled.value.data_type.decimal128?)
            src_dt = compiled.value.data_type
            raw = compiled.value.value
            formatted = if src_dt.kind.date32? && raw.is_a?(Int32)
                          PhysicalCast.format_date32(raw)
                        elsif src_dt.kind.timestamp? && raw.is_a?(Int64)
                          PhysicalCast.format_timestamp(raw, src_dt.time_unit || Arrow::TimeUnit::Nanosecond)
                        elsif src_dt.decimal128? && raw.is_a?(Int128)
                          Arrow::Decimal128Array.format_i128(raw, src_dt.decimal_scale.to_i32)
                        else
                          nil
                        end
            if formatted
              PhysicalLiteral.new(ScalarValue.from(formatted))
            else
              PhysicalLiteral.new(compiled.value.cast_to(expr.target_type, expr.strict?))
            end
          else
            PhysicalLiteral.new(compiled.value.cast_to(expr.target_type, expr.strict?))
          end
        elsif compiled.data_type == expr.target_type
          compiled
        else
          PhysicalCast.new(compiled, expr.target_type, expr.strict?)
        end
      when IsBoolExpr
        PhysicalIsBool.new(compile(expr.expr, schema), expr.expected?, expr.negated?)
      when ArrayLiteralExpr
        out_dt = expr.data_type(schema)
        elem_dt = out_dt.list_element_type
        compiled_elems = expr.elements.map { |e| coerce_operand(compile(e, schema), elem_dt) }
        PhysicalArrayLiteral.new(compiled_elems, out_dt)
      when SubscriptExpr
        compiled_src = compile(expr.expr, schema)
        compiled_idx = compile(expr.index, schema)
        PhysicalSubscript.new(compiled_src, compiled_idx, expr.data_type(schema))
      when GetFieldExpr
        compiled_src = compile(expr.expr, schema)
        fields = compiled_src.data_type.struct_fields
        f_idx = fields.index { |name, _| name == expr.field_name } ||
                raise SchemaError.new("Struct field #{expr.field_name.inspect} not found in #{compiled_src.data_type}")
        PhysicalGetField.new(compiled_src, expr.field_name, f_idx, fields[f_idx][1])
      when ExtendedBinaryExpr
        left = compile(expr.left, schema)
        right = compile(expr.right, schema)
        case expr.op
        when .is_distinct_from?, .is_not_distinct_from?
          if left.data_type != right.data_type && !left.data_type.kind.null? && !right.data_type.kind.null?
            target = TypeCoercion.common_type(left.data_type, right.data_type)
            left = coerce_operand(left, target)
            right = coerce_operand(right, target)
          end
          PhysicalExtendedBinary.new(left, expr.op, right, Arrow::DataType.boolean, false)
        when .concat?
          if left.data_type.list? && right.data_type.list?
            out_dt = expr.data_type(schema)
            PhysicalExtendedBinary.new(left, expr.op, right, out_dt, left.nullable? || right.nullable?)
          else
            left = coerce_operand(left, Arrow::DataType.utf8_view) unless left.data_type.string? || left.data_type.kind.null?
            right = coerce_operand(right, Arrow::DataType.utf8_view) unless right.data_type.string? || right.data_type.kind.null?
            PhysicalExtendedBinary.new(left, expr.op, right, Arrow::DataType.utf8_view, left.nullable? || right.nullable?)
          end
        else
          if left.data_type != right.data_type && !left.data_type.kind.null? && !right.data_type.kind.null?
            target = TypeCoercion.common_type(left.data_type, right.data_type)
            left = coerce_operand(left, target)
            right = coerce_operand(right, target)
          end
          out_dt = expr.data_type(schema)
          PhysicalExtendedBinary.new(left, expr.op, right, out_dt, left.nullable? || right.nullable?)
        end
      when BinaryExpr
        left = compile(expr.left, schema)
        right = compile(expr.right, schema)

        is_temporal_interval = (expr.op.add? || expr.op.sub?) &&
                               (((left.data_type.kind.timestamp? || left.data_type.kind.date32?) && right.data_type.kind.interval?) ||
                                (expr.op.add? && left.data_type.kind.interval? && (right.data_type.kind.timestamp? || right.data_type.kind.date32?)))

        if !expr.op.logical? && !is_temporal_interval
          if left.data_type.kind.null? || right.data_type.kind.null?
            # Leave NullColumnArray operand uncast; PhysicalBinary propagates SQL NULL cleanly
          elsif expr.op.comparison? && left.data_type != right.data_type
            # Avoid widening a narrow integer column (e.g. UInt32/UInt8/Int32) with a per-row CAST
            # when comparing against an integer literal that fits losslessly in the column's type.
            if right.is_a?(PhysicalLiteral) && (narrow = try_narrow_int_literal(right.value, left.data_type))
              right = PhysicalLiteral.new(narrow)
            elsif left.is_a?(PhysicalLiteral) && (narrow = try_narrow_int_literal(left.value, right.data_type))
              left = PhysicalLiteral.new(narrow)
            else
              target = TypeCoercion.common_type(left.data_type, right.data_type)
              left = coerce_operand(left, target)
              right = coerce_operand(right, target)
            end
          elsif expr.op.div? && TypeCoercion.common_type(left.data_type, right.data_type).decimal128?
            # The kernel keeps the scale of its left operand, so widen that to the quotient's type.
            quotient = TypeCoercion.decimal_division_type(left.data_type, right.data_type)
            left = coerce_operand(left, quotient)
            right = coerce_operand(right, Arrow::DataType.decimal128(20, 0)) unless right.data_type.decimal128?
          elsif left.data_type != right.data_type
            if expr.op.mul? && left.data_type.decimal128? && right.data_type.decimal128?
              # Arrow::Kernels.mul multiplies Decimal128(p1, s1) * Decimal128(p2, s2) directly
              # producing Decimal128(min(38, p1+p2), s1+s2) without rescaling both to common_type!
            else
              target = TypeCoercion.common_type(left.data_type, right.data_type)
              left = coerce_operand(left, target)
              right = coerce_operand(right, target)
            end
          end
        end

        out_type = if expr.op.logical? || expr.op.comparison?
                     Arrow::DataType.boolean
                   else
                     expr.data_type(schema)
                   end
        PhysicalBinary.new(left, expr.op, right, out_type, left.nullable? || right.nullable?)
      else
        raise UnsupportedError.new("Cannot compile LogicalExpr #{expr.class}")
      end
    end

    # Wraps `operand` in a strict `PhysicalCast` to `target` (or folds literal casts
    # immediately) if `operand.data_type` differs from `target`.
    private def coerce_operand(operand : PhysicalExpr, target : Arrow::DataType) : PhysicalExpr
      return operand if operand.data_type == target

      if operand.is_a?(PhysicalLiteral)
        PhysicalLiteral.new(operand.value.cast_to(target, strict: true))
      else
        PhysicalCast.new(operand, target, strict: true)
      end
    end

    # Narrow an integer `ScalarValue` to `target` without loss if it fits in `target`'s exact range.
    private def try_narrow_int_literal(sv : ScalarValue, target : Arrow::DataType) : ScalarValue?
      return nil if sv.null?
      raw = sv.value
      i64 : Int64? = case raw
      when Int64  then raw
      when Int32  then raw.to_i64
      when Int16  then raw.to_i64
      when Int8   then raw.to_i64
      when UInt32 then raw.to_i64
      when UInt16 then raw.to_i64
      when UInt8  then raw.to_i64
      when UInt64 then raw <= Int64::MAX.to_u64 ? raw.to_i64 : nil
      else             nil
      end
      return nil unless i64

      case target.kind
      when .int8?   then (i64 >= Int8::MIN && i64 <= Int8::MAX) ? ScalarValue.from(i64.to_i8) : nil
      when .int16?  then (i64 >= Int16::MIN && i64 <= Int16::MAX) ? ScalarValue.from(i64.to_i16) : nil
      when .int32?  then (i64 >= Int32::MIN && i64 <= Int32::MAX) ? ScalarValue.from(i64.to_i32) : nil
      when .uint8?  then (i64 >= 0 && i64 <= UInt8::MAX) ? ScalarValue.from(i64.to_u8) : nil
      when .uint16? then (i64 >= 0 && i64 <= UInt16::MAX) ? ScalarValue.from(i64.to_u16) : nil
      when .uint32? then (i64 >= 0 && i64 <= UInt32::MAX) ? ScalarValue.from(i64.to_u32) : nil
      when .uint64? then i64 >= 0 ? ScalarValue.from(i64.to_u64) : nil
      when .int64?  then ScalarValue.from(i64)
      else               nil
      end
    end
  end

  # Collects all `PhysicalColumn#index` references in `expr` into `out_set`.
  # Returns `false` if an unknown/custom `PhysicalExpr` subtype is encountered
  # so callers can conservatively skip column index rewrites.
  def self.collect_column_indices(expr : PhysicalExpr, out_set : Set(Int32)) : Bool
    case expr
    when PhysicalColumn
      out_set << expr.index
      true
    when PhysicalLiteral
      true
    when PhysicalNot
      collect_column_indices(expr.expr, out_set)
    when PhysicalCast
      collect_column_indices(expr.expr, out_set)
    when PhysicalBinary
      collect_column_indices(expr.left, out_set) && collect_column_indices(expr.right, out_set)
    when PhysicalScalarUdf
      expr.args.all? { |a| collect_column_indices(a, out_set) }
    when PhysicalIsNull
      collect_column_indices(expr.expr, out_set)
    when PhysicalCase
      expr.branches.all? { |w, t| collect_column_indices(w, out_set) && collect_column_indices(t, out_set) } &&
        (expr.else_expr.nil? || collect_column_indices(expr.else_expr.not_nil!, out_set))
    when PhysicalLike
      collect_column_indices(expr.expr, out_set) && collect_column_indices(expr.pattern, out_set)
    when PhysicalInList
      collect_column_indices(expr.expr, out_set) && expr.list.all? { |item| collect_column_indices(item, out_set) }
    when PhysicalExtendedBinary
      collect_column_indices(expr.left, out_set) && collect_column_indices(expr.right, out_set)
    when PhysicalIsBool
      collect_column_indices(expr.expr, out_set)
    when PhysicalArrayLiteral
      expr.elements.all? { |el| collect_column_indices(el, out_set) }
    when PhysicalSubscript
      collect_column_indices(expr.expr, out_set) && collect_column_indices(expr.index, out_set)
    when PhysicalGetField
      collect_column_indices(expr.expr, out_set)
    else
      false
    end
  end

  # Rewrites every `PhysicalColumn#index` in `expr` using `mapping`.
  # Returns `nil` if any node is an unknown `PhysicalExpr` subtype or any
  # referenced column index is missing from `mapping`.
  def self.remap_column_indices(expr : PhysicalExpr, mapping : Hash(Int32, Int32)) : PhysicalExpr?
    case expr
    when PhysicalColumn
      new_idx = mapping[expr.index]?
      return nil unless new_idx
      PhysicalColumn.new(expr.name, new_idx, expr.data_type, expr.nullable?)
    when PhysicalLiteral
      expr
    when PhysicalNot
      inner = remap_column_indices(expr.expr, mapping)
      inner ? PhysicalNot.new(inner) : nil
    when PhysicalCast
      inner = remap_column_indices(expr.expr, mapping)
      inner ? PhysicalCast.new(inner, expr.data_type, expr.strict?) : nil
    when PhysicalBinary
      l = remap_column_indices(expr.left, mapping)
      return nil unless l
      r = remap_column_indices(expr.right, mapping)
      return nil unless r
      PhysicalBinary.new(l, expr.op, r, expr.data_type, expr.nullable?)
    when PhysicalScalarUdf
      new_args = Array(PhysicalExpr).new(expr.args.size)
      expr.args.each do |a|
        ra = remap_column_indices(a, mapping)
        return nil unless ra
        new_args << ra
      end
      PhysicalScalarUdf.new(expr.udf, new_args, expr.data_type, expr.nullable?)
    when PhysicalIsNull
      inner = remap_column_indices(expr.expr, mapping)
      inner ? PhysicalIsNull.new(inner, expr.negated?) : nil
    when PhysicalCase
      new_branches = Array({PhysicalExpr, PhysicalExpr}).new(expr.branches.size)
      expr.branches.each do |w, t|
        rw = remap_column_indices(w, mapping)
        return nil unless rw
        rt = remap_column_indices(t, mapping)
        return nil unless rt
        new_branches << {rw, rt}
      end
      new_else = if ee = expr.else_expr
                   re = remap_column_indices(ee, mapping)
                   return nil unless re
                   re
                 else
                   nil
                 end
      PhysicalCase.new(new_branches, new_else, expr.data_type, expr.nullable?)
    when PhysicalLike
      e = remap_column_indices(expr.expr, mapping)
      return nil unless e
      p = remap_column_indices(expr.pattern, mapping)
      return nil unless p
      PhysicalLike.new(e, p, expr.case_insensitive?, expr.negated?, expr.escape)
    when PhysicalInList
      e = remap_column_indices(expr.expr, mapping)
      return nil unless e
      new_list = Array(PhysicalExpr).new(expr.list.size)
      expr.list.each do |item|
        ri = remap_column_indices(item, mapping)
        return nil unless ri
        new_list << ri
      end
      PhysicalInList.new(e, new_list, expr.negated?, expr.nullable?)
    when PhysicalExtendedBinary
      l = remap_column_indices(expr.left, mapping)
      return nil unless l
      r = remap_column_indices(expr.right, mapping)
      return nil unless r
      PhysicalExtendedBinary.new(l, expr.op, r, expr.data_type, expr.nullable?)
    when PhysicalIsBool
      inner = remap_column_indices(expr.expr, mapping)
      inner ? PhysicalIsBool.new(inner, expr.expected?, expr.negated?) : nil
    when PhysicalArrayLiteral
      new_elems = Array(PhysicalExpr).new(expr.elements.size)
      expr.elements.each do |el|
        re = remap_column_indices(el, mapping)
        return nil unless re
        new_elems << re
      end
      PhysicalArrayLiteral.new(new_elems, expr.data_type)
    when PhysicalSubscript
      e = remap_column_indices(expr.expr, mapping)
      return nil unless e
      idx = remap_column_indices(expr.index, mapping)
      return nil unless idx
      PhysicalSubscript.new(e, idx, expr.data_type)
    when PhysicalGetField
      e = remap_column_indices(expr.expr, mapping)
      e ? PhysicalGetField.new(e, expr.field_name, expr.field_index, expr.data_type) : nil
    else
      nil
    end
  end
end
