require "../expr/logical_expr"
require "../expr/udf"
require "querious-columnar"

{% if flag?(:darwin) || flag?(:linux) %}
  lib LibC
    fun memmem(haystack : Void*, haystacklen : LibC::SizeT, needle : Void*, needlelen : LibC::SizeT) : Void*
  end
{% end %}

module Querious
  # Index-bound compiled expression evaluated directly against `RecordBatch`es.
  abstract class PhysicalExpr
    abstract def data_type : Columnar::DataType
    abstract def nullable? : Bool

    # Evaluates this expression over `batch`, returning a `ColumnArray` of length
    # `batch.row_count` (logical rows). Caller owns the returned array and must
    # `#release` it.
    abstract def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
    abstract def to_s(io : IO) : Nil
  end

  class PhysicalColumn < PhysicalExpr
    getter name : String
    getter index : Int32
    getter data_type : Columnar::DataType
    getter? nullable : Bool

    def initialize(@name : String, @index : Int32, @data_type : Columnar::DataType, @nullable : Bool)
    end

    def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      col = batch[@index]
      if sel = batch.selection
        Columnar::Kernels.take(col, sel, pool)
      else
        col.retain
      end
    end

    def to_s(io : IO) : Nil
      io << @name << '@' << @index
    end
  end

  class PhysicalLiteral < PhysicalExpr
    getter value : ScalarValue

    def initialize(@value : ScalarValue)
    end

    def data_type : Columnar::DataType
      @value.data_type
    end

    def nullable? : Bool
      @value.null?
    end

    def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      if @value.data_type.kind.null?
        return Columnar::NullColumnArray.new(batch.row_count)
      end
      @value.to_constant_array(batch.row_count, pool)
    end

    def to_s(io : IO) : Nil
      @value.to_s(io)
    end
  end

  class PhysicalNot < PhysicalExpr
    getter expr : PhysicalExpr

    def initialize(@expr : PhysicalExpr)
    end

    def data_type : Columnar::DataType
      Columnar::DataType.boolean
    end

    def nullable? : Bool
      @expr.nullable?
    end

    def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      val = @expr.evaluate(batch, pool)
      begin
        if val.is_a?(Columnar::NullColumnArray)
          return ScalarValue.null(Columnar::DataType.boolean).to_array(val.length, pool)
        end
        dense = materialize_if_constant(val, pool)
        begin
          Columnar::Kernels.not_bool(dense.as(Columnar::BooleanArray), pool)
        ensure
          dense.release unless dense.same?(val)
        end
      ensure
        val.release
      end
    end

    def to_s(io : IO) : Nil
      io << "(NOT " << @expr << ')'
    end
  end

  class PhysicalCast < PhysicalExpr
    getter expr : PhysicalExpr
    getter data_type : Columnar::DataType
    getter? strict : Bool

    def initialize(@expr : PhysicalExpr, @data_type : Columnar::DataType, @strict : Bool = true)
    end

    def nullable? : Bool
      @strict ? @expr.nullable? : true
    end

    def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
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

    def to_s(io : IO) : Nil
      io << "CAST(" << @expr << " AS " << @data_type << ')'
    end

    private def cast_array(
      arr : Columnar::ColumnArray,
      target : Columnar::DataType,
      pool : Columnar::MemoryPool,
      strict : Bool,
    ) : Columnar::ColumnArray
      case arr
      when Columnar::NullColumnArray
        ScalarValue.null(target).to_array(arr.length, pool)
      when Columnar::Int32Array
        cast_from_primitive(arr, target, pool, strict)
      when Columnar::Int64Array
        cast_from_primitive(arr, target, pool, strict)
      when Columnar::Float32Array
        cast_from_primitive(arr, target, pool, strict)
      when Columnar::Float64Array
        cast_from_primitive(arr, target, pool, strict)
      when Columnar::Int8Array
        cast_from_primitive(arr, target, pool, strict)
      when Columnar::Int16Array
        cast_from_primitive(arr, target, pool, strict)
      when Columnar::UInt8Array
        cast_from_primitive(arr, target, pool, strict)
      when Columnar::UInt16Array
        cast_from_primitive(arr, target, pool, strict)
      when Columnar::UInt32Array
        cast_from_primitive(arr, target, pool, strict)
      when Columnar::UInt64Array
        cast_from_primitive(arr, target, pool, strict)
      when Columnar::Utf8ViewArray
        cast_from_utf8(arr, target, pool, strict)
      when Columnar::BinaryViewArray
        cast_from_binary(arr, target, pool, strict)
      when Columnar::BooleanArray
        cast_from_boolean(arr, target, pool, strict)
      when Columnar::Decimal128Array
        cast_from_decimal128(arr, target, pool, strict)
      when Columnar::IntervalArray
        cast_from_interval(arr, target, pool, strict)
      when Columnar::DictionaryArray
        if target.kind.utf8_view? && arr.data_type.dict_value_type.kind.utf8_view?
          arr.decode_utf8(pool)
        else
          raise UnsupportedError.new("PhysicalCast from #{arr.data_type} to #{target} not supported yet")
        end
      else
        raise UnsupportedError.new("PhysicalCast from #{arr.data_type} to #{target} not supported yet")
      end
    end

    private def cast_from_binary(
      arr : Columnar::BinaryViewArray,
      target : Columnar::DataType,
      pool : Columnar::MemoryPool,
      strict : Bool,
    ) : Columnar::ColumnArray
      case target.kind
      when .utf8_view?
        len = arr.length
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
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

    private def cast_from_interval(
      arr : Columnar::IntervalArray,
      target : Columnar::DataType,
      pool : Columnar::MemoryPool,
      strict : Bool,
    ) : Columnar::ColumnArray
      case target.kind
      when .utf8_view?
        len = arr.length
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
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

    private def cast_from_decimal128(
      arr : Columnar::Decimal128Array,
      target : Columnar::DataType,
      pool : Columnar::MemoryPool,
      strict : Bool,
    ) : Columnar::ColumnArray
      len = arr.length
      src_scale = arr.scale.to_i32
      ptr = arr.values_ptr
      valid = arr.validity

      case target.kind
      when .decimal128?
        dst_p = target.decimal_precision.to_i32
        dst_s = target.decimal_scale.to_i32
        max_mag = Columnar::Decimal128Array::POW10_U128[dst_p]
        builder = Columnar::Decimal128ArrayBuilder.new(target, len, pool: pool)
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
        builder = Columnar::PrimitiveArrayBuilder(Float64).new(len, pool: pool)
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
        builder = Columnar::PrimitiveArrayBuilder(Float32).new(len, pool: pool)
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
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if valid && valid.null?(i)
              builder.append_null
            else
              builder.append(Columnar::Decimal128Array.format_i128(ptr[i], src_scale))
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

    private def cast_decimal128_to_int(
      arr : Columnar::Decimal128Array,
      type : T.class,
      target : Columnar::DataType,
      pool : Columnar::MemoryPool,
      strict : Bool,
    ) : Columnar::PrimitiveArray(T) forall T
      len = arr.length
      sc = arr.scale.to_i32
      ptr = arr.values_ptr
      valid = arr.validity
      builder = Columnar::PrimitiveArrayBuilder(T).new(len, pool: pool, data_type: target)
      begin
        len.times do |i|
          if valid && valid.null?(i)
            builder.append_null
          else
            raw = ptr[i]
            scaled = sc > 0 ? raw.tdiv(Columnar::Decimal128Array::POW10_U128[sc].to_i128!) : (sc < 0 ? raw * Columnar::Decimal128Array::POW10_U128[-sc].to_i128! : raw)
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

    private def cast_from_boolean(
      arr : Columnar::BooleanArray,
      target : Columnar::DataType,
      pool : Columnar::MemoryPool,
      strict : Bool,
    ) : Columnar::ColumnArray
      len = arr.length
      valid = arr.validity
      case target.kind
      when .utf8_view?
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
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
        builder = Columnar::PrimitiveArrayBuilder(Int64).new(len, pool: pool)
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
        builder = Columnar::PrimitiveArrayBuilder(Int32).new(len, pool: pool)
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

    private def cast_from_utf8(
      arr : Columnar::Utf8ViewArray,
      target : Columnar::DataType,
      pool : Columnar::MemoryPool,
      strict : Bool,
    ) : Columnar::ColumnArray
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
        words = Columnar::ValidityBitmap.words_for_bits(len)
        val_buf = Columnar::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
        val_ptr = val_buf.data_ptr
        vb = Columnar::ValidityBitmapBuilder.new(len, pool: pool)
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
          Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, len), vb.finish, len)
        rescue ex
          val_buf.release
          vb.release
          raise ex
        end
      when .date32?
        parse_utf8_int(arr, Int32, target, pool, strict) { |s| PhysicalCast.parse_date32_str(s) }
      when .timestamp?
        unit = target.time_unit || Columnar::TimeUnit::Nanosecond
        parse_utf8_int(arr, Int64, target, pool, strict) { |s| PhysicalCast.parse_timestamp_str(s, unit) }
      when .decimal128?
        dst_p = target.decimal_precision.to_i32
        dst_s = target.decimal_scale.to_i32
        builder = Columnar::Decimal128ArrayBuilder.new(target, len, pool: pool)
        begin
          len.times do |i|
            if arr.null?(i)
              builder.append_null
            else
              s = String.new(arr.raw_bytes(i)).strip
              begin
                builder.append(Columnar::Decimal128Array.parse(s, dst_p, dst_s))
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
        builder = Columnar::BinaryViewArrayBuilder.new(len, pool: pool)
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
        unit = target.interval_unit || Columnar::IntervalUnit::MonthDayNano
        builder = Columnar::IntervalArrayBuilder.new(unit, len, pool: pool)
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

    private def parse_utf8_int(
      arr : Columnar::Utf8ViewArray,
      type : T.class,
      target : Columnar::DataType,
      pool : Columnar::MemoryPool,
      strict : Bool,
      & : String -> T?
    ) : Columnar::PrimitiveArray(T) forall T
      len = arr.length
      builder = Columnar::PrimitiveArrayBuilder(T).new(len, pool: pool, data_type: target)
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

    def self.parse_bool_str(s : String) : Bool?
      case s
      when "true", "t", "1", "yes", "y", "on"  then true
      when "false", "f", "0", "no", "n", "off" then false
      else                                          nil
      end
    end

    def self.parse_timestamp_str(s : String, unit : Columnar::TimeUnit = Columnar::TimeUnit::Nanosecond) : Int64?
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

    def self.format_date32(days : Int32) : String
      Time.unix(days.to_i64 * 86_400_i64).to_s("%Y-%m-%d")
    end

    def self.parse_interval_str(s : String) : Columnar::IntervalMonthDayNano?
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
      Columnar::IntervalMonthDayNano.new(months, days, nanos)
    end

    def self.time_unit_tps(unit : Columnar::TimeUnit) : Int64
      case unit
      when .second?      then 1_i64
      when .millisecond? then 1_000_i64
      when .microsecond? then 1_000_000_i64
      else                    1_000_000_000_i64
      end
    end

    def self.rescale_time_unit(val : Int64, src_unit : Columnar::TimeUnit, dst_unit : Columnar::TimeUnit) : Int64?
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

    def self.rescale_decimal128(val : Int128, src_scale : Int32, dst_scale : Int32, max_mag : UInt128) : Int128?
      neg = val < 0
      mag = neg ? (0_u128 &- val.to_u128!) : val.to_u128!
      diff = dst_scale - src_scale
      if diff > 0
        return nil if diff > 38
        factor = Columnar::Decimal128Array::POW10_U128[diff]
        return nil if mag > (max_mag - 1_u128) // factor
        mag = mag * factor
      elsif diff < 0
        shift = -diff
        mag = shift > 38 ? 0_u128 : (mag // Columnar::Decimal128Array::POW10_U128[shift])
      end
      return nil if mag >= max_mag
      neg ? (0_u128 &- mag).to_i128! : mag.to_i128!
    end

    def self.cast_utf8_scalar(sv : ScalarValue, target : Columnar::DataType, strict : Bool) : ScalarValue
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
        unit = target.time_unit || Columnar::TimeUnit::Nanosecond
        if v = parse_timestamp_str(s, unit)
          ScalarValue.new(target, v)
        elsif !strict
          ScalarValue.null(target)
        else
          raise CastError.new("Cannot cast #{s.inspect} to #{target}")
        end
      when .interval?
        if iv = parse_interval_str(s)
          ScalarValue.interval(iv, target.interval_unit || Columnar::IntervalUnit::MonthDayNano)
        elsif !strict
          ScalarValue.null(target)
        else
          raise CastError.new("Cannot cast #{s.inspect} to #{target}")
        end
      else
        sv.cast_to(target, strict)
      end
    end

    private def self.wrap_parsed(v, raw : String, target : Columnar::DataType, strict : Bool) : ScalarValue
      if !v.nil?
        ScalarValue.from(v)
      elsif !strict
        ScalarValue.null(target)
      else
        raise CastError.new("Cannot cast #{raw.inspect} to #{target}")
      end
    end

    private def cast_from_primitive(
      arr : Columnar::PrimitiveArray(S),
      target : Columnar::DataType,
      pool : Columnar::MemoryPool,
      strict : Bool,
    ) : Columnar::ColumnArray forall S
      src_dt = arr.data_type
      len = arr.length
      ptr = arr.values_ptr
      valid = arr.validity

      # Timestamp(src_u) -> Timestamp(dst_u) or Duration(src_u) -> Duration(dst_u) rescaling
      {% if S == Int64 %}
        if (src_dt.kind.timestamp? && target.kind.timestamp?) || (src_dt.kind.duration? && target.kind.duration?)
          src_u = src_dt.time_unit || Columnar::TimeUnit::Nanosecond
          dst_u = target.time_unit || Columnar::TimeUnit::Nanosecond
          builder = Columnar::PrimitiveArrayBuilder(Int64).new(len, pool: pool, data_type: target)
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
          src_u = src_dt.time_unit || Columnar::TimeUnit::Nanosecond
          ticks_per_day = 86_400_i64 * PhysicalCast.time_unit_tps(src_u)
          builder = Columnar::PrimitiveArrayBuilder(Int32).new(len, pool: pool, data_type: target)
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
          dst_u = target.time_unit || Columnar::TimeUnit::Nanosecond
          mult = 86_400_i64 * PhysicalCast.time_unit_tps(dst_u)
          builder = Columnar::PrimitiveArrayBuilder(Int64).new(len, pool: pool, data_type: target)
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
      when .int8?  then Columnar::Kernels.cast_numeric(arr, Int8, pool, strict)
      when .int16? then Columnar::Kernels.cast_numeric(arr, Int16, pool, strict)
      when .int32? then Columnar::Kernels.cast_numeric(arr, Int32, pool, strict)
      when .date32?
        casted = Columnar::Kernels.cast_numeric(arr, Int32, pool, strict)
        Columnar::Int32Array.new(casted.values, casted.length, casted.validity, target)
      when .int64?   then Columnar::Kernels.cast_numeric(arr, Int64, pool, strict)
      when .uint8?   then Columnar::Kernels.cast_numeric(arr, UInt8, pool, strict)
      when .uint16?  then Columnar::Kernels.cast_numeric(arr, UInt16, pool, strict)
      when .uint32?  then Columnar::Kernels.cast_numeric(arr, UInt32, pool, strict)
      when .uint64?  then Columnar::Kernels.cast_numeric(arr, UInt64, pool, strict)
      when .float32? then Columnar::Kernels.cast_numeric(arr, Float32, pool, strict)
      when .float64? then Columnar::Kernels.cast_numeric(arr, Float64, pool, strict)
      when .timestamp?, .duration?
        casted = Columnar::Kernels.cast_numeric(arr, Int64, pool, strict)
        Columnar::Int64Array.new(casted.values, casted.length, casted.validity, target)
      when .boolean?
        words = Columnar::ValidityBitmap.words_for_bits(len)
        val_buf = Columnar::AlignedBuffer.allocate(words.to_i64 * 8, pool: pool, zero: true)
        val_ptr = val_buf.data_ptr
        len.times do |i|
          next if valid && valid.null?(i)
          val_ptr[i >> 3] |= (1_u8 << (i & 7)) if ptr[i] != S.zero
        end
        Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, len), valid.try(&.retain), len)
      when .decimal128?
        dst_p = target.decimal_precision.to_i32
        dst_s = target.decimal_scale.to_i32
        max_mag = Columnar::Decimal128Array::POW10_U128[dst_p]
        builder = Columnar::Decimal128ArrayBuilder.new(target, len, pool: pool)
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
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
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
                  builder.append(PhysicalCast.format_timestamp(ptr[i], src_dt.time_unit || Columnar::TimeUnit::Nanosecond))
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

    def self.format_timestamp(raw : Int64, unit : Columnar::TimeUnit) : String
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

  class PhysicalBinary < PhysicalExpr
    getter left : PhysicalExpr
    getter op : BinaryOp
    getter right : PhysicalExpr
    getter data_type : Columnar::DataType
    getter? nullable : Bool

    def initialize(
      @left : PhysicalExpr,
      @op : BinaryOp,
      @right : PhysicalExpr,
      @data_type : Columnar::DataType,
      @nullable : Bool,
    )
    end

    def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      # Scalar fast path: avoids broadcasting right-hand literal into an N-row buffer.
      if (rlit = @right.as?(PhysicalLiteral)) && !rlit.value.null?
        if result = eval_array_scalar(@left, rlit.value, @op, batch, pool)
          return result
        end
      end

      # Flipped scalar fast path for commutative / reversible ops.
      if (llit = @left.as?(PhysicalLiteral)) && !llit.value.null?
        if flipped = flip_op(@op)
          if result = eval_array_scalar(@right, llit.value, flipped, batch, pool)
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

    def to_s(io : IO) : Nil
      io << '(' << @left << ' ' << @op.symbol << ' ' << @right << ')'
    end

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

    private def eval_array_scalar(
      expr : PhysicalExpr,
      scalar : ScalarValue,
      op : BinaryOp,
      batch : Columnar::RecordBatch,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray?
      return nil if op.logical? || op.div?

      arr = expr.evaluate(batch, pool)
      begin
        return nil if arr.is_a?(Columnar::ConstantArray)

        case arr
        when Columnar::Int8Array
          sv = scalar.value.as?(Int8)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Columnar::Int16Array
          sv = scalar.value.as?(Int16)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Columnar::Int32Array
          sv = scalar.value.as?(Int32)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Columnar::Int64Array
          sv = scalar.value.as?(Int64)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Columnar::UInt8Array
          sv = scalar.value.as?(UInt8)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Columnar::UInt16Array
          sv = scalar.value.as?(UInt16)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Columnar::UInt32Array
          sv = scalar.value.as?(UInt32)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Columnar::UInt64Array
          sv = scalar.value.as?(UInt64)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Columnar::Float64Array
          sv = scalar.value.as?(Float64)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Columnar::Float32Array
          sv = scalar.value.as?(Float32)
          return nil unless sv
          eval_prim_scalar(arr, sv, op, pool)
        when Columnar::Utf8ViewArray
          sv = scalar.value.as?(String)
          return nil unless sv && op.comparison?
          Columnar::Kernels.compare_utf8_scalar(arr, sv, to_cmp_op(op), pool)
        when Columnar::BinaryViewArray
          sv = scalar.value.as?(Bytes)
          return nil unless sv && op.comparison?
          Columnar::Kernels.compare_binary_scalar(arr, sv, to_cmp_op(op), pool)
        when Columnar::BooleanArray
          sv = scalar.value.as?(Bool)
          return nil unless !sv.nil? && op.comparison?
          Columnar::Kernels.compare_scalar(arr, sv, to_cmp_op(op), pool)
        when Columnar::Decimal128Array
          sv = scalar.value.as?(Int128)
          return nil unless sv && op.comparison? && scalar.data_type.decimal128? && scalar.data_type.decimal_scale == arr.scale
          Columnar::Kernels.compare_scalar(arr, sv, to_cmp_op(op), pool)
        else
          nil
        end
      ensure
        arr.release
      end
    end

    private def eval_prim_scalar(
      arr : Columnar::PrimitiveArray(T),
      sv : T,
      op : BinaryOp,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray? forall T
      case op
      when .add? then Columnar::Kernels.add_scalar(arr, sv, pool)
      when .sub? then Columnar::Kernels.sub_scalar(arr, sv, pool)
      when .mul? then Columnar::Kernels.mul_scalar(arr, sv, pool)
      when .eq?, .neq?, .lt?, .lte?, .gt?, .gte?
        Columnar::Kernels.compare_scalar(arr, sv, to_cmp_op(op), pool)
      else
        nil
      end
    end

    private def eval_array_array(
      l : Columnar::ColumnArray,
      r : Columnar::ColumnArray,
      op : BinaryOp,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
      if op.logical?
        lb_owned = false
        rb_owned = false
        lb = if l.is_a?(Columnar::NullColumnArray)
               lb_owned = true
               ScalarValue.null(Columnar::DataType.boolean).to_array(l.length, pool).as(Columnar::BooleanArray)
             else
               l.as(Columnar::BooleanArray)
             end
        begin
          rb = if r.is_a?(Columnar::NullColumnArray)
                 rb_owned = true
                 ScalarValue.null(Columnar::DataType.boolean).to_array(r.length, pool).as(Columnar::BooleanArray)
               else
                 r.as(Columnar::BooleanArray)
               end
          begin
            return op.and? ? Columnar::Kernels.and_kleene(lb, rb, pool) : Columnar::Kernels.or_kleene(lb, rb, pool)
          ensure
            rb.release if rb_owned
          end
        ensure
          lb.release if lb_owned
        end
      end

      # SQL NULL propagation when either operand is a NullColumnArray (`col = NULL`, `col + NULL`)
      if l.is_a?(Columnar::NullColumnArray) || r.is_a?(Columnar::NullColumnArray)
        return ScalarValue.null(@data_type).to_array(l.length, pool)
      end

      # Temporal +/- Interval arithmetic
      if (op.add? || op.sub?) && r.is_a?(Columnar::IntervalArray)
        if l.data_type.kind.timestamp? && l.is_a?(Columnar::Int64Array)
          return eval_timestamp_interval(l, r, op.sub?, pool)
        elsif l.data_type.kind.date32? && l.is_a?(Columnar::Int32Array)
          return eval_date32_interval(l, r, op.sub?, pool)
        elsif l.is_a?(Columnar::IntervalArray)
          return eval_interval_interval(l, r, op, pool)
        end
      elsif op.add? && l.is_a?(Columnar::IntervalArray)
        if r.data_type.kind.timestamp? && r.is_a?(Columnar::Int64Array)
          return eval_timestamp_interval(r, l, false, pool)
        elsif r.data_type.kind.date32? && r.is_a?(Columnar::Int32Array)
          return eval_date32_interval(r, l, false, pool)
        end
      end

      case l
      when Columnar::Int8Array
        eval_prim_pair(l, r.as(Columnar::Int8Array), op, pool)
      when Columnar::Int16Array
        eval_prim_pair(l, r.as(Columnar::Int16Array), op, pool)
      when Columnar::Int32Array
        eval_prim_pair(l, r.as(Columnar::Int32Array), op, pool)
      when Columnar::Int64Array
        eval_prim_pair(l, r.as(Columnar::Int64Array), op, pool)
      when Columnar::UInt8Array
        eval_prim_pair(l, r.as(Columnar::UInt8Array), op, pool)
      when Columnar::UInt16Array
        eval_prim_pair(l, r.as(Columnar::UInt16Array), op, pool)
      when Columnar::UInt32Array
        eval_prim_pair(l, r.as(Columnar::UInt32Array), op, pool)
      when Columnar::UInt64Array
        eval_prim_pair(l, r.as(Columnar::UInt64Array), op, pool)
      when Columnar::Float64Array
        eval_prim_pair(l, r.as(Columnar::Float64Array), op, pool)
      when Columnar::Float32Array
        eval_prim_pair(l, r.as(Columnar::Float32Array), op, pool)
      when Columnar::BooleanArray
        raise UnsupportedError.new("Binary op #{op} not supported for Boolean") unless op.comparison?
        Columnar::Kernels.compare(l, r.as(Columnar::BooleanArray), to_cmp_op(op), pool)
      when Columnar::Utf8ViewArray
        raise UnsupportedError.new("Binary op #{op} not supported for Utf8View") unless op.comparison?
        Columnar::Kernels.compare(l, r.as(Columnar::Utf8ViewArray), to_cmp_op(op), pool)
      when Columnar::BinaryViewArray
        raise UnsupportedError.new("Binary op #{op} not supported for BinaryView") unless op.comparison?
        Columnar::Kernels.compare(l, r.as(Columnar::BinaryViewArray), to_cmp_op(op), pool)
      when Columnar::Decimal128Array
        eval_decimal128_pair(l, r.as(Columnar::Decimal128Array), op, pool)
      when Columnar::IntervalArray
        eval_interval_interval(l, r.as(Columnar::IntervalArray), op, pool)
      else
        raise UnsupportedError.new("Binary op #{op} not supported for #{l.data_type} and #{r.data_type}")
      end
    end

    private def eval_decimal128_pair(
      l : Columnar::Decimal128Array,
      r : Columnar::Decimal128Array,
      op : BinaryOp,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
      case op
      when .add? then Columnar::Kernels.add(l, r, pool)
      when .sub? then Columnar::Kernels.sub(l, r, pool)
      when .mul? then Columnar::Kernels.mul(l, r, pool)
      when .div? then Columnar::Kernels.div(l, r, pool)
      when .eq?, .neq?, .lt?, .lte?, .gt?, .gte?
        Columnar::Kernels.compare(l, r, to_cmp_op(op), pool)
      else
        raise UnsupportedError.new("Unsupported Decimal128 binary op #{op}")
      end
    end

    private def eval_timestamp_interval(
      ts_arr : Columnar::Int64Array,
      iv_arr : Columnar::IntervalArray,
      subtract : Bool,
      pool : Columnar::MemoryPool,
    ) : Columnar::Int64Array
      len = ts_arr.length
      dt = ts_arr.data_type
      unit = dt.time_unit || Columnar::TimeUnit::Nanosecond
      out_valid = Columnar::ValidityBitmap.combine(ts_arr.validity, iv_arr.validity, pool)
      out_buf = begin
        Columnar::AlignedBuffer.allocate(len.to_i64 * sizeof(Int64), pool: pool, zero: true)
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
      Columnar::Int64Array.new(out_buf, len, out_valid, dt)
    end

    private def eval_date32_interval(
      d_arr : Columnar::Int32Array,
      iv_arr : Columnar::IntervalArray,
      subtract : Bool,
      pool : Columnar::MemoryPool,
    ) : Columnar::Int32Array
      len = d_arr.length
      dt = d_arr.data_type
      out_valid = Columnar::ValidityBitmap.combine(d_arr.validity, iv_arr.validity, pool)
      out_buf = begin
        Columnar::AlignedBuffer.allocate(len.to_i64 * sizeof(Int32), pool: pool, zero: true)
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
      Columnar::Int32Array.new(out_buf, len, out_valid, dt)
    end

    private def eval_interval_interval(
      l : Columnar::IntervalArray,
      r : Columnar::IntervalArray,
      op : BinaryOp,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
      len = l.length
      if op.add? || op.sub?
        builder = Columnar::IntervalArrayBuilder.new(Columnar::IntervalUnit::MonthDayNano, len, pool: pool)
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
        words = Columnar::ValidityBitmap.words_for_bits(len)
        val_buf = Columnar::AlignedBuffer.allocate(words.to_i64 * 8, pool: pool, zero: true)
        val_ptr = val_buf.data_ptr
        out_valid = Columnar::ValidityBitmap.combine(l.validity, r.validity, pool)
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
        Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, len), out_valid, len)
      else
        raise UnsupportedError.new("Binary op #{op} not supported for Interval")
      end
    end

    def self.shift_calendar_months(year : Int32, month : Int32, day : Int32, delta_months : Int32) : {Int32, Int32, Int32}
      total = (year - 1) * 12 + (month - 1) + delta_months
      new_year = total // 12 + 1
      new_month = total % 12 + 1
      max_day = Time.days_in_month(new_year, new_month)
      {new_year, new_month, Math.min(day, max_day)}
    end

    def self.shift_date32(days : Int32, iv : Columnar::IntervalMonthDayNano, subtract : Bool) : Int32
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

    def self.shift_timestamp(ts : Int64, unit : Columnar::TimeUnit, iv : Columnar::IntervalMonthDayNano, subtract : Bool) : Int64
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

    private def eval_prim_pair(
      l : Columnar::PrimitiveArray(T),
      r : Columnar::PrimitiveArray(T),
      op : BinaryOp,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray forall T
      case op
      when .add? then Columnar::Kernels.add(l, r, pool)
      when .sub? then Columnar::Kernels.sub(l, r, pool)
      when .mul? then Columnar::Kernels.mul(l, r, pool)
      when .div? then Columnar::Kernels.div(l, r, pool)
      when .eq?, .neq?, .lt?, .lte?, .gt?, .gte?
        Columnar::Kernels.compare(l, r, to_cmp_op(op), pool)
      else
        raise UnsupportedError.new("Unsupported binary op #{op}")
      end
    end

    private def to_cmp_op(op : BinaryOp) : Columnar::Kernels::ComparisonOp
      case op
      when .eq?  then Columnar::Kernels::ComparisonOp::Eq
      when .neq? then Columnar::Kernels::ComparisonOp::Neq
      when .lt?  then Columnar::Kernels::ComparisonOp::Lt
      when .lte? then Columnar::Kernels::ComparisonOp::Lte
      when .gt?  then Columnar::Kernels::ComparisonOp::Gt
      when .gte? then Columnar::Kernels::ComparisonOp::Gte
      else            raise UnsupportedError.new("Not a comparison op: #{op}")
      end
    end
  end

  # Helper for expanding `ConstantArray` to a dense array when required by a kernel.
  protected def self.materialize_if_constant(
    arr : Columnar::ColumnArray,
    pool : Columnar::MemoryPool,
  ) : Columnar::ColumnArray
    return arr unless arr.is_a?(Columnar::ConstantArray)

    len = arr.length
    sel = Columnar::SelectionVector.from_indices(Array(UInt32).new(len, 0_u32), pool: pool)
    begin
      Columnar::Kernels.take(arr.value, sel, pool)
    ensure
      sel.release
    end
  end

  class PhysicalExpr
    protected def materialize_if_constant(arr : Columnar::ColumnArray, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      Querious.materialize_if_constant(arr, pool)
    end
  end

  class PhysicalScalarUdf < PhysicalExpr
    getter udf : ScalarUDF
    getter args : Array(PhysicalExpr)
    getter data_type : Columnar::DataType
    getter? nullable : Bool

    def initialize(
      @udf : ScalarUDF,
      @args : Array(PhysicalExpr),
      @data_type : Columnar::DataType,
      @nullable : Bool,
    )
    end

    def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      if @args.empty?
        rc = batch.row_count
        if @udf.volatile?
          if rc == 0
            res = @udf.invoke([] of Columnar::ColumnArray, pool)
            begin
              return res.slice(0, 0)
            ensure
              res.release
            end
          elsif rc == 1
            return @udf.invoke([] of Columnar::ColumnArray, pool)
          else
            parts = Array(Columnar::ColumnArray).new(rc)
            begin
              rc.times do
                r = @udf.invoke([] of Columnar::ColumnArray, pool)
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
              return Columnar::Kernels.concat_arrays(parts, pool)
            ensure
              parts.each(&.release)
            end
          end
        else
          res = @udf.invoke([] of Columnar::ColumnArray, pool)
          if res.length == 1 && rc != 1
            if rc == 0
              begin
                return res.slice(0, 0)
              ensure
                res.release
              end
            end
            return Columnar::ConstantArray.new(res, rc)
          end
          return res
        end
      end

      evaluated = Array(Columnar::ColumnArray).new(@args.size)
      begin
        @args.each do |arg|
          raw = arg.evaluate(batch, pool)
          if raw.is_a?(Columnar::ConstantArray)
            begin
              evaluated << Querious.materialize_if_constant(raw, pool)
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

    def to_s(io : IO) : Nil
      io << @udf.name << '(' << @args.map(&.to_s).join(", ") << ')'
    end
  end

  class PhysicalIsNull < PhysicalExpr
    getter expr : PhysicalExpr
    getter? negated : Bool

    def initialize(@expr : PhysicalExpr, @negated : Bool = false)
    end

    def data_type : Columnar::DataType
      Columnar::DataType.boolean
    end

    def nullable? : Bool
      false
    end

    def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      arr = @expr.evaluate(batch, pool)
      begin
        len = arr.length
        if v = arr.validity
          bm = @negated ? v.retain : v.bitwise_not(pool)
          Columnar::BooleanArray.new(bm, nil, len)
        elsif arr.is_a?(Columnar::ConstantArray)
          val = @negated ? arr.valid?(0) : arr.null?(0)
          Columnar::BooleanArray.new(Columnar::ValidityBitmap.new_filled(len, val, pool: pool), nil, len)
        elsif arr.null_count == len && len > 0
          # All-null array without validity bitmap (e.g. NullColumnArray)
          Columnar::BooleanArray.new(Columnar::ValidityBitmap.new_filled(len, !@negated, pool: pool), nil, len)
        else
          # No validity bitmap -> all non-null
          Columnar::BooleanArray.new(Columnar::ValidityBitmap.new_filled(len, @negated, pool: pool), nil, len)
        end
      ensure
        arr.release
      end
    end

    def to_s(io : IO) : Nil
      io << '(' << @expr << (@negated ? " IS NOT NULL)" : " IS NULL)")
    end
  end

  class PhysicalCase < PhysicalExpr
    getter branches : Array({PhysicalExpr, PhysicalExpr})
    getter else_expr : PhysicalExpr?
    getter data_type : Columnar::DataType
    getter? nullable : Bool

    def initialize(
      @branches : Array({PhysicalExpr, PhysicalExpr}),
      @else_expr : PhysicalExpr?,
      @data_type : Columnar::DataType,
      @nullable : Bool,
    )
    end

    def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      len = batch.row_count
      branch_vals = [] of Columnar::ColumnArray
      row_owner = Array(Int32).new(len, -1)
      row_pos = Array(Int32).new(len, 0)
      remaining = Array(Int32).new(len) { |i| i }

      begin
        @branches.each do |c_expr, v_expr|
          break if remaining.empty?

          cond_batch = take_sub_batch(batch, remaining, pool)
          matched = [] of Int32
          next_remaining = [] of Int32
          begin
            c_raw = c_expr.evaluate(cond_batch, pool)
            begin
              c_dense = Querious.materialize_if_constant(c_raw, pool)
              begin
                if c_dense.is_a?(Columnar::BooleanArray)
                  remaining.each_with_index do |orig_r, sub_i|
                    if c_dense.valid?(sub_i) && c_dense.raw_value(sub_i)
                      matched << orig_r
                    else
                      next_remaining << orig_r
                    end
                  end
                else
                  next_remaining.concat(remaining)
                end
              ensure
                c_dense.release unless c_dense.same?(c_raw)
              end
            ensure
              c_raw.release
            end
          ensure
            cond_batch.release
          end

          unless matched.empty?
            then_batch = take_sub_batch(batch, matched, pool)
            begin
              v_raw = v_expr.evaluate(then_batch, pool)
              begin
                v_dense = Querious.materialize_if_constant(v_raw, pool)
                v_owned = v_dense.same?(v_raw) ? v_raw.retain : v_dense
                b_idx = branch_vals.size
                branch_vals << v_owned
                matched.each_with_index do |orig_r, pos|
                  row_owner[orig_r] = b_idx
                  row_pos[orig_r] = pos
                end
              ensure
                v_raw.release
              end
            ensure
              then_batch.release
            end
          end

          remaining = next_remaining
        end

        if !remaining.empty? && (e = @else_expr)
          else_batch = take_sub_batch(batch, remaining, pool)
          begin
            e_raw = e.evaluate(else_batch, pool)
            begin
              e_dense = Querious.materialize_if_constant(e_raw, pool)
              e_owned = e_dense.same?(e_raw) ? e_raw.retain : e_dense
              b_idx = branch_vals.size
              branch_vals << e_owned
              remaining.each_with_index do |orig_r, pos|
                row_owner[orig_r] = b_idx
                row_pos[orig_r] = pos
              end
            ensure
              e_raw.release
            end
          ensure
            else_batch.release
          end
        end

        scatter_rows(branch_vals, row_owner, row_pos, len, pool)
      ensure
        branch_vals.each(&.release)
      end
    end

    def to_s(io : IO) : Nil
      io << "CASE ..."
    end

    private def take_sub_batch(
      batch : Columnar::RecordBatch,
      rows : Array(Int32),
      pool : Columnar::MemoryPool,
    ) : Columnar::RecordBatch
      return batch.retain if rows.size == batch.row_count && !batch.filtered?
      sel = batch.selection
      phys_rows = sel ? rows.map { |r| sel[r].to_i32 } : rows
      cols = Array(Columnar::ColumnArray).new(batch.column_count)
      begin
        batch.columns.each do |col|
          cols << Columnar::Kernels.take_nullable(col, phys_rows, pool)
        end
        Columnar::RecordBatch.new(batch.schema, cols, rows.size, nil)
      rescue ex
        cols.each(&.release)
        raise ex
      end
    end

    private def scatter_rows(
      vals : Array(Columnar::ColumnArray),
      row_owner : Array(Int32),
      row_pos : Array(Int32),
      len : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
      case @data_type.kind
      when .int8?
        scatter_primitive(Int8, vals, row_owner, row_pos, len, pool)
      when .int16?
        scatter_primitive(Int16, vals, row_owner, row_pos, len, pool)
      when .int32?, .date32?
        scatter_primitive(Int32, vals, row_owner, row_pos, len, pool)
      when .int64?, .timestamp?, .duration?
        scatter_primitive(Int64, vals, row_owner, row_pos, len, pool)
      when .uint8?
        scatter_primitive(UInt8, vals, row_owner, row_pos, len, pool)
      when .uint16?
        scatter_primitive(UInt16, vals, row_owner, row_pos, len, pool)
      when .uint32?
        scatter_primitive(UInt32, vals, row_owner, row_pos, len, pool)
      when .uint64?
        scatter_primitive(UInt64, vals, row_owner, row_pos, len, pool)
      when .float64?
        scatter_primitive(Float64, vals, row_owner, row_pos, len, pool)
      when .float32?
        scatter_primitive(Float32, vals, row_owner, row_pos, len, pool)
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
        Columnar::NullColumnArray.new(len)
      else
        raise UnsupportedError.new("CASE not implemented for #{@data_type}")
      end
    end

    private def scatter_binary(
      vals : Array(Columnar::ColumnArray),
      row_owner : Array(Int32),
      row_pos : Array(Int32),
      len : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::BinaryViewArray
      builder = Columnar::BinaryViewArrayBuilder.new(len, pool: pool)
      begin
        len.times do |r|
          owner = row_owner[r]
          if owner >= 0
            src = vals[owner]
            pos = row_pos[r]
            if src.is_a?(Columnar::BinaryViewArray) && src.valid?(pos)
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

    private def scatter_decimal128(
      vals : Array(Columnar::ColumnArray),
      row_owner : Array(Int32),
      row_pos : Array(Int32),
      len : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::Decimal128Array
      builder = Columnar::Decimal128ArrayBuilder.new(@data_type, len, pool: pool)
      begin
        len.times do |r|
          owner = row_owner[r]
          if owner >= 0
            src = vals[owner]
            pos = row_pos[r]
            if src.is_a?(Columnar::Decimal128Array) && src.valid?(pos)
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

    private def scatter_interval(
      vals : Array(Columnar::ColumnArray),
      row_owner : Array(Int32),
      row_pos : Array(Int32),
      len : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::IntervalArray
      unit = @data_type.interval_unit || Columnar::IntervalUnit::MonthDayNano
      builder = Columnar::IntervalArrayBuilder.new(unit, len, pool: pool)
      begin
        len.times do |r|
          owner = row_owner[r]
          if owner >= 0
            src = vals[owner]
            pos = row_pos[r]
            if src.is_a?(Columnar::IntervalArray) && (v = src[pos])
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

    private def scatter_primitive(
      type : T.class,
      vals : Array(Columnar::ColumnArray),
      row_owner : Array(Int32),
      row_pos : Array(Int32),
      len : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::PrimitiveArray(T) forall T
      out_buf = Columnar::AlignedBuffer.allocate(len * sizeof(T), pool: pool, zero: true)
      out_ptr = out_buf.as_ptr(T)
      vb = Columnar::ValidityBitmapBuilder.new(len, pool: pool)

      len.times do |r|
        owner = row_owner[r]
        if owner >= 0
          src = vals[owner]
          pos = row_pos[r]
          if src.is_a?(Columnar::PrimitiveArray(T)) && src.valid?(pos)
            out_ptr[r] = src.raw_value(pos)
            vb.append(true)
          else
            vb.append(false)
          end
        else
          vb.append(false)
        end
      end

      Columnar::PrimitiveArray(T).new(out_buf, len, vb.finish, @data_type)
    end

    private def scatter_boolean(
      vals : Array(Columnar::ColumnArray),
      row_owner : Array(Int32),
      row_pos : Array(Int32),
      len : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::BooleanArray
      words = Columnar::ValidityBitmap.words_for_bits(len)
      val_buf = Columnar::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
      val_ptr = val_buf.data_ptr
      vb = Columnar::ValidityBitmapBuilder.new(len, pool: pool)

      len.times do |r|
        owner = row_owner[r]
        if owner >= 0
          src = vals[owner]
          pos = row_pos[r]
          if src.is_a?(Columnar::BooleanArray) && src.valid?(pos)
            val_ptr[r >> 3] |= (1_u8 << (r & 7)) if src.raw_value(pos)
            vb.append(true)
          else
            vb.append(false)
          end
        else
          vb.append(false)
        end
      end

      Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, len), vb.finish, len)
    end

    private def scatter_utf8(
      vals : Array(Columnar::ColumnArray),
      row_owner : Array(Int32),
      row_pos : Array(Int32),
      len : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::Utf8ViewArray
      builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)

      begin
        len.times do |r|
          owner = row_owner[r]
          if owner >= 0
            src = vals[owner]
            pos = row_pos[r]
            if src.is_a?(Columnar::Utf8ViewArray) && src.valid?(pos)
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

  # Physical `[NOT] LIKE` / `[NOT] ILIKE` expression with cached pattern compilation
  # and zero-allocation SIMD-friendly byte-slice fast paths for common LIKE/ILIKE patterns
  # (`%literal%`, `literal%`, `%literal`, `literal`, `%`).
  class PhysicalLike < PhysicalExpr
    enum FastKind
      RegexFallback
      MatchAll
      Exact
      StartsWith
      EndsWith
      Contains
      ExactAsciiCI
      StartsWithAsciiCI
      EndsWithAsciiCI
      ContainsAsciiCI
    end

    getter expr : PhysicalExpr
    getter pattern : PhysicalExpr
    getter? case_insensitive : Bool
    getter? negated : Bool
    getter escape : Char?

    @const_pattern : String? = nil
    @const_regex : Regex? = nil
    @fast_kind : FastKind = FastKind::RegexFallback
    @fast_needle : Bytes = Bytes.empty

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
        if @fast_kind.regex_fallback?
          @const_regex = PhysicalLike.compile_like_regex(p, @case_insensitive, @escape)
        end
      end
    end

    def data_type : Columnar::DataType
      Columnar::DataType.boolean
    end

    def nullable? : Bool
      @expr.nullable? || @pattern.nullable?
    end

    # Early-termination selection fast path for `FilterExec` with pushed-down `LIMIT`:
    # evaluates only until `max_matches` logical rows satisfy the LIKE/ILIKE predicate,
    # avoiding full-batch evaluation and `BooleanArray` allocation.
    # Returns `nil` when the predicate cannot use a constant fast-path matcher.
    def eval_like_indices(
      batch : Columnar::RecordBatch,
      max_matches : Int64,
      pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
    ) : Columnar::SelectionVector?
      return nil unless @const_pattern && !@fast_kind.regex_fallback?

      len = batch.row_count
      if max_matches <= 0_i64 || len == 0
        buf = Columnar::AlignedBuffer.allocate(0, pool: pool, zero: false)
        return Columnar::SelectionVector.new(buf, 0)
      end

      cap = Math.min(len.to_i64, max_matches).to_i32
      if @fast_kind.match_all? && @negated
        buf = Columnar::AlignedBuffer.allocate(0, pool: pool, zero: false)
        return Columnar::SelectionVector.new(buf, 0)
      end

      if (col_expr = @expr.as?(PhysicalColumn)) && (raw_col = batch[col_expr.index]).is_a?(Columnar::Utf8ViewArray)
        return scan_like_indices(raw_col, len, cap, batch.selection, pool)
      end

      val_raw = @expr.evaluate(batch, pool)
      begin
        val_dense = Querious.materialize_if_constant(val_raw, pool)
        begin
          return nil unless val_dense.is_a?(Columnar::Utf8ViewArray)
          scan_like_indices(val_dense, len, cap, nil, pool)
        ensure
          val_dense.release unless val_dense.same?(val_raw)
        end
      ensure
        val_raw.release
      end
    end

    private def scan_like_indices(
      str_col : Columnar::Utf8ViewArray,
      len : Int32,
      cap : Int32,
      sel : Columnar::SelectionVector?,
      pool : Columnar::MemoryPool,
    ) : Columnar::SelectionVector
      buf = Columnar::AlignedBuffer.allocate(cap.to_i64 * sizeof(UInt32), pool: pool, zero: false)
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

        Columnar::SelectionVector.new(buf, count)
      rescue ex
        buf.release
        raise ex
      end
    end

    def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      len = batch.row_count
      val_raw = @expr.evaluate(batch, pool)
      begin
        val_dense = Querious.materialize_if_constant(val_raw, pool)
        begin
          str_col = val_dense.as(Columnar::Utf8ViewArray)
          words = Columnar::ValidityBitmap.words_for_bits(len)
          val_buf = Columnar::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
          val_ptr = val_buf.data_ptr
          has_nulls = !str_col.validity.nil? && str_col.null_count > 0

          if @const_pattern
            begin
              out_validity : Columnar::ValidityBitmap? = has_nulls ? str_col.validity.not_nil!.retain : nil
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
                return Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, len), out_validity, len)
              rescue ex
                out_validity.try(&.release)
                raise ex
              end
            rescue ex
              val_buf.release
              raise ex
            end
          end

          vb = Columnar::ValidityBitmapBuilder.new(len, pool: pool)
          pat_raw = @pattern.evaluate(batch, pool)
          begin
            pat_dense = Querious.materialize_if_constant(pat_raw, pool)
            begin
              pat_col = pat_dense.as(Columnar::Utf8ViewArray)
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
                Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, len), vb.finish, len)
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

    private def eval_fast_const(
      str_col : Columnar::Utf8ViewArray,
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

    @[AlwaysInline]
    protected def self.ascii_lower(b : UInt8) : UInt8
      (b >= 65_u8 && b <= 90_u8) ? (b &+ 32_u8) : b
    end

    @[AlwaysInline]
    protected def self.ascii_ci_eq?(hay : Pointer(UInt8), lower_needle : Pointer(UInt8), len : Int32) : Bool
      k = 0
      while k < len
        return false if ascii_lower(hay[k]) != lower_needle[k]
        k += 1
      end
      true
    end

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

    def to_s(io : IO) : Nil
      op = @case_insensitive ? "ILIKE" : "LIKE"
      io << '(' << @expr << (@negated ? " NOT " : " ") << op << ' ' << @pattern << ')'
    end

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
  class PhysicalInList < PhysicalExpr
    getter expr : PhysicalExpr
    getter list : Array(PhysicalExpr)
    getter? negated : Bool
    getter? nullable : Bool

    @const_set_i64 : Set(Int64)? = nil
    @const_set_f64 : Set(Float64)? = nil
    @const_set_str : Set(String)? = nil
    @const_set_bool : Set(Bool)? = nil
    @const_has_null : Bool = false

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
          s = Set(String).new
          @list.each do |e|
            sv = e.as(PhysicalLiteral).value
            if sv.null?
              @const_has_null = true
            elsif sv.value.is_a?(String)
              s << sv.value.as(String)
            end
          end
          @const_set_str = s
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

    def data_type : Columnar::DataType
      Columnar::DataType.boolean
    end

    def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      len = batch.row_count
      if @list.empty?
        bm = Columnar::ValidityBitmap.new_filled(len, @negated, pool: pool)
        return Columnar::BooleanArray.new(bm, nil, len)
      end

      raw = @expr.evaluate(batch, pool)
      begin
        dense = Querious.materialize_if_constant(raw, pool)
        begin
          if @const_set_i64 || @const_set_f64 || @const_set_str || @const_set_bool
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

    def to_s(io : IO) : Nil
      io << '(' << @expr << (@negated ? " NOT IN (" : " IN (") << @list.map(&.to_s).join(", ") << "))"
    end

    private def eval_const_set(col : Columnar::ColumnArray, len : Int32, pool : Columnar::MemoryPool) : Columnar::BooleanArray
      words = Columnar::ValidityBitmap.words_for_bits(len)
      val_buf = Columnar::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
      val_ptr = val_buf.data_ptr
      vb = Columnar::ValidityBitmapBuilder.new(len, pool: pool)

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
                  elsif ss = @const_set_str
                    ss.includes?(String.new(col.as(Columnar::Utf8ViewArray).raw_bytes(i)))
                  elsif sb = @const_set_bool
                    sb.includes?(col.as(Columnar::BooleanArray).raw_value(i))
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
        Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, len), vb.finish, len)
      rescue ex
        val_buf.release
        vb.release
        raise ex
      end
    end

    private def eval_dynamic_list(col : Columnar::ColumnArray, batch : Columnar::RecordBatch, len : Int32, pool : Columnar::MemoryPool) : Columnar::BooleanArray
      list_cols = Array(Columnar::ColumnArray).new(@list.size)
      begin
        @list.each do |e|
          r = e.evaluate(batch, pool)
          d = Querious.materialize_if_constant(r, pool)
          r.release unless d.same?(r)
          list_cols << d
        end

        words = Columnar::ValidityBitmap.words_for_bits(len)
        val_buf = Columnar::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
        val_ptr = val_buf.data_ptr
        vb = Columnar::ValidityBitmapBuilder.new(len, pool: pool)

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
          Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, len), vb.finish, len)
        rescue ex
          val_buf.release
          vb.release
          raise ex
        end
      ensure
        list_cols.each(&.release)
      end
    end

    private def cells_equal?(a : Columnar::ColumnArray, ra : Int32, b : Columnar::ColumnArray, rb : Int32) : Bool
      case a
      when Columnar::Utf8ViewArray
        a.raw_bytes(ra) == b.as(Columnar::Utf8ViewArray).raw_bytes(rb)
      when Columnar::BooleanArray
        a.raw_value(ra) == b.as(Columnar::BooleanArray).raw_value(rb)
      when Columnar::Float64Array, Columnar::Float32Array
        read_col_f64(a, ra) == read_col_f64(b, rb)
      else
        read_col_i64(a, ra) == read_col_i64(b, rb)
      end
    end

    private def read_col_i64(col : Columnar::ColumnArray, row : Int32) : Int64
      case col
      when Columnar::Int8Array   then col.raw_value(row).to_i64
      when Columnar::Int16Array  then col.raw_value(row).to_i64
      when Columnar::Int32Array  then col.raw_value(row).to_i64
      when Columnar::Int64Array  then col.raw_value(row)
      when Columnar::UInt8Array  then col.raw_value(row).to_i64
      when Columnar::UInt16Array then col.raw_value(row).to_i64
      when Columnar::UInt32Array then col.raw_value(row).to_i64
      when Columnar::UInt64Array then col.raw_value(row).to_i64!
      else                            raise TypeError.new("Cannot read Int64 from #{col.class}")
      end
    end

    private def read_col_f64(col : Columnar::ColumnArray, row : Int32) : Float64
      case col
      when Columnar::Float64Array then col.raw_value(row)
      when Columnar::Float32Array then col.raw_value(row).to_f64
      else                             read_col_i64(col, row).to_f64
      end
    end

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
    getter left : PhysicalExpr
    getter op : ExtendedBinaryOp
    getter right : PhysicalExpr
    getter data_type : Columnar::DataType
    getter? nullable : Bool

    def initialize(
      @left : PhysicalExpr,
      @op : ExtendedBinaryOp,
      @right : PhysicalExpr,
      @data_type : Columnar::DataType,
      @nullable : Bool,
    )
    end

    def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      l_raw = @left.evaluate(batch, pool)
      begin
        r_raw = @right.evaluate(batch, pool)
        begin
          if @op.is_distinct_from?
            return Columnar::Kernels.is_distinct_from(l_raw, r_raw, pool)
          elsif @op.is_not_distinct_from?
            return Columnar::Kernels.is_not_distinct_from(l_raw, r_raw, pool)
          end

          l = Querious.materialize_if_constant(l_raw, pool)
          begin
            r = Querious.materialize_if_constant(r_raw, pool)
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

    def to_s(io : IO) : Nil
      io << '(' << @left << ' ' << @op.symbol << ' ' << @right << ')'
    end

    private def eval_op(l : Columnar::ColumnArray, r : Columnar::ColumnArray, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      if l.is_a?(Columnar::NullColumnArray) || r.is_a?(Columnar::NullColumnArray)
        return ScalarValue.null(@data_type).to_array(l.length, pool)
      end

      case @op
      when .concat?
        if l.is_a?(Columnar::ListArray) && r.is_a?(Columnar::ListArray)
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

    private def eval_string_concat(l : Columnar::ColumnArray, r : Columnar::ColumnArray, pool : Columnar::MemoryPool) : Columnar::Utf8ViewArray
      len = l.length
      la = l.as(Columnar::Utf8ViewArray)
      ra = r.as(Columnar::Utf8ViewArray)
      builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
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

    private def eval_list_concat(l : Columnar::ListArray, r : Columnar::ListArray, pool : Columnar::MemoryPool) : Columnar::ListArray
      len = l.length
      list_builder = Columnar::ListArrayBuilder.new(len, pool: pool)
      parts = [] of Columnar::ColumnArray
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
                  Columnar::Kernels.concat_arrays(parts, pool)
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

    private def eval_mod(l : Columnar::ColumnArray, r : Columnar::ColumnArray, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      case l
      when Columnar::Int8Array    then Columnar::Kernels.rem(l, r.as(Columnar::Int8Array), pool)
      when Columnar::Int16Array   then Columnar::Kernels.rem(l, r.as(Columnar::Int16Array), pool)
      when Columnar::Int32Array   then Columnar::Kernels.rem(l, r.as(Columnar::Int32Array), pool)
      when Columnar::Int64Array   then Columnar::Kernels.rem(l, r.as(Columnar::Int64Array), pool)
      when Columnar::UInt8Array   then Columnar::Kernels.rem(l, r.as(Columnar::UInt8Array), pool)
      when Columnar::UInt16Array  then Columnar::Kernels.rem(l, r.as(Columnar::UInt16Array), pool)
      when Columnar::UInt32Array  then Columnar::Kernels.rem(l, r.as(Columnar::UInt32Array), pool)
      when Columnar::UInt64Array  then Columnar::Kernels.rem(l, r.as(Columnar::UInt64Array), pool)
      when Columnar::Float32Array then Columnar::Kernels.rem(l, r.as(Columnar::Float32Array), pool)
      when Columnar::Float64Array then Columnar::Kernels.rem(l, r.as(Columnar::Float64Array), pool)
      else
        raise UnsupportedError.new("Modulo % not supported for #{l.data_type}")
      end
    end

    private def eval_bitwise(l : Columnar::ColumnArray, r : Columnar::ColumnArray, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      case l
      when Columnar::Int8Array   then dispatch_bitwise(l, r.as(Columnar::Int8Array), pool)
      when Columnar::Int16Array  then dispatch_bitwise(l, r.as(Columnar::Int16Array), pool)
      when Columnar::Int32Array  then dispatch_bitwise(l, r.as(Columnar::Int32Array), pool)
      when Columnar::Int64Array  then dispatch_bitwise(l, r.as(Columnar::Int64Array), pool)
      when Columnar::UInt8Array  then dispatch_bitwise(l, r.as(Columnar::UInt8Array), pool)
      when Columnar::UInt16Array then dispatch_bitwise(l, r.as(Columnar::UInt16Array), pool)
      when Columnar::UInt32Array then dispatch_bitwise(l, r.as(Columnar::UInt32Array), pool)
      when Columnar::UInt64Array then dispatch_bitwise(l, r.as(Columnar::UInt64Array), pool)
      else
        raise UnsupportedError.new("Bitwise op #{@op.symbol} not supported for #{l.data_type}")
      end
    end

    private def dispatch_bitwise(
      l : Columnar::PrimitiveArray(T),
      r : Columnar::PrimitiveArray(T),
      pool : Columnar::MemoryPool,
    ) : Columnar::PrimitiveArray(T) forall T
      case @op
      when .bit_and?     then Columnar::Kernels.bit_and(l, r, pool)
      when .bit_or?      then Columnar::Kernels.bit_or(l, r, pool)
      when .bit_xor?     then Columnar::Kernels.bit_xor(l, r, pool)
      when .shift_left?  then Columnar::Kernels.shl(l, r, pool)
      when .shift_right? then Columnar::Kernels.shr(l, r, pool)
      else                    raise UnsupportedError.new("Not a bitwise op: #{@op}")
      end
    end
  end

  # Physical `IS [NOT] TRUE` / `IS [NOT] FALSE` (never returns NULL).
  class PhysicalIsBool < PhysicalExpr
    getter expr : PhysicalExpr
    getter? expected : Bool
    getter? negated : Bool

    def initialize(@expr : PhysicalExpr, @expected : Bool, @negated : Bool = false)
    end

    def data_type : Columnar::DataType
      Columnar::DataType.boolean
    end

    def nullable? : Bool
      false
    end

    def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      raw = @expr.evaluate(batch, pool)
      begin
        len = raw.length
        if raw.is_a?(Columnar::NullColumnArray)
          # NULL IS TRUE => false; NULL IS NOT TRUE => true
          bm = Columnar::ValidityBitmap.new_filled(len, @negated, pool: pool)
          return Columnar::BooleanArray.new(bm, nil, len)
        end
        dense = Querious.materialize_if_constant(raw, pool)
        begin
          barr = dense.as(Columnar::BooleanArray)
          words = Columnar::ValidityBitmap.words_for_bits(len)
          val_buf = Columnar::AlignedBuffer.allocate(words.to_i64 * 8, pool: pool, zero: true)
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
          Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, len), nil, len)
        ensure
          dense.release unless dense.same?(raw)
        end
      ensure
        raw.release
      end
    end

    def to_s(io : IO) : Nil
      io << '(' << @expr << (@negated ? " IS NOT " : " IS ") << (@expected ? "TRUE" : "FALSE") << ')'
    end
  end

  # Physical `ARRAY[e1, e2, ...]` constructor building a `ListArray`.
  class PhysicalArrayLiteral < PhysicalExpr
    getter elements : Array(PhysicalExpr)
    getter data_type : Columnar::DataType

    def initialize(@elements : Array(PhysicalExpr), @data_type : Columnar::DataType)
    end

    def nullable? : Bool
      false
    end

    def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      row_count = batch.row_count
      elem_type = @data_type.list_element_type
      k = @elements.size
      if k == 0
        list_builder = Columnar::ListArrayBuilder.new(row_count, pool: pool)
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

      eval_cols = Array(Columnar::ColumnArray).new(k)
      begin
        @elements.each do |e|
          raw = e.evaluate(batch, pool)
          dense = Querious.materialize_if_constant(raw, pool)
          raw.release unless dense.same?(raw)
          eval_cols << dense
        end

        # Interleave row-by-row: for each row r, append element columns 0...k at row r
        # Using concat_arrays of per-element columns + single SelectionVector gather!
        total = row_count * k
        concat_all = Columnar::Kernels.concat_arrays(eval_cols, pool)
        begin
          indices = Array(UInt32).new(total)
          row_count.times do |r|
            k.times do |c|
              indices << (c * row_count + r).to_u32
            end
          end
          sel = Columnar::SelectionVector.from_indices(indices, pool: pool)
          begin
            flat_values = Columnar::Kernels.take(concat_all, sel, pool)
            list_builder = Columnar::ListArrayBuilder.new(row_count, pool: pool)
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

    def to_s(io : IO) : Nil
      io << "ARRAY[" << @elements.map(&.to_s).join(", ") << ']'
    end
  end

  # Physical 1-based subscript `expr[index]` on `ListArray` or `MapArray`.
  class PhysicalSubscript < PhysicalExpr
    getter expr : PhysicalExpr
    getter index : PhysicalExpr
    getter data_type : Columnar::DataType

    def initialize(@expr : PhysicalExpr, @index : PhysicalExpr, @data_type : Columnar::DataType)
    end

    def nullable? : Bool
      true
    end

    def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      row_count = batch.row_count
      src_raw = @expr.evaluate(batch, pool)
      begin
        idx_raw = @index.evaluate(batch, pool)
        begin
          src = Querious.materialize_if_constant(src_raw, pool)
          begin
            idx = Querious.materialize_if_constant(idx_raw, pool)
            begin
              case src
              when Columnar::ListArray
                eval_list_subscript(src, idx, row_count, pool)
              when Columnar::MapArray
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

    def to_s(io : IO) : Nil
      io << @expr << '[' << @index << ']'
    end

    private def eval_list_subscript(
      list_arr : Columnar::ListArray,
      idx_arr : Columnar::ColumnArray,
      row_count : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
      gather = Array(Int32).new(row_count, -1)
      row_count.times do |r|
        next if list_arr.null?(r) || idx_arr.null?(r)
        one_based = read_idx_i64(idx_arr, r)
        next if one_based < 1_i64
        s, e = list_arr.value_range(r)
        pos = s.to_i64 + (one_based - 1_i64)
        gather[r] = pos.to_i32 if pos < e.to_i64
      end
      Columnar::Kernels.take_nullable(list_arr.values, gather, pool)
    end

    private def eval_map_subscript(
      map_arr : Columnar::MapArray,
      key_arr : Columnar::ColumnArray,
      row_count : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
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
      Columnar::Kernels.take_nullable(vals_col, gather, pool)
    end

    private def key_equals?(a : Columnar::ColumnArray, ai : Int32, b : Columnar::ColumnArray, bi : Int32) : Bool
      case {a, b}
      when {Columnar::Utf8ViewArray, Columnar::Utf8ViewArray}
        a.raw_bytes(ai) == b.raw_bytes(bi)
      when {Columnar::Int64Array, Columnar::Int64Array}
        a.raw_value(ai) == b.raw_value(bi)
      when {Columnar::Int32Array, Columnar::Int32Array}
        a.raw_value(ai) == b.raw_value(bi)
      when {Columnar::Int32Array, Columnar::Int64Array}
        a.raw_value(ai).to_i64 == b.raw_value(bi)
      when {Columnar::Int64Array, Columnar::Int32Array}
        a.raw_value(ai) == b.raw_value(bi).to_i64
      else
        false
      end
    end

    private def read_idx_i64(col : Columnar::ColumnArray, row : Int32) : Int64
      case col
      when Columnar::Int64Array  then col.raw_value(row)
      when Columnar::Int32Array  then col.raw_value(row).to_i64
      when Columnar::Int16Array  then col.raw_value(row).to_i64
      when Columnar::Int8Array   then col.raw_value(row).to_i64
      when Columnar::UInt64Array then col.raw_value(row).to_i64!
      when Columnar::UInt32Array then col.raw_value(row).to_i64
      when Columnar::UInt16Array then col.raw_value(row).to_i64
      when Columnar::UInt8Array  then col.raw_value(row).to_i64
      else                            raise TypeError.new("Array subscript index must be integer, got #{col.data_type}")
      end
    end
  end

  # Physical struct field extraction `s.field` on a `StructArray`.
  class PhysicalGetField < PhysicalExpr
    getter expr : PhysicalExpr
    getter field_name : String
    getter field_index : Int32
    getter data_type : Columnar::DataType

    def initialize(
      @expr : PhysicalExpr,
      @field_name : String,
      @field_index : Int32,
      @data_type : Columnar::DataType,
    )
    end

    def nullable? : Bool
      true
    end

    def evaluate(batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      raw = @expr.evaluate(batch, pool)
      begin
        dense = Querious.materialize_if_constant(raw, pool)
        begin
          st = dense.as(Columnar::StructArray)
          child = st.child(@field_index)
          if sv = st.validity
            # Propagate struct-level nulls onto the extracted field via take_nullable
            gather = Array(Int32).new(st.length) { |i| sv.valid?(i) ? i : -1 }
            Columnar::Kernels.take_nullable(child, gather, pool)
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

    def to_s(io : IO) : Nil
      io << @expr << '.' << @field_name
    end
  end

  # Compiles a `LogicalExpr` into an index-bound `PhysicalExpr` against `schema`,
  # inserting automatic numeric coercions and folding literal casts at compile time.
  module PhysicalExprCompiler
    extend self

    def compile(expr : LogicalExpr, schema : Columnar::Schema) : PhysicalExpr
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
                          PhysicalCast.format_timestamp(raw, src_dt.time_unit || Columnar::TimeUnit::Nanosecond)
                        elsif src_dt.decimal128? && raw.is_a?(Int128)
                          Columnar::Decimal128Array.format_i128(raw, src_dt.decimal_scale.to_i32)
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
          PhysicalExtendedBinary.new(left, expr.op, right, Columnar::DataType.boolean, false)
        when .concat?
          if left.data_type.list? && right.data_type.list?
            out_dt = expr.data_type(schema)
            PhysicalExtendedBinary.new(left, expr.op, right, out_dt, left.nullable? || right.nullable?)
          else
            left = coerce_operand(left, Columnar::DataType.utf8_view) unless left.data_type.string? || left.data_type.kind.null?
            right = coerce_operand(right, Columnar::DataType.utf8_view) unless right.data_type.string? || right.data_type.kind.null?
            PhysicalExtendedBinary.new(left, expr.op, right, Columnar::DataType.utf8_view, left.nullable? || right.nullable?)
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
          elsif left.data_type != right.data_type
            if expr.op.mul? && left.data_type.decimal128? && right.data_type.decimal128?
              # Columnar::Kernels.mul multiplies Decimal128(p1, s1) * Decimal128(p2, s2) directly
              # producing Decimal128(min(38, p1+p2), s1+s2) without rescaling both to common_type!
            else
              target = TypeCoercion.common_type(left.data_type, right.data_type)
              left = coerce_operand(left, target)
              right = coerce_operand(right, target)
            end
          end
        end

        out_type = if expr.op.logical? || expr.op.comparison?
                     Columnar::DataType.boolean
                   else
                     expr.data_type(schema)
                   end
        PhysicalBinary.new(left, expr.op, right, out_type, left.nullable? || right.nullable?)
      else
        raise UnsupportedError.new("Cannot compile LogicalExpr #{expr.class}")
      end
    end

    private def coerce_operand(operand : PhysicalExpr, target : Columnar::DataType) : PhysicalExpr
      return operand if operand.data_type == target

      if operand.is_a?(PhysicalLiteral)
        PhysicalLiteral.new(operand.value.cast_to(target, strict: true))
      else
        PhysicalCast.new(operand, target, strict: true)
      end
    end

    # Narrow an integer `ScalarValue` to `target` without loss if it fits in `target`'s exact range.
    private def try_narrow_int_literal(sv : ScalarValue, target : Columnar::DataType) : ScalarValue?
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
end
