require "../expr/logical_expr"
require "../expr/udf"
require "querious-columnar"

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
        return SchemaEvolution::NullColumnArray.new(batch.row_count)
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
      when Columnar::BooleanArray
        cast_from_boolean(arr, target, pool, strict)
      else
        raise UnsupportedError.new("PhysicalCast from #{arr.data_type} to #{target} not supported yet")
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
      when .timestamp?
        unit = target.time_unit || Columnar::TimeUnit::Nanosecond
        parse_utf8_int(arr, Int64, target, pool, strict) { |s| PhysicalCast.parse_timestamp_str(s, unit) }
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
      when "true", "t", "1", "yes", "y", "on"   then true
      when "false", "f", "0", "no", "n", "off"  then false
      else                                           nil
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
      when .timestamp?
        unit = target.time_unit || Columnar::TimeUnit::Nanosecond
        if v = parse_timestamp_str(s, unit)
          ScalarValue.new(target, v)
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
      case target.kind
      when .int8?    then Columnar::Kernels.cast_numeric(arr, Int8, pool, strict)
      when .int16?   then Columnar::Kernels.cast_numeric(arr, Int16, pool, strict)
      when .int32?   then Columnar::Kernels.cast_numeric(arr, Int32, pool, strict)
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
      when .utf8_view?
        len = arr.length
        ptr = arr.values_ptr
        valid = arr.validity
        builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
        begin
          len.times do |i|
            if valid && valid.null?(i)
              builder.append_null
            else
              builder.append(ptr[i].to_s)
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
        when Columnar::BooleanArray
          sv = scalar.value.as?(Bool)
          return nil unless !sv.nil? && (op.eq? || op.neq?)
          keep_same = (op.eq? && sv) || (op.neq? && !sv)
          keep_same ? arr.retain : Columnar::Kernels.not_bool(arr, pool)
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
        lb = l.as(Columnar::BooleanArray)
        rb = r.as(Columnar::BooleanArray)
        return op.and? ? Columnar::Kernels.and_kleene(lb, rb, pool) : Columnar::Kernels.or_kleene(lb, rb, pool)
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
      when Columnar::Utf8ViewArray
        eval_utf8_pair(l, r.as(Columnar::Utf8ViewArray), op, pool)
      else
        raise UnsupportedError.new("Binary op #{op} not supported for #{l.data_type} and #{r.data_type}")
      end
    end

    private def eval_utf8_pair(
      l : Columnar::Utf8ViewArray,
      r : Columnar::Utf8ViewArray,
      op : BinaryOp,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
      raise UnsupportedError.new("Binary op #{op} not supported for Utf8View") unless op.comparison?
      len = l.length
      words = Columnar::ValidityBitmap.words_for_bits(len)
      val_buf = Columnar::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
      val_ptr = val_buf.data_ptr
      out_valid = Columnar::ValidityBitmap.combine(l.validity, r.validity, pool)
      len.times do |i|
        next if out_valid && out_valid.null?(i)
        a = l.raw_bytes(i)
        b = r.raw_bytes(i)
        matched = case op
                  when .eq?  then a == b
                  when .neq? then a != b
                  else
                    min_len = Math.min(a.size, b.size)
                    cmp = min_len > 0 ? Columnar::AlignedLibC.memcmp(a.to_unsafe.as(Void*), b.to_unsafe.as(Void*), min_len.to_u64) : 0
                    cmp = a.size <=> b.size if cmp == 0
                    case op
                    when .lt?  then cmp < 0
                    when .lte? then cmp <= 0
                    when .gt?  then cmp > 0
                    else            cmp >= 0
                    end
                  end
        val_ptr[i >> 3] |= (1_u8 << (i & 7)) if matched
      end
      Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, len), out_valid, len)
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
      conds = Array(Columnar::BooleanArray).new(@branches.size)
      vals = Array(Columnar::ColumnArray).new(@branches.size)
      else_arr : Columnar::ColumnArray? = nil

      begin
        @branches.each do |c_expr, v_expr|
          c_raw = c_expr.evaluate(batch, pool)
          c_dense = Querious.materialize_if_constant(c_raw, pool)
          c_raw.release unless c_dense.same?(c_raw)
          conds << c_dense.as(Columnar::BooleanArray)

          v_raw = v_expr.evaluate(batch, pool)
          v_dense = Querious.materialize_if_constant(v_raw, pool)
          v_raw.release unless v_dense.same?(v_raw)
          vals << v_dense
        end

        if e = @else_expr
          e_raw = e.evaluate(batch, pool)
          e_dense = Querious.materialize_if_constant(e_raw, pool)
          e_raw.release unless e_dense.same?(e_raw)
          else_arr = e_dense
        end

        select_rows(conds, vals, else_arr, len, pool)
      ensure
        conds.each(&.release)
        vals.each(&.release)
        else_arr.try(&.release)
      end
    end

    def to_s(io : IO) : Nil
      io << "CASE ..."
    end

    private def select_rows(
      conds : Array(Columnar::BooleanArray),
      vals : Array(Columnar::ColumnArray),
      else_arr : Columnar::ColumnArray?,
      len : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
      case @data_type.kind
      when .int8?
        select_primitive(Int8, conds, vals, else_arr, len, pool)
      when .int16?
        select_primitive(Int16, conds, vals, else_arr, len, pool)
      when .int32?, .date32?
        select_primitive(Int32, conds, vals, else_arr, len, pool)
      when .int64?, .timestamp?, .duration?
        select_primitive(Int64, conds, vals, else_arr, len, pool)
      when .uint8?
        select_primitive(UInt8, conds, vals, else_arr, len, pool)
      when .uint16?
        select_primitive(UInt16, conds, vals, else_arr, len, pool)
      when .uint32?
        select_primitive(UInt32, conds, vals, else_arr, len, pool)
      when .uint64?
        select_primitive(UInt64, conds, vals, else_arr, len, pool)
      when .float64?
        select_primitive(Float64, conds, vals, else_arr, len, pool)
      when .float32?
        select_primitive(Float32, conds, vals, else_arr, len, pool)
      when .boolean?
        select_boolean(conds, vals, else_arr, len, pool)
      when .utf8_view?
        select_utf8(conds, vals, else_arr, len, pool)
      when .null?
        SchemaEvolution::NullColumnArray.new(len)
      else
        raise UnsupportedError.new("CASE not implemented for #{@data_type}")
      end
    end

    private def select_primitive(
      type : T.class,
      conds : Array(Columnar::BooleanArray),
      vals : Array(Columnar::ColumnArray),
      else_arr : Columnar::ColumnArray?,
      len : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::PrimitiveArray(T) forall T
      out_buf = Columnar::AlignedBuffer.allocate(len * sizeof(T), pool: pool, zero: true)
      out_ptr = out_buf.as_ptr(T)
      vb = Columnar::ValidityBitmapBuilder.new(len, pool: pool)
      typed_vals = vals.map(&.as(Columnar::PrimitiveArray(T)))
      typed_else = else_arr.try(&.as(Columnar::PrimitiveArray(T)))

      len.times do |r|
        matched = false
        conds.each_with_index do |c, b|
          if c.valid?(r) && c.raw_value(r)
            src = typed_vals[b]
            if src.valid?(r)
              out_ptr[r] = src.raw_value(r)
              vb.append(true)
            else
              vb.append(false)
            end
            matched = true
            break
          end
        end
        unless matched
          if te = typed_else
            if te.valid?(r)
              out_ptr[r] = te.raw_value(r)
              vb.append(true)
            else
              vb.append(false)
            end
          else
            vb.append(false)
          end
        end
      end

      Columnar::PrimitiveArray(T).new(out_buf, len, vb.finish, @data_type)
    end

    private def select_boolean(
      conds : Array(Columnar::BooleanArray),
      vals : Array(Columnar::ColumnArray),
      else_arr : Columnar::ColumnArray?,
      len : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::BooleanArray
      words = Columnar::ValidityBitmap.words_for_bits(len)
      val_buf = Columnar::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
      val_ptr = val_buf.data_ptr
      vb = Columnar::ValidityBitmapBuilder.new(len, pool: pool)
      typed_vals = vals.map(&.as(Columnar::BooleanArray))
      typed_else = else_arr.try(&.as(Columnar::BooleanArray))

      len.times do |r|
        matched = false
        conds.each_with_index do |c, b|
          if c.valid?(r) && c.raw_value(r)
            src = typed_vals[b]
            if src.valid?(r)
              val_ptr[r >> 3] |= (1_u8 << (r & 7)) if src.raw_value(r)
              vb.append(true)
            else
              vb.append(false)
            end
            matched = true
            break
          end
        end
        unless matched
          if te = typed_else
            if te.valid?(r)
              val_ptr[r >> 3] |= (1_u8 << (r & 7)) if te.raw_value(r)
              vb.append(true)
            else
              vb.append(false)
            end
          else
            vb.append(false)
          end
        end
      end

      Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, len), vb.finish, len)
    end

    private def select_utf8(
      conds : Array(Columnar::BooleanArray),
      vals : Array(Columnar::ColumnArray),
      else_arr : Columnar::ColumnArray?,
      len : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::Utf8ViewArray
      builder = Columnar::Utf8ViewArrayBuilder.new(len, pool: pool)
      typed_vals = vals.map(&.as(Columnar::Utf8ViewArray))
      typed_else = else_arr.try(&.as(Columnar::Utf8ViewArray))

      begin
        len.times do |r|
          matched = false
          conds.each_with_index do |c, b|
            if c.valid?(r) && c.raw_value(r)
              src = typed_vals[b]
              if src.valid?(r)
                builder.append_bytes(src.raw_bytes(r))
              else
                builder.append_null
              end
              matched = true
              break
            end
          end
          unless matched
            if te = typed_else
              if te.valid?(r)
                builder.append_bytes(te.raw_bytes(r))
              else
                builder.append_null
              end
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
  end

  # Physical `[NOT] LIKE` / `[NOT] ILIKE` expression with cached pattern compilation.
  class PhysicalLike < PhysicalExpr
    getter expr : PhysicalExpr
    getter pattern : PhysicalExpr
    getter? case_insensitive : Bool
    getter? negated : Bool
    getter escape : Char?

    @const_pattern : String? = nil
    @const_regex : Regex? = nil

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
        @const_regex = PhysicalLike.compile_like_regex(p, @case_insensitive, @escape)
      end
    end

    def data_type : Columnar::DataType
      Columnar::DataType.boolean
    end

    def nullable? : Bool
      @expr.nullable? || @pattern.nullable?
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
          vb = Columnar::ValidityBitmapBuilder.new(len, pool: pool)

          if const_re = @const_regex
            begin
              len.times do |i|
                if str_col.null?(i)
                  vb.append(false)
                else
                  s = String.new(str_col.raw_bytes(i))
                  matched = !const_re.match(s).nil?
                  matched = !matched if @negated
                  val_ptr[i >> 3] |= (1_u8 << (i & 7)) if matched
                  vb.append(true)
                end
              end
              return Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, len), vb.finish, len)
            rescue ex
              val_buf.release
              vb.release
              raise ex
            end
          end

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
                    matched = !last_re.not_nil!.match(s).nil?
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
        dt = expr.udf.return_type(compiled_args.map(&.data_type))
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
          else
            PhysicalLiteral.new(compiled.value.cast_to(expr.target_type, expr.strict?))
          end
        elsif compiled.data_type == expr.target_type
          compiled
        else
          PhysicalCast.new(compiled, expr.target_type, expr.strict?)
        end
      when BinaryExpr
        left = compile(expr.left, schema)
        right = compile(expr.right, schema)

        unless expr.op.logical?
          if expr.op.comparison? && left.data_type != right.data_type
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
          else
            target = TypeCoercion.common_type(left.data_type, right.data_type)
            left = coerce_operand(left, target)
            right = coerce_operand(right, target)
          end
        end

        out_type = if expr.op.logical? || expr.op.comparison?
                     Columnar::DataType.boolean
                   else
                     left.data_type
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
