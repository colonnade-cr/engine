require "querious-columnar"

module Querious
  # User-Defined Aggregate Function (UDAF) contract.
  module AggregateUDF
    abstract def name : String
    abstract def return_type(arg_types : Array(Columnar::DataType)) : Columnar::DataType

    def nullable?(arg_nullables : Array(Bool)) : Bool
      true
    end

    def supports_partial_merge? : Bool
      false
    end

    def state_types(arg_types : Array(Columnar::DataType)) : Array(Columnar::DataType)
      [return_type(arg_types)]
    end

    abstract def create_accumulator(
      arg_types : Array(Columnar::DataType),
      pool : Columnar::MemoryPool,
    ) : GroupsAccumulator
  end

  # Ergonomic factory-block wrapper for creating custom `AggregateUDF`s.
  class BlockAggregateUDF
    include AggregateUDF

    getter name : String
    @return_type : Columnar::DataType
    @nullable : Bool
    @supports_partial : Bool
    @factory : Proc(Array(Columnar::DataType), Columnar::MemoryPool, GroupsAccumulator)

    def initialize(
      @name : String,
      @return_type : Columnar::DataType,
      @nullable : Bool = true,
      @supports_partial : Bool = false,
      &factory : Array(Columnar::DataType), Columnar::MemoryPool -> GroupsAccumulator
    )
      @factory = factory
    end

    def return_type(arg_types : Array(Columnar::DataType)) : Columnar::DataType
      @return_type
    end

    def nullable?(arg_nullables : Array(Bool)) : Bool
      @nullable
    end

    def supports_partial_merge? : Bool
      @supports_partial
    end

    def create_accumulator(
      arg_types : Array(Columnar::DataType),
      pool : Columnar::MemoryPool,
    ) : GroupsAccumulator
      @factory.call(arg_types, pool)
    end
  end

  # `MIN` / `MAX` / `FIRST` / `LAST` accumulator for `BooleanArray` (`false < true`).
  class BoolExtremumGroupsAccumulator < GroupsAccumulator
    @mode : ExtremumGroupsAccumulator::Mode
    @pool : Columnar::MemoryPool
    @vals = [] of Bool?

    def initialize(@mode : ExtremumGroupsAccumulator::Mode, @pool : Columnar::MemoryPool = Columnar::MemoryPool.default)
    end

    def output_type : Columnar::DataType
      Columnar::DataType.boolean
    end

    def update_batch(
      values : Columnar::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Columnar::BooleanArray)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        update_one(group_ids[i], arr.raw_value(i))
      end
    end

    def update_batch_indexed(
      values : Columnar::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Columnar::BooleanArray)
      ensure_groups(total_groups)
      count.times do |k|
        row = row_indices[k]
        next if arr.null?(row)
        update_one(group_ids[k], arr.raw_value(row))
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      result = Array(Bool?).new(total_groups) { |g| g < @vals.size ? @vals[g] : nil }
      Columnar::BooleanArray.from_nullable(result, pool: pool)
    end

    def release : Nil
      @vals.clear
    end

    private def ensure_groups(needed : Int32) : Nil
      while @vals.size < needed
        @vals << nil
      end
    end

    private def update_one(gid : Int32, val : Bool) : Nil
      cur = @vals[gid]
      if cur.nil?
        @vals[gid] = val
        return
      end
      case @mode
      when .min?  then @vals[gid] = false if !val
      when .max?  then @vals[gid] = true if val
      when .last? then @vals[gid] = val
      when .first?
      end
    end
  end

  # `MIN` / `MAX` / `FIRST` / `LAST` accumulator for `Decimal128Array`.
  class Decimal128ExtremumGroupsAccumulator < GroupsAccumulator
    @mode : ExtremumGroupsAccumulator::Mode
    @data_type : Columnar::DataType
    @pool : Columnar::MemoryPool
    @vals = [] of Int128?

    def initialize(
      @mode : ExtremumGroupsAccumulator::Mode,
      @data_type : Columnar::DataType,
      @pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
    )
    end

    def output_type : Columnar::DataType
      @data_type
    end

    def update_batch(
      values : Columnar::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Columnar::Decimal128Array)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        update_one(group_ids[i], arr.raw_value(i))
      end
    end

    def update_batch_indexed(
      values : Columnar::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Columnar::Decimal128Array)
      ensure_groups(total_groups)
      count.times do |k|
        row = row_indices[k]
        next if arr.null?(row)
        update_one(group_ids[k], arr.raw_value(row))
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      builder = Columnar::Decimal128ArrayBuilder.new(@data_type, total_groups, pool: pool)
      begin
        total_groups.times do |g|
          if g < @vals.size && (v = @vals[g])
            builder.append(v)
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

    def release : Nil
      @vals.clear
    end

    private def ensure_groups(needed : Int32) : Nil
      while @vals.size < needed
        @vals << nil
      end
    end

    private def update_one(gid : Int32, val : Int128) : Nil
      cur = @vals[gid]
      if cur.nil?
        @vals[gid] = val
        return
      end
      case @mode
      when .min?  then @vals[gid] = val if val < cur
      when .max?  then @vals[gid] = val if val > cur
      when .last? then @vals[gid] = val
      when .first?
      end
    end
  end

  # `MIN` / `MAX` / `FIRST` / `LAST` accumulator for `BinaryViewArray`.
  class BinaryExtremumGroupsAccumulator < GroupsAccumulator
    @mode : ExtremumGroupsAccumulator::Mode
    @pool : Columnar::MemoryPool
    @vals = [] of Bytes?

    def initialize(@mode : ExtremumGroupsAccumulator::Mode, @pool : Columnar::MemoryPool = Columnar::MemoryPool.default)
    end

    def output_type : Columnar::DataType
      Columnar::DataType.binary_view
    end

    def update_batch(
      values : Columnar::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Columnar::BinaryViewArray)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        update_one(group_ids[i], arr.raw_bytes(i).dup)
      end
    end

    def update_batch_indexed(
      values : Columnar::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Columnar::BinaryViewArray)
      ensure_groups(total_groups)
      count.times do |k|
        row = row_indices[k]
        next if arr.null?(row)
        update_one(group_ids[k], arr.raw_bytes(row).dup)
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      builder = Columnar::BinaryViewArrayBuilder.new(total_groups, pool: pool)
      begin
        total_groups.times do |g|
          if g < @vals.size && (v = @vals[g])
            builder.append(v)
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

    def release : Nil
      @vals.clear
    end

    private def ensure_groups(needed : Int32) : Nil
      while @vals.size < needed
        @vals << nil
      end
    end

    private def update_one(gid : Int32, val : Bytes) : Nil
      cur = @vals[gid]
      if cur.nil?
        @vals[gid] = val
        return
      end
      cmp = compare_bytes(val, cur)
      case @mode
      when .min?  then @vals[gid] = val if cmp < 0
      when .max?  then @vals[gid] = val if cmp > 0
      when .last? then @vals[gid] = val
      when .first?
      end
    end

    private def compare_bytes(a : Bytes, b : Bytes) : Int32
      min_len = Math.min(a.size, b.size)
      if min_len > 0
        c = Columnar::AlignedLibC.memcmp(a.to_unsafe.as(Void*), b.to_unsafe.as(Void*), min_len.to_u64)
        return c if c != 0
      end
      a.size <=> b.size
    end
  end

  # `SUM(Decimal128)` accumulator -> `Decimal128(38, scale)`.
  class Decimal128SumGroupsAccumulator < GroupsAccumulator
    @data_type : Columnar::DataType
    @pool : Columnar::MemoryPool
    @sums = [] of Int128
    @seen = [] of Bool

    def initialize(src_type : Columnar::DataType, @pool : Columnar::MemoryPool = Columnar::MemoryPool.default)
      @data_type = Columnar::DataType.decimal128(38, src_type.decimal_scale)
    end

    def output_type : Columnar::DataType
      @data_type
    end

    def update_batch(
      values : Columnar::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Columnar::Decimal128Array)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        gid = group_ids[i]
        @sums[gid] = @sums[gid] + arr.raw_value(i)
        @seen[gid] = true
      end
    end

    def update_batch_indexed(
      values : Columnar::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Columnar::Decimal128Array)
      ensure_groups(total_groups)
      count.times do |k|
        row = row_indices[k]
        next if arr.null?(row)
        gid = group_ids[k]
        @sums[gid] = @sums[gid] + arr.raw_value(row)
        @seen[gid] = true
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      builder = Columnar::Decimal128ArrayBuilder.new(@data_type, total_groups, pool: pool)
      begin
        total_groups.times do |g|
          if g < @seen.size && @seen[g]
            builder.append(@sums[g])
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

    def release : Nil
      @sums.clear
      @seen.clear
    end

    private def ensure_groups(needed : Int32) : Nil
      while @sums.size < needed
        @sums << 0_i128
        @seen << false
      end
    end
  end

  # `BOOL_AND` / `EVERY` and `BOOL_OR` accumulator -> `BooleanArray` (mergeable).
  class BoolLogicalGroupsAccumulator < GroupsAccumulator
    @is_and : Bool
    @pool : Columnar::MemoryPool
    @vals = [] of Bool?

    def initialize(@is_and : Bool, @pool : Columnar::MemoryPool = Columnar::MemoryPool.default)
    end

    def output_type : Columnar::DataType
      Columnar::DataType.boolean
    end

    def update_batch(
      values : Columnar::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Columnar::BooleanArray)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        update_one(group_ids[i], arr.raw_value(i))
      end
    end

    def update_batch_indexed(
      values : Columnar::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Columnar::BooleanArray)
      ensure_groups(total_groups)
      count.times do |k|
        row = row_indices[k]
        next if arr.null?(row)
        update_one(group_ids[k], arr.raw_value(row))
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      result = Array(Bool?).new(total_groups) { |g| g < @vals.size ? @vals[g] : nil }
      Columnar::BooleanArray.from_nullable(result, pool: pool)
    end

    def release : Nil
      @vals.clear
    end

    private def ensure_groups(needed : Int32) : Nil
      while @vals.size < needed
        @vals << nil
      end
    end

    private def update_one(gid : Int32, v : Bool) : Nil
      cur = @vals[gid]
      if cur.nil?
        @vals[gid] = v
      elsif @is_and
        @vals[gid] = cur && v
      else
        @vals[gid] = cur || v
      end
    end
  end

  # `BIT_AND`, `BIT_OR`, `BIT_XOR` accumulator for integer columns (mergeable).
  class BitwiseGroupsAccumulator(T) < GroupsAccumulator
    enum Mode : UInt8
      And
      Or
      Xor
    end

    @mode : Mode
    @data_type : Columnar::DataType
    @pool : Columnar::MemoryPool
    @vals : Columnar::AlignedBuffer? = nil
    @seen : Columnar::AlignedBuffer? = nil
    @cap : Int32 = 0

    def initialize(
      @mode : Mode,
      @data_type : Columnar::DataType = Columnar::PrimitiveArray(T).default_data_type,
      @pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
    )
    end

    def output_type : Columnar::DataType
      @data_type
    end

    def update_batch(
      values : Columnar::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Columnar::PrimitiveArray(T))
      ensure_capacity(total_groups)
      out_ptr = @vals.not_nil!.as_ptr(T)
      seen_ptr = @seen.not_nil!.data_ptr
      v_ptr = arr.values_ptr
      valid = arr.validity

      i = 0
      while i < row_count
        if valid.nil? || valid.valid?(i)
          update_one(out_ptr, seen_ptr, group_ids[i], v_ptr[i])
        end
        i += 1
      end
    end

    def update_batch_indexed(
      values : Columnar::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Columnar::PrimitiveArray(T))
      ensure_capacity(total_groups)
      out_ptr = @vals.not_nil!.as_ptr(T)
      seen_ptr = @seen.not_nil!.data_ptr
      v_ptr = arr.values_ptr
      valid = arr.validity

      k = 0
      while k < count
        row = row_indices[k]
        if valid.nil? || valid.valid?(row)
          update_one(out_ptr, seen_ptr, group_ids[k], v_ptr[row])
        end
        k += 1
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      out_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(T), pool: pool, zero: true)
      vb = Columnar::ValidityBitmapBuilder.new(total_groups, pool: pool)
      if total_groups > 0 && (src = @vals) && (seen = @seen)
        Columnar::AlignedLibC.memcpy(out_buf.data_ptr.as(Void*), src.data_ptr.as(Void*), (total_groups * sizeof(T)).to_u64)
        seen_ptr = seen.data_ptr
        total_groups.times { |g| vb.append(seen_ptr[g] != 0_u8) }
      else
        total_groups.times { vb.append(false) }
      end
      Columnar::PrimitiveArray(T).new(out_buf, total_groups, vb.finish, @data_type)
    end

    def release : Nil
      @vals.try(&.release)
      @seen.try(&.release)
      @vals = nil
      @seen = nil
      @cap = 0
    end

    @[AlwaysInline]
    private def update_one(out_ptr : Pointer(T), seen_ptr : Pointer(UInt8), gid : Int32, val : T) : Nil
      if seen_ptr[gid] == 0_u8
        out_ptr[gid] = val
        seen_ptr[gid] = 1_u8
        return
      end
      case @mode
      when .and? then out_ptr[gid] &= val
      when .or?  then out_ptr[gid] |= val
      when .xor? then out_ptr[gid] ^= val
      end
    end

    private def ensure_capacity(needed : Int32) : Nil
      @vals, new_cap = StateBufferHelper.grow_buffer(@vals, @cap, needed, T, @pool, zero: true)
      @seen, _ = StateBufferHelper.grow_buffer(@seen, @cap, new_cap, UInt8, @pool, zero: true)
      @cap = new_cap
    end
  end

  # Parallel online Pébay `CORR(y, x)`, `COVAR_POP(y, x)`, `COVAR_SAMP(y, x)` accumulator.
  # Mergeable via 6 state columns: `[count, mean_x, mean_y, c_xy, m2_x, m2_y]`.
  class CovarCorrGroupsAccumulator < GroupsAccumulator
    enum Mode : UInt8
      Corr
      CovarPop
      CovarSamp
    end

    @mode : Mode
    @pool : Columnar::MemoryPool
    @counts = [] of Int64
    @mean_x = [] of Float64
    @mean_y = [] of Float64
    @c_xy = [] of Float64
    @m2_x = [] of Float64
    @m2_y = [] of Float64

    def initialize(@mode : Mode, @pool : Columnar::MemoryPool = Columnar::MemoryPool.default)
    end

    def output_type : Columnar::DataType
      Columnar::DataType.float64
    end

    def update_batch(
      values : Columnar::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      raise UnsupportedError.new("#{@mode} requires 2 arguments")
    end

    def update_batch_indexed(
      values : Columnar::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      raise UnsupportedError.new("#{@mode} requires 2 arguments")
    end

    def update_batch_pair(
      y_col : Columnar::ColumnArray,
      x_col : Columnar::ColumnArray,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      ensure_groups(total_groups)
      row_count.times do |i|
        next if y_col.null?(i) || x_col.null?(i)
        y = read_num_f64(y_col, i)
        x = read_num_f64(x_col, i)
        next if x.nan? || y.nan?
        add_pair(group_ids[i], x, y)
      end
    end

    def update_batch_pair_indexed(
      y_col : Columnar::ColumnArray,
      x_col : Columnar::ColumnArray,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      ensure_groups(total_groups)
      count.times do |k|
        row = row_indices[k]
        next if y_col.null?(row) || x_col.null?(row)
        y = read_num_f64(y_col, row)
        x = read_num_f64(x_col, row)
        next if x.nan? || y.nan?
        add_pair(group_ids[k], x, y)
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      out_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      out_ptr = out_buf.as_ptr(Float64)
      vb = Columnar::ValidityBitmapBuilder.new(total_groups, pool: pool)

      total_groups.times do |g|
        n = g < @counts.size ? @counts[g] : 0_i64
        case @mode
        when .covar_pop?
          if n >= 1_i64
            out_ptr[g] = @c_xy[g] / n.to_f64
            vb.append(true)
          else
            vb.append(false)
          end
        when .covar_samp?
          if n >= 2_i64
            out_ptr[g] = @c_xy[g] / (n - 1_i64).to_f64
            vb.append(true)
          else
            vb.append(false)
          end
        when .corr?
          if n >= 2_i64
            denom = Math.sqrt(@m2_x[g] * @m2_y[g])
            if denom > 0.0
              out_ptr[g] = @c_xy[g] / denom
              vb.append(true)
            else
              vb.append(false)
            end
          else
            vb.append(false)
          end
        end
      end

      Columnar::Float64Array.new(out_buf, total_groups, vb.finish)
    end

    def state(total_groups : Int32, pool : Columnar::MemoryPool) : Array(Columnar::ColumnArray)
      ensure_groups(total_groups)
      [
        Columnar::Int64Array.from_values(@counts[0, total_groups], pool: pool),
        Columnar::Float64Array.from_values(@mean_x[0, total_groups], pool: pool),
        Columnar::Float64Array.from_values(@mean_y[0, total_groups], pool: pool),
        Columnar::Float64Array.from_values(@c_xy[0, total_groups], pool: pool),
        Columnar::Float64Array.from_values(@m2_x[0, total_groups], pool: pool),
        Columnar::Float64Array.from_values(@m2_y[0, total_groups], pool: pool),
      ] of Columnar::ColumnArray
    end

    def merge_batch(
      states : Array(Columnar::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      in_n = states[0].as(Columnar::Int64Array).values_ptr
      in_mx = states[1].as(Columnar::Float64Array).values_ptr
      in_my = states[2].as(Columnar::Float64Array).values_ptr
      in_c = states[3].as(Columnar::Float64Array).values_ptr
      in_m2x = states[4].as(Columnar::Float64Array).values_ptr
      in_m2y = states[5].as(Columnar::Float64Array).values_ptr
      ensure_groups(total_groups)

      row_count.times do |i|
        nb = in_n[i]
        next if nb <= 0_i64
        gid = group_ids[i]
        na = @counts[gid]
        if na == 0_i64
          @counts[gid] = nb
          @mean_x[gid] = in_mx[i]
          @mean_y[gid] = in_my[i]
          @c_xy[gid] = in_c[i]
          @m2_x[gid] = in_m2x[i]
          @m2_y[gid] = in_m2y[i]
        else
          total = na + nb
          dx = in_mx[i] - @mean_x[gid]
          dy = in_my[i] - @mean_y[gid]
          weight = (na.to_f64 * nb.to_f64) / total.to_f64
          @mean_x[gid] += dx * (nb.to_f64 / total.to_f64)
          @mean_y[gid] += dy * (nb.to_f64 / total.to_f64)
          @c_xy[gid] += in_c[i] + dx * dy * weight
          @m2_x[gid] += in_m2x[i] + dx * dx * weight
          @m2_y[gid] += in_m2y[i] + dy * dy * weight
          @counts[gid] = total
        end
      end
    end

    def release : Nil
      @counts.clear
      @mean_x.clear
      @mean_y.clear
      @c_xy.clear
      @m2_x.clear
      @m2_y.clear
    end

    private def ensure_groups(needed : Int32) : Nil
      while @counts.size < needed
        @counts << 0_i64
        @mean_x << 0.0
        @mean_y << 0.0
        @c_xy << 0.0
        @m2_x << 0.0
        @m2_y << 0.0
      end
    end

    private def add_pair(gid : Int32, x : Float64, y : Float64) : Nil
      n = @counts[gid] + 1_i64
      @counts[gid] = n
      dx = x - @mean_x[gid]
      dy = y - @mean_y[gid]
      @mean_x[gid] += dx / n.to_f64
      @mean_y[gid] += dy / n.to_f64
      dx2 = x - @mean_x[gid]
      dy2 = y - @mean_y[gid]
      @c_xy[gid] += dx * dy2
      @m2_x[gid] += dx * dx2
      @m2_y[gid] += dy * dy2
    end

    private def read_num_f64(arr : Columnar::ColumnArray, row : Int32) : Float64
      case arr
      when Columnar::Float64Array then arr.raw_value(row)
      when Columnar::Float32Array then arr.raw_value(row).to_f64
      when Columnar::Int64Array   then arr.raw_value(row).to_f64
      when Columnar::Int32Array   then arr.raw_value(row).to_f64
      when Columnar::Int16Array   then arr.raw_value(row).to_f64
      when Columnar::Int8Array    then arr.raw_value(row).to_f64
      when Columnar::UInt64Array  then arr.raw_value(row).to_f64
      when Columnar::UInt32Array  then arr.raw_value(row).to_f64
      when Columnar::UInt16Array  then arr.raw_value(row).to_f64
      when Columnar::UInt8Array   then arr.raw_value(row).to_f64
      else                             raise UnsupportedError.new("CORR/COVAR requires numeric arguments, got #{arr.data_type}")
      end
    end
  end

  # Exact discrete `PERCENTILE_DISC(col, q)` accumulator -> `Float64`.
  class PercentileDiscGroupsAccumulator(Src) < GroupsAccumulator
    @quantile : Float64
    @pool : Columnar::MemoryPool
    @groups = [] of Array(Float64)

    def initialize(@quantile : Float64 = 0.5, @pool : Columnar::MemoryPool = Columnar::MemoryPool.default)
    end

    def output_type : Columnar::DataType
      Columnar::DataType.float64
    end

    def update_batch(
      values : Columnar::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Columnar::PrimitiveArray(Src))
      ensure_groups(total_groups)
      v_ptr = arr.values_ptr
      valid = arr.validity
      row_count.times do |i|
        next if valid && valid.null?(i)
        v = v_ptr[i].to_f64
        @groups[group_ids[i]] << v unless v.nan?
      end
    end

    def update_batch_indexed(
      values : Columnar::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Columnar::PrimitiveArray(Src))
      ensure_groups(total_groups)
      v_ptr = arr.values_ptr
      valid = arr.validity
      count.times do |k|
        row = row_indices[k]
        next if valid && valid.null?(row)
        v = v_ptr[row].to_f64
        @groups[group_ids[k]] << v unless v.nan?
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      out_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      out_ptr = out_buf.as_ptr(Float64)
      vb = Columnar::ValidityBitmapBuilder.new(total_groups, pool: pool)
      q = @quantile.clamp(0.0, 1.0)

      total_groups.times do |g|
        vals = g < @groups.size ? @groups[g] : nil
        if vals && !vals.empty?
          vals.sort!
          n = vals.size
          idx = if q == 0.0
                  0
                else
                  ((q * n.to_f64).ceil.to_i32 - 1).clamp(0, n - 1)
                end
          out_ptr[g] = vals[idx]
          vb.append(true)
        else
          vb.append(false)
        end
      end

      Columnar::Float64Array.new(out_buf, total_groups, vb.finish)
    end

    def state(total_groups : Int32, pool : Columnar::MemoryPool) : Array(Columnar::ColumnArray)
      builder = Columnar::Utf8ViewArrayBuilder.new(total_groups, pool: pool)
      begin
        total_groups.times do |g|
          vals = g < @groups.size ? @groups[g] : nil
          if vals && !vals.empty?
            io = IO::Memory.new(vals.size * 8)
            vals.each { |v| io.write_bytes(v, IO::ByteFormat::LittleEndian) }
            builder.append_bytes(io.to_slice)
          else
            builder.append_null
          end
        end
        [builder.finish] of Columnar::ColumnArray
      rescue ex
        builder.release
        raise ex
      end
    end

    def merge_batch(
      states : Array(Columnar::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = states[0].as(Columnar::Utf8ViewArray)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        raw = arr.raw_bytes(i)
        n = raw.size // 8
        io = IO::Memory.new(raw, writable: false)
        target = @groups[group_ids[i]]
        n.times { target << io.read_bytes(Float64, IO::ByteFormat::LittleEndian) }
      end
    end

    def release : Nil
      @groups.clear
    end

    private def ensure_groups(needed : Int32) : Nil
      while @groups.size < needed
        @groups << [] of Float64
      end
    end
  end

  # Exact `SUM(DISTINCT col)` and `AVG(DISTINCT col)` accumulator (mergeable).
  class DistinctNumericGroupsAccumulator < GroupsAccumulator
    @is_avg : Bool
    @out_type : Columnar::DataType
    @pool : Columnar::MemoryPool
    @int_sets = [] of Set(Int64)
    @uint_sets = [] of Set(UInt64)
    @flt_sets = [] of Set(Float64)

    def initialize(
      @is_avg : Bool,
      @out_type : Columnar::DataType,
      @pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
    )
    end

    def output_type : Columnar::DataType
      @out_type
    end

    def update_batch(
      values : Columnar::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        record_val(group_ids[i], arr, i)
      end
    end

    def update_batch_indexed(
      values : Columnar::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!
      ensure_groups(total_groups)
      count.times do |k|
        row = row_indices[k]
        next if arr.null?(row)
        record_val(group_ids[k], arr, row)
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      if @out_type.kind.float64?
        out_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
        out_ptr = out_buf.as_ptr(Float64)
        vb = Columnar::ValidityBitmapBuilder.new(total_groups, pool: pool)
        total_groups.times do |g|
          s = g < @flt_sets.size ? @flt_sets[g] : nil
          if s && !s.empty?
            sum = 0.0
            s.each { |v| sum += v }
            out_ptr[g] = @is_avg ? (sum / s.size.to_f64) : sum
            vb.append(true)
          else
            vb.append(false)
          end
        end
        Columnar::Float64Array.new(out_buf, total_groups, vb.finish)
      elsif @out_type.kind.uint64?
        out_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(UInt64), pool: pool, zero: true)
        out_ptr = out_buf.as_ptr(UInt64)
        vb = Columnar::ValidityBitmapBuilder.new(total_groups, pool: pool)
        total_groups.times do |g|
          s = g < @uint_sets.size ? @uint_sets[g] : nil
          if s && !s.empty?
            sum = 0_u64
            s.each { |v| sum += v }
            out_ptr[g] = sum
            vb.append(true)
          else
            vb.append(false)
          end
        end
        Columnar::UInt64Array.new(out_buf, total_groups, vb.finish)
      else
        out_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(Int64), pool: pool, zero: true)
        out_ptr = out_buf.as_ptr(Int64)
        vb = Columnar::ValidityBitmapBuilder.new(total_groups, pool: pool)
        total_groups.times do |g|
          s = g < @int_sets.size ? @int_sets[g] : nil
          if s && !s.empty?
            sum = 0_i64
            s.each { |v| sum &+= v }
            out_ptr[g] = sum
            vb.append(true)
          else
            vb.append(false)
          end
        end
        Columnar::Int64Array.new(out_buf, total_groups, vb.finish)
      end
    end

    def state(total_groups : Int32, pool : Columnar::MemoryPool) : Array(Columnar::ColumnArray)
      builder = Columnar::Utf8ViewArrayBuilder.new(total_groups, pool: pool)
      begin
        total_groups.times do |g|
          if @out_type.kind.float64?
            s = g < @flt_sets.size ? @flt_sets[g] : nil
            if s && !s.empty?
              io = IO::Memory.new(s.size * 8)
              s.each { |v| io.write_bytes(v, IO::ByteFormat::LittleEndian) }
              builder.append_bytes(io.to_slice)
            else
              builder.append_null
            end
          elsif @out_type.kind.uint64?
            s = g < @uint_sets.size ? @uint_sets[g] : nil
            if s && !s.empty?
              io = IO::Memory.new(s.size * 8)
              s.each { |v| io.write_bytes(v, IO::ByteFormat::LittleEndian) }
              builder.append_bytes(io.to_slice)
            else
              builder.append_null
            end
          else
            s = g < @int_sets.size ? @int_sets[g] : nil
            if s && !s.empty?
              io = IO::Memory.new(s.size * 8)
              s.each { |v| io.write_bytes(v, IO::ByteFormat::LittleEndian) }
              builder.append_bytes(io.to_slice)
            else
              builder.append_null
            end
          end
        end
        [builder.finish] of Columnar::ColumnArray
      rescue ex
        builder.release
        raise ex
      end
    end

    def merge_batch(
      states : Array(Columnar::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = states[0].as(Columnar::Utf8ViewArray)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        raw = arr.raw_bytes(i)
        n = raw.size // 8
        io = IO::Memory.new(raw, writable: false)
        gid = group_ids[i]
        if @out_type.kind.float64?
          target = @flt_sets[gid]
          n.times { target << io.read_bytes(Float64, IO::ByteFormat::LittleEndian) }
        elsif @out_type.kind.uint64?
          target = @uint_sets[gid]
          n.times { target << io.read_bytes(UInt64, IO::ByteFormat::LittleEndian) }
        else
          target = @int_sets[gid]
          n.times { target << io.read_bytes(Int64, IO::ByteFormat::LittleEndian) }
        end
      end
    end

    def release : Nil
      @int_sets.clear
      @uint_sets.clear
      @flt_sets.clear
    end

    private def ensure_groups(needed : Int32) : Nil
      if @out_type.kind.float64?
        while @flt_sets.size < needed
          @flt_sets << Set(Float64).new
        end
      elsif @out_type.kind.uint64?
        while @uint_sets.size < needed
          @uint_sets << Set(UInt64).new
        end
      else
        while @int_sets.size < needed
          @int_sets << Set(Int64).new
        end
      end
    end

    private def record_val(gid : Int32, arr : Columnar::ColumnArray, row : Int32) : Nil
      if @out_type.kind.float64?
        v = case arr
            when Columnar::Float64Array then arr.raw_value(row)
            when Columnar::Float32Array then arr.raw_value(row).to_f64
            when Columnar::Int64Array   then arr.raw_value(row).to_f64
            when Columnar::Int32Array   then arr.raw_value(row).to_f64
            when Columnar::Int16Array   then arr.raw_value(row).to_f64
            when Columnar::Int8Array    then arr.raw_value(row).to_f64
            when Columnar::UInt64Array  then arr.raw_value(row).to_f64
            when Columnar::UInt32Array  then arr.raw_value(row).to_f64
            when Columnar::UInt16Array  then arr.raw_value(row).to_f64
            when Columnar::UInt8Array   then arr.raw_value(row).to_f64
            else                             raise UnsupportedError.new("SUM/AVG(DISTINCT) not supported for #{arr.data_type}")
            end
        @flt_sets[gid] << v unless v.nan?
      elsif @out_type.kind.uint64?
        @uint_sets[gid] << arr.as(Columnar::UInt64Array).raw_value(row)
      else
        v = case arr
            when Columnar::Int64Array  then arr.raw_value(row)
            when Columnar::Int32Array  then arr.raw_value(row).to_i64
            when Columnar::Int16Array  then arr.raw_value(row).to_i64
            when Columnar::Int8Array   then arr.raw_value(row).to_i64
            when Columnar::UInt32Array then arr.raw_value(row).to_i64
            when Columnar::UInt16Array then arr.raw_value(row).to_i64
            when Columnar::UInt8Array  then arr.raw_value(row).to_i64
            else                            raise UnsupportedError.new("SUM(DISTINCT) not supported for #{arr.data_type}")
            end
        @int_sets[gid] << v
      end
    end
  end
end
