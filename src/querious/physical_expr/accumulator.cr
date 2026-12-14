require "querious-columnar"

module Querious
  enum AggregateFunc : UInt8
    CountAll
    Count
    Sum
    Min
    Max
    Avg
    First
    Last
    Percentile

    def sql_name : String
      case self
      when .count_all?  then "COUNT"
      when .count?      then "COUNT"
      when .sum?        then "SUM"
      when .min?        then "MIN"
      when .max?        then "MAX"
      when .avg?        then "AVG"
      when .first?      then "FIRST"
      when .last?       then "LAST"
      when .percentile? then "PERCENTILE"
      else                   to_s.upcase
      end
    end
  end

  # Vectorized per-group accumulator (DataFusion `GroupsAccumulator` model).
  #
  # Instead of allocating one Crystal object per group, each accumulator stores
  # contiguous per-group state arrays indexed directly by `group_id` in off-GC
  # `AlignedBuffer`s managed by `MemoryPool`.
  abstract class GroupsAccumulator
    abstract def output_type : Columnar::DataType

    # Updates groups for all rows `0...row_count` where `group_ids[i]` is row `i`'s group.
    abstract def update_batch(
      values : Columnar::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil

    # Updates groups for a selected subset of rows: for `k` in `0...count`,
    # reads `values[row_indices[k]]` and accumulates into `group_ids[k]`.
    # Used by windowed aggregation when a single batch spans multiple windows.
    abstract def update_batch_indexed(
      values : Columnar::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil

    # Materializes the accumulated result array of length `total_groups`.
    abstract def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray

    # Emits intermediate partial state columns for two-phase Partial -> Final aggregation.
    def state(total_groups : Int32, pool : Columnar::MemoryPool) : Array(Columnar::ColumnArray)
      [evaluate(total_groups, pool)] of Columnar::ColumnArray
    end

    # Merges intermediate partial state columns into this Final accumulator.
    def merge_batch(
      states : Array(Columnar::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      update_batch(states[0], group_ids, row_count, total_groups)
    end

    # Releases all internal off-GC state buffers.
    abstract def release : Nil
  end

  # Helper for growing an off-GC state buffer of element type `T`.
  private module StateBufferHelper
    def self.grow_buffer(
      buf : Columnar::AlignedBuffer?,
      current_cap : Int32,
      needed : Int32,
      type : T.class,
      pool : Columnar::MemoryPool,
      zero : Bool = true,
    ) : {Columnar::AlignedBuffer, Int32} forall T
      if buf && needed <= current_cap
        return {buf, current_cap}
      end

      new_cap = current_cap == 0 ? 64 : current_cap * 2
      new_cap = needed if new_cap < needed

      new_buf = Columnar::AlignedBuffer.allocate(new_cap * sizeof(T), pool: pool, zero: zero)
      if old = buf
        if current_cap > 0
          Columnar::AlignedLibC.memcpy(
            new_buf.data_ptr.as(Void*),
            old.data_ptr.as(Void*),
            (current_cap * sizeof(T)).to_u64
          )
        end
        old.release
      end
      {new_buf, new_cap}
    end
  end

  # Vectorized `COUNT(*)` and `COUNT(col)` accumulator -> `Int64` (non-null).
  class CountGroupsAccumulator < GroupsAccumulator
    @pool : Columnar::MemoryPool
    @count_all : Bool
    @counts : Columnar::AlignedBuffer? = nil
    @cap : Int32 = 0

    def initialize(@count_all : Bool, @pool : Columnar::MemoryPool = Columnar::MemoryPool.default)
    end

    def output_type : Columnar::DataType
      Columnar::DataType.int64
    end

    def update_batch(
      values : Columnar::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      ensure_capacity(total_groups)
      c_ptr = @counts.not_nil!.as_ptr(Int64)

      if @count_all || values.nil? || values.validity.nil?
        i = 0
        while i < row_count
          c_ptr[group_ids[i]] &+= 1_i64
          i += 1
        end
      else
        valid = values.validity.not_nil!
        i = 0
        while i < row_count
          c_ptr[group_ids[i]] &+= 1_i64 if valid.valid?(i)
          i += 1
        end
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
      ensure_capacity(total_groups)
      c_ptr = @counts.not_nil!.as_ptr(Int64)

      if @count_all || values.nil? || values.validity.nil?
        k = 0
        while k < count
          c_ptr[group_ids[k]] &+= 1_i64
          k += 1
        end
      else
        valid = values.validity.not_nil!
        k = 0
        while k < count
          c_ptr[group_ids[k]] &+= 1_i64 if valid.valid?(row_indices[k])
          k += 1
        end
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      out_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(Int64), pool: pool, zero: true)
      if total_groups > 0 && (src = @counts)
        Columnar::AlignedLibC.memcpy(out_buf.data_ptr.as(Void*), src.data_ptr.as(Void*), (total_groups * sizeof(Int64)).to_u64)
      end
      Columnar::Int64Array.new(out_buf, total_groups, nil)
    end

    # Merging partial counts sums the partial `Int64` counts per group.
    def merge_batch(
      states : Array(Columnar::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = states[0].as(Columnar::Int64Array)
      ensure_capacity(total_groups)
      c_ptr = @counts.not_nil!.as_ptr(Int64)
      v_ptr = arr.values_ptr
      i = 0
      while i < row_count
        c_ptr[group_ids[i]] &+= v_ptr[i]
        i += 1
      end
    end

    def release : Nil
      @counts.try(&.release)
      @counts = nil
      @cap = 0
    end

    private def ensure_capacity(needed : Int32) : Nil
      @counts, @cap = StateBufferHelper.grow_buffer(@counts, @cap, needed, Int64, @pool, zero: true)
    end
  end

  # Vectorized `SUM(col)` accumulator over primitive numeric types (`Int64`, `Float64`, `Int32`, `Float32`).
  # Sums integers in `Int64` and floats in `Float64` to avoid overflow/precision loss.
  class SumGroupsAccumulator(Src, Acc) < GroupsAccumulator
    @pool : Columnar::MemoryPool
    @sums : Columnar::AlignedBuffer? = nil
    @seen : Columnar::AlignedBuffer? = nil # UInt8[cap] (1 if group saw >= 1 non-null)
    @cap : Int32 = 0

    def initialize(@pool : Columnar::MemoryPool = Columnar::MemoryPool.default)
    end

    def output_type : Columnar::DataType
      Columnar::PrimitiveArray(Acc).default_data_type
    end

    def update_batch(
      values : Columnar::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Columnar::PrimitiveArray(Src))
      ensure_capacity(total_groups)
      s_ptr = @sums.not_nil!.as_ptr(Acc)
      seen_ptr = @seen.not_nil!.data_ptr
      v_ptr = arr.values_ptr

      if valid = arr.validity
        i = 0
        while i < row_count
          if valid.valid?(i)
            gid = group_ids[i]
            {% if Acc == Float64 %}
              s_ptr[gid] += v_ptr[i].to_f64
            {% else %}
              s_ptr[gid] &+= v_ptr[i].to_i64
            {% end %}
            seen_ptr[gid] = 1_u8
          end
          i += 1
        end
      else
        i = 0
        while i < row_count
          gid = group_ids[i]
          {% if Acc == Float64 %}
            s_ptr[gid] += v_ptr[i].to_f64
          {% else %}
            s_ptr[gid] &+= v_ptr[i].to_i64
          {% end %}
          seen_ptr[gid] = 1_u8
          i += 1
        end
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
      ensure_capacity(total_groups)
      s_ptr = @sums.not_nil!.as_ptr(Acc)
      seen_ptr = @seen.not_nil!.data_ptr
      v_ptr = arr.values_ptr
      valid = arr.validity

      k = 0
      while k < count
        row = row_indices[k]
        if valid.nil? || valid.valid?(row)
          gid = group_ids[k]
          {% if Acc == Float64 %}
            s_ptr[gid] += v_ptr[row].to_f64
          {% else %}
            s_ptr[gid] &+= v_ptr[row].to_i64
          {% end %}
          seen_ptr[gid] = 1_u8
        end
        k += 1
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      out_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(Acc), pool: pool, zero: true)
      vb = Columnar::ValidityBitmapBuilder.new(total_groups, pool: pool)
      if total_groups > 0 && (src = @sums) && (seen = @seen)
        Columnar::AlignedLibC.memcpy(out_buf.data_ptr.as(Void*), src.data_ptr.as(Void*), (total_groups * sizeof(Acc)).to_u64)
        seen_ptr = seen.data_ptr
        total_groups.times { |g| vb.append(seen_ptr[g] != 0_u8) }
      else
        total_groups.times { vb.append(false) }
      end
      Columnar::PrimitiveArray(Acc).new(out_buf, total_groups, vb.finish)
    end

    # Merging partial sums reads already-widened `Acc` partial sums.
    def merge_batch(
      states : Array(Columnar::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = states[0].as(Columnar::PrimitiveArray(Acc))
      ensure_capacity(total_groups)
      s_ptr = @sums.not_nil!.as_ptr(Acc)
      seen_ptr = @seen.not_nil!.data_ptr
      v_ptr = arr.values_ptr
      valid = arr.validity

      i = 0
      while i < row_count
        if valid.nil? || valid.valid?(i)
          gid = group_ids[i]
          {% if Acc == Float64 %}
            s_ptr[gid] += v_ptr[i]
          {% else %}
            s_ptr[gid] &+= v_ptr[i]
          {% end %}
          seen_ptr[gid] = 1_u8
        end
        i += 1
      end
    end

    def release : Nil
      @sums.try(&.release)
      @seen.try(&.release)
      @sums = nil
      @seen = nil
      @cap = 0
    end

    private def ensure_capacity(needed : Int32) : Nil
      @sums, new_cap = StateBufferHelper.grow_buffer(@sums, @cap, needed, Acc, @pool, zero: true)
      @seen, _ = StateBufferHelper.grow_buffer(@seen, @cap, new_cap, UInt8, @pool, zero: true)
      @cap = new_cap
    end
  end

  # Vectorized `MIN` / `MAX` / `FIRST` / `LAST` accumulator for primitive columns.
  class ExtremumGroupsAccumulator(T) < GroupsAccumulator
    enum Mode : UInt8
      Min
      Max
      First
      Last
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
      when .min?  then out_ptr[gid] = val if val < out_ptr[gid]
      when .max?  then out_ptr[gid] = val if val > out_ptr[gid]
      when .last? then out_ptr[gid] = val
      when .first? # keep first value
      end
    end

    private def ensure_capacity(needed : Int32) : Nil
      @vals, new_cap = StateBufferHelper.grow_buffer(@vals, @cap, needed, T, @pool, zero: true)
      @seen, _ = StateBufferHelper.grow_buffer(@seen, @cap, new_cap, UInt8, @pool, zero: true)
      @cap = new_cap
    end
  end

  # Vectorized `AVG(col)` accumulator -> `Float64` (`NULL` when count == 0).
  class AvgGroupsAccumulator(Src) < GroupsAccumulator
    @pool : Columnar::MemoryPool
    @sums : Columnar::AlignedBuffer? = nil
    @counts : Columnar::AlignedBuffer? = nil
    @cap : Int32 = 0

    def initialize(@pool : Columnar::MemoryPool = Columnar::MemoryPool.default)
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
      ensure_capacity(total_groups)
      s_ptr = @sums.not_nil!.as_ptr(Float64)
      c_ptr = @counts.not_nil!.as_ptr(Int64)
      v_ptr = arr.values_ptr
      valid = arr.validity

      i = 0
      while i < row_count
        if valid.nil? || valid.valid?(i)
          gid = group_ids[i]
          s_ptr[gid] += v_ptr[i].to_f64
          c_ptr[gid] &+= 1_i64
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
      arr = values.not_nil!.as(Columnar::PrimitiveArray(Src))
      ensure_capacity(total_groups)
      s_ptr = @sums.not_nil!.as_ptr(Float64)
      c_ptr = @counts.not_nil!.as_ptr(Int64)
      v_ptr = arr.values_ptr
      valid = arr.validity

      k = 0
      while k < count
        row = row_indices[k]
        if valid.nil? || valid.valid?(row)
          gid = group_ids[k]
          s_ptr[gid] += v_ptr[row].to_f64
          c_ptr[gid] &+= 1_i64
        end
        k += 1
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      out_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      out_ptr = out_buf.as_ptr(Float64)
      vb = Columnar::ValidityBitmapBuilder.new(total_groups, pool: pool)

      if total_groups > 0 && (s = @sums) && (c = @counts)
        s_ptr = s.as_ptr(Float64)
        c_ptr = c.as_ptr(Int64)
        total_groups.times do |g|
          cnt = c_ptr[g]
          if cnt > 0
            out_ptr[g] = s_ptr[g] / cnt.to_f64
            vb.append(true)
          else
            vb.append(false)
          end
        end
      else
        total_groups.times { vb.append(false) }
      end

      Columnar::Float64Array.new(out_buf, total_groups, vb.finish)
    end

    # Emits two intermediate state columns: `[partial_sums : Float64, partial_counts : Int64]`.
    def state(total_groups : Int32, pool : Columnar::MemoryPool) : Array(Columnar::ColumnArray)
      sum_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      cnt_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(Int64), pool: pool, zero: true)
      if total_groups > 0
        if s = @sums
          Columnar::AlignedLibC.memcpy(sum_buf.data_ptr.as(Void*), s.data_ptr.as(Void*), (total_groups * sizeof(Float64)).to_u64)
        end
        if c = @counts
          Columnar::AlignedLibC.memcpy(cnt_buf.data_ptr.as(Void*), c.data_ptr.as(Void*), (total_groups * sizeof(Int64)).to_u64)
        end
      end
      [
        Columnar::Float64Array.new(sum_buf, total_groups, nil),
        Columnar::Int64Array.new(cnt_buf, total_groups, nil),
      ] of Columnar::ColumnArray
    end

    def merge_batch(
      states : Array(Columnar::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      sums_arr = states[0].as(Columnar::Float64Array)
      cnts_arr = states[1].as(Columnar::Int64Array)
      ensure_capacity(total_groups)
      s_ptr = @sums.not_nil!.as_ptr(Float64)
      c_ptr = @counts.not_nil!.as_ptr(Int64)
      in_s = sums_arr.values_ptr
      in_c = cnts_arr.values_ptr

      i = 0
      while i < row_count
        gid = group_ids[i]
        s_ptr[gid] += in_s[i]
        c_ptr[gid] &+= in_c[i]
        i += 1
      end
    end

    def release : Nil
      @sums.try(&.release)
      @counts.try(&.release)
      @sums = nil
      @counts = nil
      @cap = 0
    end

    private def ensure_capacity(needed : Int32) : Nil
      @sums, new_cap = StateBufferHelper.grow_buffer(@sums, @cap, needed, Float64, @pool, zero: true)
      @counts, _ = StateBufferHelper.grow_buffer(@counts, @cap, new_cap, Int64, @pool, zero: true)
      @cap = new_cap
    end
  end

  # Vectorized `PERCENTILE(col, q)` / `MEDIAN(col)` accumulator -> `Float64` (`NULL` when empty).
  class PercentileGroupsAccumulator(Src) < GroupsAccumulator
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

      i = 0
      while i < row_count
        if valid.nil? || valid.valid?(i)
          v = v_ptr[i].to_f64
          @groups[group_ids[i]] << v unless v.nan?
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
      arr = values.not_nil!.as(Columnar::PrimitiveArray(Src))
      ensure_groups(total_groups)
      v_ptr = arr.values_ptr
      valid = arr.validity

      k = 0
      while k < count
        row = row_indices[k]
        if valid.nil? || valid.valid?(row)
          v = v_ptr[row].to_f64
          @groups[group_ids[k]] << v unless v.nan?
        end
        k += 1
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
          if n == 1
            out_ptr[g] = vals[0]
          else
            pos = q * (n - 1).to_f64
            lo = pos.floor.to_i32
            hi = Math.min(lo + 1, n - 1)
            frac = pos - lo.to_f64
            out_ptr[g] = vals[lo] + frac * (vals[hi] - vals[lo])
          end
          vb.append(true)
        else
          vb.append(false)
        end
      end

      Columnar::Float64Array.new(out_buf, total_groups, vb.finish)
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

  # Factory creating the appropriate `GroupsAccumulator` for a compiled aggregate.
  module AccumulatorFactory
    extend self

    def output_type(func : AggregateFunc, arg_type : Columnar::DataType?) : Columnar::DataType
      case func
      when .count_all?, .count?
        Columnar::DataType.int64
      when .avg?, .percentile?
        Columnar::DataType.float64
      when .sum?
        dt = arg_type || raise TypeError.new("SUM requires an argument")
        case dt.kind
        when .int8?, .int16?, .int32?, .int64?, .uint8?, .uint16?, .uint32?, .uint64? then Columnar::DataType.int64
        when .float32?, .float64?                                                     then Columnar::DataType.float64
        else
          raise TypeError.new("SUM does not support #{dt}")
        end
      when .min?, .max?, .first?, .last?
        arg_type || raise TypeError.new("#{func.sql_name} requires an argument")
      else
        raise UnsupportedError.new("Unknown aggregate function: #{func}")
      end
    end

    def supports_partial_merge?(func : AggregateFunc) : Bool
      case func
      when .count_all?, .count?, .sum?, .min?, .max?, .avg? then true
      else                                                       false
      end
    end

    def state_types(func : AggregateFunc, arg_type : Columnar::DataType?) : Array(Columnar::DataType)
      case func
      when .avg?
        [Columnar::DataType.float64, Columnar::DataType.int64]
      else
        [output_type(func, arg_type)]
      end
    end

    def create(
      func : AggregateFunc,
      arg_type : Columnar::DataType?,
      pool : Columnar::MemoryPool,
      quantile : Float64 = 0.5,
    ) : GroupsAccumulator
      case func
      when .count_all?
        CountGroupsAccumulator.new(true, pool)
      when .count?
        CountGroupsAccumulator.new(false, pool)
      when .sum?
        dt = arg_type || raise TypeError.new("SUM requires an argument")
        case dt.kind
        when .int8?    then SumGroupsAccumulator(Int8, Int64).new(pool)
        when .int16?   then SumGroupsAccumulator(Int16, Int64).new(pool)
        when .int32?   then SumGroupsAccumulator(Int32, Int64).new(pool)
        when .int64?   then SumGroupsAccumulator(Int64, Int64).new(pool)
        when .uint8?   then SumGroupsAccumulator(UInt8, Int64).new(pool)
        when .uint16?  then SumGroupsAccumulator(UInt16, Int64).new(pool)
        when .uint32?  then SumGroupsAccumulator(UInt32, Int64).new(pool)
        when .uint64?  then SumGroupsAccumulator(UInt64, Int64).new(pool)
        when .float32? then SumGroupsAccumulator(Float32, Float64).new(pool)
        when .float64? then SumGroupsAccumulator(Float64, Float64).new(pool)
        else                raise UnsupportedError.new("SUM not implemented for #{dt}")
        end
      when .avg?
        dt = arg_type || raise TypeError.new("AVG requires an argument")
        case dt.kind
        when .int8?    then AvgGroupsAccumulator(Int8).new(pool)
        when .int16?   then AvgGroupsAccumulator(Int16).new(pool)
        when .int32?   then AvgGroupsAccumulator(Int32).new(pool)
        when .int64?   then AvgGroupsAccumulator(Int64).new(pool)
        when .uint8?   then AvgGroupsAccumulator(UInt8).new(pool)
        when .uint16?  then AvgGroupsAccumulator(UInt16).new(pool)
        when .uint32?  then AvgGroupsAccumulator(UInt32).new(pool)
        when .uint64?  then AvgGroupsAccumulator(UInt64).new(pool)
        when .float32? then AvgGroupsAccumulator(Float32).new(pool)
        when .float64? then AvgGroupsAccumulator(Float64).new(pool)
        else                raise UnsupportedError.new("AVG not implemented for #{dt}")
        end
      when .percentile?
        dt = arg_type || raise TypeError.new("PERCENTILE requires an argument")
        case dt.kind
        when .int8?    then PercentileGroupsAccumulator(Int8).new(quantile, pool)
        when .int16?   then PercentileGroupsAccumulator(Int16).new(quantile, pool)
        when .int32?   then PercentileGroupsAccumulator(Int32).new(quantile, pool)
        when .int64?   then PercentileGroupsAccumulator(Int64).new(quantile, pool)
        when .uint8?   then PercentileGroupsAccumulator(UInt8).new(quantile, pool)
        when .uint16?  then PercentileGroupsAccumulator(UInt16).new(quantile, pool)
        when .uint32?  then PercentileGroupsAccumulator(UInt32).new(quantile, pool)
        when .uint64?  then PercentileGroupsAccumulator(UInt64).new(quantile, pool)
        when .float32? then PercentileGroupsAccumulator(Float32).new(quantile, pool)
        when .float64? then PercentileGroupsAccumulator(Float64).new(quantile, pool)
        else                raise UnsupportedError.new("PERCENTILE not implemented for #{dt}")
        end
      when .min?, .max?, .first?, .last?
        dt = arg_type || raise TypeError.new("#{func.sql_name} requires an argument")
        mode = case func
               when .min?   then ExtremumGroupsAccumulator::Mode::Min
               when .max?   then ExtremumGroupsAccumulator::Mode::Max
               when .first? then ExtremumGroupsAccumulator::Mode::First
               else              ExtremumGroupsAccumulator::Mode::Last
               end
        case dt.kind
        when .int8?  then ExtremumGroupsAccumulator(Int8).new(mode, dt, pool)
        when .int16? then ExtremumGroupsAccumulator(Int16).new(mode, dt, pool)
        when .int32? then ExtremumGroupsAccumulator(Int32).new(mode, dt, pool)
        when .int64?, .timestamp?, .duration?
          ExtremumGroupsAccumulator(Int64).new(mode, dt, pool)
        when .uint8?   then ExtremumGroupsAccumulator(UInt8).new(mode, dt, pool)
        when .uint16?  then ExtremumGroupsAccumulator(UInt16).new(mode, dt, pool)
        when .uint32?  then ExtremumGroupsAccumulator(UInt32).new(mode, dt, pool)
        when .uint64?  then ExtremumGroupsAccumulator(UInt64).new(mode, dt, pool)
        when .float32? then ExtremumGroupsAccumulator(Float32).new(mode, dt, pool)
        when .float64? then ExtremumGroupsAccumulator(Float64).new(mode, dt, pool)
        else                raise UnsupportedError.new("#{func.sql_name} not implemented for #{dt}")
        end
      else
        raise UnsupportedError.new("Unsupported aggregate function #{func}")
      end
    end
  end
end
