require "querious-columnar"
require "./sketches"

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
    PercentileDisc
    CountDistinct
    SumDistinct
    AvgDistinct
    ApproxCountDistinct
    ApproxPercentile
    StddevPop
    StddevSamp
    VariancePop
    VarianceSamp
    StringAgg
    ArrayAgg
    BoolAnd
    BoolOr
    BitAnd
    BitOr
    BitXor
    Corr
    CovarPop
    CovarSamp
    AnyValue
    Udf

    def sql_name : String
      case self
      when .count_all?             then "COUNT"
      when .count?                 then "COUNT"
      when .count_distinct?        then "COUNT"
      when .sum_distinct?          then "SUM"
      when .avg_distinct?          then "AVG"
      when .approx_count_distinct? then "APPROX_COUNT_DISTINCT"
      when .sum?                   then "SUM"
      when .min?                   then "MIN"
      when .max?                   then "MAX"
      when .avg?                   then "AVG"
      when .first?                 then "FIRST"
      when .last?                  then "LAST"
      when .any_value?             then "ANY_VALUE"
      when .percentile?            then "PERCENTILE"
      when .percentile_disc?       then "PERCENTILE_DISC"
      when .approx_percentile?     then "APPROX_PERCENTILE"
      when .stddev_pop?            then "STDDEV_POP"
      when .stddev_samp?           then "STDDEV_SAMP"
      when .variance_pop?          then "VAR_POP"
      when .variance_samp?         then "VAR_SAMP"
      when .string_agg?            then "STRING_AGG"
      when .array_agg?             then "ARRAY_AGG"
      when .bool_and?              then "BOOL_AND"
      when .bool_or?               then "BOOL_OR"
      when .bit_and?               then "BIT_AND"
      when .bit_or?                then "BIT_OR"
      when .bit_xor?               then "BIT_XOR"
      when .corr?                  then "CORR"
      when .covar_pop?             then "COVAR_POP"
      when .covar_samp?            then "COVAR_SAMP"
      when .udf?                   then "UDAF"
      else                              to_s.upcase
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

    # Updates groups for a two-argument aggregate (e.g., `CORR(y, x)`, `COVAR_POP(y, x)`).
    def update_batch_pair(
      left : Columnar::ColumnArray,
      right : Columnar::ColumnArray,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      raise UnsupportedError.new("#{self.class} does not support 2-argument pair accumulation")
    end

    def update_batch_pair_indexed(
      left : Columnar::ColumnArray,
      right : Columnar::ColumnArray,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      raise UnsupportedError.new("#{self.class} does not support indexed 2-argument pair accumulation")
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

      if @count_all || values.nil?
        i = 0
        while i < row_count
          c_ptr[group_ids[i]] &+= 1_i64
          i += 1
        end
      elsif values.is_a?(Columnar::DictionaryArray) && values.values.null_count > 0
        dict_valid = values.validity
        vals_valid = values.values.validity.not_nil!
        keys_ptr = values.keys.values_ptr
        i = 0
        while i < row_count
          if (dict_valid.nil? || dict_valid.valid?(i)) && vals_valid.valid?(keys_ptr[i])
            c_ptr[group_ids[i]] &+= 1_i64
          end
          i += 1
        end
      elsif values.validity.nil?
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

      if @count_all || values.nil?
        k = 0
        while k < count
          c_ptr[group_ids[k]] &+= 1_i64
          k += 1
        end
      elsif values.is_a?(Columnar::DictionaryArray) && values.values.null_count > 0
        dict_valid = values.validity
        vals_valid = values.values.validity.not_nil!
        keys_ptr = values.keys.values_ptr
        k = 0
        while k < count
          r = row_indices[k]
          if (dict_valid.nil? || dict_valid.valid?(r)) && vals_valid.valid?(keys_ptr[r])
            c_ptr[group_ids[k]] &+= 1_i64
          end
          k += 1
        end
      elsif values.validity.nil?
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
            {% elsif Acc == UInt64 %}
              begin
                s_ptr[gid] = s_ptr[gid] + v_ptr[i].to_u64
              rescue OverflowError
                raise ArithmeticError.new("SUM(UInt64) arithmetic overflow")
              end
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
          {% elsif Acc == UInt64 %}
            begin
              s_ptr[gid] = s_ptr[gid] + v_ptr[i].to_u64
            rescue OverflowError
              raise ArithmeticError.new("SUM(UInt64) arithmetic overflow")
            end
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
          {% elsif Acc == UInt64 %}
            begin
              s_ptr[gid] = s_ptr[gid] + v_ptr[row].to_u64
            rescue OverflowError
              raise ArithmeticError.new("SUM(UInt64) arithmetic overflow")
            end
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
          {% elsif Acc == UInt64 %}
            begin
              s_ptr[gid] = s_ptr[gid] + v_ptr[i]
            rescue OverflowError
              raise ArithmeticError.new("SUM(UInt64) arithmetic overflow")
            end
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

      if valid.nil?
        case @mode
        when .max?
          i = 0
          while i < row_count
            gid = group_ids[i]
            val = v_ptr[i]
            if seen_ptr[gid] == 0_u8
              out_ptr[gid] = val
              seen_ptr[gid] = 1_u8
            elsif val > out_ptr[gid]
              out_ptr[gid] = val
            end
            i += 1
          end
        when .min?
          i = 0
          while i < row_count
            gid = group_ids[i]
            val = v_ptr[i]
            if seen_ptr[gid] == 0_u8
              out_ptr[gid] = val
              seen_ptr[gid] = 1_u8
            elsif val < out_ptr[gid]
              out_ptr[gid] = val
            end
            i += 1
          end
        when .last?
          i = 0
          while i < row_count
            gid = group_ids[i]
            out_ptr[gid] = v_ptr[i]
            seen_ptr[gid] = 1_u8
            i += 1
          end
        when .first?
          i = 0
          while i < row_count
            gid = group_ids[i]
            if seen_ptr[gid] == 0_u8
              out_ptr[gid] = v_ptr[i]
              seen_ptr[gid] = 1_u8
            end
            i += 1
          end
        end
      else
        i = 0
        while i < row_count
          if valid.valid?(i)
            update_one(out_ptr, seen_ptr, group_ids[i], v_ptr[i])
          end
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

      if valid.nil?
        i = 0
        while i < row_count
          gid = group_ids[i]
          s_ptr[gid] += v_ptr[i].to_f64
          c_ptr[gid] &+= 1_i64
          i += 1
        end
      else
        i = 0
        while i < row_count
          if valid.valid?(i)
            gid = group_ids[i]
            s_ptr[gid] += v_ptr[i].to_f64
            c_ptr[gid] &+= 1_i64
          end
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

    # Serializes exact samples per group as binary Float64 slices for Partial -> Final merge.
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

  # Bounded-memory mergeable `APPROX_PERCENTILE(col, q)` accumulator backed by `TDigest`.
  class ApproxPercentileGroupsAccumulator(Src) < GroupsAccumulator
    @quantile : Float64
    @compression : Float64
    @pool : Columnar::MemoryPool
    @digests = [] of TDigest

    def initialize(
      @quantile : Float64 = 0.5,
      @pool : Columnar::MemoryPool = Columnar::MemoryPool.default,
      @compression : Float64 = 100.0,
    )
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
          @digests[group_ids[i]].add(v) unless v.nan?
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
          @digests[group_ids[k]].add(v) unless v.nan?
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
        td = g < @digests.size ? @digests[g] : nil
        if td && !td.empty?
          out_ptr[g] = td.quantile(q)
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
          td = g < @digests.size ? @digests[g] : nil
          if td && !td.empty?
            builder.append_bytes(td.serialize)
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
        other = TDigest.deserialize(arr.raw_bytes(i))
        @digests[group_ids[i]].merge(other)
      end
    end

    def release : Nil
      @digests.clear
    end

    private def ensure_groups(needed : Int32) : Nil
      while @digests.size < needed
        @digests << TDigest.new(@compression)
      end
    end
  end

  # Constant-memory mergeable `APPROX_COUNT_DISTINCT(col)` accumulator backed by `HyperLogLog`.
  class ApproxCountDistinctGroupsAccumulator < GroupsAccumulator
    @pool : Columnar::MemoryPool
    @sketches = [] of HyperLogLog

    def initialize(@pool : Columnar::MemoryPool = Columnar::MemoryPool.default)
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
      arr = values.not_nil!
      ensure_groups(total_groups)
      i = 0
      while i < row_count
        unless arr.null?(i)
          add_cell(@sketches[group_ids[i]], arr, i)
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
      arr = values.not_nil!
      ensure_groups(total_groups)
      k = 0
      while k < count
        row = row_indices[k]
        unless arr.null?(row)
          add_cell(@sketches[group_ids[k]], arr, row)
        end
        k += 1
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      out_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(Int64), pool: pool, zero: true)
      out_ptr = out_buf.as_ptr(Int64)
      total_groups.times do |g|
        out_ptr[g] = g < @sketches.size ? @sketches[g].estimate.round.to_i64 : 0_i64
      end
      Columnar::Int64Array.new(out_buf, total_groups, nil)
    end

    def state(total_groups : Int32, pool : Columnar::MemoryPool) : Array(Columnar::ColumnArray)
      builder = Columnar::Utf8ViewArrayBuilder.new(total_groups, pool: pool)
      begin
        total_groups.times do |g|
          if g < @sketches.size
            builder.append_bytes(@sketches[g].serialize)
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
        @sketches[group_ids[i]].merge_registers(arr.raw_bytes(i))
      end
    end

    def release : Nil
      @sketches.clear
    end

    private def ensure_groups(needed : Int32) : Nil
      while @sketches.size < needed
        @sketches << HyperLogLog.new
      end
    end

    @[AlwaysInline]
    private def add_cell(hll : HyperLogLog, arr : Columnar::ColumnArray, row : Int32) : Nil
      case arr
      when Columnar::Utf8ViewArray then hll.add(arr.raw_bytes(row))
      when Columnar::Int64Array    then hll.add(arr.raw_value(row))
      when Columnar::Int32Array    then hll.add(arr.raw_value(row).to_i64)
      when Columnar::Int16Array    then hll.add(arr.raw_value(row).to_i64)
      when Columnar::Int8Array     then hll.add(arr.raw_value(row).to_i64)
      when Columnar::UInt64Array   then hll.add(arr.raw_value(row))
      when Columnar::UInt32Array   then hll.add(arr.raw_value(row).to_u64)
      when Columnar::UInt16Array   then hll.add(arr.raw_value(row).to_u64)
      when Columnar::UInt8Array    then hll.add(arr.raw_value(row).to_u64)
      when Columnar::Float64Array  then hll.add(arr.raw_value(row))
      when Columnar::Float32Array  then hll.add(arr.raw_value(row).to_f64)
      when Columnar::BooleanArray  then hll.add(arr.raw_value(row))
      else
        raise UnsupportedError.new("APPROX_COUNT_DISTINCT not supported for #{arr.data_type}")
      end
    end
  end

  # Exact `COUNT(DISTINCT col)` accumulator -> `Int64` (non-null), mergeable via serialized sets.
  # Uses an off-GC open-addressed `(group_id, UInt64)` hash table for all primitive numeric,
  # timestamp, date, float, and boolean columns (zero GC allocations per row), falling back
  # to per-group `Set(String)` for variable-width string columns.
  class CountDistinctGroupsAccumulator < GroupsAccumulator
    MODE_UNINIT = 0_u8
    MODE_PRIM   = 1_u8
    MODE_STRING = 2_u8

    TAG_STRING = 0x00_u8
    TAG_PRIM   = 0x01_u8

    FIB_MULT   = 11400714819323198485_u64
    GROUP_SALT =  5871781006564002453_u64

    @pool : Columnar::MemoryPool
    @mode : UInt8 = MODE_UNINIT
    @sets = [] of Set(String)

    # Off-GC primitive distinct table state (mode == MODE_PRIM)
    @prim_keys : Columnar::AlignedBuffer? = nil   # UInt64[@table_cap]
    @prim_gids : Columnar::AlignedBuffer? = nil   # Int32[@table_cap], -1 = empty
    @prim_counts : Columnar::AlignedBuffer? = nil # Int64[@group_cap]
    @table_cap : Int32 = 0
    @table_shift : Int32 = 56
    @table_mask : Int32 = 0
    @grow_at : Int32 = 0
    @entry_count : Int32 = 0
    @group_cap : Int32 = 0

    def initialize(@pool : Columnar::MemoryPool = Columnar::MemoryPool.default)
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
      arr = values.not_nil!

      if @mode != MODE_STRING && update_batch_prim?(arr, group_ids, row_count, total_groups)
        return
      end

      @mode = MODE_STRING
      ensure_groups(total_groups)
      i = 0
      while i < row_count
        unless arr.null?(i)
          @sets[group_ids[i]] << encode_key(arr, i)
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
      arr = values.not_nil!

      if @mode != MODE_STRING && update_batch_prim_indexed?(arr, row_indices, group_ids, count, total_groups)
        return
      end

      @mode = MODE_STRING
      ensure_groups(total_groups)
      k = 0
      while k < count
        row = row_indices[k]
        unless arr.null?(row)
          @sets[group_ids[k]] << encode_key(arr, row)
        end
        k += 1
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      out_buf = Columnar::AlignedBuffer.allocate(total_groups.to_i64 * sizeof(Int64), pool: pool, zero: true)
      if @mode == MODE_PRIM
        if total_groups > 0 && (counts = @prim_counts)
          copy_n = Math.min(total_groups, @group_cap)
          if copy_n > 0
            Columnar::AlignedLibC.memcpy(out_buf.data_ptr.as(Void*), counts.data_ptr.as(Void*), (copy_n.to_i64 * sizeof(Int64)).to_u64)
          end
        end
      elsif @mode == MODE_STRING
        out_ptr = out_buf.as_ptr(Int64)
        total_groups.times do |g|
          out_ptr[g] = g < @sets.size ? @sets[g].size.to_i64 : 0_i64
        end
      end
      Columnar::Int64Array.new(out_buf, total_groups, nil)
    end

    def state(total_groups : Int32, pool : Columnar::MemoryPool) : Array(Columnar::ColumnArray)
      builder = Columnar::Utf8ViewArrayBuilder.new(total_groups, pool: pool)
      begin
        if @mode == MODE_PRIM && @entry_count > 0
          counts_ptr = @prim_counts.not_nil!.as_ptr(Int64)
          # Compute prefix offsets per group so we can pack each group's keys in one pass
          offsets = Array(Int32).new(total_groups + 1, 0)
          running = 0
          total_groups.times do |g|
            offsets[g] = running
            c = g < @group_cap ? counts_ptr[g].to_i32 : 0
            running += c
          end
          offsets[total_groups] = running

          packed_buf = Columnar::AlignedBuffer.allocate(running.to_i64 * sizeof(UInt64), pool: @pool, zero: false)
          begin
            packed = packed_buf.as_ptr(UInt64)
            write_pos = offsets.dup
            wp = write_pos.to_unsafe
            g_ptr = @prim_gids.not_nil!.as_ptr(Int32)
            k_ptr = @prim_keys.not_nil!.as_ptr(UInt64)
            s = 0
            while s < @table_cap
              sg = g_ptr[s]
              if sg >= 0 && sg < total_groups
                pos = wp[sg]
                packed[pos] = k_ptr[s]
                wp[sg] = pos + 1
              end
              s += 1
            end

            total_groups.times do |g|
              lo = offsets[g]
              cnt = offsets[g + 1] - lo
              if cnt > 0
                byte_len = 5 + cnt * 8
                builder.append_with_bytes(byte_len) do |dst|
                  dst[0] = TAG_PRIM
                  cnt_u32 = cnt.to_u32
                  Intrinsics.memcpy((dst + 1).as(Void*), pointerof(cnt_u32).as(Void*), 4_u64, false)
                  Columnar::AlignedLibC.memcpy((dst + 5).as(Void*), (packed + lo).as(Void*), (cnt.to_i64 * 8).to_u64)
                end
              else
                builder.append_null
              end
            end
          ensure
            packed_buf.release
          end
        else
          total_groups.times do |g|
            set = g < @sets.size ? @sets[g] : nil
            if set && !set.empty?
              io = IO::Memory.new
              io.write_byte(TAG_STRING)
              io.write_bytes(set.size.to_u32, IO::ByteFormat::LittleEndian)
              set.each do |k|
                io.write_bytes(k.bytesize.to_u32, IO::ByteFormat::LittleEndian)
                io.write(k.to_slice)
              end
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
      row_count.times do |i|
        next if arr.null?(i)
        raw = arr.raw_bytes(i)
        next if raw.size < 5
        tag = raw[0]
        if tag == TAG_PRIM
          ensure_prim_ready(total_groups)
          cnt = 0_u32
          Intrinsics.memcpy(pointerof(cnt).as(Void*), (raw.to_unsafe + 1).as(Void*), 4_u64, false)
          n = cnt.to_i32
          vals_ptr = (raw.to_unsafe + 5).as(Pointer(UInt64))
          gid = group_ids[i]
          k = 0
          while k < n
            val = 0_u64
            Intrinsics.memcpy(pointerof(val).as(Void*), (vals_ptr + k).as(Void*), 8_u64, false)
            insert_prim(gid, val)
            k += 1
          end
        else
          @mode = MODE_STRING
          ensure_groups(total_groups)
          io = IO::Memory.new(raw[1..], writable: false)
          n = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
          target = @sets[group_ids[i]]
          n.times do
            sz = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
            buf = Bytes.new(sz)
            io.read_fully(buf) if sz > 0
            target << String.new(buf)
          end
        end
      end
    end

    def release : Nil
      @sets.clear
      @prim_keys.try(&.release)
      @prim_gids.try(&.release)
      @prim_counts.try(&.release)
      @prim_keys = nil
      @prim_gids = nil
      @prim_counts = nil
      @table_cap = 0
      @group_cap = 0
      @entry_count = 0
      @grow_at = 0
      @mode = MODE_UNINIT
    end

    private def ensure_prim_ready(total_groups : Int32) : Nil
      @mode = MODE_PRIM
      if @table_cap == 0
        init_cap = 256
        kb : Columnar::AlignedBuffer? = nil
        gb : Columnar::AlignedBuffer? = nil
        begin
          kb = Columnar::AlignedBuffer.allocate(init_cap.to_i64 * sizeof(UInt64), pool: @pool, zero: false)
          gb = Columnar::AlignedBuffer.allocate(init_cap.to_i64 * sizeof(Int32), pool: @pool, zero: false)
          Columnar::AlignedLibC.memset(gb.data_ptr.as(Void*), 0xFF, (init_cap.to_i64 * sizeof(Int32)).to_u64)
        rescue ex
          kb.try(&.release)
          gb.try(&.release)
          raise ex
        end
        @prim_keys = kb
        @prim_gids = gb
        @table_cap = init_cap
        @table_shift = 56
        @table_mask = init_cap - 1
        @grow_at = (init_cap * 13) // 20
      end
      if total_groups > @group_cap
        @prim_counts, @group_cap = StateBufferHelper.grow_buffer(@prim_counts, @group_cap, total_groups, Int64, @pool, zero: true)
      end
    end

    @[NoInline]
    private def grow_prim_table! : Nil
      old_cap = @table_cap
      new_cap = old_cap << 1
      new_shift = @table_shift - 1
      new_mask = new_cap - 1

      new_keys : Columnar::AlignedBuffer? = nil
      new_gids : Columnar::AlignedBuffer? = nil
      begin
        new_keys = Columnar::AlignedBuffer.allocate(new_cap.to_i64 * sizeof(UInt64), pool: @pool, zero: false)
        new_gids = Columnar::AlignedBuffer.allocate(new_cap.to_i64 * sizeof(Int32), pool: @pool, zero: false)
        Columnar::AlignedLibC.memset(new_gids.data_ptr.as(Void*), 0xFF, (new_cap.to_i64 * sizeof(Int32)).to_u64)
      rescue ex
        new_keys.try(&.release)
        new_gids.try(&.release)
        raise ex
      end

      nk = new_keys.not_nil!.as_ptr(UInt64)
      ng = new_gids.not_nil!.as_ptr(Int32)
      ok = @prim_keys.not_nil!.as_ptr(UInt64)
      og = @prim_gids.not_nil!.as_ptr(Int32)

      i = 0
      while i < old_cap
        g = og[i]
        if g >= 0
          k = ok[i]
          slot = (((k &+ (g.to_u64 &* GROUP_SALT)) &* FIB_MULT) >> new_shift).to_i32
          while ng[slot] >= 0
            slot = (slot + 1) & new_mask
          end
          nk[slot] = k
          ng[slot] = g
        end
        i += 1
      end

      @prim_keys.not_nil!.release
      @prim_gids.not_nil!.release
      @prim_keys = new_keys
      @prim_gids = new_gids
      @table_cap = new_cap
      @table_shift = new_shift
      @table_mask = new_mask
      @grow_at = (new_cap * 13) // 20
    end

    @[AlwaysInline]
    private def insert_prim(gid : Int32, val : UInt64) : Nil
      k_ptr = @prim_keys.not_nil!.as_ptr(UInt64)
      g_ptr = @prim_gids.not_nil!.as_ptr(Int32)
      mask = @table_mask
      slot = (((val &+ (gid.to_u64 &* GROUP_SALT)) &* FIB_MULT) >> @table_shift).to_i32
      loop do
        sg = g_ptr[slot]
        if sg < 0
          g_ptr[slot] = gid
          k_ptr[slot] = val
          @prim_counts.not_nil!.as_ptr(Int64)[gid] &+= 1_i64
          @entry_count += 1
          grow_prim_table! if @entry_count >= @grow_at
          return
        elsif sg == gid && k_ptr[slot] == val
          return
        end
        slot = (slot + 1) & mask
      end
    end

    private def update_batch_prim?(
      arr : Columnar::ColumnArray,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Bool
      case arr
      when Columnar::Int64Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v.to_u64! }
      when Columnar::UInt64Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v }
      when Columnar::Int32Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v.to_i64.to_u64! }
      when Columnar::UInt32Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v.to_u64 }
      when Columnar::Int16Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v.to_i64.to_u64! }
      when Columnar::UInt16Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v.to_u64 }
      when Columnar::Int8Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v.to_i64.to_u64! }
      when Columnar::UInt8Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v.to_u64 }
      when Columnar::Float64Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| Columnar::RowEncoder.canonical_f64_bits(v) }
      when Columnar::Float32Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| Columnar::RowEncoder.canonical_f32_bits(v).to_u64 }
      when Columnar::BooleanArray
        ensure_prim_ready(total_groups)
        valid = arr.validity
        has_nulls = !valid.nil? && arr.null_count > 0
        i = 0
        while i < row_count
          unless has_nulls && valid.not_nil!.null?(i)
            insert_prim(group_ids[i], arr.raw_value(i) ? 1_u64 : 0_u64)
          end
          i += 1
        end
      else
        return false
      end
      true
    end

    private def update_prim_loop(
      arr : Columnar::PrimitiveArray(T),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
      & : T -> UInt64
    ) : Nil forall T
      ensure_prim_ready(total_groups)
      v_ptr = arr.values_ptr
      valid = arr.validity
      has_nulls = !valid.nil? && arr.null_count > 0

      k_ptr = @prim_keys.not_nil!.as_ptr(UInt64)
      g_ptr = @prim_gids.not_nil!.as_ptr(Int32)
      c_ptr = @prim_counts.not_nil!.as_ptr(Int64)
      shift = @table_shift
      mask = @table_mask
      grow_at = @grow_at

      if has_nulls
        vbm = valid.not_nil!
        i = 0
        while i < row_count
          if vbm.valid?(i)
            gid = group_ids[i]
            val = yield v_ptr[i]
            slot = (((val &+ (gid.to_u64 &* GROUP_SALT)) &* FIB_MULT) >> shift).to_i32
            loop do
              sg = g_ptr[slot]
              if sg < 0
                g_ptr[slot] = gid
                k_ptr[slot] = val
                c_ptr[gid] &+= 1_i64
                @entry_count += 1
                if @entry_count >= grow_at
                  grow_prim_table!
                  k_ptr = @prim_keys.not_nil!.as_ptr(UInt64)
                  g_ptr = @prim_gids.not_nil!.as_ptr(Int32)
                  shift = @table_shift
                  mask = @table_mask
                  grow_at = @grow_at
                end
                break
              elsif sg == gid && k_ptr[slot] == val
                break
              end
              slot = (slot + 1) & mask
            end
          end
          i += 1
        end
      else
        i = 0
        while i < row_count
          gid = group_ids[i]
          val = yield v_ptr[i]
          slot = (((val &+ (gid.to_u64 &* GROUP_SALT)) &* FIB_MULT) >> shift).to_i32
          loop do
            sg = g_ptr[slot]
            if sg < 0
              g_ptr[slot] = gid
              k_ptr[slot] = val
              c_ptr[gid] &+= 1_i64
              @entry_count += 1
              if @entry_count >= grow_at
                grow_prim_table!
                k_ptr = @prim_keys.not_nil!.as_ptr(UInt64)
                g_ptr = @prim_gids.not_nil!.as_ptr(Int32)
                shift = @table_shift
                mask = @table_mask
                grow_at = @grow_at
              end
              break
            elsif sg == gid && k_ptr[slot] == val
              break
            end
            slot = (slot + 1) & mask
          end
          i += 1
        end
      end
    end

    private def update_batch_prim_indexed?(
      arr : Columnar::ColumnArray,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Bool
      case arr
      when Columnar::Int64Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v.to_u64! }
      when Columnar::UInt64Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v }
      when Columnar::Int32Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v.to_i64.to_u64! }
      when Columnar::UInt32Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v.to_u64 }
      when Columnar::Int16Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v.to_i64.to_u64! }
      when Columnar::UInt16Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v.to_u64 }
      when Columnar::Int8Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v.to_i64.to_u64! }
      when Columnar::UInt8Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v.to_u64 }
      when Columnar::Float64Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| Columnar::RowEncoder.canonical_f64_bits(v) }
      when Columnar::Float32Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| Columnar::RowEncoder.canonical_f32_bits(v).to_u64 }
      when Columnar::BooleanArray
        ensure_prim_ready(total_groups)
        valid = arr.validity
        has_nulls = !valid.nil? && arr.null_count > 0
        k = 0
        while k < count
          row = row_indices[k]
          unless has_nulls && valid.not_nil!.null?(row)
            insert_prim(group_ids[k], arr.raw_value(row) ? 1_u64 : 0_u64)
          end
          k += 1
        end
      else
        return false
      end
      true
    end

    private def update_prim_indexed_loop(
      arr : Columnar::PrimitiveArray(T),
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
      & : T -> UInt64
    ) : Nil forall T
      ensure_prim_ready(total_groups)
      v_ptr = arr.values_ptr
      valid = arr.validity
      has_nulls = !valid.nil? && arr.null_count > 0
      k = 0
      while k < count
        row = row_indices[k]
        unless has_nulls && valid.not_nil!.null?(row)
          insert_prim(group_ids[k], yield v_ptr[row])
        end
        k += 1
      end
    end

    private def ensure_groups(needed : Int32) : Nil
      while @sets.size < needed
        @sets << Set(String).new
      end
    end

    private def encode_key(arr : Columnar::ColumnArray, row : Int32) : String
      case arr
      when Columnar::Utf8ViewArray then String.new(arr.raw_bytes(row))
      when Columnar::Int64Array    then arr.raw_value(row).to_s
      when Columnar::Int32Array    then arr.raw_value(row).to_s
      when Columnar::Int16Array    then arr.raw_value(row).to_s
      when Columnar::Int8Array     then arr.raw_value(row).to_s
      when Columnar::UInt64Array   then arr.raw_value(row).to_s
      when Columnar::UInt32Array   then arr.raw_value(row).to_s
      when Columnar::UInt16Array   then arr.raw_value(row).to_s
      when Columnar::UInt8Array    then arr.raw_value(row).to_s
      when Columnar::Float64Array  then arr.raw_value(row).to_s
      when Columnar::Float32Array  then arr.raw_value(row).to_s
      when Columnar::BooleanArray  then arr.raw_value(row) ? "t" : "f"
      else
        raise UnsupportedError.new("COUNT(DISTINCT) not supported for #{arr.data_type}")
      end
    end
  end

  # Welford / Chan parallel online `STDDEV_POP`, `STDDEV_SAMP`, `VAR_POP`, `VAR_SAMP` accumulator.
  # Mergeable across partitions via 3 state columns: `[count : Int64, mean : Float64, m2 : Float64]`.
  class VarianceGroupsAccumulator(Src) < GroupsAccumulator
    enum Mode : UInt8
      StddevPop
      StddevSamp
      VariancePop
      VarianceSamp
    end

    @mode : Mode
    @pool : Columnar::MemoryPool
    @counts : Columnar::AlignedBuffer? = nil
    @means : Columnar::AlignedBuffer? = nil
    @m2s : Columnar::AlignedBuffer? = nil
    @cap : Int32 = 0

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
      return if row_count == 0
      arr = values.not_nil!.as(Columnar::PrimitiveArray(Src))
      ensure_capacity(total_groups)
      c_ptr = @counts.not_nil!.as_ptr(Int64)
      m_ptr = @means.not_nil!.as_ptr(Float64)
      m2_ptr = @m2s.not_nil!.as_ptr(Float64)
      v_ptr = arr.values_ptr
      valid = arr.validity

      i = 0
      while i < row_count
        if valid.nil? || valid.valid?(i)
          x = v_ptr[i].to_f64
          unless x.nan?
            gid = group_ids[i]
            n = c_ptr[gid] + 1_i64
            c_ptr[gid] = n
            delta = x - m_ptr[gid]
            mean = m_ptr[gid] + delta / n.to_f64
            m_ptr[gid] = mean
            delta2 = x - mean
            m2_ptr[gid] += delta * delta2
          end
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
      c_ptr = @counts.not_nil!.as_ptr(Int64)
      m_ptr = @means.not_nil!.as_ptr(Float64)
      m2_ptr = @m2s.not_nil!.as_ptr(Float64)
      v_ptr = arr.values_ptr
      valid = arr.validity

      k = 0
      while k < count
        row = row_indices[k]
        if valid.nil? || valid.valid?(row)
          x = v_ptr[row].to_f64
          unless x.nan?
            gid = group_ids[k]
            n = c_ptr[gid] + 1_i64
            c_ptr[gid] = n
            delta = x - m_ptr[gid]
            mean = m_ptr[gid] + delta / n.to_f64
            m_ptr[gid] = mean
            delta2 = x - mean
            m2_ptr[gid] += delta * delta2
          end
        end
        k += 1
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      out_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      out_ptr = out_buf.as_ptr(Float64)
      vb = Columnar::ValidityBitmapBuilder.new(total_groups, pool: pool)

      if total_groups > 0 && (c = @counts) && (m2 = @m2s)
        c_ptr = c.as_ptr(Int64)
        m2_ptr = m2.as_ptr(Float64)
        is_sample = @mode.stddev_samp? || @mode.variance_samp?
        is_stddev = @mode.stddev_pop? || @mode.stddev_samp?

        total_groups.times do |g|
          n = c_ptr[g]
          min_n = is_sample ? 2_i64 : 1_i64
          if n >= min_n
            denom = is_sample ? (n - 1_i64).to_f64 : n.to_f64
            var = Math.max(0.0, m2_ptr[g] / denom)
            out_ptr[g] = is_stddev ? Math.sqrt(var) : var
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

    def state(total_groups : Int32, pool : Columnar::MemoryPool) : Array(Columnar::ColumnArray)
      c_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(Int64), pool: pool, zero: true)
      m_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      m2_buf = Columnar::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      if total_groups > 0
        if src = @counts
          Columnar::AlignedLibC.memcpy(c_buf.data_ptr.as(Void*), src.data_ptr.as(Void*), (total_groups * sizeof(Int64)).to_u64)
        end
        if src = @means
          Columnar::AlignedLibC.memcpy(m_buf.data_ptr.as(Void*), src.data_ptr.as(Void*), (total_groups * sizeof(Float64)).to_u64)
        end
        if src = @m2s
          Columnar::AlignedLibC.memcpy(m2_buf.data_ptr.as(Void*), src.data_ptr.as(Void*), (total_groups * sizeof(Float64)).to_u64)
        end
      end
      [
        Columnar::Int64Array.new(c_buf, total_groups, nil),
        Columnar::Float64Array.new(m_buf, total_groups, nil),
        Columnar::Float64Array.new(m2_buf, total_groups, nil),
      ] of Columnar::ColumnArray
    end

    def merge_batch(
      states : Array(Columnar::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      in_c = states[0].as(Columnar::Int64Array).values_ptr
      in_m = states[1].as(Columnar::Float64Array).values_ptr
      in_m2 = states[2].as(Columnar::Float64Array).values_ptr
      ensure_capacity(total_groups)
      c_ptr = @counts.not_nil!.as_ptr(Int64)
      m_ptr = @means.not_nil!.as_ptr(Float64)
      m2_ptr = @m2s.not_nil!.as_ptr(Float64)

      i = 0
      while i < row_count
        nb = in_c[i]
        if nb > 0_i64
          gid = group_ids[i]
          na = c_ptr[gid]
          if na == 0_i64
            c_ptr[gid] = nb
            m_ptr[gid] = in_m[i]
            m2_ptr[gid] = in_m2[i]
          else
            total = na + nb
            delta = in_m[i] - m_ptr[gid]
            m_ptr[gid] = m_ptr[gid] + delta * (nb.to_f64 / total.to_f64)
            m2_ptr[gid] = m2_ptr[gid] + in_m2[i] + delta * delta * (na.to_f64 * nb.to_f64 / total.to_f64)
            c_ptr[gid] = total
          end
        end
        i += 1
      end
    end

    def release : Nil
      @counts.try(&.release)
      @means.try(&.release)
      @m2s.try(&.release)
      @counts = nil
      @means = nil
      @m2s = nil
      @cap = 0
    end

    private def ensure_capacity(needed : Int32) : Nil
      @counts, new_cap = StateBufferHelper.grow_buffer(@counts, @cap, needed, Int64, @pool, zero: true)
      @means, _ = StateBufferHelper.grow_buffer(@means, @cap, new_cap, Float64, @pool, zero: true)
      @m2s, _ = StateBufferHelper.grow_buffer(@m2s, @cap, new_cap, Float64, @pool, zero: true)
      @cap = new_cap
    end
  end

  # `STRING_AGG(col, delimiter [ORDER BY ...])` accumulator -> `Utf8ViewArray` (mergeable).
  class StringAggGroupsAccumulator < GroupsAccumulator
    @delimiter : String
    @pool : Columnar::MemoryPool
    @parts = [] of Array(String)
    @ordered_parts = [] of Array({String, Array(ScalarValue)})
    @order_dirs = [] of {Bool, Bool} # {asc, nulls_first}
    @has_order = false

    def initialize(@delimiter : String = ",", @pool : Columnar::MemoryPool = Columnar::MemoryPool.default)
    end

    def output_type : Columnar::DataType
      Columnar::DataType.utf8_view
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
        @parts[group_ids[i]] << cell_to_string(arr, i)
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
        @parts[group_ids[k]] << cell_to_string(arr, row)
      end
    end

    def update_batch_ordered(
      values : Columnar::ColumnArray,
      order_cols : Array(Columnar::ColumnArray),
      order_dirs : Array({Bool, Bool}),
      row_indices : Array(Int32)?,
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      @has_order = true
      @order_dirs = order_dirs
      ensure_ordered_groups(total_groups)
      count.times do |k|
        row = row_indices ? row_indices[k] : k
        next if values.null?(row)
        keys = order_cols.map { |oc| ArrayAggGroupsAccumulator.read_scalar_nullable(oc, row) }
        @ordered_parts[group_ids[k]] << {cell_to_string(values, row), keys}
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      builder = Columnar::Utf8ViewArrayBuilder.new(total_groups, pool: pool)
      begin
        total_groups.times do |g|
          if @has_order
            olist = g < @ordered_parts.size ? @ordered_parts[g] : nil
            if olist && !olist.empty?
              sorted = olist.sort { |a, b| ArrayAggGroupsAccumulator.compare_key_lists(a[1], b[1], @order_dirs) }
              builder.append(sorted.map(&.[0]).join(@delimiter))
            else
              builder.append_null
            end
          else
            list = g < @parts.size ? @parts[g] : nil
            if list && !list.empty?
              builder.append(list.join(@delimiter))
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

    def release : Nil
      @parts.clear
      @ordered_parts.clear
    end

    private def ensure_groups(needed : Int32) : Nil
      while @parts.size < needed
        @parts << [] of String
      end
    end

    private def ensure_ordered_groups(needed : Int32) : Nil
      while @ordered_parts.size < needed
        @ordered_parts << [] of {String, Array(ScalarValue)}
      end
    end

    private def cell_to_string(arr : Columnar::ColumnArray, row : Int32) : String
      case arr
      when Columnar::Utf8ViewArray   then String.new(arr.raw_bytes(row))
      when Columnar::Int64Array      then arr.raw_value(row).to_s
      when Columnar::Int32Array      then arr.raw_value(row).to_s
      when Columnar::Int16Array      then arr.raw_value(row).to_s
      when Columnar::Int8Array       then arr.raw_value(row).to_s
      when Columnar::UInt64Array     then arr.raw_value(row).to_s
      when Columnar::UInt32Array     then arr.raw_value(row).to_s
      when Columnar::UInt16Array     then arr.raw_value(row).to_s
      when Columnar::UInt8Array      then arr.raw_value(row).to_s
      when Columnar::Float64Array    then arr.raw_value(row).to_s
      when Columnar::Float32Array    then arr.raw_value(row).to_s
      when Columnar::BooleanArray    then arr.raw_value(row).to_s
      when Columnar::Decimal128Array then arr.format_value(row)
      else                                raise UnsupportedError.new("STRING_AGG not supported for #{arr.data_type}")
      end
    end
  end

  # `ARRAY_AGG(col [ORDER BY ...])` accumulator -> `ListArray` (preserves NULL elements, mergeable).
  class ArrayAggGroupsAccumulator < GroupsAccumulator
    @elem_type : Columnar::DataType
    @pool : Columnar::MemoryPool
    @groups = [] of Array(ScalarValue)
    @ordered_groups = [] of Array({ScalarValue, Array(ScalarValue)})
    @order_dirs = [] of {Bool, Bool}
    @has_order = false

    def initialize(@elem_type : Columnar::DataType, @pool : Columnar::MemoryPool = Columnar::MemoryPool.default)
    end

    def output_type : Columnar::DataType
      Columnar::DataType.list(@elem_type)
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
        @groups[group_ids[i]] << ArrayAggGroupsAccumulator.read_scalar_nullable(arr, i)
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
        @groups[group_ids[k]] << ArrayAggGroupsAccumulator.read_scalar_nullable(arr, row)
      end
    end

    def update_batch_ordered(
      values : Columnar::ColumnArray,
      order_cols : Array(Columnar::ColumnArray),
      order_dirs : Array({Bool, Bool}),
      row_indices : Array(Int32)?,
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      @has_order = true
      @order_dirs = order_dirs
      ensure_ordered_groups(total_groups)
      count.times do |k|
        row = row_indices ? row_indices[k] : k
        val = ArrayAggGroupsAccumulator.read_scalar_nullable(values, row)
        keys = order_cols.map { |oc| ArrayAggGroupsAccumulator.read_scalar_nullable(oc, row) }
        @ordered_groups[group_ids[k]] << {val, keys}
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      list_builder = Columnar::ListArrayBuilder.new(total_groups, pool: pool)
      flat_vals = [] of ScalarValue
      begin
        total_groups.times do |g|
          if @has_order
            olist = g < @ordered_groups.size ? @ordered_groups[g] : nil
            if olist && !olist.empty?
              sorted = olist.sort { |a, b| ArrayAggGroupsAccumulator.compare_key_lists(a[1], b[1], @order_dirs) }
              list_builder.append_list(sorted.size)
              sorted.each { |pair| flat_vals << pair[0] }
            else
              list_builder.append_null
            end
          else
            list = g < @groups.size ? @groups[g] : nil
            if list && !list.empty?
              list_builder.append_list(list.size)
              list.each { |v| flat_vals << v }
            else
              list_builder.append_null
            end
          end
        end
        child = build_flat_values(flat_vals, pool)
        begin
          list_builder.finish(child, Columnar::DataType.list(@elem_type))
        rescue ex
          child.release
          raise ex
        end
      rescue ex
        list_builder.release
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
      list_arr = states[0].as(Columnar::ListArray)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if list_arr.null?(i)
        s, e = list_arr.value_range(i)
        target = @groups[group_ids[i]]
        k = s
        while k < e
          target << ArrayAggGroupsAccumulator.read_scalar_nullable(list_arr.values, k)
          k += 1
        end
      end
    end

    def release : Nil
      @groups.clear
      @ordered_groups.clear
    end

    def self.read_scalar_nullable(arr : Columnar::ColumnArray, row : Int32) : ScalarValue
      return ScalarValue.null(arr.data_type) if arr.null?(row)
      case arr
      when Columnar::Int8Array       then ScalarValue.from(arr.raw_value(row))
      when Columnar::Int16Array      then ScalarValue.from(arr.raw_value(row))
      when Columnar::Int32Array      then ScalarValue.new(arr.data_type, arr.raw_value(row))
      when Columnar::Int64Array      then ScalarValue.new(arr.data_type, arr.raw_value(row))
      when Columnar::UInt8Array      then ScalarValue.from(arr.raw_value(row))
      when Columnar::UInt16Array     then ScalarValue.from(arr.raw_value(row))
      when Columnar::UInt32Array     then ScalarValue.from(arr.raw_value(row))
      when Columnar::UInt64Array     then ScalarValue.from(arr.raw_value(row))
      when Columnar::Float32Array    then ScalarValue.from(arr.raw_value(row))
      when Columnar::Float64Array    then ScalarValue.from(arr.raw_value(row))
      when Columnar::BooleanArray    then ScalarValue.from(arr.raw_value(row))
      when Columnar::Utf8ViewArray   then ScalarValue.from(String.new(arr.raw_bytes(row)))
      when Columnar::BinaryViewArray then ScalarValue.from(arr.raw_bytes(row).dup)
      when Columnar::Decimal128Array then ScalarValue.new(arr.data_type, arr.raw_value(row))
      when Columnar::IntervalArray   then ScalarValue.new(arr.data_type, arr[row])
      when Columnar::NullColumnArray then ScalarValue.null
      else                                raise UnsupportedError.new("ARRAY_AGG not supported for #{arr.data_type}")
      end
    end

    def self.compare_key_lists(a : Array(ScalarValue), b : Array(ScalarValue), dirs : Array({Bool, Bool})) : Int32
      dirs.each_with_index do |(asc, nulls_first), i|
        va = a[i].value
        vb = b[i].value
        if va.nil? || vb.nil?
          next if va.nil? && vb.nil?
          return va.nil? ? (nulls_first ? -1 : 1) : (nulls_first ? 1 : -1)
        end
        cmp = compare_scalar_non_null(va, vb)
        next if cmp == 0
        return asc ? cmp : -cmp
      end
      0
    end

    private def self.compare_scalar_non_null(a : ScalarValue::RawValue, b : ScalarValue::RawValue) : Int32
      case {a, b}
      when {Int64, Int64}     then a <=> b
      when {Int32, Int32}     then a <=> b
      when {Int16, Int16}     then a <=> b
      when {Int8, Int8}       then a <=> b
      when {UInt64, UInt64}   then a <=> b
      when {UInt32, UInt32}   then a <=> b
      when {UInt16, UInt16}   then a <=> b
      when {UInt8, UInt8}     then a <=> b
      when {Int128, Int128}   then a <=> b
      when {Float64, Float64} then a < b ? -1 : (a > b ? 1 : 0)
      when {Float32, Float32} then a < b ? -1 : (a > b ? 1 : 0)
      when {Bool, Bool}       then (a ? 1 : 0) <=> (b ? 1 : 0)
      when {String, String}   then a <=> b
      else                         0
      end
    end

    private def ensure_groups(needed : Int32) : Nil
      while @groups.size < needed
        @groups << [] of ScalarValue
      end
    end

    private def ensure_ordered_groups(needed : Int32) : Nil
      while @ordered_groups.size < needed
        @ordered_groups << [] of {ScalarValue, Array(ScalarValue)}
      end
    end

    private def build_flat_values(vals : Array(ScalarValue), pool : Columnar::MemoryPool) : Columnar::ColumnArray
      case @elem_type.kind
      when .int8?  then Columnar::Int8Array.from_nullable(vals.map(&.value.as?(Int8)), pool: pool)
      when .int16? then Columnar::Int16Array.from_nullable(vals.map(&.value.as?(Int16)), pool: pool)
      when .int32?, .date32?
        Columnar::Int32Array.from_nullable(vals.map(&.value.as?(Int32)), pool: pool, data_type: @elem_type)
      when .int64?, .timestamp?, .duration?
        Columnar::Int64Array.from_nullable(vals.map(&.value.as?(Int64)), pool: pool, data_type: @elem_type)
      when .uint8?       then Columnar::UInt8Array.from_nullable(vals.map(&.value.as?(UInt8)), pool: pool)
      when .uint16?      then Columnar::UInt16Array.from_nullable(vals.map(&.value.as?(UInt16)), pool: pool)
      when .uint32?      then Columnar::UInt32Array.from_nullable(vals.map(&.value.as?(UInt32)), pool: pool)
      when .uint64?      then Columnar::UInt64Array.from_nullable(vals.map(&.value.as?(UInt64)), pool: pool)
      when .float32?     then Columnar::Float32Array.from_nullable(vals.map(&.value.as?(Float32)), pool: pool)
      when .float64?     then Columnar::Float64Array.from_nullable(vals.map(&.value.as?(Float64)), pool: pool)
      when .boolean?     then Columnar::BooleanArray.from_nullable(vals.map(&.value.as?(Bool)), pool: pool)
      when .utf8_view?   then Columnar::Utf8ViewArray.from_nullable(vals.map(&.value.as?(String)), pool: pool)
      when .binary_view? then Columnar::BinaryViewArray.from_nullable(vals.map(&.value.as?(Bytes)), pool: pool)
      when .decimal128?
        Columnar::Decimal128Array.from_nullable(vals.map(&.value.as?(Int128)), pool: pool, data_type: @elem_type)
      when .interval?
        Columnar::IntervalArray.from_month_day_nano(vals.map(&.value.as?(Columnar::IntervalMonthDayNano)), pool: pool)
      when .null?
        Columnar::NullColumnArray.new(vals.size)
      else
        raise UnsupportedError.new("ARRAY_AGG not supported for #{@elem_type}")
      end
    end
  end

  # `MIN` / `MAX` / `FIRST` / `LAST` accumulator for `Utf8ViewArray` string columns.
  class Utf8ExtremumGroupsAccumulator < GroupsAccumulator
    @mode : ExtremumGroupsAccumulator::Mode
    @pool : Columnar::MemoryPool
    @vals = [] of String?

    def initialize(@mode : ExtremumGroupsAccumulator::Mode, @pool : Columnar::MemoryPool = Columnar::MemoryPool.default)
    end

    def output_type : Columnar::DataType
      Columnar::DataType.utf8_view
    end

    def update_batch(
      values : Columnar::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Columnar::Utf8ViewArray)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        update_one(group_ids[i], String.new(arr.raw_bytes(i)))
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
      arr = values.not_nil!.as(Columnar::Utf8ViewArray)
      ensure_groups(total_groups)
      count.times do |k|
        row = row_indices[k]
        next if arr.null?(row)
        update_one(group_ids[k], String.new(arr.raw_bytes(row)))
      end
    end

    def evaluate(total_groups : Int32, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      builder = Columnar::Utf8ViewArrayBuilder.new(total_groups, pool: pool)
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

    private def update_one(gid : Int32, val : String) : Nil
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

  # Factory creating the appropriate `GroupsAccumulator` for a compiled aggregate.
  module AccumulatorFactory
    extend self

    def output_type(
      func : AggregateFunc,
      arg_type : Columnar::DataType?,
      udaf : AggregateUDF? = nil,
      second_arg_type : Columnar::DataType? = nil,
    ) : Columnar::DataType
      case func
      when .count_all?, .count?, .count_distinct?, .approx_count_distinct?
        Columnar::DataType.int64
      when .avg?, .avg_distinct?, .percentile?, .percentile_disc?, .approx_percentile?,
           .stddev_pop?, .stddev_samp?, .variance_pop?, .variance_samp?,
           .corr?, .covar_pop?, .covar_samp?
        Columnar::DataType.float64
      when .bool_and?, .bool_or?
        Columnar::DataType.boolean
      when .bit_and?, .bit_or?, .bit_xor?
        dt = arg_type || raise TypeError.new("#{func.sql_name} requires an argument")
        raise TypeError.new("#{func.sql_name} requires an integer argument, got #{dt}") unless dt.integer?
        dt
      when .string_agg?
        Columnar::DataType.utf8_view
      when .array_agg?
        dt = arg_type || raise TypeError.new("ARRAY_AGG requires an argument")
        Columnar::DataType.list(dt)
      when .sum?, .sum_distinct?
        dt = arg_type || raise TypeError.new("SUM requires an argument")
        case dt.kind
        when .int8?, .int16?, .int32?, .int64?, .uint8?, .uint16?, .uint32? then Columnar::DataType.int64
        when .uint64?                                                       then Columnar::DataType.uint64
        when .float32?, .float64?                                           then Columnar::DataType.float64
        when .decimal128?                                                   then Columnar::DataType.decimal128(38, dt.decimal_scale)
        else
          raise TypeError.new("SUM does not support #{dt}")
        end
      when .min?, .max?, .first?, .last?, .any_value?
        arg_type || raise TypeError.new("#{func.sql_name} requires an argument")
      when .udf?
        u = udaf || raise UnsupportedError.new("AggregateFunc::Udf missing AggregateUDF implementation")
        args = [] of Columnar::DataType
        args << arg_type if arg_type
        args << second_arg_type if second_arg_type
        u.return_type(args)
      else
        raise UnsupportedError.new("Unknown aggregate function: #{func}")
      end
    end

    def supports_partial_merge?(func : AggregateFunc, udaf : AggregateUDF? = nil) : Bool
      case func
      when .count_all?, .count?, .count_distinct?, .approx_count_distinct?,
           .sum?, .sum_distinct?, .min?, .max?, .avg?, .avg_distinct?, .any_value?,
           .bool_and?, .bool_or?, .bit_and?, .bit_or?, .bit_xor?,
           .corr?, .covar_pop?, .covar_samp?,
           .percentile?, .percentile_disc?, .approx_percentile?,
           .stddev_pop?, .stddev_samp?, .variance_pop?, .variance_samp?,
           .string_agg?, .array_agg?
        true
      when .udf?
        udaf ? udaf.supports_partial_merge? : false
      else
        false
      end
    end

    def state_types(
      func : AggregateFunc,
      arg_type : Columnar::DataType?,
      udaf : AggregateUDF? = nil,
      second_arg_type : Columnar::DataType? = nil,
    ) : Array(Columnar::DataType)
      case func
      when .avg?
        [Columnar::DataType.float64, Columnar::DataType.int64]
      when .stddev_pop?, .stddev_samp?, .variance_pop?, .variance_samp?
        [Columnar::DataType.int64, Columnar::DataType.float64, Columnar::DataType.float64]
      when .corr?, .covar_pop?, .covar_samp?
        [
          Columnar::DataType.int64,
          Columnar::DataType.float64,
          Columnar::DataType.float64,
          Columnar::DataType.float64,
          Columnar::DataType.float64,
          Columnar::DataType.float64,
        ]
      when .approx_count_distinct?, .count_distinct?, .sum_distinct?, .avg_distinct?,
           .approx_percentile?, .percentile?, .percentile_disc?
        [Columnar::DataType.utf8_view]
      when .udf?
        u = udaf || raise UnsupportedError.new("AggregateFunc::Udf missing AggregateUDF implementation")
        args = [] of Columnar::DataType
        args << arg_type if arg_type
        args << second_arg_type if second_arg_type
        u.state_types(args)
      else
        [output_type(func, arg_type, udaf, second_arg_type)]
      end
    end

    def create(
      func : AggregateFunc,
      arg_type : Columnar::DataType?,
      pool : Columnar::MemoryPool,
      quantile : Float64 = 0.5,
      delimiter : String = ",",
      udaf : AggregateUDF? = nil,
      second_arg_type : Columnar::DataType? = nil,
    ) : GroupsAccumulator
      case func
      when .count_all?
        CountGroupsAccumulator.new(true, pool)
      when .count?
        CountGroupsAccumulator.new(false, pool)
      when .count_distinct?
        CountDistinctGroupsAccumulator.new(pool)
      when .sum_distinct?
        out_dt = output_type(func, arg_type)
        DistinctNumericGroupsAccumulator.new(false, out_dt, pool)
      when .avg_distinct?
        DistinctNumericGroupsAccumulator.new(true, Columnar::DataType.float64, pool)
      when .approx_count_distinct?
        ApproxCountDistinctGroupsAccumulator.new(pool)
      when .bool_and?
        BoolLogicalGroupsAccumulator.new(true, pool)
      when .bool_or?
        BoolLogicalGroupsAccumulator.new(false, pool)
      when .bit_and?, .bit_or?, .bit_xor?
        dt = arg_type || raise TypeError.new("#{func.sql_name} requires an argument")
        bmode = case func
                when .bit_and? then BitwiseGroupsAccumulator::Mode::And
                when .bit_or?  then BitwiseGroupsAccumulator::Mode::Or
                else                BitwiseGroupsAccumulator::Mode::Xor
                end
        case dt.kind
        when .int8?   then BitwiseGroupsAccumulator(Int8).new(bmode, dt, pool)
        when .int16?  then BitwiseGroupsAccumulator(Int16).new(bmode, dt, pool)
        when .int32?  then BitwiseGroupsAccumulator(Int32).new(bmode, dt, pool)
        when .int64?  then BitwiseGroupsAccumulator(Int64).new(bmode, dt, pool)
        when .uint8?  then BitwiseGroupsAccumulator(UInt8).new(bmode, dt, pool)
        when .uint16? then BitwiseGroupsAccumulator(UInt16).new(bmode, dt, pool)
        when .uint32? then BitwiseGroupsAccumulator(UInt32).new(bmode, dt, pool)
        when .uint64? then BitwiseGroupsAccumulator(UInt64).new(bmode, dt, pool)
        else               raise UnsupportedError.new("#{func.sql_name} not implemented for #{dt}")
        end
      when .corr?
        CovarCorrGroupsAccumulator.new(CovarCorrGroupsAccumulator::Mode::Corr, pool)
      when .covar_pop?
        CovarCorrGroupsAccumulator.new(CovarCorrGroupsAccumulator::Mode::CovarPop, pool)
      when .covar_samp?
        CovarCorrGroupsAccumulator.new(CovarCorrGroupsAccumulator::Mode::CovarSamp, pool)
      when .string_agg?
        StringAggGroupsAccumulator.new(delimiter, pool)
      when .array_agg?
        dt = arg_type || raise TypeError.new("ARRAY_AGG requires an argument")
        ArrayAggGroupsAccumulator.new(dt, pool)
      when .sum?
        dt = arg_type || raise TypeError.new("SUM requires an argument")
        case dt.kind
        when .int8?       then SumGroupsAccumulator(Int8, Int64).new(pool)
        when .int16?      then SumGroupsAccumulator(Int16, Int64).new(pool)
        when .int32?      then SumGroupsAccumulator(Int32, Int64).new(pool)
        when .int64?      then SumGroupsAccumulator(Int64, Int64).new(pool)
        when .uint8?      then SumGroupsAccumulator(UInt8, Int64).new(pool)
        when .uint16?     then SumGroupsAccumulator(UInt16, Int64).new(pool)
        when .uint32?     then SumGroupsAccumulator(UInt32, Int64).new(pool)
        when .uint64?     then SumGroupsAccumulator(UInt64, UInt64).new(pool)
        when .float32?    then SumGroupsAccumulator(Float32, Float64).new(pool)
        when .float64?    then SumGroupsAccumulator(Float64, Float64).new(pool)
        when .decimal128? then Decimal128SumGroupsAccumulator.new(dt, pool)
        else                   raise UnsupportedError.new("SUM not implemented for #{dt}")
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
      when .percentile_disc?
        dt = arg_type || raise TypeError.new("PERCENTILE_DISC requires an argument")
        case dt.kind
        when .int8?    then PercentileDiscGroupsAccumulator(Int8).new(quantile, pool)
        when .int16?   then PercentileDiscGroupsAccumulator(Int16).new(quantile, pool)
        when .int32?   then PercentileDiscGroupsAccumulator(Int32).new(quantile, pool)
        when .int64?   then PercentileDiscGroupsAccumulator(Int64).new(quantile, pool)
        when .uint8?   then PercentileDiscGroupsAccumulator(UInt8).new(quantile, pool)
        when .uint16?  then PercentileDiscGroupsAccumulator(UInt16).new(quantile, pool)
        when .uint32?  then PercentileDiscGroupsAccumulator(UInt32).new(quantile, pool)
        when .uint64?  then PercentileDiscGroupsAccumulator(UInt64).new(quantile, pool)
        when .float32? then PercentileDiscGroupsAccumulator(Float32).new(quantile, pool)
        when .float64? then PercentileDiscGroupsAccumulator(Float64).new(quantile, pool)
        else                raise UnsupportedError.new("PERCENTILE_DISC not implemented for #{dt}")
        end
      when .approx_percentile?
        dt = arg_type || raise TypeError.new("APPROX_PERCENTILE requires an argument")
        case dt.kind
        when .int8?    then ApproxPercentileGroupsAccumulator(Int8).new(quantile, pool)
        when .int16?   then ApproxPercentileGroupsAccumulator(Int16).new(quantile, pool)
        when .int32?   then ApproxPercentileGroupsAccumulator(Int32).new(quantile, pool)
        when .int64?   then ApproxPercentileGroupsAccumulator(Int64).new(quantile, pool)
        when .uint8?   then ApproxPercentileGroupsAccumulator(UInt8).new(quantile, pool)
        when .uint16?  then ApproxPercentileGroupsAccumulator(UInt16).new(quantile, pool)
        when .uint32?  then ApproxPercentileGroupsAccumulator(UInt32).new(quantile, pool)
        when .uint64?  then ApproxPercentileGroupsAccumulator(UInt64).new(quantile, pool)
        when .float32? then ApproxPercentileGroupsAccumulator(Float32).new(quantile, pool)
        when .float64? then ApproxPercentileGroupsAccumulator(Float64).new(quantile, pool)
        else                raise UnsupportedError.new("APPROX_PERCENTILE not implemented for #{dt}")
        end
      when .stddev_pop?, .stddev_samp?, .variance_pop?, .variance_samp?
        dt = arg_type || raise TypeError.new("#{func.sql_name} requires an argument")
        vmode = case func
                when .stddev_pop?   then VarianceGroupsAccumulator::Mode::StddevPop
                when .stddev_samp?  then VarianceGroupsAccumulator::Mode::StddevSamp
                when .variance_pop? then VarianceGroupsAccumulator::Mode::VariancePop
                else                     VarianceGroupsAccumulator::Mode::VarianceSamp
                end
        case dt.kind
        when .int8?    then VarianceGroupsAccumulator(Int8).new(vmode, pool)
        when .int16?   then VarianceGroupsAccumulator(Int16).new(vmode, pool)
        when .int32?   then VarianceGroupsAccumulator(Int32).new(vmode, pool)
        when .int64?   then VarianceGroupsAccumulator(Int64).new(vmode, pool)
        when .uint8?   then VarianceGroupsAccumulator(UInt8).new(vmode, pool)
        when .uint16?  then VarianceGroupsAccumulator(UInt16).new(vmode, pool)
        when .uint32?  then VarianceGroupsAccumulator(UInt32).new(vmode, pool)
        when .uint64?  then VarianceGroupsAccumulator(UInt64).new(vmode, pool)
        when .float32? then VarianceGroupsAccumulator(Float32).new(vmode, pool)
        when .float64? then VarianceGroupsAccumulator(Float64).new(vmode, pool)
        else                raise UnsupportedError.new("#{func.sql_name} not implemented for #{dt}")
        end
      when .min?, .max?, .first?, .last?, .any_value?
        dt = arg_type || raise TypeError.new("#{func.sql_name} requires an argument")
        mode = case func
               when .min?                then ExtremumGroupsAccumulator::Mode::Min
               when .max?                then ExtremumGroupsAccumulator::Mode::Max
               when .first?, .any_value? then ExtremumGroupsAccumulator::Mode::First
               else                           ExtremumGroupsAccumulator::Mode::Last
               end
        case dt.kind
        when .int8?  then ExtremumGroupsAccumulator(Int8).new(mode, dt, pool)
        when .int16? then ExtremumGroupsAccumulator(Int16).new(mode, dt, pool)
        when .int32?, .date32?
          ExtremumGroupsAccumulator(Int32).new(mode, dt, pool)
        when .int64?, .timestamp?, .duration?
          ExtremumGroupsAccumulator(Int64).new(mode, dt, pool)
        when .uint8?       then ExtremumGroupsAccumulator(UInt8).new(mode, dt, pool)
        when .uint16?      then ExtremumGroupsAccumulator(UInt16).new(mode, dt, pool)
        when .uint32?      then ExtremumGroupsAccumulator(UInt32).new(mode, dt, pool)
        when .uint64?      then ExtremumGroupsAccumulator(UInt64).new(mode, dt, pool)
        when .float32?     then ExtremumGroupsAccumulator(Float32).new(mode, dt, pool)
        when .float64?     then ExtremumGroupsAccumulator(Float64).new(mode, dt, pool)
        when .boolean?     then BoolExtremumGroupsAccumulator.new(mode, pool)
        when .utf8_view?   then Utf8ExtremumGroupsAccumulator.new(mode, pool)
        when .binary_view? then BinaryExtremumGroupsAccumulator.new(mode, pool)
        when .decimal128?  then Decimal128ExtremumGroupsAccumulator.new(mode, dt, pool)
        else                    raise UnsupportedError.new("#{func.sql_name} not implemented for #{dt}")
        end
      when .udf?
        u = udaf || raise UnsupportedError.new("AggregateFunc::Udf missing AggregateUDF implementation")
        args = [] of Columnar::DataType
        args << arg_type if arg_type
        args << second_arg_type if second_arg_type
        u.create_accumulator(args, pool)
      else
        raise UnsupportedError.new("Unsupported aggregate function #{func}")
      end
    end
  end
end

require "./extended_accumulators"
