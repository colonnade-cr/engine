require "./samples"
require "queryflow-common"
require "./sketches"

module QueryFlow
  # Built-in and user-defined aggregate function kinds supported by
  # `AccumulatorFactory` and `HashAggregateExec`.
  #
  # ```
  # func = QueryFlow::AggregateFunc::Avg
  # func.sql_name # => "AVG"
  # ```
  enum AggregateFunc : UInt8
    # Counts all rows in each group, including rows with `NULL` values (`COUNT(*)`).
    CountAll
    # Counts non-null values in each group (`COUNT(expr)`).
    Count
    # Sums non-null numeric values in each group (`SUM(expr)`).
    Sum
    # Minimum non-null value in each group (`MIN(expr)`).
    Min
    # Maximum non-null value in each group (`MAX(expr)`).
    Max
    # Arithmetic mean of non-null numeric values (`AVG(expr)`).
    Avg
    # First non-null value observed in each group (`FIRST(expr)`).
    First
    # Last non-null value observed in each group (`LAST(expr)`).
    Last
    # Exact continuous percentile using linear interpolation (`PERCENTILE(expr, q)` / `MEDIAN(expr)`).
    Percentile
    # Exact discrete percentile selecting an input element (`PERCENTILE_DISC(expr, q)`).
    PercentileDisc
    # Exact count of distinct non-null values (`COUNT(DISTINCT expr)`).
    CountDistinct
    # Exact sum of distinct non-null numeric values (`SUM(DISTINCT expr)`).
    SumDistinct
    # Exact average of distinct non-null numeric values (`AVG(DISTINCT expr)`).
    AvgDistinct
    # Approximate distinct count using HyperLogLog (`APPROX_COUNT_DISTINCT(expr)`).
    ApproxCountDistinct
    # Approximate quantile using t-digest (`APPROX_PERCENTILE(expr, q)`).
    ApproxPercentile
    # Population standard deviation (`STDDEV_POP(expr)`).
    StddevPop
    # Sample standard deviation (`STDDEV_SAMP(expr)`).
    StddevSamp
    # Population variance (`VAR_POP(expr)`).
    VariancePop
    # Sample variance (`VAR_SAMP(expr)`).
    VarianceSamp
    # Concatenates non-null values with a delimiter (`STRING_AGG(expr, delim)`).
    StringAgg
    # Collects values (including `NULL`s) into a list (`ARRAY_AGG(expr)`).
    ArrayAgg
    # Logical AND of non-null booleans (`BOOL_AND(expr)` / `EVERY(expr)`).
    BoolAnd
    # Logical OR of non-null booleans (`BOOL_OR(expr)`).
    BoolOr
    # Bitwise AND of non-null integers (`BIT_AND(expr)`).
    BitAnd
    # Bitwise OR of non-null integers (`BIT_OR(expr)`).
    BitOr
    # Bitwise XOR of non-null integers (`BIT_XOR(expr)`).
    BitXor
    # Pearson correlation coefficient (`CORR(y, x)`).
    Corr
    # Population covariance (`COVAR_POP(y, x)`).
    CovarPop
    # Sample covariance (`COVAR_SAMP(y, x)`).
    CovarSamp
    # Arbitrary non-null value from each group (`ANY_VALUE(expr)`).
    AnyValue
    # User-defined aggregate function backed by an `AggregateUDF`.
    Udf

    # Returns the canonical uppercase SQL function name for this aggregate kind.
    #
    # ```
    # QueryFlow::AggregateFunc::VariancePop.sql_name # => "VAR_POP"
    # QueryFlow::AggregateFunc::CountAll.sql_name    # => "COUNT"
    # ```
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
  #
  # ```
  # pool = Arrow::MemoryPool.default
  # acc = QueryFlow::AccumulatorFactory.create(
  #   QueryFlow::AggregateFunc::Sum,
  #   Arrow::DataType.int64,
  #   pool,
  # )
  # values = Arrow::Int64Array.from_values([10_i64, 20_i64, 5_i64])
  # gids = [0_i32, 0_i32, 1_i32]
  # acc.update_batch(values, gids.to_unsafe, 3, 2)
  # out = acc.evaluate(2, pool).as(Arrow::Int64Array)
  # [out[0], out[1]] # => [30_i64, 5_i64]
  # ```
  abstract class GroupsAccumulator
    # Returns the Arrow `DataType` produced by `#evaluate`.
    abstract def output_type : Arrow::DataType

    # Updates groups for all rows `0...row_count` where `group_ids[i]` is row `i`'s group.
    abstract def update_batch(
      values : Arrow::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil

    # Updates groups for a selected subset of rows: for `k` in `0...count`,
    # reads `values[row_indices[k]]` and accumulates into `group_ids[k]`.
    # Used by windowed aggregation when a single batch spans multiple windows.
    abstract def update_batch_indexed(
      values : Arrow::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil

    # Materializes the accumulated result array of length `total_groups`.
    abstract def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray

    # Emits intermediate partial state columns for two-phase Partial -> Final aggregation.
    def state(total_groups : Int32, pool : Arrow::MemoryPool) : Array(Arrow::ColumnArray)
      [evaluate(total_groups, pool)] of Arrow::ColumnArray
    end

    # Merges intermediate partial state columns into this Final accumulator.
    def merge_batch(
      states : Array(Arrow::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      update_batch(states[0], group_ids, row_count, total_groups)
    end

    # Updates groups for a two-argument aggregate (e.g., `CORR(y, x)`, `COVAR_POP(y, x)`).
    def update_batch_pair(
      left : Arrow::ColumnArray,
      right : Arrow::ColumnArray,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      raise UnsupportedError.new("#{self.class} does not support 2-argument pair accumulation")
    end

    # Updates groups for a selected subset of rows in a two-argument aggregate:
    # for `k` in `0...count`, reads `(left[row_indices[k]], right[row_indices[k]])`
    # and accumulates into `group_ids[k]`.
    def update_batch_pair_indexed(
      left : Arrow::ColumnArray,
      right : Arrow::ColumnArray,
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
    # Ensures `buf` can store at least `needed` elements of `type`, doubling capacity
    # when growing, copying existing elements, and releasing the old buffer.
    def self.grow_buffer(
      buf : Arrow::AlignedBuffer?,
      current_cap : Int32,
      needed : Int32,
      type : T.class,
      pool : Arrow::MemoryPool,
      zero : Bool = true,
    ) : {Arrow::AlignedBuffer, Int32} forall T
      if buf && needed <= current_cap
        return {buf, current_cap}
      end

      new_cap = current_cap == 0 ? 64 : current_cap * 2
      new_cap = needed if new_cap < needed

      new_buf = Arrow::AlignedBuffer.allocate(new_cap * sizeof(T), pool: pool, zero: zero)
      if old = buf
        if current_cap > 0
          Arrow::AlignedLibC.memcpy(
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

  # Sums rows of few groups without having each addition wait for the previous
  # one to the same group: consecutive rows go to different copies ("lanes") of
  # the group totals, which are added up at the end.
  #
  # :nodoc:
  module GroupLanes
    # Number of independent accumulator lanes used to break loop-carried dependencies.
    LANES = 8
    # Maximum number of groups eligible for lane-unrolled accumulation.
    MAX_GROUPS = 16
    # Fewer rows than this are not worth setting up the lanes for.
    MIN_ROWS = 256

    # Whether `add` accepts a batch.
    @[AlwaysInline]
    def self.applicable?(row_count : Int32, total_groups : Int32) : Bool
      total_groups <= MAX_GROUPS && row_count >= MIN_ROWS
    end

    # Adds `values` to the `sums` of their groups, and the number of rows of each
    # group to `counts`. Integers wrap around, except for `Int128`, which raises.
    def self.add(values : Pointer(Src), group_ids : Pointer(Int32), row_count : Int32, total_groups : Int32, sums : Pointer(Acc), counts : Pointer(Int64)) : Nil forall Src, Acc
      sum_lanes = uninitialized StaticArray(Acc, 128)
      count_lanes = uninitialized StaticArray(Int64, 128)
      sum = sum_lanes.to_unsafe
      count = count_lanes.to_unsafe
      sum.clear(LANES * MAX_GROUPS)
      count.clear(LANES * MAX_GROUPS)

      i = 0
      whole = row_count - row_count % LANES
      while i < whole
        {% for lane in 0...8 %}
          slot = group_ids[i + {{lane}}] + {{lane}} * MAX_GROUPS
          sum[slot] = plus(sum[slot], Acc.new!(values[i + {{lane}}]))
          count[slot] &+= 1_i64
        {% end %}
        i += LANES
      end
      while i < row_count
        slot = group_ids[i]
        sum[slot] = plus(sum[slot], Acc.new!(values[i]))
        count[slot] &+= 1_i64
        i += 1
      end

      total_groups.times do |group|
        LANES.times do |lane|
          sums[group] = plus(sums[group], sum[group + lane * MAX_GROUPS])
          counts[group] &+= count[group + lane * MAX_GROUPS]
        end
      end
    end

    # Adds two `Float64` values using standard IEEE 754 addition.
    @[AlwaysInline]
    private def self.plus(a : Float64, b : Float64) : Float64
      a + b
    end

    # Adds two `Int128` values with overflow checking.
    @[AlwaysInline]
    private def self.plus(a : Int128, b : Int128) : Int128
      a + b
    end

    # Adds two integer values using wrapping addition.
    @[AlwaysInline]
    private def self.plus(a : T, b : T) : T forall T
      a &+ b
    end

    # Adds the number of rows of each group to `counts`.
    def self.count(group_ids : Pointer(Int32), row_count : Int32, total_groups : Int32, counts : Pointer(Int64)) : Nil
      count_lanes = uninitialized StaticArray(Int64, 128)
      count = count_lanes.to_unsafe
      count.clear(LANES * MAX_GROUPS)
      i = 0
      whole = row_count - row_count % LANES
      while i < whole
        {% for lane in 0...8 %}
          count[group_ids[i + {{lane}}] + {{lane}} * MAX_GROUPS] &+= 1_i64
        {% end %}
        i += LANES
      end
      while i < row_count
        count[group_ids[i]] &+= 1_i64
        i += 1
      end
      total_groups.times do |group|
        LANES.times { |lane| counts[group] &+= count[group + lane * MAX_GROUPS] }
      end
    end
  end

  # Vectorized `COUNT(*)` and `COUNT(col)` accumulator -> `Int64` (non-null).
  #
  # ```
  # acc = QueryFlow::CountGroupsAccumulator.new(count_all: false)
  # vals = Arrow::Int64Array.from_nullable([1_i64, nil, 3_i64])
  # gids = [0_i32, 0_i32, 0_i32]
  # acc.update_batch(vals, gids.to_unsafe, 3, 1)
  # acc.evaluate(1, Arrow::MemoryPool.default).as(Arrow::Int64Array)[0] # => 2_i64
  # ```
  class CountGroupsAccumulator < GroupsAccumulator
    @pool : Arrow::MemoryPool
    @count_all : Bool
    @counts : Arrow::AlignedBuffer? = nil
    @cap : Int32 = 0

    # Creates a count accumulator. Set `count_all` to `true` for `COUNT(*)` or
    # `false` to count only non-null values (`COUNT(col)`).
    def initialize(@count_all : Bool, @pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
    end

    # Returns `Arrow::DataType.int64`.
    def output_type : Arrow::DataType
      Arrow::DataType.int64
    end

    # Increments per-group counts for all rows (when `@count_all`) or non-null rows in `values`.
    def update_batch(
      values : Arrow::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      ensure_capacity(total_groups)
      c_ptr = @counts.not_nil!.as_ptr(Int64)

      if (@count_all || values.nil? || (values.validity.nil? && !values.is_a?(Arrow::DictionaryArray))) &&
         GroupLanes.applicable?(row_count, total_groups)
        GroupLanes.count(group_ids, row_count, total_groups, c_ptr)
      elsif @count_all || values.nil?
        i = 0
        while i < row_count
          c_ptr[group_ids[i]] &+= 1_i64
          i += 1
        end
      elsif values.is_a?(Arrow::DictionaryArray) && values.values.null_count > 0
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

    # Increments per-group counts for the selected rows `row_indices[0...count]`.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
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
      elsif values.is_a?(Arrow::DictionaryArray) && values.values.null_count > 0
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

    # Materializes non-null `Int64` group counts as an `Arrow::Int64Array`.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      out_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Int64), pool: pool, zero: true)
      if total_groups > 0 && (src = @counts)
        Arrow::AlignedLibC.memcpy(out_buf.data_ptr.as(Void*), src.data_ptr.as(Void*), (total_groups * sizeof(Int64)).to_u64)
      end
      Arrow::Int64Array.new(out_buf, total_groups, nil)
    end

    # Merging partial counts sums the partial `Int64` counts per group.
    def merge_batch(
      states : Array(Arrow::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = states[0].as(Arrow::Int64Array)
      ensure_capacity(total_groups)
      c_ptr = @counts.not_nil!.as_ptr(Int64)
      v_ptr = arr.values_ptr
      i = 0
      while i < row_count
        c_ptr[group_ids[i]] &+= v_ptr[i]
        i += 1
      end
    end

    # Releases the off-GC counts buffer.
    def release : Nil
      @counts.try(&.release)
      @counts = nil
      @cap = 0
    end

    # Grows the off-GC counts buffer to hold at least `needed` groups.
    private def ensure_capacity(needed : Int32) : Nil
      @counts, @cap = StateBufferHelper.grow_buffer(@counts, @cap, needed, Int64, @pool, zero: true)
    end
  end

  # Vectorized `SUM(col)` accumulator over primitive numeric types (`Int64`, `Float64`, `Int32`, `Float32`).
  # Sums integers in `Int64` and floats in `Float64` to avoid overflow/precision loss.
  class SumGroupsAccumulator(Src, Acc) < GroupsAccumulator
    @pool : Arrow::MemoryPool
    @sums : Arrow::AlignedBuffer? = nil
    @seen : Arrow::AlignedBuffer? = nil # UInt8[cap] (1 if group saw >= 1 non-null)
    @cap : Int32 = 0

    # Creates a sum accumulator reading `Src` values and accumulating in `Acc`.
    def initialize(@pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
    end

    # Returns the default Arrow `DataType` for accumulator type `Acc`.
    def output_type : Arrow::DataType
      Arrow::PrimitiveArray(Acc).default_data_type
    end

    # Adds non-null `Src` values from `values` into widened `Acc` per-group sums.
    def update_batch(
      values : Arrow::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Arrow::PrimitiveArray(Src))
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
      elsif Acc != UInt64 && GroupLanes.applicable?(row_count, total_groups)
        # Sums of UInt64 have to check for overflow.
        counts = StaticArray(Int64, 16).new(0_i64)
        GroupLanes.add(v_ptr, group_ids, row_count, total_groups, s_ptr, counts.to_unsafe)
        total_groups.times { |group| seen_ptr[group] = 1_u8 if counts[group] > 0 }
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

    # Adds selected rows `row_indices[0...count]` of `values` into `group_ids[0...count]`.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Arrow::PrimitiveArray(Src))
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

    # Materializes per-group sums as an `Arrow::PrimitiveArray(Acc)`, emitting
    # `NULL` for groups with no non-null inputs.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      out_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Acc), pool: pool, zero: true)
      vb = Arrow::ValidityBitmapBuilder.new(total_groups, pool: pool)
      if total_groups > 0 && (src = @sums) && (seen = @seen)
        Arrow::AlignedLibC.memcpy(out_buf.data_ptr.as(Void*), src.data_ptr.as(Void*), (total_groups * sizeof(Acc)).to_u64)
        seen_ptr = seen.data_ptr
        total_groups.times { |g| vb.append(seen_ptr[g] != 0_u8) }
      else
        total_groups.times { vb.append(false) }
      end
      Arrow::PrimitiveArray(Acc).new(out_buf, total_groups, vb.finish)
    end

    # Merging partial sums reads already-widened `Acc` partial sums.
    def merge_batch(
      states : Array(Arrow::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = states[0].as(Arrow::PrimitiveArray(Acc))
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

    # Releases the off-GC sum and seen-flag buffers.
    def release : Nil
      @sums.try(&.release)
      @seen.try(&.release)
      @sums = nil
      @seen = nil
      @cap = 0
    end

    # Grows the off-GC sum and seen-flag buffers to fit at least `needed` groups.
    private def ensure_capacity(needed : Int32) : Nil
      @sums, new_cap = StateBufferHelper.grow_buffer(@sums, @cap, needed, Acc, @pool, zero: true)
      @seen, _ = StateBufferHelper.grow_buffer(@seen, @cap, new_cap, UInt8, @pool, zero: true)
      @cap = new_cap
    end
  end

  # Vectorized `MIN` / `MAX` / `FIRST` / `LAST` accumulator for primitive columns.
  class ExtremumGroupsAccumulator(T) < GroupsAccumulator
    # Selection mode determining which non-null value per group is retained.
    enum Mode : UInt8
      # Retain the minimum non-null value (`MIN`).
      Min
      # Retain the maximum non-null value (`MAX`).
      Max
      # Retain the first non-null value encountered (`FIRST` / `ANY_VALUE`).
      First
      # Retain the last non-null value encountered (`LAST`).
      Last
    end

    @mode : Mode
    @data_type : Arrow::DataType
    @pool : Arrow::MemoryPool
    @vals : Arrow::AlignedBuffer? = nil
    @seen : Arrow::AlignedBuffer? = nil
    @cap : Int32 = 0

    # Creates an extremum accumulator for primitive type `T` using `mode` and
    # preserving `data_type` (e.g. `Date32`, `Timestamp`, or `Duration`).
    def initialize(
      @mode : Mode,
      @data_type : Arrow::DataType = Arrow::PrimitiveArray(T).default_data_type,
      @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    )
    end

    # Returns the configured Arrow `DataType` for accumulated values.
    def output_type : Arrow::DataType
      @data_type
    end

    # Updates per-group extremum values from `values` according to `@mode`.
    def update_batch(
      values : Arrow::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Arrow::PrimitiveArray(T))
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

    # Updates per-group extremum values for selected rows `row_indices[0...count]`.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Arrow::PrimitiveArray(T))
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

    # Materializes per-group extremum values as an `Arrow::PrimitiveArray(T)`.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      out_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(T), pool: pool, zero: true)
      vb = Arrow::ValidityBitmapBuilder.new(total_groups, pool: pool)
      if total_groups > 0 && (src = @vals) && (seen = @seen)
        Arrow::AlignedLibC.memcpy(out_buf.data_ptr.as(Void*), src.data_ptr.as(Void*), (total_groups * sizeof(T)).to_u64)
        seen_ptr = seen.data_ptr
        total_groups.times { |g| vb.append(seen_ptr[g] != 0_u8) }
      else
        total_groups.times { vb.append(false) }
      end
      Arrow::PrimitiveArray(T).new(out_buf, total_groups, vb.finish, @data_type)
    end

    # Releases the off-GC value and seen-flag buffers.
    def release : Nil
      @vals.try(&.release)
      @seen.try(&.release)
      @vals = nil
      @seen = nil
      @cap = 0
    end

    # Compares and updates group `gid`'s extremum with `val` according to `@mode`.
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

    # Grows the off-GC value and seen-flag buffers to fit at least `needed` groups.
    private def ensure_capacity(needed : Int32) : Nil
      @vals, new_cap = StateBufferHelper.grow_buffer(@vals, @cap, needed, T, @pool, zero: true)
      @seen, _ = StateBufferHelper.grow_buffer(@seen, @cap, new_cap, UInt8, @pool, zero: true)
      @cap = new_cap
    end
  end

  # Vectorized `AVG(col)` accumulator -> `Float64` (`NULL` when count == 0).
  class AvgGroupsAccumulator(Src) < GroupsAccumulator
    @pool : Arrow::MemoryPool
    @sums : Arrow::AlignedBuffer? = nil
    @counts : Arrow::AlignedBuffer? = nil
    @cap : Int32 = 0

    # Creates an average accumulator over primitive input values of type `Src`.
    def initialize(@pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
    end

    # Returns `Arrow::DataType.float64`.
    def output_type : Arrow::DataType
      Arrow::DataType.float64
    end

    # Accumulates non-null numeric values into per-group `Float64` sums and `Int64` counts.
    def update_batch(
      values : Arrow::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Arrow::PrimitiveArray(Src))
      ensure_capacity(total_groups)
      s_ptr = @sums.not_nil!.as_ptr(Float64)
      c_ptr = @counts.not_nil!.as_ptr(Int64)
      v_ptr = arr.values_ptr
      valid = arr.validity

      if valid.nil? && GroupLanes.applicable?(row_count, total_groups)
        GroupLanes.add(v_ptr, group_ids, row_count, total_groups, s_ptr, c_ptr)
      elsif valid.nil?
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

    # Accumulates selected rows `row_indices[0...count]` into per-group sums and counts.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Arrow::PrimitiveArray(Src))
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

    # Computes per-group `Float64` averages, emitting `NULL` for empty groups.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      out_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      out_ptr = out_buf.as_ptr(Float64)
      vb = Arrow::ValidityBitmapBuilder.new(total_groups, pool: pool)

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

      Arrow::Float64Array.new(out_buf, total_groups, vb.finish)
    end

    # Emits two intermediate state columns: `[partial_sums : Float64, partial_counts : Int64]`.
    def state(total_groups : Int32, pool : Arrow::MemoryPool) : Array(Arrow::ColumnArray)
      sum_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      cnt_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Int64), pool: pool, zero: true)
      if total_groups > 0
        if s = @sums
          Arrow::AlignedLibC.memcpy(sum_buf.data_ptr.as(Void*), s.data_ptr.as(Void*), (total_groups * sizeof(Float64)).to_u64)
        end
        if c = @counts
          Arrow::AlignedLibC.memcpy(cnt_buf.data_ptr.as(Void*), c.data_ptr.as(Void*), (total_groups * sizeof(Int64)).to_u64)
        end
      end
      [
        Arrow::Float64Array.new(sum_buf, total_groups, nil),
        Arrow::Int64Array.new(cnt_buf, total_groups, nil),
      ] of Arrow::ColumnArray
    end

    # Merges partial `[sums, counts]` state columns into this accumulator.
    def merge_batch(
      states : Array(Arrow::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      sums_arr = states[0].as(Arrow::Float64Array)
      cnts_arr = states[1].as(Arrow::Int64Array)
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

    # Releases the off-GC sum and count buffers.
    def release : Nil
      @sums.try(&.release)
      @counts.try(&.release)
      @sums = nil
      @counts = nil
      @cap = 0
    end

    # Grows the off-GC sum and count buffers to fit at least `needed` groups.
    private def ensure_capacity(needed : Int32) : Nil
      @sums, new_cap = StateBufferHelper.grow_buffer(@sums, @cap, needed, Float64, @pool, zero: true)
      @counts, _ = StateBufferHelper.grow_buffer(@counts, @cap, new_cap, Int64, @pool, zero: true)
      @cap = new_cap
    end
  end

  # Vectorized `PERCENTILE(col, q)` / `MEDIAN(col)` accumulator -> `Float64` (`NULL` when empty).
  class PercentileGroupsAccumulator(Src) < GroupsAccumulator
    @quantile : Float64
    @pool : Arrow::MemoryPool
    @groups = SampleGroups.new

    # Creates an exact continuous percentile accumulator for `quantile` in `0.0..1.0`.
    def initialize(@quantile : Float64 = 0.5, @pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
    end

    # Returns `Arrow::DataType.float64`.
    def output_type : Arrow::DataType
      Arrow::DataType.float64
    end

    # Appends non-null numeric samples from `values` into per-group sample arrays.
    def update_batch(
      values : Arrow::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Arrow::PrimitiveArray(Src))
      @groups.reserve(total_groups)
      v_ptr = arr.values_ptr
      valid = arr.validity

      i = 0
      while i < row_count
        if valid.nil? || valid.valid?(i)
          v = v_ptr[i].to_f64
          @groups.add(group_ids[i], v)
        end
        i += 1
      end
    end

    # Appends selected rows `row_indices[0...count]` into per-group sample arrays.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Arrow::PrimitiveArray(Src))
      @groups.reserve(total_groups)
      v_ptr = arr.values_ptr
      valid = arr.validity

      k = 0
      while k < count
        row = row_indices[k]
        if valid.nil? || valid.valid?(row)
          v = v_ptr[row].to_f64
          @groups.add(group_ids[k], v)
        end
        k += 1
      end
    end

    # Computes linearly interpolated continuous quantiles per group as an `Arrow::Float64Array`.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      out_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      out_ptr = out_buf.as_ptr(Float64)
      vb = Arrow::ValidityBitmapBuilder.new(total_groups, pool: pool)
      q = @quantile.clamp(0.0, 1.0)

      total_groups.times do |g|
        if vals = @groups[g]?
          pos = q * (vals.size - 1)
          lo = pos.floor.to_i32
          value = SampleGroups.select(vals, lo)
          if pos > lo
            following = Slice.new(vals.to_unsafe + lo + 1, vals.size - lo - 1).min
            value += (pos - lo) * (following - value)
          end
          out_ptr[g] = value
          vb.append(true)
        else
          vb.append(false)
        end
      end

      Arrow::Float64Array.new(out_buf, total_groups, vb.finish)
    end

    # Serializes exact samples per group as binary Float64 slices for Partial -> Final merge.
    def state(total_groups : Int32, pool : Arrow::MemoryPool) : Array(Arrow::ColumnArray)
      [@groups.serialize(total_groups, pool)] of Arrow::ColumnArray
    end

    # Merges serialized per-group sample arrays into this accumulator.
    def merge_batch(
      states : Array(Arrow::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      @groups.merge(states[0].as(Arrow::Utf8ViewArray), group_ids, row_count, total_groups)
    end

    # Clears all collected per-group sample arrays.
    def release : Nil
      @groups.clear
    end
  end

  # Bounded-memory mergeable `APPROX_PERCENTILE(col, q)` accumulator backed by `TDigest`.
  class ApproxPercentileGroupsAccumulator(Src) < GroupsAccumulator
    @quantile : Float64
    @compression : Float64
    @pool : Arrow::MemoryPool
    @digests = [] of TDigest

    # Creates a t-digest backed approximate percentile accumulator for `quantile`
    # in `0.0..1.0` with the given t-digest `compression` factor.
    def initialize(
      @quantile : Float64 = 0.5,
      @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      @compression : Float64 = 100.0,
    )
    end

    # Returns `Arrow::DataType.float64`.
    def output_type : Arrow::DataType
      Arrow::DataType.float64
    end

    # Adds non-null, non-`NaN` numeric values into per-group `TDigest` sketches.
    def update_batch(
      values : Arrow::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Arrow::PrimitiveArray(Src))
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

    # Adds selected rows `row_indices[0...count]` into per-group `TDigest` sketches.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Arrow::PrimitiveArray(Src))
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

    # Estimates the configured quantile from each group's `TDigest` as an `Arrow::Float64Array`.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      out_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      out_ptr = out_buf.as_ptr(Float64)
      vb = Arrow::ValidityBitmapBuilder.new(total_groups, pool: pool)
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

      Arrow::Float64Array.new(out_buf, total_groups, vb.finish)
    end

    # Serializes each group's `TDigest` sketch into a `Utf8ViewArray` for partial merging.
    def state(total_groups : Int32, pool : Arrow::MemoryPool) : Array(Arrow::ColumnArray)
      builder = Arrow::Utf8ViewArrayBuilder.new(total_groups, pool: pool)
      begin
        total_groups.times do |g|
          td = g < @digests.size ? @digests[g] : nil
          if td && !td.empty?
            builder.append_bytes(td.serialize)
          else
            builder.append_null
          end
        end
        [builder.finish] of Arrow::ColumnArray
      rescue ex
        builder.release
        raise ex
      end
    end

    # Deserializes and merges partial `TDigest` sketches into this accumulator.
    def merge_batch(
      states : Array(Arrow::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = states[0].as(Arrow::Utf8ViewArray)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        other = TDigest.deserialize(arr.raw_bytes(i))
        @digests[group_ids[i]].merge(other)
      end
    end

    # Clears all per-group `TDigest` sketches.
    def release : Nil
      @digests.clear
    end

    # Allocates `TDigest` instances until at least `needed` groups are present.
    private def ensure_groups(needed : Int32) : Nil
      while @digests.size < needed
        @digests << TDigest.new(@compression)
      end
    end
  end

  # Constant-memory mergeable `APPROX_COUNT_DISTINCT(col)` accumulator backed by `HyperLogLog`.
  class ApproxCountDistinctGroupsAccumulator < GroupsAccumulator
    @pool : Arrow::MemoryPool
    @sketches = [] of HyperLogLog

    # Creates an approximate distinct-count accumulator using one `HyperLogLog`
    # sketch per group.
    def initialize(@pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
    end

    # Returns `Arrow::DataType.int64`.
    def output_type : Arrow::DataType
      Arrow::DataType.int64
    end

    # Hashes non-null values from `values` into per-group `HyperLogLog` sketches.
    def update_batch(
      values : Arrow::ColumnArray?,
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

    # Hashes selected rows `row_indices[0...count]` into per-group `HyperLogLog` sketches.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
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

    # Estimates distinct cardinalities per group as a non-null `Arrow::Int64Array`.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      out_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Int64), pool: pool, zero: true)
      out_ptr = out_buf.as_ptr(Int64)
      total_groups.times do |g|
        out_ptr[g] = g < @sketches.size ? @sketches[g].estimate.round.to_i64 : 0_i64
      end
      Arrow::Int64Array.new(out_buf, total_groups, nil)
    end

    # Serializes each group's `HyperLogLog` registers for two-phase partial merging.
    def state(total_groups : Int32, pool : Arrow::MemoryPool) : Array(Arrow::ColumnArray)
      builder = Arrow::Utf8ViewArrayBuilder.new(total_groups, pool: pool)
      begin
        total_groups.times do |g|
          if g < @sketches.size
            builder.append_bytes(@sketches[g].serialize)
          else
            builder.append_null
          end
        end
        [builder.finish] of Arrow::ColumnArray
      rescue ex
        builder.release
        raise ex
      end
    end

    # Merges serialized `HyperLogLog` register arrays into this accumulator.
    def merge_batch(
      states : Array(Arrow::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = states[0].as(Arrow::Utf8ViewArray)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        @sketches[group_ids[i]].merge_registers(arr.raw_bytes(i))
      end
    end

    # Clears all per-group `HyperLogLog` sketches.
    def release : Nil
      @sketches.clear
    end

    # Allocates `HyperLogLog` sketches until at least `needed` groups are present.
    private def ensure_groups(needed : Int32) : Nil
      while @sketches.size < needed
        @sketches << HyperLogLog.new
      end
    end

    # Inserts the typed cell at `row` in `arr` into `hll`.
    @[AlwaysInline]
    private def add_cell(hll : HyperLogLog, arr : Arrow::ColumnArray, row : Int32) : Nil
      case arr
      when Arrow::Utf8ViewArray then hll.add(arr.raw_bytes(row))
      when Arrow::Int64Array    then hll.add(arr.raw_value(row))
      when Arrow::Int32Array    then hll.add(arr.raw_value(row).to_i64)
      when Arrow::Int16Array    then hll.add(arr.raw_value(row).to_i64)
      when Arrow::Int8Array     then hll.add(arr.raw_value(row).to_i64)
      when Arrow::UInt64Array   then hll.add(arr.raw_value(row))
      when Arrow::UInt32Array   then hll.add(arr.raw_value(row).to_u64)
      when Arrow::UInt16Array   then hll.add(arr.raw_value(row).to_u64)
      when Arrow::UInt8Array    then hll.add(arr.raw_value(row).to_u64)
      when Arrow::Float64Array  then hll.add(arr.raw_value(row))
      when Arrow::Float32Array  then hll.add(arr.raw_value(row).to_f64)
      when Arrow::BooleanArray  then hll.add(arr.raw_value(row))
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
    # :nodoc:
    MODE_UNINIT = 0_u8
    # :nodoc:
    MODE_PRIM = 1_u8
    # :nodoc:
    MODE_STRING = 2_u8

    # :nodoc:
    TAG_STRING = 0x00_u8
    # :nodoc:
    TAG_PRIM = 0x01_u8

    # :nodoc:
    FIB_MULT = 11400714819323198485_u64
    # :nodoc:
    GROUP_SALT = 5871781006564002453_u64

    @pool : Arrow::MemoryPool
    @mode : UInt8 = MODE_UNINIT
    @sets = [] of Set(String)

    # Off-GC primitive distinct table state (mode == MODE_PRIM)
    @prim_keys : Arrow::AlignedBuffer? = nil   # UInt64[@table_cap]
    @prim_gids : Arrow::AlignedBuffer? = nil   # Int32[@table_cap], -1 = empty
    @prim_counts : Arrow::AlignedBuffer? = nil # Int64[@group_cap]
    @table_cap : Int32 = 0
    @table_shift : Int32 = 56
    @table_mask : Int32 = 0
    @grow_at : Int32 = 0
    @entry_count : Int32 = 0
    @group_cap : Int32 = 0

    # Creates an exact distinct-count accumulator allocating off-GC hash tables
    # from `pool`.
    def initialize(@pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
    end

    # Returns `Arrow::DataType.int64`.
    def output_type : Arrow::DataType
      Arrow::DataType.int64
    end

    # Inserts non-null values from `values` into the per-group distinct table or string set.
    def update_batch(
      values : Arrow::ColumnArray?,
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

    # Inserts selected rows `row_indices[0...count]` into the per-group distinct table or set.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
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

    # Materializes exact distinct counts per group as a non-null `Arrow::Int64Array`.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      out_buf = Arrow::AlignedBuffer.allocate(total_groups.to_i64 * sizeof(Int64), pool: pool, zero: true)
      if @mode == MODE_PRIM
        if total_groups > 0 && (counts = @prim_counts)
          copy_n = Math.min(total_groups, @group_cap)
          if copy_n > 0
            Arrow::AlignedLibC.memcpy(out_buf.data_ptr.as(Void*), counts.data_ptr.as(Void*), (copy_n.to_i64 * sizeof(Int64)).to_u64)
          end
        end
      elsif @mode == MODE_STRING
        out_ptr = out_buf.as_ptr(Int64)
        total_groups.times do |g|
          out_ptr[g] = g < @sets.size ? @sets[g].size.to_i64 : 0_i64
        end
      end
      Arrow::Int64Array.new(out_buf, total_groups, nil)
    end

    # Serializes each group's distinct keys (tagged binary `UInt64` keys or length-prefixed
    # strings) into a `Utf8ViewArray` for two-phase partial merging.
    def state(total_groups : Int32, pool : Arrow::MemoryPool) : Array(Arrow::ColumnArray)
      builder = Arrow::Utf8ViewArrayBuilder.new(total_groups, pool: pool)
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

          packed_buf = Arrow::AlignedBuffer.allocate(running.to_i64 * sizeof(UInt64), pool: @pool, zero: false)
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
                  Arrow::AlignedLibC.memcpy((dst + 5).as(Void*), (packed + lo).as(Void*), (cnt.to_i64 * 8).to_u64)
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
        [builder.finish] of Arrow::ColumnArray
      rescue ex
        builder.release
        raise ex
      end
    end

    # Merges serialized distinct-key sets emitted by `#state` into this accumulator.
    def merge_batch(
      states : Array(Arrow::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = states[0].as(Arrow::Utf8ViewArray)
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

    # Releases all off-GC hash table buffers and clears string sets.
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

    # Initializes the off-GC open-addressed primitive hash table and ensures
    # per-group count storage for `total_groups`.
    private def ensure_prim_ready(total_groups : Int32) : Nil
      @mode = MODE_PRIM
      if @table_cap == 0
        init_cap = 256
        kb : Arrow::AlignedBuffer? = nil
        gb : Arrow::AlignedBuffer? = nil
        begin
          kb = Arrow::AlignedBuffer.allocate(init_cap.to_i64 * sizeof(UInt64), pool: @pool, zero: false)
          gb = Arrow::AlignedBuffer.allocate(init_cap.to_i64 * sizeof(Int32), pool: @pool, zero: false)
          Arrow::AlignedLibC.memset(gb.data_ptr.as(Void*), 0xFF, (init_cap.to_i64 * sizeof(Int32)).to_u64)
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

    # Doubles the capacity of the off-GC primitive distinct hash table and rehashes all entries.
    @[NoInline]
    private def grow_prim_table! : Nil
      old_cap = @table_cap
      new_cap = old_cap << 1
      new_shift = @table_shift - 1
      new_mask = new_cap - 1

      new_keys : Arrow::AlignedBuffer? = nil
      new_gids : Arrow::AlignedBuffer? = nil
      begin
        new_keys = Arrow::AlignedBuffer.allocate(new_cap.to_i64 * sizeof(UInt64), pool: @pool, zero: false)
        new_gids = Arrow::AlignedBuffer.allocate(new_cap.to_i64 * sizeof(Int32), pool: @pool, zero: false)
        Arrow::AlignedLibC.memset(new_gids.data_ptr.as(Void*), 0xFF, (new_cap.to_i64 * sizeof(Int32)).to_u64)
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

    # Inserts `(gid, val)` into the off-GC primitive distinct hash table, incrementing
    # group `gid`'s distinct count if not already present.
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

    # Attempts to accumulate `arr` using the off-GC primitive hash table.
    # Returns `true` if `arr` is a supported primitive/boolean column, `false` otherwise.
    private def update_batch_prim?(
      arr : Arrow::ColumnArray,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Bool
      case arr
      when Arrow::Int64Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v.to_u64! }
      when Arrow::UInt64Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v }
      when Arrow::Int32Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v.to_i64.to_u64! }
      when Arrow::UInt32Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v.to_u64 }
      when Arrow::Int16Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v.to_i64.to_u64! }
      when Arrow::UInt16Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v.to_u64 }
      when Arrow::Int8Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v.to_i64.to_u64! }
      when Arrow::UInt8Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| v.to_u64 }
      when Arrow::Float64Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| Arrow::RowEncoder.canonical_f64_bits(v) }
      when Arrow::Float32Array
        update_prim_loop(arr, group_ids, row_count, total_groups) { |v| Arrow::RowEncoder.canonical_f32_bits(v).to_u64 }
      when Arrow::BooleanArray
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

    # Hot loop inserting primitive array elements transformed to canonical `UInt64`
    # keys into the off-GC distinct hash table.
    private def update_prim_loop(
      arr : Arrow::PrimitiveArray(T),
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

    # Attempts to accumulate indexed rows of `arr` using the off-GC primitive hash table.
    # Returns `true` if `arr` is a supported primitive/boolean column, `false` otherwise.
    private def update_batch_prim_indexed?(
      arr : Arrow::ColumnArray,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Bool
      case arr
      when Arrow::Int64Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v.to_u64! }
      when Arrow::UInt64Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v }
      when Arrow::Int32Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v.to_i64.to_u64! }
      when Arrow::UInt32Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v.to_u64 }
      when Arrow::Int16Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v.to_i64.to_u64! }
      when Arrow::UInt16Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v.to_u64 }
      when Arrow::Int8Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v.to_i64.to_u64! }
      when Arrow::UInt8Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| v.to_u64 }
      when Arrow::Float64Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| Arrow::RowEncoder.canonical_f64_bits(v) }
      when Arrow::Float32Array
        update_prim_indexed_loop(arr, row_indices, group_ids, count, total_groups) { |v| Arrow::RowEncoder.canonical_f32_bits(v).to_u64 }
      when Arrow::BooleanArray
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

    # Hot loop inserting selected primitive array rows transformed to canonical `UInt64`
    # keys into the off-GC distinct hash table.
    private def update_prim_indexed_loop(
      arr : Arrow::PrimitiveArray(T),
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

    # Grows the string fallback set array to hold at least `needed` groups.
    private def ensure_groups(needed : Int32) : Nil
      while @sets.size < needed
        @sets << Set(String).new
      end
    end

    # Encodes cell `row` of `arr` as a string key for the fallback `Set(String)` path.
    private def encode_key(arr : Arrow::ColumnArray, row : Int32) : String
      case arr
      when Arrow::Utf8ViewArray   then String.new(arr.raw_bytes(row))
      when Arrow::Int64Array      then arr.raw_value(row).to_s
      when Arrow::Int32Array      then arr.raw_value(row).to_s
      when Arrow::Int16Array      then arr.raw_value(row).to_s
      when Arrow::Int8Array       then arr.raw_value(row).to_s
      when Arrow::UInt64Array     then arr.raw_value(row).to_s
      when Arrow::UInt32Array     then arr.raw_value(row).to_s
      when Arrow::UInt16Array     then arr.raw_value(row).to_s
      when Arrow::UInt8Array      then arr.raw_value(row).to_s
      when Arrow::Float64Array    then arr.raw_value(row).to_s
      when Arrow::Float32Array    then arr.raw_value(row).to_s
      when Arrow::BooleanArray    then arr.raw_value(row) ? "t" : "f"
      when Arrow::Decimal128Array then arr.raw_value(row).to_s
      when Arrow::BinaryViewArray then String.new(arr.raw_bytes(row))
      else
        raise UnsupportedError.new("COUNT(DISTINCT) not supported for #{arr.data_type}")
      end
    end
  end

  # Welford / Chan parallel online `STDDEV_POP`, `STDDEV_SAMP`, `VAR_POP`, `VAR_SAMP` accumulator.
  # Mergeable across partitions via 3 state columns: `[count : Int64, mean : Float64, m2 : Float64]`.
  #
  # ```
  # acc = QueryFlow::VarianceGroupsAccumulator(Float64).new(
  #   QueryFlow::VarianceGroupsAccumulator::Mode::VariancePop,
  # )
  # vals = Arrow::Float64Array.from_values([2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0])
  # gids = Array.new(8, 0_i32)
  # acc.update_batch(vals, gids.to_unsafe, 8, 1)
  # acc.evaluate(1, Arrow::MemoryPool.default).as(Arrow::Float64Array)[0] # => 4.0
  # ```
  class VarianceGroupsAccumulator(Src) < GroupsAccumulator
    # Population or sample variance / standard deviation mode.
    enum Mode : UInt8
      # Population standard deviation (`STDDEV_POP`).
      StddevPop
      # Sample standard deviation (`STDDEV_SAMP`).
      StddevSamp
      # Population variance (`VAR_POP`).
      VariancePop
      # Sample variance (`VAR_SAMP`).
      VarianceSamp
    end

    @mode : Mode
    @pool : Arrow::MemoryPool
    @counts : Arrow::AlignedBuffer? = nil
    @means : Arrow::AlignedBuffer? = nil
    @m2s : Arrow::AlignedBuffer? = nil
    @cap : Int32 = 0

    # Creates a variance or standard deviation accumulator for primitive type `Src`.
    def initialize(@mode : Mode, @pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
    end

    # Returns `Arrow::DataType.float64`.
    def output_type : Arrow::DataType
      Arrow::DataType.float64
    end

    # Updates per-group Welford running count, mean, and M2 moments from `values`.
    def update_batch(
      values : Arrow::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Arrow::PrimitiveArray(Src))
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

    # Updates per-group Welford moments for selected rows `row_indices[0...count]`.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Arrow::PrimitiveArray(Src))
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

    # Computes final variance or standard deviation per group as an `Arrow::Float64Array`,
    # emitting `NULL` when a group has fewer observations than required (`1` for pop, `2` for sample).
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      out_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      out_ptr = out_buf.as_ptr(Float64)
      vb = Arrow::ValidityBitmapBuilder.new(total_groups, pool: pool)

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

      Arrow::Float64Array.new(out_buf, total_groups, vb.finish)
    end

    # Emits three partial state columns: `[count : Int64, mean : Float64, m2 : Float64]`.
    def state(total_groups : Int32, pool : Arrow::MemoryPool) : Array(Arrow::ColumnArray)
      c_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Int64), pool: pool, zero: true)
      m_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      m2_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      if total_groups > 0
        if src = @counts
          Arrow::AlignedLibC.memcpy(c_buf.data_ptr.as(Void*), src.data_ptr.as(Void*), (total_groups * sizeof(Int64)).to_u64)
        end
        if src = @means
          Arrow::AlignedLibC.memcpy(m_buf.data_ptr.as(Void*), src.data_ptr.as(Void*), (total_groups * sizeof(Float64)).to_u64)
        end
        if src = @m2s
          Arrow::AlignedLibC.memcpy(m2_buf.data_ptr.as(Void*), src.data_ptr.as(Void*), (total_groups * sizeof(Float64)).to_u64)
        end
      end
      [
        Arrow::Int64Array.new(c_buf, total_groups, nil),
        Arrow::Float64Array.new(m_buf, total_groups, nil),
        Arrow::Float64Array.new(m2_buf, total_groups, nil),
      ] of Arrow::ColumnArray
    end

    # Merges partial `[count, mean, m2]` states using Chan's parallel variance formula.
    def merge_batch(
      states : Array(Arrow::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      in_c = states[0].as(Arrow::Int64Array).values_ptr
      in_m = states[1].as(Arrow::Float64Array).values_ptr
      in_m2 = states[2].as(Arrow::Float64Array).values_ptr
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

    # Releases the off-GC count, mean, and M2 buffers.
    def release : Nil
      @counts.try(&.release)
      @means.try(&.release)
      @m2s.try(&.release)
      @counts = nil
      @means = nil
      @m2s = nil
      @cap = 0
    end

    # Grows the off-GC count, mean, and M2 buffers to fit at least `needed` groups.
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
    @pool : Arrow::MemoryPool
    @parts = [] of Array(String)
    @ordered_parts = [] of Array({String, Array(ScalarValue)})
    @order_dirs = [] of {Bool, Bool} # {asc, nulls_first}
    @has_order = false

    # Creates a string aggregation accumulator joining values with `delimiter`.
    def initialize(@delimiter : String = ",", @pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
    end

    # Returns `Arrow::DataType.utf8_view`.
    def output_type : Arrow::DataType
      Arrow::DataType.utf8_view
    end

    # Appends non-null stringified values from `values` into per-group part lists.
    def update_batch(
      values : Arrow::ColumnArray?,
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

    # Appends selected rows `row_indices[0...count]` into per-group part lists.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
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

    # Accumulates non-null string values together with their `ORDER BY` sort keys
    # so `#evaluate` can sort each group before joining with `@delimiter`.
    def update_batch_ordered(
      values : Arrow::ColumnArray,
      order_cols : Array(Arrow::ColumnArray),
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

    # Joins each group's collected strings (sorting first when `ORDER BY` is present)
    # with `@delimiter` and emits an `Arrow::Utf8ViewArray`.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      builder = Arrow::Utf8ViewArrayBuilder.new(total_groups, pool: pool)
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

    # Clears all collected string parts and ordered sort-key pairs.
    def release : Nil
      @parts.clear
      @ordered_parts.clear
    end

    # Grows `@parts` to hold at least `needed` groups.
    private def ensure_groups(needed : Int32) : Nil
      while @parts.size < needed
        @parts << [] of String
      end
    end

    # Grows `@ordered_parts` to hold at least `needed` groups.
    private def ensure_ordered_groups(needed : Int32) : Nil
      while @ordered_parts.size < needed
        @ordered_parts << [] of {String, Array(ScalarValue)}
      end
    end

    # Formats cell `row` of `arr` as a `String`.
    private def cell_to_string(arr : Arrow::ColumnArray, row : Int32) : String
      case arr
      when Arrow::Utf8ViewArray   then String.new(arr.raw_bytes(row))
      when Arrow::Int64Array      then arr.raw_value(row).to_s
      when Arrow::Int32Array      then arr.raw_value(row).to_s
      when Arrow::Int16Array      then arr.raw_value(row).to_s
      when Arrow::Int8Array       then arr.raw_value(row).to_s
      when Arrow::UInt64Array     then arr.raw_value(row).to_s
      when Arrow::UInt32Array     then arr.raw_value(row).to_s
      when Arrow::UInt16Array     then arr.raw_value(row).to_s
      when Arrow::UInt8Array      then arr.raw_value(row).to_s
      when Arrow::Float64Array    then arr.raw_value(row).to_s
      when Arrow::Float32Array    then arr.raw_value(row).to_s
      when Arrow::BooleanArray    then arr.raw_value(row).to_s
      when Arrow::Decimal128Array then arr.format_value(row)
      else                             raise UnsupportedError.new("STRING_AGG not supported for #{arr.data_type}")
      end
    end
  end

  # `ARRAY_AGG(col [ORDER BY ...])` accumulator -> `ListArray` (preserves NULL elements, mergeable).
  class ArrayAggGroupsAccumulator < GroupsAccumulator
    @elem_type : Arrow::DataType
    @pool : Arrow::MemoryPool
    @groups = [] of Array(ScalarValue)
    @ordered_groups = [] of Array({ScalarValue, Array(ScalarValue)})
    @order_dirs = [] of {Bool, Bool}
    @has_order = false

    # Creates an array aggregation accumulator collecting elements of `elem_type`.
    def initialize(@elem_type : Arrow::DataType, @pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
    end

    # Returns `Arrow::DataType.list(@elem_type)`.
    def output_type : Arrow::DataType
      Arrow::DataType.list(@elem_type)
    end

    # Appends nullable element values from `values` into per-group arrays.
    def update_batch(
      values : Arrow::ColumnArray?,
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

    # Appends selected rows `row_indices[0...count]` into per-group arrays.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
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

    # Accumulates nullable element values together with their `ORDER BY` sort keys
    # so `#evaluate` emits deterministically ordered lists per group.
    def update_batch_ordered(
      values : Arrow::ColumnArray,
      order_cols : Array(Arrow::ColumnArray),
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

    # Materializes per-group element lists (sorting first when `ORDER BY` is present)
    # as an `Arrow::ListArray`.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      list_builder = Arrow::ListArrayBuilder.new(total_groups, pool: pool)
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
          list_builder.finish(child, Arrow::DataType.list(@elem_type))
        rescue ex
          child.release
          raise ex
        end
      rescue ex
        list_builder.release
        raise ex
      end
    end

    # Merges partial `Arrow::ListArray` state columns into this accumulator's per-group lists.
    def merge_batch(
      states : Array(Arrow::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      list_arr = states[0].as(Arrow::ListArray)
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

    # Clears all collected per-group element lists.
    def release : Nil
      @groups.clear
      @ordered_groups.clear
    end

    # Reads the element at `row` from `arr` as a nullable `ScalarValue`.
    def self.read_scalar_nullable(arr : Arrow::ColumnArray, row : Int32) : ScalarValue
      return ScalarValue.null(arr.data_type) if arr.null?(row)
      case arr
      when Arrow::Int8Array       then ScalarValue.from(arr.raw_value(row))
      when Arrow::Int16Array      then ScalarValue.from(arr.raw_value(row))
      when Arrow::Int32Array      then ScalarValue.new(arr.data_type, arr.raw_value(row))
      when Arrow::Int64Array      then ScalarValue.new(arr.data_type, arr.raw_value(row))
      when Arrow::UInt8Array      then ScalarValue.from(arr.raw_value(row))
      when Arrow::UInt16Array     then ScalarValue.from(arr.raw_value(row))
      when Arrow::UInt32Array     then ScalarValue.from(arr.raw_value(row))
      when Arrow::UInt64Array     then ScalarValue.from(arr.raw_value(row))
      when Arrow::Float32Array    then ScalarValue.from(arr.raw_value(row))
      when Arrow::Float64Array    then ScalarValue.from(arr.raw_value(row))
      when Arrow::BooleanArray    then ScalarValue.from(arr.raw_value(row))
      when Arrow::Utf8ViewArray   then ScalarValue.from(String.new(arr.raw_bytes(row)))
      when Arrow::BinaryViewArray then ScalarValue.from(arr.raw_bytes(row).dup)
      when Arrow::Decimal128Array then ScalarValue.new(arr.data_type, arr.raw_value(row))
      when Arrow::IntervalArray   then ScalarValue.new(arr.data_type, arr[row])
      when Arrow::NullColumnArray then ScalarValue.null
      else                             raise UnsupportedError.new("ARRAY_AGG not supported for #{arr.data_type}")
      end
    end

    # Compares two sort-key lists `a` and `b` according to `{asc, nulls_first}`
    # direction tuples in `dirs`, returning `-1`, `0`, or `1`.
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

    # Compares two non-null raw scalar values, returning `-1`, `0`, or `1`.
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

    # Grows `@groups` to hold at least `needed` groups.
    private def ensure_groups(needed : Int32) : Nil
      while @groups.size < needed
        @groups << [] of ScalarValue
      end
    end

    # Grows `@ordered_groups` to hold at least `needed` groups.
    private def ensure_ordered_groups(needed : Int32) : Nil
      while @ordered_groups.size < needed
        @ordered_groups << [] of {ScalarValue, Array(ScalarValue)}
      end
    end

    # Materializes the flattened child `Arrow::ColumnArray` from `vals` matching `@elem_type`.
    private def build_flat_values(vals : Array(ScalarValue), pool : Arrow::MemoryPool) : Arrow::ColumnArray
      case @elem_type.kind
      when .int8?  then Arrow::Int8Array.from_nullable(vals.map(&.value.as?(Int8)), pool: pool)
      when .int16? then Arrow::Int16Array.from_nullable(vals.map(&.value.as?(Int16)), pool: pool)
      when .int32?, .date32?
        Arrow::Int32Array.from_nullable(vals.map(&.value.as?(Int32)), pool: pool, data_type: @elem_type)
      when .int64?, .timestamp?, .duration?
        Arrow::Int64Array.from_nullable(vals.map(&.value.as?(Int64)), pool: pool, data_type: @elem_type)
      when .uint8?       then Arrow::UInt8Array.from_nullable(vals.map(&.value.as?(UInt8)), pool: pool)
      when .uint16?      then Arrow::UInt16Array.from_nullable(vals.map(&.value.as?(UInt16)), pool: pool)
      when .uint32?      then Arrow::UInt32Array.from_nullable(vals.map(&.value.as?(UInt32)), pool: pool)
      when .uint64?      then Arrow::UInt64Array.from_nullable(vals.map(&.value.as?(UInt64)), pool: pool)
      when .float32?     then Arrow::Float32Array.from_nullable(vals.map(&.value.as?(Float32)), pool: pool)
      when .float64?     then Arrow::Float64Array.from_nullable(vals.map(&.value.as?(Float64)), pool: pool)
      when .boolean?     then Arrow::BooleanArray.from_nullable(vals.map(&.value.as?(Bool)), pool: pool)
      when .utf8_view?   then Arrow::Utf8ViewArray.from_nullable(vals.map(&.value.as?(String)), pool: pool)
      when .binary_view? then Arrow::BinaryViewArray.from_nullable(vals.map(&.value.as?(Bytes)), pool: pool)
      when .decimal128?
        Arrow::Decimal128Array.from_nullable(vals.map(&.value.as?(Int128)), pool: pool, data_type: @elem_type)
      when .interval?
        Arrow::IntervalArray.from_month_day_nano(vals.map(&.value.as?(Arrow::IntervalMonthDayNano)), pool: pool)
      when .null?
        Arrow::NullColumnArray.new(vals.size)
      else
        raise UnsupportedError.new("ARRAY_AGG not supported for #{@elem_type}")
      end
    end
  end

  # `MIN` / `MAX` / `FIRST` / `LAST` accumulator for `Utf8ViewArray` string columns.
  class Utf8ExtremumGroupsAccumulator < GroupsAccumulator
    @mode : ExtremumGroupsAccumulator::Mode
    @pool : Arrow::MemoryPool
    @vals = [] of String?
    # The row of the current batch that replaces the value of each group, or -1.
    @rows = [] of Int32
    @changed = [] of Int32

    # Creates a UTF-8 string extremum accumulator for `mode`.
    def initialize(@mode : ExtremumGroupsAccumulator::Mode, @pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
    end

    # Returns `Arrow::DataType.utf8_view`.
    def output_type : Arrow::DataType
      Arrow::DataType.utf8_view
    end

    # Updates per-group UTF-8 string extrema from `values`, deferring string copies
    # until the end of the batch.
    def update_batch(
      values : Arrow::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Arrow::Utf8ViewArray)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        update_one(group_ids[i], arr, i)
      end
      store_changed(arr)
    end

    # Updates per-group UTF-8 string extrema for selected rows `row_indices[0...count]`.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Arrow::Utf8ViewArray)
      ensure_groups(total_groups)
      count.times do |k|
        row = row_indices[k]
        next if arr.null?(row)
        update_one(group_ids[k], arr, row)
      end
      store_changed(arr)
    end

    # Materializes per-group UTF-8 string extrema as an `Arrow::Utf8ViewArray`.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      builder = Arrow::Utf8ViewArrayBuilder.new(total_groups, pool: pool)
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

    # Clears per-group stored strings and scratch row indices.
    def release : Nil
      @vals.clear
      @rows.clear
    end

    # Grows `@vals` and `@rows` to hold at least `needed` groups.
    private def ensure_groups(needed : Int32) : Nil
      while @vals.size < needed
        @vals << nil
        @rows << -1
      end
    end

    # Compares `arr[row]` against group `gid`'s current extremum and records `row` if it wins.
    private def update_one(gid : Int32, arr : Arrow::Utf8ViewArray, row : Int32) : Nil
      best = @rows.unsafe_fetch(gid)
      current = best >= 0 ? arr.raw_bytes(best) : @vals.unsafe_fetch(gid).try(&.to_slice)
      if current
        replaces = case @mode
                   in .min?   then (arr.raw_bytes(row) <=> current) < 0
                   in .max?   then (arr.raw_bytes(row) <=> current) > 0
                   in .last?  then true
                   in .first? then false
                   end
        return unless replaces
      end
      @changed << gid if best < 0
      @rows.unsafe_put(gid, row)
    end

    # Copies the strings found in a batch, which is only valid until it is released.
    private def store_changed(arr : Arrow::Utf8ViewArray) : Nil
      @changed.each do |gid|
        @vals[gid] = String.new(arr.raw_bytes(@rows[gid]))
        @rows[gid] = -1
      end
      @changed.clear
    end
  end

  # Factory creating the appropriate `GroupsAccumulator` for a compiled aggregate.
  #
  # ```
  # pool = Arrow::MemoryPool.default
  # acc = QueryFlow::AccumulatorFactory.create(
  #   QueryFlow::AggregateFunc::Avg,
  #   Arrow::DataType.int64,
  #   pool,
  # )
  # acc.output_type # => Arrow::DataType.float64
  # ```
  module AccumulatorFactory
    extend self

    # Infers the output Arrow `DataType` for `func` given its primary `arg_type`,
    # optional custom `udaf`, and optional `second_arg_type` (for 2-argument
    # aggregates such as `CORR` and `COVAR_POP`).
    def output_type(
      func : AggregateFunc,
      arg_type : Arrow::DataType?,
      udaf : AggregateUDF? = nil,
      second_arg_type : Arrow::DataType? = nil,
    ) : Arrow::DataType
      case func
      when .count_all?, .count?, .count_distinct?, .approx_count_distinct?
        Arrow::DataType.int64
      when .avg?, .avg_distinct?, .percentile?, .percentile_disc?, .approx_percentile?,
           .stddev_pop?, .stddev_samp?, .variance_pop?, .variance_samp?,
           .corr?, .covar_pop?, .covar_samp?
        Arrow::DataType.float64
      when .bool_and?, .bool_or?
        Arrow::DataType.boolean
      when .bit_and?, .bit_or?, .bit_xor?
        dt = arg_type || raise TypeError.new("#{func.sql_name} requires an argument")
        raise TypeError.new("#{func.sql_name} requires an integer argument, got #{dt}") unless dt.integer?
        dt
      when .string_agg?
        Arrow::DataType.utf8_view
      when .array_agg?
        dt = arg_type || raise TypeError.new("ARRAY_AGG requires an argument")
        Arrow::DataType.list(dt)
      when .sum?, .sum_distinct?
        dt = arg_type || raise TypeError.new("SUM requires an argument")
        case dt.kind
        when .int8?, .int16?, .int32?, .int64?, .uint8?, .uint16?, .uint32? then Arrow::DataType.int64
        when .uint64?                                                       then Arrow::DataType.uint64
        when .float32?, .float64?                                           then Arrow::DataType.float64
        when .decimal128?                                                   then Arrow::DataType.decimal128(38, dt.decimal_scale)
        else
          raise TypeError.new("SUM does not support #{dt}")
        end
      when .min?, .max?, .first?, .last?, .any_value?
        arg_type || raise TypeError.new("#{func.sql_name} requires an argument")
      when .udf?
        u = udaf || raise UnsupportedError.new("AggregateFunc::Udf missing AggregateUDF implementation")
        args = [] of Arrow::DataType
        args << arg_type if arg_type
        args << second_arg_type if second_arg_type
        u.return_type(args)
      else
        raise UnsupportedError.new("Unknown aggregate function: #{func}")
      end
    end

    # Returns `true` if `func` is a statistical aggregate computed in floating
    # point, whose decimal arguments are converted to `Float64` first.
    #
    # ```
    # QueryFlow::AccumulatorFactory.float_input?(QueryFlow::AggregateFunc::Avg) # => true
    # QueryFlow::AccumulatorFactory.float_input?(QueryFlow::AggregateFunc::Sum) # => false
    # ```
    def float_input?(func : AggregateFunc) : Bool
      case func
      when .avg?, .avg_distinct?, .percentile?, .percentile_disc?, .approx_percentile?,
           .stddev_pop?, .stddev_samp?, .variance_pop?, .variance_samp?,
           .corr?, .covar_pop?, .covar_samp?
        true
      else
        false
      end
    end

    # Returns `true` if `func` (or custom `udaf`) supports two-phase Partial -> Final
    # parallel aggregation via `GroupsAccumulator#state` and `#merge_batch`.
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

    # Returns the intermediate Arrow state column `DataType`s emitted by
    # `GroupsAccumulator#state` during partial aggregation for `func`.
    def state_types(
      func : AggregateFunc,
      arg_type : Arrow::DataType?,
      udaf : AggregateUDF? = nil,
      second_arg_type : Arrow::DataType? = nil,
    ) : Array(Arrow::DataType)
      case func
      when .avg?
        [Arrow::DataType.float64, Arrow::DataType.int64]
      when .stddev_pop?, .stddev_samp?, .variance_pop?, .variance_samp?
        [Arrow::DataType.int64, Arrow::DataType.float64, Arrow::DataType.float64]
      when .corr?, .covar_pop?, .covar_samp?
        [
          Arrow::DataType.int64,
          Arrow::DataType.float64,
          Arrow::DataType.float64,
          Arrow::DataType.float64,
          Arrow::DataType.float64,
          Arrow::DataType.float64,
        ]
      when .approx_count_distinct?, .count_distinct?, .sum_distinct?, .avg_distinct?,
           .approx_percentile?, .percentile?, .percentile_disc?
        [Arrow::DataType.utf8_view]
      when .udf?
        u = udaf || raise UnsupportedError.new("AggregateFunc::Udf missing AggregateUDF implementation")
        args = [] of Arrow::DataType
        args << arg_type if arg_type
        args << second_arg_type if second_arg_type
        u.state_types(args)
      else
        [output_type(func, arg_type, udaf, second_arg_type)]
      end
    end

    # Instantiates a specialized `GroupsAccumulator` for `func` and `arg_type`,
    # using `pool` for off-GC state allocation.
    #
    # ```
    # acc = QueryFlow::AccumulatorFactory.create(
    #   QueryFlow::AggregateFunc::Percentile,
    #   Arrow::DataType.float64,
    #   Arrow::MemoryPool.default,
    #   quantile: 0.95,
    # )
    # ```
    def create(
      func : AggregateFunc,
      arg_type : Arrow::DataType?,
      pool : Arrow::MemoryPool,
      quantile : Float64 = 0.5,
      delimiter : String = ",",
      udaf : AggregateUDF? = nil,
      second_arg_type : Arrow::DataType? = nil,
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
        DistinctNumericGroupsAccumulator.new(true, Arrow::DataType.float64, pool)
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
        args = [] of Arrow::DataType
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
