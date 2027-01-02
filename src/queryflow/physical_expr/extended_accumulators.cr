require "queryflow-common"

module QueryFlow
  # User-Defined Aggregate Function (UDAF) contract.
  #
  # Implement this module (or wrap a factory block with `BlockAggregateUDF`) to
  # register custom vectorized aggregate functions with the query engine.
  #
  # ```
  # udaf = QueryFlow::BlockAggregateUDF.new(
  #   "custom_count",
  #   Arrow::DataType.int64,
  #   nullable: false,
  #   supports_partial: true,
  # ) { |_arg_types, pool| QueryFlow::CountGroupsAccumulator.new(false, pool) }
  # ```
  module AggregateUDF
    # Returns the SQL function name used to invoke this aggregate UDF.
    abstract def name : String

    # Infers the output Arrow `DataType` given the input `arg_types`.
    abstract def return_type(arg_types : Array(Arrow::DataType)) : Arrow::DataType

    # Returns whether the aggregate result can contain nulls given argument nullabilities.
    def nullable?(arg_nullables : Array(Bool)) : Bool
      true
    end

    # Returns `true` if the accumulator supports two-phase Partial -> Final merging
    # via `GroupsAccumulator#state` and `GroupsAccumulator#merge_batch`.
    def supports_partial_merge? : Bool
      false
    end

    # Returns the Arrow `DataType`s of the intermediate state columns emitted by
    # `GroupsAccumulator#state` during partial aggregation.
    def state_types(arg_types : Array(Arrow::DataType)) : Array(Arrow::DataType)
      [return_type(arg_types)]
    end

    # Instantiates a fresh `GroupsAccumulator` for evaluating this aggregate UDF.
    abstract def create_accumulator(
      arg_types : Array(Arrow::DataType),
      pool : Arrow::MemoryPool,
    ) : GroupsAccumulator
  end

  # Ergonomic factory-block wrapper for creating custom `AggregateUDF`s.
  #
  # ```
  # udaf = QueryFlow::BlockAggregateUDF.new(
  #   "sum_i64",
  #   Arrow::DataType.int64,
  #   supports_partial: true,
  # ) { |_types, pool| QueryFlow::SumGroupsAccumulator(Int64, Int64).new(pool) }
  # ```
  class BlockAggregateUDF
    include AggregateUDF

    # Name of this aggregate function.
    getter name : String
    @return_type : Arrow::DataType
    @nullable : Bool
    @supports_partial : Bool
    @factory : Proc(Array(Arrow::DataType), Arrow::MemoryPool, GroupsAccumulator)

    # Creates a block-backed aggregate UDF returning `return_type` and delegating
    # accumulator creation to `&factory`.
    def initialize(
      @name : String,
      @return_type : Arrow::DataType,
      @nullable : Bool = true,
      @supports_partial : Bool = false,
      &factory : Array(Arrow::DataType), Arrow::MemoryPool -> GroupsAccumulator
    )
      @factory = factory
    end

    # Returns the fixed output `Arrow::DataType` configured on initialization.
    def return_type(arg_types : Array(Arrow::DataType)) : Arrow::DataType
      @return_type
    end

    # Returns the configured nullability flag.
    def nullable?(arg_nullables : Array(Bool)) : Bool
      @nullable
    end

    # Returns whether this UDF supports two-phase partial merging.
    def supports_partial_merge? : Bool
      @supports_partial
    end

    # Invokes the factory block to construct a new `GroupsAccumulator`.
    def create_accumulator(
      arg_types : Array(Arrow::DataType),
      pool : Arrow::MemoryPool,
    ) : GroupsAccumulator
      @factory.call(arg_types, pool)
    end
  end

  # `MIN` / `MAX` / `FIRST` / `LAST` accumulator for `BooleanArray` (`false < true`).
  class BoolExtremumGroupsAccumulator < GroupsAccumulator
    @mode : ExtremumGroupsAccumulator::Mode
    @pool : Arrow::MemoryPool
    @vals = [] of Bool?

    # Creates a boolean extremum accumulator for the given `mode`.
    def initialize(@mode : ExtremumGroupsAccumulator::Mode, @pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
    end

    # Returns `Arrow::DataType.boolean`.
    def output_type : Arrow::DataType
      Arrow::DataType.boolean
    end

    # Accumulates non-null boolean values from `values` into their assigned groups.
    def update_batch(
      values : Arrow::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Arrow::BooleanArray)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        update_one(group_ids[i], arr.raw_value(i))
      end
    end

    # Accumulates selected rows `row_indices[0...count]` of `values` into `group_ids[0...count]`.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Arrow::BooleanArray)
      ensure_groups(total_groups)
      count.times do |k|
        row = row_indices[k]
        next if arr.null?(row)
        update_one(group_ids[k], arr.raw_value(row))
      end
    end

    # Materializes the accumulated boolean extremum for each group as an `Arrow::BooleanArray`.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      result = Array(Bool?).new(total_groups) { |g| g < @vals.size ? @vals[g] : nil }
      Arrow::BooleanArray.from_nullable(result, pool: pool)
    end

    # Clears per-group boolean state.
    def release : Nil
      @vals.clear
    end

    # Grows the internal group array to hold at least `needed` slots.
    private def ensure_groups(needed : Int32) : Nil
      while @vals.size < needed
        @vals << nil
      end
    end

    # Updates group `gid`'s extremum with a single non-null boolean `val`.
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
    @data_type : Arrow::DataType
    @pool : Arrow::MemoryPool
    @vals = [] of Int128?

    # Creates a decimal extremum accumulator preserving `data_type` precision and scale.
    def initialize(
      @mode : ExtremumGroupsAccumulator::Mode,
      @data_type : Arrow::DataType,
      @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    )
    end

    # Returns the `Decimal128` output `Arrow::DataType`.
    def output_type : Arrow::DataType
      @data_type
    end

    # Accumulates non-null `Decimal128` values from `values` into their assigned groups.
    def update_batch(
      values : Arrow::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Arrow::Decimal128Array)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        update_one(group_ids[i], arr.raw_value(i))
      end
    end

    # Accumulates selected rows `row_indices[0...count]` of `values` into `group_ids[0...count]`.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Arrow::Decimal128Array)
      ensure_groups(total_groups)
      count.times do |k|
        row = row_indices[k]
        next if arr.null?(row)
        update_one(group_ids[k], arr.raw_value(row))
      end
    end

    # Materializes the accumulated `Decimal128` extremum for each group as an `Arrow::Decimal128Array`.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      builder = Arrow::Decimal128ArrayBuilder.new(@data_type, total_groups, pool: pool)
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

    # Clears per-group decimal state.
    def release : Nil
      @vals.clear
    end

    # Grows the internal group array to hold at least `needed` slots.
    private def ensure_groups(needed : Int32) : Nil
      while @vals.size < needed
        @vals << nil
      end
    end

    # Updates group `gid`'s extremum with a single non-null `Int128` decimal value.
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
    @pool : Arrow::MemoryPool
    @vals = [] of Bytes?

    # Creates a binary extremum accumulator comparing byte slices lexicographically.
    def initialize(@mode : ExtremumGroupsAccumulator::Mode, @pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
    end

    # Returns `Arrow::DataType.binary_view`.
    def output_type : Arrow::DataType
      Arrow::DataType.binary_view
    end

    # Accumulates non-null binary values from `values` into their assigned groups.
    def update_batch(
      values : Arrow::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Arrow::BinaryViewArray)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        update_one(group_ids[i], arr.raw_bytes(i).dup)
      end
    end

    # Accumulates selected rows `row_indices[0...count]` of `values` into `group_ids[0...count]`.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Arrow::BinaryViewArray)
      ensure_groups(total_groups)
      count.times do |k|
        row = row_indices[k]
        next if arr.null?(row)
        update_one(group_ids[k], arr.raw_bytes(row).dup)
      end
    end

    # Materializes the accumulated binary extremum for each group as an `Arrow::BinaryViewArray`.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      builder = Arrow::BinaryViewArrayBuilder.new(total_groups, pool: pool)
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

    # Clears per-group binary state.
    def release : Nil
      @vals.clear
    end

    # Grows the internal group array to hold at least `needed` slots.
    private def ensure_groups(needed : Int32) : Nil
      while @vals.size < needed
        @vals << nil
      end
    end

    # Updates group `gid`'s extremum with a single non-null byte slice `val`.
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

    # Lexicographically compares two byte slices, returning negative, zero, or positive.
    private def compare_bytes(a : Bytes, b : Bytes) : Int32
      min_len = Math.min(a.size, b.size)
      if min_len > 0
        c = Arrow::AlignedLibC.memcmp(a.to_unsafe.as(Void*), b.to_unsafe.as(Void*), min_len.to_u64)
        return c if c != 0
      end
      a.size <=> b.size
    end
  end

  # `SUM(Decimal128)` accumulator -> `Decimal128(38, scale)`.
  class Decimal128SumGroupsAccumulator < GroupsAccumulator
    @data_type : Arrow::DataType
    @pool : Arrow::MemoryPool
    @sums : Arrow::AlignedBuffer? = nil # Int128[cap]
    @seen : Arrow::AlignedBuffer? = nil # UInt8[cap] (1 if group saw >= 1 non-null)
    @cap : Int32 = 0

    # Creates a decimal sum accumulator widening precision to 38 while preserving
    # `src_type`'s decimal scale.
    def initialize(src_type : Arrow::DataType, @pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
      @data_type = Arrow::DataType.decimal128(38, src_type.decimal_scale)
    end

    # Returns the widened `Decimal128(38, scale)` output type.
    def output_type : Arrow::DataType
      @data_type
    end

    # Adds non-null `Decimal128` values into per-group sums with overflow checking.
    def update_batch(
      values : Arrow::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Arrow::Decimal128Array)
      ensure_capacity(total_groups)
      sums = @sums.not_nil!.as_ptr(Int128)
      seen = @seen.not_nil!.data_ptr
      raw = arr.values.as_ptr(Int128)

      checked do
        if valid = arr.validity
          i = 0
          while i < row_count
            if valid.valid?(i)
              gid = group_ids[i]
              sums[gid] = sums[gid] + raw[i]
              seen[gid] = 1_u8
            end
            i += 1
          end
        elsif GroupLanes.applicable?(row_count, total_groups)
          counts = StaticArray(Int64, 16).new(0_i64)
          GroupLanes.add(raw, group_ids, row_count, total_groups, sums, counts.to_unsafe)
          total_groups.times { |group| seen[group] = 1_u8 if counts[group] > 0 }
        else
          i = 0
          while i < row_count
            gid = group_ids[i]
            sums[gid] = sums[gid] + raw[i]
            seen[gid] = 1_u8
            i += 1
          end
        end
      end
    end

    # Adds selected rows `row_indices[0...count]` of `values` into `group_ids[0...count]`
    # with overflow checking.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Arrow::Decimal128Array)
      ensure_capacity(total_groups)
      sums = @sums.not_nil!.as_ptr(Int128)
      seen = @seen.not_nil!.data_ptr
      checked do
        count.times do |k|
          row = row_indices[k]
          next if arr.null?(row)
          gid = group_ids[k]
          sums[gid] = sums[gid] + arr.raw_value(row)
          seen[gid] = 1_u8
        end
      end
    end

    # Materializes per-group decimal sums as an `Arrow::Decimal128Array`, emitting
    # `NULL` for groups that saw no non-null inputs.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      builder = Arrow::Decimal128ArrayBuilder.new(@data_type, total_groups, pool: pool)
      begin
        sums, seen = @sums, @seen
        total_groups.times do |g|
          if sums && seen && g < @cap && seen.data_ptr[g] != 0_u8
            builder.append(sums.as_ptr(Int128)[g])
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

    # Releases the aligned sum and seen-flag buffers.
    def release : Nil
      @sums.try(&.release)
      @seen.try(&.release)
      @sums = nil
      @seen = nil
      @cap = 0
    end

    # Yields and translates any `OverflowError` into an `ArithmeticError`.
    private def checked(&) : Nil
      yield
    rescue OverflowError
      raise ArithmeticError.new("SUM(#{@data_type}) arithmetic overflow")
    end

    # Grows the aligned sum and seen-flag buffers to fit at least `needed` groups.
    private def ensure_capacity(needed : Int32) : Nil
      @sums, new_cap = StateBufferHelper.grow_buffer(@sums, @cap, needed, Int128, @pool, zero: true)
      @seen, _ = StateBufferHelper.grow_buffer(@seen, @cap, new_cap, UInt8, @pool, zero: true)
      @cap = new_cap
    end
  end

  # `BOOL_AND` / `EVERY` and `BOOL_OR` accumulator -> `BooleanArray` (mergeable).
  class BoolLogicalGroupsAccumulator < GroupsAccumulator
    @is_and : Bool
    @pool : Arrow::MemoryPool
    @vals = [] of Bool?

    # Creates a logical boolean accumulator. Pass `is_and: true` for `BOOL_AND`
    # or `is_and: false` for `BOOL_OR`.
    def initialize(@is_and : Bool, @pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
    end

    # Returns `Arrow::DataType.boolean`.
    def output_type : Arrow::DataType
      Arrow::DataType.boolean
    end

    # Accumulates non-null boolean values into per-group `BOOL_AND` or `BOOL_OR` states.
    def update_batch(
      values : Arrow::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      arr = values.not_nil!.as(Arrow::BooleanArray)
      ensure_groups(total_groups)
      row_count.times do |i|
        next if arr.null?(i)
        update_one(group_ids[i], arr.raw_value(i))
      end
    end

    # Accumulates selected rows `row_indices[0...count]` of `values` into `group_ids[0...count]`.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      return if count == 0
      arr = values.not_nil!.as(Arrow::BooleanArray)
      ensure_groups(total_groups)
      count.times do |k|
        row = row_indices[k]
        next if arr.null?(row)
        update_one(group_ids[k], arr.raw_value(row))
      end
    end

    # Materializes per-group logical boolean results as an `Arrow::BooleanArray`.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      result = Array(Bool?).new(total_groups) { |g| g < @vals.size ? @vals[g] : nil }
      Arrow::BooleanArray.from_nullable(result, pool: pool)
    end

    # Clears per-group boolean state.
    def release : Nil
      @vals.clear
    end

    # Grows the internal group array to hold at least `needed` slots.
    private def ensure_groups(needed : Int32) : Nil
      while @vals.size < needed
        @vals << nil
      end
    end

    # Folds a single non-null boolean `v` into group `gid` using AND or OR.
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
  #
  # ```
  # acc = QueryFlow::BitwiseGroupsAccumulator(Int32).new(
  #   QueryFlow::BitwiseGroupsAccumulator::Mode::Or,
  # )
  # vals = Arrow::Int32Array.from_values([0b0101, 0b0011])
  # gids = [0_i32, 0_i32]
  # acc.update_batch(vals, gids.to_unsafe, 2, 1)
  # res = acc.evaluate(1, Arrow::MemoryPool.default).as(Arrow::Int32Array)
  # res[0] # => 0b0111
  # ```
  class BitwiseGroupsAccumulator(T) < GroupsAccumulator
    # Bitwise aggregation operator applied across non-null integers in each group.
    enum Mode : UInt8
      # Bitwise AND (`BIT_AND`).
      And
      # Bitwise OR (`BIT_OR`).
      Or
      # Bitwise XOR (`BIT_XOR`).
      Xor
    end

    @mode : Mode
    @data_type : Arrow::DataType
    @pool : Arrow::MemoryPool
    @vals : Arrow::AlignedBuffer? = nil
    @seen : Arrow::AlignedBuffer? = nil
    @cap : Int32 = 0

    # Creates a bitwise accumulator for integer element type `T` and `mode`.
    def initialize(
      @mode : Mode,
      @data_type : Arrow::DataType = Arrow::PrimitiveArray(T).default_data_type,
      @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    )
    end

    # Returns the integer `Arrow::DataType` of accumulated bitwise results.
    def output_type : Arrow::DataType
      @data_type
    end

    # Accumulates non-null integer values from `values` using the configured bitwise mode.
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

      i = 0
      while i < row_count
        if valid.nil? || valid.valid?(i)
          update_one(out_ptr, seen_ptr, group_ids[i], v_ptr[i])
        end
        i += 1
      end
    end

    # Accumulates selected rows `row_indices[0...count]` of `values` into `group_ids[0...count]`.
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

    # Materializes per-group bitwise results as an `Arrow::PrimitiveArray(T)`.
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

    # Releases the aligned value and seen-flag buffers.
    def release : Nil
      @vals.try(&.release)
      @seen.try(&.release)
      @vals = nil
      @seen = nil
      @cap = 0
    end

    # Applies a single integer `val` to group `gid` in `out_ptr`, marking `seen_ptr[gid]`.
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

    # Grows the aligned value and seen-flag buffers to fit at least `needed` groups.
    private def ensure_capacity(needed : Int32) : Nil
      @vals, new_cap = StateBufferHelper.grow_buffer(@vals, @cap, needed, T, @pool, zero: true)
      @seen, _ = StateBufferHelper.grow_buffer(@seen, @cap, new_cap, UInt8, @pool, zero: true)
      @cap = new_cap
    end
  end

  # Parallel online Pébay `CORR(y, x)`, `COVAR_POP(y, x)`, `COVAR_SAMP(y, x)` accumulator.
  # Mergeable via 6 state columns: `[count, mean_x, mean_y, c_xy, m2_x, m2_y]`.
  #
  # ```
  # acc = QueryFlow::CovarCorrGroupsAccumulator.new(
  #   QueryFlow::CovarCorrGroupsAccumulator::Mode::Corr,
  # )
  # y = Arrow::Float64Array.from_values([2.0, 4.0, 6.0])
  # x = Arrow::Float64Array.from_values([1.0, 2.0, 3.0])
  # gids = [0_i32, 0_i32, 0_i32]
  # acc.update_batch_pair(y, x, gids.to_unsafe, 3, 1)
  # res = acc.evaluate(1, Arrow::MemoryPool.default).as(Arrow::Float64Array)
  # res[0] # => 1.0
  # ```
  class CovarCorrGroupsAccumulator < GroupsAccumulator
    # Two-variable statistical measure computed by this accumulator.
    enum Mode : UInt8
      # Pearson correlation coefficient (`CORR(y, x)`).
      Corr
      # Population covariance (`COVAR_POP(y, x)`).
      CovarPop
      # Sample covariance (`COVAR_SAMP(y, x)`).
      CovarSamp
    end

    @mode : Mode
    @pool : Arrow::MemoryPool
    @counts = [] of Int64
    @mean_x = [] of Float64
    @mean_y = [] of Float64
    @c_xy = [] of Float64
    @m2_x = [] of Float64
    @m2_y = [] of Float64

    # Creates a correlation or covariance accumulator for the specified `mode`.
    def initialize(@mode : Mode, @pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
    end

    # Returns `Arrow::DataType.float64`.
    def output_type : Arrow::DataType
      Arrow::DataType.float64
    end

    # Raises `UnsupportedError` because correlation/covariance requires two input columns;
    # use `update_batch_pair` instead.
    def update_batch(
      values : Arrow::ColumnArray?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      raise UnsupportedError.new("#{@mode} requires 2 arguments")
    end

    # Raises `UnsupportedError` because correlation/covariance requires two input columns;
    # use `update_batch_pair_indexed` instead.
    def update_batch_indexed(
      values : Arrow::ColumnArray?,
      row_indices : Pointer(Int32),
      group_ids : Pointer(Int32),
      count : Int32,
      total_groups : Int32,
    ) : Nil
      raise UnsupportedError.new("#{@mode} requires 2 arguments")
    end

    # Accumulates paired `(y_col[i], x_col[i])` observations into `group_ids[i]`
    # using Pébay's numerically stable online update, skipping nulls and `NaN`s.
    def update_batch_pair(
      y_col : Arrow::ColumnArray,
      x_col : Arrow::ColumnArray,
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

    # Accumulates selected `(y_col[row_indices[k]], x_col[row_indices[k]])` pairs
    # into `group_ids[k]` for `k` in `0...count`, skipping nulls and NaNs.
    def update_batch_pair_indexed(
      y_col : Arrow::ColumnArray,
      x_col : Arrow::ColumnArray,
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

    # Computes the final correlation or covariance per group as an `Arrow::Float64Array`,
    # emitting `NULL` when sample size or variance is insufficient.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      out_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      out_ptr = out_buf.as_ptr(Float64)
      vb = Arrow::ValidityBitmapBuilder.new(total_groups, pool: pool)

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

      Arrow::Float64Array.new(out_buf, total_groups, vb.finish)
    end

    # Serializes the 6 Pébay moment columns `[count, mean_x, mean_y, c_xy, m2_x, m2_y]`
    # for two-phase partial aggregation.
    def state(total_groups : Int32, pool : Arrow::MemoryPool) : Array(Arrow::ColumnArray)
      ensure_groups(total_groups)
      [
        Arrow::Int64Array.from_values(@counts[0, total_groups], pool: pool),
        Arrow::Float64Array.from_values(@mean_x[0, total_groups], pool: pool),
        Arrow::Float64Array.from_values(@mean_y[0, total_groups], pool: pool),
        Arrow::Float64Array.from_values(@c_xy[0, total_groups], pool: pool),
        Arrow::Float64Array.from_values(@m2_x[0, total_groups], pool: pool),
        Arrow::Float64Array.from_values(@m2_y[0, total_groups], pool: pool),
      ] of Arrow::ColumnArray
    end

    # Merges 6-column partial Pébay moment states into this accumulator's group states.
    def merge_batch(
      states : Array(Arrow::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      in_n = states[0].as(Arrow::Int64Array).values_ptr
      in_mx = states[1].as(Arrow::Float64Array).values_ptr
      in_my = states[2].as(Arrow::Float64Array).values_ptr
      in_c = states[3].as(Arrow::Float64Array).values_ptr
      in_m2x = states[4].as(Arrow::Float64Array).values_ptr
      in_m2y = states[5].as(Arrow::Float64Array).values_ptr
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

    # Clears all per-group Pébay moment arrays.
    def release : Nil
      @counts.clear
      @mean_x.clear
      @mean_y.clear
      @c_xy.clear
      @m2_x.clear
      @m2_y.clear
    end

    # Grows all 6 per-group moment arrays to hold at least `needed` slots.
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

    # Updates group `gid`'s running means, co-moment, and sum-of-squares with pair `(x, y)`.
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

    # Extracts a numeric value at `row` from `arr` as a `Float64`.
    private def read_num_f64(arr : Arrow::ColumnArray, row : Int32) : Float64
      case arr
      when Arrow::Float64Array then arr.raw_value(row)
      when Arrow::Float32Array then arr.raw_value(row).to_f64
      when Arrow::Int64Array   then arr.raw_value(row).to_f64
      when Arrow::Int32Array   then arr.raw_value(row).to_f64
      when Arrow::Int16Array   then arr.raw_value(row).to_f64
      when Arrow::Int8Array    then arr.raw_value(row).to_f64
      when Arrow::UInt64Array  then arr.raw_value(row).to_f64
      when Arrow::UInt32Array  then arr.raw_value(row).to_f64
      when Arrow::UInt16Array  then arr.raw_value(row).to_f64
      when Arrow::UInt8Array   then arr.raw_value(row).to_f64
      else                          raise UnsupportedError.new("CORR/COVAR requires numeric arguments, got #{arr.data_type}")
      end
    end
  end

  # Exact discrete `PERCENTILE_DISC(col, q)` accumulator -> `Float64`.
  class PercentileDiscGroupsAccumulator(Src) < GroupsAccumulator
    @quantile : Float64
    @pool : Arrow::MemoryPool
    @groups = SampleGroups.new

    # Creates an exact discrete percentile accumulator for `quantile` in `0.0..1.0`.
    def initialize(@quantile : Float64 = 0.5, @pool : Arrow::MemoryPool = Arrow::MemoryPool.default)
    end

    # Returns `Arrow::DataType.float64`.
    def output_type : Arrow::DataType
      Arrow::DataType.float64
    end

    # Appends non-null numeric samples from `values` into each group's sample buffer.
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
      row_count.times do |i|
        next if valid && valid.null?(i)
        v = v_ptr[i].to_f64
        @groups.add(group_ids[i], v)
      end
    end

    # Appends selected rows `row_indices[0...count]` of `values` into `group_ids[0...count]`.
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
      count.times do |k|
        row = row_indices[k]
        next if valid && valid.null?(row)
        v = v_ptr[row].to_f64
        @groups.add(group_ids[k], v)
      end
    end

    # Selects the discrete quantile value for each group as an `Arrow::Float64Array`.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      out_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
      out_ptr = out_buf.as_ptr(Float64)
      vb = Arrow::ValidityBitmapBuilder.new(total_groups, pool: pool)
      q = @quantile.clamp(0.0, 1.0)

      total_groups.times do |g|
        if vals = @groups[g]?
          n = vals.size
          idx = if q == 0.0
                  0
                else
                  ((q * n.to_f64).ceil.to_i32 - 1).clamp(0, n - 1)
                end
          out_ptr[g] = SampleGroups.select(vals, idx)
          vb.append(true)
        else
          vb.append(false)
        end
      end

      Arrow::Float64Array.new(out_buf, total_groups, vb.finish)
    end

    # Serializes per-group sample arrays for two-phase partial aggregation.
    def state(total_groups : Int32, pool : Arrow::MemoryPool) : Array(Arrow::ColumnArray)
      [@groups.serialize(total_groups, pool)] of Arrow::ColumnArray
    end

    # Merges serialized per-group sample states into this accumulator.
    def merge_batch(
      states : Array(Arrow::ColumnArray),
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      return if row_count == 0
      @groups.merge(states[0].as(Arrow::Utf8ViewArray), group_ids, row_count, total_groups)
    end

    # Clears all collected group samples.
    def release : Nil
      @groups.clear
    end
  end

  # Exact `SUM(DISTINCT col)` and `AVG(DISTINCT col)` accumulator (mergeable).
  class DistinctNumericGroupsAccumulator < GroupsAccumulator
    @is_avg : Bool
    @out_type : Arrow::DataType
    @pool : Arrow::MemoryPool
    @int_sets = [] of Set(Int64)
    @uint_sets = [] of Set(UInt64)
    @flt_sets = [] of Set(Float64)
    @decimal_sets = [] of Set(Int128)

    # Creates a distinct numeric sum (`is_avg: false`) or average (`is_avg: true`)
    # accumulator emitting values of `out_type`.
    def initialize(
      @is_avg : Bool,
      @out_type : Arrow::DataType,
      @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    )
    end

    # Returns the output `Arrow::DataType` (`Int64`, `UInt64`, `Float64`, or `Decimal128`).
    def output_type : Arrow::DataType
      @out_type
    end

    # Inserts non-null numeric values from `values` into each group's distinct value set.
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
        record_val(group_ids[i], arr, i)
      end
    end

    # Inserts selected rows `row_indices[0...count]` of `values` into `group_ids[0...count]`.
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
        record_val(group_ids[k], arr, row)
      end
    end

    # Computes the sum or average over each group's distinct value set.
    def evaluate(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      if @out_type.kind.float64?
        out_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Float64), pool: pool, zero: true)
        out_ptr = out_buf.as_ptr(Float64)
        vb = Arrow::ValidityBitmapBuilder.new(total_groups, pool: pool)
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
        Arrow::Float64Array.new(out_buf, total_groups, vb.finish)
      elsif @out_type.kind.uint64?
        out_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(UInt64), pool: pool, zero: true)
        out_ptr = out_buf.as_ptr(UInt64)
        vb = Arrow::ValidityBitmapBuilder.new(total_groups, pool: pool)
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
        Arrow::UInt64Array.new(out_buf, total_groups, vb.finish)
      elsif @out_type.decimal128?
        evaluate_decimals(total_groups, pool)
      else
        out_buf = Arrow::AlignedBuffer.allocate(total_groups * sizeof(Int64), pool: pool, zero: true)
        out_ptr = out_buf.as_ptr(Int64)
        vb = Arrow::ValidityBitmapBuilder.new(total_groups, pool: pool)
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
        Arrow::Int64Array.new(out_buf, total_groups, vb.finish)
      end
    end

    # Materializes distinct `Decimal128` sums with overflow checking.
    private def evaluate_decimals(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      builder = Arrow::Decimal128ArrayBuilder.new(@out_type, total_groups, pool: pool)
      total_groups.times do |g|
        set = @decimal_sets[g]?
        set && !set.empty? ? builder.append(set.sum) : builder.append_null
      end
      builder.finish
    rescue ex
      builder.try(&.release)
      raise ex.is_a?(OverflowError) ? ArithmeticError.new("SUM(DISTINCT #{@out_type}) arithmetic overflow") : ex
    end

    # Serializes each group's distinct value set as raw little-endian bytes for
    # two-phase partial aggregation.
    def state(total_groups : Int32, pool : Arrow::MemoryPool) : Array(Arrow::ColumnArray)
      builder = Arrow::Utf8ViewArrayBuilder.new(total_groups, pool: pool)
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
          elsif @out_type.decimal128?
            set = @decimal_sets[g]?
            if set && !set.empty?
              io = IO::Memory.new(set.size * 16)
              set.each { |v| io.write_bytes(v, IO::ByteFormat::LittleEndian) }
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
        [builder.finish] of Arrow::ColumnArray
      rescue ex
        builder.release
        raise ex
      end
    end

    # Merges serialized distinct value sets into this accumulator's per-group sets.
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
        elsif @out_type.decimal128?
          target = @decimal_sets[gid]
          (raw.size // 16).times { target << io.read_bytes(Int128, IO::ByteFormat::LittleEndian) }
        else
          target = @int_sets[gid]
          n.times { target << io.read_bytes(Int64, IO::ByteFormat::LittleEndian) }
        end
      end
    end

    # Clears all per-group distinct value sets.
    def release : Nil
      @int_sets.clear
      @uint_sets.clear
      @flt_sets.clear
      @decimal_sets.clear
    end

    # Grows the active per-group set array to hold at least `needed` slots.
    private def ensure_groups(needed : Int32) : Nil
      if @out_type.kind.float64?
        while @flt_sets.size < needed
          @flt_sets << Set(Float64).new
        end
      elsif @out_type.kind.uint64?
        while @uint_sets.size < needed
          @uint_sets << Set(UInt64).new
        end
      elsif @out_type.decimal128?
        while @decimal_sets.size < needed
          @decimal_sets << Set(Int128).new
        end
      else
        while @int_sets.size < needed
          @int_sets << Set(Int64).new
        end
      end
    end

    # Extracts the numeric value at `row` from `arr` and inserts it into group `gid`'s set.
    private def record_val(gid : Int32, arr : Arrow::ColumnArray, row : Int32) : Nil
      if @out_type.kind.float64?
        v = case arr
            when Arrow::Float64Array then arr.raw_value(row)
            when Arrow::Float32Array then arr.raw_value(row).to_f64
            when Arrow::Int64Array   then arr.raw_value(row).to_f64
            when Arrow::Int32Array   then arr.raw_value(row).to_f64
            when Arrow::Int16Array   then arr.raw_value(row).to_f64
            when Arrow::Int8Array    then arr.raw_value(row).to_f64
            when Arrow::UInt64Array  then arr.raw_value(row).to_f64
            when Arrow::UInt32Array  then arr.raw_value(row).to_f64
            when Arrow::UInt16Array  then arr.raw_value(row).to_f64
            when Arrow::UInt8Array   then arr.raw_value(row).to_f64
            else                          raise UnsupportedError.new("SUM/AVG(DISTINCT) not supported for #{arr.data_type}")
            end
        @flt_sets[gid] << v unless v.nan?
      elsif @out_type.kind.uint64?
        @uint_sets[gid] << arr.as(Arrow::UInt64Array).raw_value(row)
      elsif @out_type.decimal128?
        @decimal_sets[gid] << arr.as(Arrow::Decimal128Array).raw_value(row)
      else
        v = case arr
            when Arrow::Int64Array  then arr.raw_value(row)
            when Arrow::Int32Array  then arr.raw_value(row).to_i64
            when Arrow::Int16Array  then arr.raw_value(row).to_i64
            when Arrow::Int8Array   then arr.raw_value(row).to_i64
            when Arrow::UInt32Array then arr.raw_value(row).to_i64
            when Arrow::UInt16Array then arr.raw_value(row).to_i64
            when Arrow::UInt8Array  then arr.raw_value(row).to_i64
            else                         raise UnsupportedError.new("SUM(DISTINCT) not supported for #{arr.data_type}")
            end
        @int_sets[gid] << v
      end
    end
  end
end
