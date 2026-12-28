require "colonnade-common"
require "colonnade-common"
require "./accumulator"

module Colonnade
  # Stateful streaming accumulator supporting both insertions (`+1`) and
  # retractions (`-1`) for `EMIT CHANGES` continuous queries.
  #
  # ```
  # acc = Colonnade::RetractableAccumulatorFactory.create(
  #   Colonnade::AggregateFunc::Sum,
  #   Arrow::DataType.int64,
  # )
  # values = Arrow::Int64Array.from_values([10_i64, 5_i64])
  # ops = Arrow::Int8Array.from_values([1_i8, -1_i8])
  # group_ids = [0_i32, 0_i32]
  # acc.apply_batch(values, ops, group_ids.to_unsafe, 2, 1)
  # acc.value_for_group(0).value # => 5_i64
  # ```
  abstract class RetractableAccumulator
    # Returns the Arrow `DataType` of the accumulated output values.
    abstract def output_type : Arrow::DataType

    # Applies a batch of insertions (`ops[i] >= 0` or `ops.nil?`) and
    # retractions (`ops[i] < 0`) across `row_count` rows, routing each row `i`
    # to `group_ids[i]` within `0...total_groups`.
    abstract def apply_batch(
      values : Arrow::ColumnArray?,
      ops : Arrow::Int8Array?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil

    # Returns the current aggregated `ScalarValue` for group `gid`.
    abstract def value_for_group(gid : Int32) : ScalarValue

    # Materializes values for an explicit list of `ScalarValue`s (previous or new states).
    def build_array(values : Array(ScalarValue), pool : Arrow::MemoryPool) : Arrow::ColumnArray
      dt = output_type
      len = values.size
      case dt.kind
      when .int64?, .timestamp?, .duration?
        b = Arrow::PrimitiveArrayBuilder(Int64).new(len, pool: pool, data_type: dt)
        begin
          values.each { |sv| sv.null? ? b.append_null : b.append(sv.value.as(Int64)) }
          b.finish
        rescue ex
          b.release
          raise ex
        end
      when .int32?
        b = Arrow::PrimitiveArrayBuilder(Int32).new(len, pool: pool, data_type: dt)
        begin
          values.each { |sv| sv.null? ? b.append_null : b.append(sv.value.as(Int32)) }
          b.finish
        rescue ex
          b.release
          raise ex
        end
      when .float64?
        b = Arrow::PrimitiveArrayBuilder(Float64).new(len, pool: pool, data_type: dt)
        begin
          values.each { |sv| sv.null? ? b.append_null : b.append(sv.value.as(Float64)) }
          b.finish
        rescue ex
          b.release
          raise ex
        end
      when .float32?
        b = Arrow::PrimitiveArrayBuilder(Float32).new(len, pool: pool, data_type: dt)
        begin
          values.each { |sv| sv.null? ? b.append_null : b.append(sv.value.as(Float32)) }
          b.finish
        rescue ex
          b.release
          raise ex
        end
      else
        raise UnsupportedError.new("RetractableAccumulator#build_array unsupported for #{dt}")
      end
    end

    # Releases any internal buffers or state held by this accumulator.
    def release : Nil
    end
  end

  # Retractable `COUNT(*)` and `COUNT(col)` streaming accumulator.
  #
  # Tracks signed row counts per group as insertions (`+1`) and retractions
  # (`-1`) arrive.
  #
  # ```
  # acc = Colonnade::RetractableCountAccumulator.new(count_all: true)
  # ops = Arrow::Int8Array.from_values([1_i8, 1_i8, -1_i8])
  # gids = [0_i32, 0_i32, 0_i32]
  # acc.apply_batch(nil, ops, gids.to_unsafe, 3, 1)
  # acc.value_for_group(0).value # => 1_i64
  # ```
  class RetractableCountAccumulator < RetractableAccumulator
    @count_all : Bool
    @counts = [] of Int64

    # Creates a retractable count accumulator. Set `count_all` to `true` for
    # `COUNT(*)` or `false` to skip null values (`COUNT(col)`).
    def initialize(@count_all : Bool)
    end

    # Returns `Arrow::DataType.int64`.
    def output_type : Arrow::DataType
      Arrow::DataType.int64
    end

    # Applies insertions and retractions to per-group counts.
    def apply_batch(
      values : Arrow::ColumnArray?,
      ops : Arrow::Int8Array?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      while @counts.size < total_groups
        @counts << 0_i64
      end

      ops_ptr = ops.try(&.values_ptr)
      valid = @count_all ? nil : values.try(&.validity)

      row_count.times do |i|
        next if valid && valid.null?(i)
        delta = (ops_ptr && ops_ptr[i] < 0_i8) ? -1_i64 : 1_i64
        @counts[group_ids[i]] += delta
      end
    end

    # Returns the current `Int64` count for group `gid` (defaults to `0`).
    def value_for_group(gid : Int32) : ScalarValue
      ScalarValue.from(gid < @counts.size ? @counts[gid] : 0_i64)
    end
  end

  # Retractable `SUM(col)` streaming accumulator widening `Src` values into `Acc`.
  #
  # Returns `NULL` for groups whose active non-null count drops to zero.
  class RetractableSumAccumulator(Src, Acc) < RetractableAccumulator
    @sums = [] of Acc
    @counts = [] of Int64

    # Returns the Arrow `DataType` corresponding to the accumulator type `Acc`.
    def output_type : Arrow::DataType
      Arrow::PrimitiveArray(Acc).default_data_type
    end

    # Adds inserted values and subtracts retracted values per group.
    def apply_batch(
      values : Arrow::ColumnArray?,
      ops : Arrow::Int8Array?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      while @sums.size < total_groups
        @sums << Acc.zero
        @counts << 0_i64
      end

      arr = values.not_nil!.as(Arrow::PrimitiveArray(Src))
      v_ptr = arr.values_ptr
      valid = arr.validity
      ops_ptr = ops.try(&.values_ptr)

      row_count.times do |i|
        next if valid && valid.null?(i)
        gid = group_ids[i]
        retract = ops_ptr && ops_ptr[i] < 0_i8
        if retract
          {% if Acc == Float64 %}
            @sums[gid] -= v_ptr[i].to_f64
          {% else %}
            @sums[gid] &-= v_ptr[i].to_i64
          {% end %}
          @counts[gid] -= 1_i64
        else
          {% if Acc == Float64 %}
            @sums[gid] += v_ptr[i].to_f64
          {% else %}
            @sums[gid] &+= v_ptr[i].to_i64
          {% end %}
          @counts[gid] += 1_i64
        end
      end
    end

    # Returns the accumulated sum for group `gid`, or `NULL` if no active rows remain.
    def value_for_group(gid : Int32) : ScalarValue
      if gid < @counts.size && @counts[gid] > 0
        ScalarValue.from(@sums[gid])
      else
        ScalarValue.null(output_type)
      end
    end
  end

  # Retractable `AVG(col)` streaming accumulator maintaining running sums and counts.
  #
  # Always produces `Float64`, returning `NULL` when a group has zero active rows.
  class RetractableAvgAccumulator(Src) < RetractableAccumulator
    @sums = [] of Float64
    @counts = [] of Int64

    # Returns `Arrow::DataType.float64`.
    def output_type : Arrow::DataType
      Arrow::DataType.float64
    end

    # Updates running sums and active row counts for inserted and retracted values.
    def apply_batch(
      values : Arrow::ColumnArray?,
      ops : Arrow::Int8Array?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      while @sums.size < total_groups
        @sums << 0.0
        @counts << 0_i64
      end

      arr = values.not_nil!.as(Arrow::PrimitiveArray(Src))
      v_ptr = arr.values_ptr
      valid = arr.validity
      ops_ptr = ops.try(&.values_ptr)

      row_count.times do |i|
        next if valid && valid.null?(i)
        gid = group_ids[i]
        if ops_ptr && ops_ptr[i] < 0_i8
          @sums[gid] -= v_ptr[i].to_f64
          @counts[gid] -= 1_i64
        else
          @sums[gid] += v_ptr[i].to_f64
          @counts[gid] += 1_i64
        end
      end
    end

    # Returns the current `Float64` average for group `gid`, or `NULL` if empty.
    def value_for_group(gid : Int32) : ScalarValue
      if gid < @counts.size && @counts[gid] > 0
        ScalarValue.from(@sums[gid] / @counts[gid].to_f64)
      else
        ScalarValue.null(output_type)
      end
    end
  end

  # Retractable `MIN` / `MAX` accumulator using a per-group frequency multiset
  # so retracting the current extremum recovers the exact next `MIN` / `MAX`.
  class RetractableMinMaxAccumulator(T) < RetractableAccumulator
    @is_min : Bool
    @data_type : Arrow::DataType
    @multisets = [] of Hash(T, Int32)

    # Creates a retractable extremum accumulator for values of type `T`.
    # Set `is_min` to `true` for `MIN` or `false` for `MAX`.
    def initialize(@is_min : Bool, @data_type : Arrow::DataType = Arrow::PrimitiveArray(T).default_data_type)
    end

    # Returns the configured Arrow `DataType` of the extremum values.
    def output_type : Arrow::DataType
      @data_type
    end

    # Increments or decrements value multiplicities in each group's multiset.
    def apply_batch(
      values : Arrow::ColumnArray?,
      ops : Arrow::Int8Array?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      while @multisets.size < total_groups
        @multisets << {} of T => Int32
      end

      arr = values.not_nil!.as(Arrow::PrimitiveArray(T))
      v_ptr = arr.values_ptr
      valid = arr.validity
      ops_ptr = ops.try(&.values_ptr)

      row_count.times do |i|
        next if valid && valid.null?(i)
        gid = group_ids[i]
        val = v_ptr[i]
        ms = @multisets[gid]
        if ops_ptr && ops_ptr[i] < 0_i8
          if cnt = ms[val]?
            if cnt <= 1
              ms.delete(val)
            else
              ms[val] = cnt - 1
            end
          end
        else
          ms[val] = (ms[val]? || 0) + 1
        end
      end
    end

    # Returns the current minimum or maximum value in group `gid`, or `NULL` if empty.
    def value_for_group(gid : Int32) : ScalarValue
      return ScalarValue.null(@data_type) if gid >= @multisets.size
      ms = @multisets[gid]
      return ScalarValue.null(@data_type) if ms.empty?

      best : T? = nil
      ms.each_key do |v|
        if best.nil? || (@is_min ? (v < best) : (v > best))
          best = v
        end
      end
      best.nil? ? ScalarValue.null(@data_type) : ScalarValue.new(@data_type, best)
    end
  end

  # Factory constructing `RetractableAccumulator` instances for streaming
  # aggregates (`COUNT`, `SUM`, `AVG`, `MIN`, `MAX`).
  #
  # ```
  # acc = Colonnade::RetractableAccumulatorFactory.create(
  #   Colonnade::AggregateFunc::Avg,
  #   Arrow::DataType.float64,
  # )
  # acc.output_type # => Arrow::DataType.float64
  # ```
  module RetractableAccumulatorFactory
    extend self

    # Instantiates the matching `RetractableAccumulator` for `func` and optional
    # input column `arg_type`. Raises `TypeError` if a required argument type is
    # missing, or `UnsupportedError` if the aggregate/type pair is not retractable.
    #
    # ```
    # acc = Colonnade::RetractableAccumulatorFactory.create(
    #   Colonnade::AggregateFunc::CountAll,
    #   nil,
    # )
    # ```
    def create(func : AggregateFunc, arg_type : Arrow::DataType?) : RetractableAccumulator
      case func
      when .count_all?
        RetractableCountAccumulator.new(true)
      when .count?
        RetractableCountAccumulator.new(false)
      when .sum?
        dt = arg_type || raise TypeError.new("SUM requires an argument")
        case dt.kind
        when .int32?   then RetractableSumAccumulator(Int32, Int64).new
        when .int64?   then RetractableSumAccumulator(Int64, Int64).new
        when .float32? then RetractableSumAccumulator(Float32, Float64).new
        when .float64? then RetractableSumAccumulator(Float64, Float64).new
        else                raise UnsupportedError.new("Retractable SUM not supported for #{dt}")
        end
      when .avg?
        dt = arg_type || raise TypeError.new("AVG requires an argument")
        case dt.kind
        when .int32?   then RetractableAvgAccumulator(Int32).new
        when .int64?   then RetractableAvgAccumulator(Int64).new
        when .float32? then RetractableAvgAccumulator(Float32).new
        when .float64? then RetractableAvgAccumulator(Float64).new
        else                raise UnsupportedError.new("Retractable AVG not supported for #{dt}")
        end
      when .min?, .max?
        dt = arg_type || raise TypeError.new("#{func.sql_name} requires an argument")
        is_min = func.min?
        case dt.kind
        when .int32? then RetractableMinMaxAccumulator(Int32).new(is_min, dt)
        when .int64?, .timestamp?, .duration?
          RetractableMinMaxAccumulator(Int64).new(is_min, dt)
        when .float32? then RetractableMinMaxAccumulator(Float32).new(is_min, dt)
        when .float64? then RetractableMinMaxAccumulator(Float64).new(is_min, dt)
        else                raise UnsupportedError.new("Retractable #{func.sql_name} not supported for #{dt}")
        end
      else
        raise UnsupportedError.new("Retractable accumulator not supported for #{func.sql_name}")
      end
    end
  end
end
