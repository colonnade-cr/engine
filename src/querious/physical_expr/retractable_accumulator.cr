require "querious-columnar"
require "querious-columnar"
require "./accumulator"

module Querious
  # Stateful streaming accumulator supporting both insertions (`+1`) and
  # retractions (`-1`) for `EMIT CHANGES` continuous queries.
  abstract class RetractableAccumulator
    abstract def output_type : Columnar::DataType

    abstract def apply_batch(
      values : Columnar::ColumnArray?,
      ops : Columnar::Int8Array?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil

    abstract def value_for_group(gid : Int32) : ScalarValue

    # Materializes values for an explicit list of `ScalarValue`s (previous or new states).
    def build_array(values : Array(ScalarValue), pool : Columnar::MemoryPool) : Columnar::ColumnArray
      dt = output_type
      len = values.size
      case dt.kind
      when .int64?, .timestamp?, .duration?
        b = Columnar::PrimitiveArrayBuilder(Int64).new(len, pool: pool, data_type: dt)
        begin
          values.each { |sv| sv.null? ? b.append_null : b.append(sv.value.as(Int64)) }
          b.finish
        rescue ex
          b.release
          raise ex
        end
      when .int32?
        b = Columnar::PrimitiveArrayBuilder(Int32).new(len, pool: pool, data_type: dt)
        begin
          values.each { |sv| sv.null? ? b.append_null : b.append(sv.value.as(Int32)) }
          b.finish
        rescue ex
          b.release
          raise ex
        end
      when .float64?
        b = Columnar::PrimitiveArrayBuilder(Float64).new(len, pool: pool, data_type: dt)
        begin
          values.each { |sv| sv.null? ? b.append_null : b.append(sv.value.as(Float64)) }
          b.finish
        rescue ex
          b.release
          raise ex
        end
      when .float32?
        b = Columnar::PrimitiveArrayBuilder(Float32).new(len, pool: pool, data_type: dt)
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

    def release : Nil
    end
  end

  class RetractableCountAccumulator < RetractableAccumulator
    @count_all : Bool
    @counts = [] of Int64

    def initialize(@count_all : Bool)
    end

    def output_type : Columnar::DataType
      Columnar::DataType.int64
    end

    def apply_batch(
      values : Columnar::ColumnArray?,
      ops : Columnar::Int8Array?,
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

    def value_for_group(gid : Int32) : ScalarValue
      ScalarValue.from(gid < @counts.size ? @counts[gid] : 0_i64)
    end
  end

  class RetractableSumAccumulator(Src, Acc) < RetractableAccumulator
    @sums = [] of Acc
    @counts = [] of Int64

    def output_type : Columnar::DataType
      Columnar::PrimitiveArray(Acc).default_data_type
    end

    def apply_batch(
      values : Columnar::ColumnArray?,
      ops : Columnar::Int8Array?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      while @sums.size < total_groups
        @sums << Acc.zero
        @counts << 0_i64
      end

      arr = values.not_nil!.as(Columnar::PrimitiveArray(Src))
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

    def value_for_group(gid : Int32) : ScalarValue
      if gid < @counts.size && @counts[gid] > 0
        ScalarValue.from(@sums[gid])
      else
        ScalarValue.null(output_type)
      end
    end
  end

  class RetractableAvgAccumulator(Src) < RetractableAccumulator
    @sums = [] of Float64
    @counts = [] of Int64

    def output_type : Columnar::DataType
      Columnar::DataType.float64
    end

    def apply_batch(
      values : Columnar::ColumnArray?,
      ops : Columnar::Int8Array?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      while @sums.size < total_groups
        @sums << 0.0
        @counts << 0_i64
      end

      arr = values.not_nil!.as(Columnar::PrimitiveArray(Src))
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
    @data_type : Columnar::DataType
    @multisets = [] of Hash(T, Int32)

    def initialize(@is_min : Bool, @data_type : Columnar::DataType = Columnar::PrimitiveArray(T).default_data_type)
    end

    def output_type : Columnar::DataType
      @data_type
    end

    def apply_batch(
      values : Columnar::ColumnArray?,
      ops : Columnar::Int8Array?,
      group_ids : Pointer(Int32),
      row_count : Int32,
      total_groups : Int32,
    ) : Nil
      while @multisets.size < total_groups
        @multisets << {} of T => Int32
      end

      arr = values.not_nil!.as(Columnar::PrimitiveArray(T))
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

  module RetractableAccumulatorFactory
    extend self

    def create(func : AggregateFunc, arg_type : Columnar::DataType?) : RetractableAccumulator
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
