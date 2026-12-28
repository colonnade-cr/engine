require "../spec_helper"

# Checks SUM, AVG and COUNT of `values` against sums computed one row at a time.
private def check(array_type : Arrow::PrimitiveArray(T).class, func_type : Arrow::DataType, groups : Int32, rows : Int32, nulls : Bool, &value : Int32 -> T) forall T
  with_checked_pool do |pool|
    rng = Random.new(rows)
    # The last group never gets a value.
    ids = Array.new(rows) { rng.rand(Math.max(groups - 1, 1)) }
    values = Array.new(rows) { |i| nulls && i % 5 == 0 ? nil : value.call(i).as(T?) }
    array = Arrow::PrimitiveArray(T).from_nullable(values, pool: pool).as(Arrow::ColumnArray)
    sums = Array.new(groups, 0.0)
    counts = Array.new(groups, 0_i64)
    totals = Array.new(groups, 0_i64)
    2.times do
      ids.each_with_index do |id, i|
        totals[id] += 1
        next unless number = values[i]
        sums[id] += number.to_f64
        counts[id] += 1
      end
    end

    results = [Colonnade::AggregateFunc::Sum, Colonnade::AggregateFunc::Avg, Colonnade::AggregateFunc::Count, Colonnade::AggregateFunc::CountAll].map do |func|
      acc = Colonnade::AccumulatorFactory.create(func, func_type, pool)
      2.times { acc.update_batch(func.count_all? ? nil : array, ids.to_unsafe, rows, groups) }
      result = acc.evaluate(groups, pool)
      read = Array.new(groups) do |g|
        case result
        when Arrow::Int64Array, Arrow::UInt64Array, Arrow::Float64Array then result[g].try(&.to_f64)
        else                                                                 raise "unexpected #{result.class}"
        end
      end
      result.release
      acc.release
      read
    end
    results[0].should eq(sums.map_with_index { |sum, g| counts[g] > 0 ? sum : nil })
    results[1].should eq(sums.map_with_index { |sum, g| counts[g] > 0 ? sum / counts[g] : nil })
    results[2].should eq(counts.map(&.to_f64))
    results[3].should eq(totals.map(&.to_f64))
    array.release
  end
end

describe Colonnade::GroupLanes do
  [1, 2, 4, 16, 17].each do |groups|
    [1, 255, 256, 261, 1000].each do |rows|
      it "aggregates #{rows} rows of #{groups} groups" do
        [true, false].each do |nulls|
          # Multiples of 0.25 add up exactly in any order.
          check(Arrow::Float64Array, Arrow::DataType.float64, groups, rows, nulls) { |i| (i - 100) * 0.25 }
          check(Arrow::Float32Array, Arrow::DataType.float32, groups, rows, nulls) { |i| (i - 100) * 0.25_f32 }
          check(Arrow::Int64Array, Arrow::DataType.int64, groups, rows, nulls) { |i| (i - 100).to_i64 * 1_000_000 }
          check(Arrow::Int8Array, Arrow::DataType.int8, groups, rows, nulls) { |i| (i % 200 - 100).to_i8 }
          check(Arrow::UInt32Array, Arrow::DataType.uint32, groups, rows, nulls) { |i| UInt32::MAX - i.to_u32 }
          check(Arrow::UInt64Array, Arrow::DataType.uint64, groups, rows, nulls) { |i| i.to_u64 }
        end
      end
    end
  end

  it "keeps reporting overflow of UInt64 sums" do
    array = Arrow::UInt64Array.from_nullable(Array.new(300) { UInt64::MAX.as(UInt64?) }).as(Arrow::ColumnArray)
    acc = Colonnade::AccumulatorFactory.create(Colonnade::AggregateFunc::Sum, Arrow::DataType.uint64, Arrow::MemoryPool.default)
    expect_raises(Colonnade::ArithmeticError) { acc.update_batch(array, Array.new(300, 0).to_unsafe, 300, 1) }
    acc.release
    array.release
  end

  it "sums decimals exactly and reports overflow" do
    with_checked_pool do |pool|
      type = Arrow::DataType.decimal128(38, 2)
      [1, 7, 100].each do |groups|
        [true, false].each do |nulls|
          rng = Random.new(groups)
          ids = Array.new(1000) { rng.rand(groups) }
          values = Array.new(1000) { |i| nulls && i % 3 == 0 ? nil : (10_i128 ** 30 * (i - 300)).as(Int128?) }
          expected = Array(Int128?).new(groups + 1, nil)
          ids.each_with_index { |id, i| values[i].try { |v| expected[id] = (expected[id] || 0_i128) + v } }
          array = Arrow::Decimal128Array.from_nullable(values, 38, 2, pool: pool).as(Arrow::ColumnArray)
          acc = Colonnade::AccumulatorFactory.create(Colonnade::AggregateFunc::Sum, type, pool)
          acc.update_batch(array, ids.to_unsafe, 1000, groups + 1)
          result = acc.evaluate(groups + 1, pool).as(Arrow::Decimal128Array)
          Array.new(groups + 1) { |g| result.null?(g) ? nil : result.raw_value(g) }.should eq(expected)
          {array, result, acc}.each(&.release)
        end
      end

      [1, 20].each do |groups|
        array = Arrow::Decimal128Array.from_nullable(Array.new(300) { (10_i128 ** 37 * 9).as(Int128?) }, 38, 2, pool: pool).as(Arrow::ColumnArray)
        acc = Colonnade::AccumulatorFactory.create(Colonnade::AggregateFunc::Sum, type, pool)
        expect_raises(Colonnade::ArithmeticError, /SUM.* overflow/) { acc.update_batch(array, Array.new(300, 0).to_unsafe, 300, groups) }
        {array, acc}.each(&.release)
      end
    end
  end
end
