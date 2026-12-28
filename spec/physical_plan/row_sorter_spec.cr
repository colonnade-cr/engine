require "../spec_helper"

private alias Sorter = Colonnade::Physical::RowSorter

# Pairs of an array and a function comparing two of its values.
private def random_key(rng : Random, count : Int32, pool, kind : Int32, distinct : Int32) : Arrow::ColumnArray
  value = -> { rng.rand(8) == 0 ? nil : rng.rand(distinct) }
  case kind
  when 0 then Arrow::Int64Array.from_nullable(Array.new(count) { value.call.try { |v| (v == 0 ? Int64::MIN : v == 1 ? Int64::MAX : v.to_i64 - distinct // 2).as(Int64) } }, pool: pool)
  when 1 then Arrow::UInt32Array.from_nullable(Array.new(count) { value.call.try { |v| UInt32::MAX - v.to_u32 } }, pool: pool)
  when 2
    special = [0.0, -0.0, Float64::NAN, -Float64::NAN, Float64::INFINITY, -Float64::INFINITY]
    Arrow::Float64Array.from_nullable(Array.new(count) { value.call.try { |v| (special[v]? || (v - distinct / 2) / 7).as(Float64) } }, pool: pool)
  when 3
    # Equal beginnings, and ends that only differ in zero bytes.
    text = ->(v : Int32) { "Customer#" * (v % 4) + v.to_s + "\0" * (v % 3) }
    Arrow::Utf8ViewArray.from_nullable(Array.new(count) { value.call.try { |v| text.call(v).as(String) } }, pool: pool)
  when 4
    Arrow::Decimal128Array.from_nullable(Array.new(count) { value.call.try { |v| ((v.to_i128 - distinct // 2) * (v.even? ? 1_i128 : 10_i128 ** 30)).as(Int128) } }, 38, 2, pool: pool)
  when 5 then Arrow::BooleanArray.from_nullable(Array.new(count) { value.call.try(&.even?) }, pool: pool)
  when 6 then Arrow::Int8Array.from_nullable(Array.new(count) { value.call.try { |v| (v % 256 - 128).to_i8 } }, pool: pool)
  else        Arrow::Utf8ViewArray.from_nullable(Array.new(count) { value.call.try { |v| ("x" * 70 + (v % 5).to_s).as(String) } }, pool: pool)
  end.as(Arrow::ColumnArray)
end

describe Colonnade::Physical::RowSorter do
  [2, 16, 17, 511, 3000].each do |count|
    it "orders #{count} rows like a comparison of all keys" do
      with_checked_pool do |pool|
        rng = Random.new(count)
        40.times do |round|
          keys = Array.new(1 + rng.rand(3)) { |i| random_key(rng, count, pool, (i == 0 ? round : rng.rand(8)) % 8, [2, 12, 5000].sample(rng)) }
          exprs = keys.map_with_index do |key, i|
            Colonnade::Physical::PhysicalSortExpr.new(Colonnade::PhysicalColumn.new("k#{i}", i, key.data_type, true), rng.next_bool, rng.next_bool)
          end
          # Window partitions are sorted as a subset of the rows.
          rows = (0_u32...count.to_u32).select { round.even? || rng.rand(3) > 0 }
          expected = rows.sort do |a, b|
            result = Sorter.compare(keys, exprs, a.to_i32, b.to_i32)
            result == 0 ? a <=> b : result
          end
          Sorter.open(keys, exprs, pool, &.sort(rows.to_unsafe, rows.size))
          rows.should eq(expected)
          keys.each(&.release)
        end
      end
    end
  end

  it "compares nulls, zeros and NaN" do
    with_checked_pool do |pool|
      key = Arrow::Float64Array.from_nullable([nil, 0.0, -0.0, Float64::NAN, -Float64::NAN, Float64::INFINITY, nil], pool: pool).as(Arrow::ColumnArray)
      column = Colonnade::PhysicalColumn.new("k", 0, key.data_type, true)
      up = [Colonnade::Physical::PhysicalSortExpr.new(column, asc: true, nulls_first: false)]
      down = [Colonnade::Physical::PhysicalSortExpr.new(column, asc: false, nulls_first: true)]
      {% for pair in [[1, 2], [3, 4], [0, 6]] %}
        Sorter.compare([key], up, {{pair[0]}}, {{pair[1]}}).should eq(0)
      {% end %}
      Sorter.compare([key], up, 5, 3).should eq(-1)
      Sorter.compare([key], down, 5, 3).should eq(1)
      Sorter.compare([key], up, 0, 3).should eq(1)
      Sorter.compare([key], down, 0, 3).should eq(-1)
      key.release
    end
  end
end
