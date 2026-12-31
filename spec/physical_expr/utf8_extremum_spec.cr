require "../spec_helper"

describe QueryFlow::Utf8ExtremumGroupsAccumulator do
  it "matches values compared one at a time, across batches and nulls" do
    with_checked_pool do |pool|
      rng = Random.new(3)
      modes = {
        QueryFlow::ExtremumGroupsAccumulator::Mode::Min   => ->(a : String, b : String) { b < a },
        QueryFlow::ExtremumGroupsAccumulator::Mode::Max   => ->(a : String, b : String) { b > a },
        QueryFlow::ExtremumGroupsAccumulator::Mode::First => ->(_a : String, _b : String) { false },
        QueryFlow::ExtremumGroupsAccumulator::Mode::Last  => ->(_a : String, _b : String) { true },
      }
      modes.each do |mode, replaces|
        [true, false].each do |indexed|
          acc = QueryFlow::Utf8ExtremumGroupsAccumulator.new(mode, pool)
          expected = Array(String?).new(6, nil)
          4.times do |round|
            groups = 3 + round # The last group never gets a value.
            values = Array.new(50) { rng.rand(6) == 0 ? nil : ("é" * rng.rand(2) + "key" * rng.rand(6) + rng.rand(30).to_s).as(String?) }
            array = Arrow::Utf8ViewArray.from_nullable(values, pool: pool).as(Arrow::ColumnArray)
            rows = indexed ? (0...50).select { rng.next_bool } : (0...50).to_a
            ids = rows.map { rng.rand(groups - 1) }
            rows.each_with_index do |row, k|
              next unless value = values[row]
              best = expected[ids[k]]
              expected[ids[k]] = value if best.nil? || replaces.call(best, value)
            end
            if indexed
              acc.update_batch_indexed(array, rows.to_unsafe, ids.to_unsafe, rows.size, groups)
            else
              acc.update_batch(array, ids.to_unsafe, rows.size, groups)
            end
            array.release
          end
          result = acc.evaluate(6, pool).as(Arrow::Utf8ViewArray)
          Array.new(6) { |g| result.null?(g) ? nil : String.new(result.raw_bytes(g)) }.should eq(expected)
          result.release
          acc.release
        end
      end
    end
  end
end
