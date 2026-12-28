require "../spec_helper"

describe Colonnade::SampleGroups do
  it "selects the value that sorting would put at an index" do
    rng = Random.new(1)
    [1, 2, 31, 33, 1000].each do |size|
      [2, 50, 1_000_000].each do |distinct|
        original = Array.new(size) { rng.rand(distinct).to_f64 - distinct // 2 }
        [original, original.sort, original.sort.reverse!, original.map { |v| v > 0 ? Float64::INFINITY : v }].each do |values|
          sorted = values.sort
          [0, size // 3, size - 1].each do |index|
            copy = values.dup
            Colonnade::SampleGroups.select(copy, index).should eq(sorted[index])
            copy.sort.should eq(sorted)
            copy[index..].min.should eq(sorted[index])
          end
        end
      end
    end
  end

  it "keeps values per group when merging" do
    with_checked_pool do |pool|
      parts = Array.new(3) do |part|
        groups = Colonnade::SampleGroups.new
        groups.reserve(3)
        (0..part).each { |i| groups.add(i, part * 10.0 + i) }
        groups.add(0, Float64::NAN)
        groups
      end
      merged = Colonnade::SampleGroups.new
      parts.each do |groups|
        state = groups.serialize(3, pool)
        merged.merge(state.as(Arrow::Utf8ViewArray), [0, 1, 2].to_unsafe, 3, 4)
        state.release
      end
      Array.new(4) { |group| merged[group]? }.should eq([[0.0, 10.0, 20.0], [11.0, 21.0], [22.0], nil])
    end
  end
end
