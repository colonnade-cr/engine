require "../spec_helper"

private alias RuntimeFilter = Colonnade::Physical::RuntimeFilter

private def check_filter(array : Arrow::PrimitiveArray(T).class, keys : Array(T?), probes : Array(T?)) forall T
  with_checked_pool do |pool|
    key_col = Arrow::PrimitiveArray(T).from_nullable(keys, pool: pool)
    filter = RuntimeFilter.build(key_col).not_nil!
    key_col.release
    present = keys.compact.to_set
    exact = filter.size_bytes > 0 || present.empty?
    low, high = present.empty? ? {T.zero, T.zero} : present.minmax
    expected = ->(v : T) { exact ? present.includes?(v) : low <= v <= high }

    probe_col = Arrow::PrimitiveArray(T).from_nullable(probes, pool: pool)
    selected = filter.select(probe_col, pool).not_nil!
    selected.to_a.should eq(probes.each_index.select { |i| (v = probes[i]) && expected.call(v) }.map(&.to_u32).to_a)
    selected.release
    probe_col.release

    values = probes.compact
    values.each { |v| filter.matches?(v).should eq(expected.call(v)) }
    values.each_cons_pair do |a, b|
      from, to = {a, b}.minmax
      any = exact ? present.any? { |k| from <= k <= to } : !present.empty? && from <= high && to >= low
      {from, to, filter.matches?(from..to)}.should eq({from, to, any})
    end
  end
end

describe RuntimeFilter do
  {% for type in [Int32, Int64, UInt32, UInt64] %}
    it "keeps exactly the {{type}} keys of a narrow range" do
      rng = Random.new(1)
      [{{type}}.zero, {{type}}::MAX - 400, {{type}}::MIN].each do |base|
        [1, 40, 300].each do |count|
          keys = Array({{type}}?).new(count) { rng.rand(9) == 0 ? nil : base + rng.rand(400) }
          probes = Array({{type}}?).new(500) { rng.rand(9) == 0 ? nil : (rng.rand(4) == 0 ? rng.rand({{type}}) : base + rng.rand(400)) }
          check_filter(Arrow::PrimitiveArray({{type}}), keys, probes + [{{type}}::MIN, {{type}}::MAX])
        end
      end
    end

    it "keeps the range of {{type}} keys that lie far apart" do
      keys = [{{type}}::MAX // 4, {{type}}::MAX // 2, nil] of {{type}}?
      probes = [{{type}}::MIN, {{type}}::MAX // 4 - 1, {{type}}::MAX // 4, {{type}}::MAX // 3, {{type}}::MAX // 2, {{type}}::MAX // 2 + 1, nil, {{type}}::MAX] of {{type}}?
      check_filter(Arrow::PrimitiveArray({{type}}), keys, probes)
    end
  {% end %}

  it "handles signed keys on both sides of zero" do
    check_filter(Arrow::Int64Array, [-3_i64, 0_i64, 70_i64] of Int64?, (-100_i64..100_i64).map(&.as(Int64?)).to_a)
    check_filter(Arrow::Int64Array, [Int64::MIN, Int64::MAX] of Int64?, [Int64::MIN, -1_i64, 0_i64, Int64::MAX] of Int64?)
  end

  it "matches nothing if all keys are NULL or there are none" do
    check_filter(Arrow::Int64Array, [nil, nil] of Int64?, [0_i64, nil, 5_i64] of Int64?)
    RuntimeFilter.none.empty?.should be_true
    RuntimeFilter.none.matches?(Int64::MIN..Int64::MAX).should be_false
  end

  it "does not support other column types" do
    with_checked_pool do |pool|
      floats = Arrow::Float64Array.from_values([1.0], pool: pool)
      RuntimeFilter.build(floats).should be_nil
      RuntimeFilter.none.select(floats, pool).should be_nil
      floats.release
    end
    RuntimeFilter.supported?(Arrow::DataType.utf8_view.kind).should be_false
    RuntimeFilter.supported?(Arrow::DataType.timestamp(Arrow::TimeUnit::Second).kind).should be_true
  end
end

describe Colonnade::Physical::RuntimeFilterSlot do
  it "hands the first resolution to everyone waiting" do
    slot = Colonnade::Physical::RuntimeFilterSlot.new
    results = Channel(RuntimeFilter?).new
    3.times { spawn { results.send(slot.wait(Colonnade::CancellationToken.new)) } }
    filter = RuntimeFilter.none
    slot.resolve(filter)
    slot.resolve(nil)
    3.times { results.receive.should be(filter) }
    slot.wait(Colonnade::CancellationToken.new).should be(filter)
  end

  it "stops waiting on cancellation" do
    token = Colonnade::CancellationToken.new
    results = Channel(RuntimeFilter?).new
    spawn { results.send(Colonnade::Physical::RuntimeFilterSlot.new.wait(token)) }
    token.cancel
    results.receive.should be_nil
  end

  it "is found through the contexts derived from the one that carries it" do
    context = Colonnade::TaskContext.new
    outer = Colonnade::Physical::RuntimeFilterSlot.new
    inner = Colonnade::Physical::RuntimeFilterSlot.new
    probe = context.with_runtime_filters({1_u64 => outer}).scoped.with_runtime_filters({2_u64 => inner})
    probe.runtime_filter(1_u64).should be(outer)
    probe.runtime_filter(2_u64).should be(inner)
    probe.query_id.should eq(context.query_id)
    context.runtime_filter(1_u64).should be_nil
    context.cancel
    probe.cancelled?.should be_true
  end
end
