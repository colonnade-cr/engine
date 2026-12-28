require "../spec_helper"

private def repartition(batches : Array(Arrow::RecordBatch), schema : Arrow::Schema, keys : Array(String), partitions : Int32, pool : Arrow::MemoryPool) : Array(Array(Arrow::RecordBatch))
  source = Colonnade::Physical::MemorySourceExec.new(schema, batches)
  exprs = keys.map { |key| Colonnade::PhysicalExprCompiler.compile(Colonnade.col(key), schema).as(Colonnade::PhysicalExpr) }
  plan = Colonnade::Physical::RepartitionExec.new(source, Colonnade::Partitioning::Hash.new(exprs, partitions))
  context = Colonnade::TaskContext.new(Colonnade::RuntimeEnv.new(memory_pool: pool, default_channel_capacity: 64))
  streams = Array.new(partitions) { |p| plan.execute(p, context) }
  streams.map(&.collect_batches)
end

describe "RepartitionExec hash partitioning" do
  {% for type in [Int32, Int64, UInt32, UInt64] %}
    it "sends each {{type}} key to one partition, keeps the order of rows, and spreads keys" do
      with_checked_pool do |pool|
        rng = Random.new(3)
        rows = Array.new(5_000) { |i| {rng.rand(20) == 0 ? nil : {{type}}.new(rng.rand(2_000)), i.to_i64} }
        schema = Arrow::Schema.new([Arrow::Field.new("k", {{type}} == Int32 ? Arrow::DataType.int32 : {{type}} == Int64 ? Arrow::DataType.int64 : {{type}} == UInt32 ? Arrow::DataType.uint32 : Arrow::DataType.uint64, nullable: true), Arrow::Field.new("v", Arrow::DataType.int64)])
        batches = rows.each_slice(1_700).map do |slice|
          Arrow::RecordBatch.new(schema, [Arrow::PrimitiveArray({{type}}).from_nullable(slice.map(&.[0]), pool: pool), Arrow::Int64Array.from_values(slice.map(&.[1]), pool: pool)] of Arrow::ColumnArray)
        end.to_a
        parts = repartition(batches, schema, ["k"], 7, pool)
        read = parts.map(&.flat_map { |b| Array.new(b.row_count) { |i| {b[0].as(Arrow::PrimitiveArray({{type}}))[i], b[1].as(Arrow::Int64Array).raw_value(i)} } })
        read.flatten.sort_by(&.[1]).should eq(rows)
        read.each { |part| part.map(&.[1]).should eq(part.map(&.[1]).sort) }
        read.map(&.map(&.[0]).to_set).each_combination(2) { |(a, b)| a.intersects?(b).should be_false }
        read.each { |part| part.size.should be_close(5_000 / 7, 400) }
        (parts.flatten + batches).each(&.release)
      end
    end
  {% end %}

  # Hash tables take the top bits of the key times 2^64 / phi as the slot. If
  # partitioning used those too, each partition would fill one part of its table.
  it "does not send keys with similar hash table slots to the same partition" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("k", Arrow::DataType.int64)])
      batch = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values((1_i64..8_000_i64).to_a, pool: pool)] of Arrow::ColumnArray)
      parts = repartition([batch], schema, ["k"], 8, pool)
      parts.each do |part|
        slots = part.flat_map { |b| Array.new(b.row_count) { |i| (b[0].as(Arrow::Int64Array).raw_value(i).to_u64 &* 11400714819323198485_u64) >> 60 } }
        slots.tally.size.should eq(16)
        slots.tally.each_value(&.should(be < slots.size // 8))
      end
      (parts.flatten + [batch]).each(&.release)
    end
  end

  it "keeps rows with equal text and composite keys together" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("t", Arrow::DataType.utf8_view, nullable: true), Arrow::Field.new("n", Arrow::DataType.int64)])
      texts = Array.new(900) { |i| i % 11 == 0 ? nil : "key number #{i % 37}" }
      batch = Arrow::RecordBatch.new(schema, [Arrow::Utf8ViewArray.from_nullable(texts, pool: pool), Arrow::Int64Array.from_values(Array.new(900) { |i| (i % 5).to_i64 }, pool: pool)] of Arrow::ColumnArray)
      [["t"], ["t", "n"]].each do |keys|
        parts = repartition([batch], schema, keys, 4, pool)
        read = parts.map(&.flat_map { |b| Array.new(b.row_count) { |i| {b[0].as(Arrow::Utf8ViewArray)[i], keys.size == 2 ? b[1].as(Arrow::Int64Array).raw_value(i) : 0_i64} } })
        read.sum(&.size).should eq(900)
        read.map(&.to_set).each_combination(2) { |(a, b)| a.intersects?(b).should be_false }
        parts.flatten.each(&.release)
      end
      batch.release
    end
  end
end
