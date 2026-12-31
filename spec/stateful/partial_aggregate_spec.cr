require "../spec_helper"

describe "partial aggregation of mostly unique keys" do
  [["k"], ["k", "s"]].each do |keys|
    it "combines the same rows as aggregating at once by #{keys.join(", ")}" do
      count = 220_000
      # Later rows repeat keys of earlier ones, also across partitions.
      rows = Array.new(count) { |i| {i % 50 == 0 ? nil : (i.to_i64 * 7919) % 190_000, "s#{i % 3}", i % 7 == 0 ? nil : i.to_i64 % 1000, i * 0.5} }
      expected = rows.reject { |row| row[3] < 10 }.group_by { |row| keys.size == 1 ? {row[0], ""} : {row[0], row[1]} }.map do |key, members|
        values = members.compact_map(&.[2])
        average = values.empty? ? nil : (values.sum / values.size).round(6)
        {key[0], key[1], members.size.to_i64, values.empty? ? nil : values.sum, values.min?, average, members.max_of(&.[3])}
      end.to_set

      with_checked_pool do |pool|
        session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: 2))
        schema = Arrow::Schema.new([
          Arrow::Field.new("k", Arrow::DataType.int64, nullable: true), Arrow::Field.new("s", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("v", Arrow::DataType.int64, nullable: true), Arrow::Field.new("f", Arrow::DataType.float64, nullable: false),
        ])
        batches = rows.each_slice(8192).map do |slice|
          Arrow::RecordBatch.new(schema, [
            Arrow::Int64Array.from_nullable(slice.map(&.[0].as(Int64?)), pool: pool), Arrow::Utf8ViewArray.from_values(slice.map(&.[1]), pool: pool),
            Arrow::Int64Array.from_nullable(slice.map(&.[2].as(Int64?)), pool: pool), Arrow::Float64Array.from_values(slice.map(&.[3]), pool: pool),
          ] of Arrow::ColumnArray)
        end.to_a
        session.register_batches("t", schema, batches)
        query = session.sql("SELECT #{keys.join(", ")}, COUNT(*) AS c, SUM(v) AS s1, MIN(v) AS m, AVG(v) AS a, MAX(f) AS x FROM t WHERE f >= 10 GROUP BY #{keys.join(", ")}")
        session.create_physical_plan(query.build).explain.should contain("mode=Partial")
        found = session.collect(query).flat_map do |raw|
          batch = Arrow::Kernels.compact(raw)
          raw.release
          at = keys.size
          read = Array.new(batch.row_count) do |r|
            {batch[0].as(Arrow::Int64Array)[r], at == 1 ? "" : String.new(batch[1].as(Arrow::Utf8ViewArray).raw_bytes(r)),
             batch[at].as(Arrow::Int64Array).raw_value(r), batch[at + 1].as(Arrow::Int64Array)[r], batch[at + 2].as(Arrow::Int64Array)[r],
             batch[at + 3].as(Arrow::Float64Array)[r].try(&.round(6)), batch[at + 4].as(Arrow::Float64Array).raw_value(r)}
          end
          batch.release
          read
        end
        found.size.should eq(expected.size)
        (found.to_set == expected).should be_true
        session.deregister_table("t", release_memory: true)
      end
    end
  end
end
