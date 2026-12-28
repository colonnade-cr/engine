require "../spec_helper"

describe Colonnade::Physical::RowPartitions do
  it "lists the rows of every group in order" do
    groups = Colonnade::Physical::RowPartitions.new(Slice[2, 0, 2, 3, 0, 2], 5)
    groups.size.should eq(5)
    groups.map(&.to_a).should eq([[1, 4], [] of Int32, [0, 2, 5], [3], [] of Int32])

    copy = groups.dup
    copy.each(&.reverse!)
    groups.first.to_a.should eq([1, 4])
    copy.first.to_a.should eq([4, 1])

    Colonnade::Physical::RowPartitions.single(3).map(&.to_a).should eq([[0, 1, 2]])
  end

  it "computes windows per partition, whichever thread has it" do
    rows = Array.new(4000) { |i| {(i * 7919 % 500).to_i64, (i * 31 % 97).to_i64, i.to_i64} }
    expected = rows.group_by(&.[0]).flat_map do |group, members|
      sum = 0_i64
      members.sort_by { |row| {-row[1], row[2]} }.map_with_index { |row, i| [group, row[2], i + 1_i64, sum += row[2], members.size.to_i64] }
    end.to_set
    [1, 4].each do |partitions|
      with_checked_pool do |pool|
        session = Colonnade::Session.new(Colonnade::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: partitions))
        schema = Arrow::Schema.new(%w(g o id).map { |name| Arrow::Field.new(name, Arrow::DataType.int64, nullable: false) })
        batches = rows.each_slice(300).map do |slice|
          Arrow::RecordBatch.new(schema, Array.new(3) { |c| Arrow::Int64Array.from_values(slice.map { |row| [row[0], row[1], row[2]][c] }, pool: pool).as(Arrow::ColumnArray) })
        end.to_a
        session.register_batches("t", schema, batches)
        query = session.sql(<<-SQL)
          SELECT g, id, ROW_NUMBER() OVER (PARTITION BY g ORDER BY o DESC, id) AS n,
                 SUM(id) OVER (PARTITION BY g ORDER BY o DESC, id) AS s, COUNT(*) OVER (PARTITION BY g) AS c FROM t
          SQL
        found = session.collect(query).flat_map do |batch|
          Array.new(batch.row_count) { |r| Array.new(5) { |c| batch[c].as(Arrow::Int64Array).raw_value(r) } }.tap { batch.release }
        end
        found.size.should eq(rows.size)
        found.to_set.should eq(expected)
        plan = session.create_physical_plan(query.build).explain
        plan.includes?("RepartitionExec: partitioning=Hash([g").should eq(partitions > 1)
        plan = session.create_physical_plan(session.sql("SELECT ROW_NUMBER() OVER (ORDER BY id) AS n, COUNT(*) OVER (PARTITION BY g) AS c FROM t").build).explain
        plan.should_not contain("RepartitionExec")
        session.deregister_table("t", release_memory: true)
      end
    end
  end

  it "ranks NaN like ORDER BY sorts it" do
    with_checked_pool do |pool|
      session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
      schema = Arrow::Schema.new([Arrow::Field.new("v", Arrow::DataType.float64, nullable: true), Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
      values = [Float64::NAN, 1.0, nil, Float64::NAN, Float64::INFINITY]
      session.register_batches("t", schema, [Arrow::RecordBatch.new(schema, [Arrow::Float64Array.from_nullable(values, pool: pool), Arrow::Int64Array.from_values((0_i64...5_i64).to_a, pool: pool)] of Arrow::ColumnArray)])
      batches = session.collect(session.sql("SELECT RANK() OVER (ORDER BY v) AS r, id FROM t ORDER BY id"))
      batches.flat_map { |batch| batch[0].as(Arrow::Int64Array).to_a }.should eq([3, 1, 5, 3, 2])
      batches.each(&.release)
      session.deregister_table("t", release_memory: true)
    end
  end
end
