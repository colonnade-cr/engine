require "../spec_helper"

private alias ParquetScan = Colonnade::IOFormat::Parquet::ParquetScanExec

private NAMES = ["apple", "banana", "a cherry that is not stored inline", "date"]

# Writes `rows` rows in row groups of 100: `id` ascending, the rest random.
private def with_table(pool : Arrow::MemoryPool, rows = 730, nullable = true, &)
  rng = Random.new(8)
  schema = Arrow::Schema.new([
    Arrow::Field.new("id", Arrow::DataType.int64),
    Arrow::Field.new("n", Arrow::DataType.int32, nullable: nullable),
    Arrow::Field.new("price", Arrow::DataType.float64),
    Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: nullable),
  ])
  null = -> { nullable && rng.rand(8) == 0 }
  batch = Arrow::RecordBatch.new(schema, [
    Arrow::Int64Array.from_values(Array.new(rows, &.to_i64), pool: pool),
    Arrow::Int32Array.from_nullable(Array.new(rows) { null.call ? nil : rng.rand(50) }, pool: pool),
    Arrow::Float64Array.from_values(Array.new(rows) { rng.rand(100) / 4 }, pool: pool),
    Arrow::Utf8ViewArray.from_nullable(Array.new(rows) { null.call ? nil : NAMES.sample(rng) }, pool: pool),
  ] of Arrow::ColumnArray)
  session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
  session.register_batches("src", schema, [batch])
  options = Colonnade::IOFormat::Parquet::WriterOptions.new(row_group_size: 100)
  session.write_parquet(session.sql("SELECT * FROM src"), "mem://filtered.parquet", options)
  yield session, session.register_parquet("t", "mem://filtered.parquet")
  session.deregister_table("src", release_memory: true)
end

private def rows_of(plan : Colonnade::ExecutionPlan, context : Colonnade::TaskContext) : Array(String)
  rows = [] of String
  plan.output_partitions.times do |partition|
    batches = plan.execute(partition, context).collect_batches
    batches.each do |raw|
      batch = Arrow::Kernels.compact(raw)
      raw.release
      batch.row_count.times do |r|
        rows << batch.columns.map do |c|
          case c
          when Arrow::Int64Array, Arrow::Int32Array, Arrow::Float64Array, Arrow::Utf8ViewArray then c[r].to_s
          end
        end.join("|")
      end
      batch.release
    end
  end
  rows
end

private def compile(sql : String, session : Colonnade::Session, schema : Arrow::Schema) : Colonnade::PhysicalExpr
  plan = session.sql("SELECT * FROM t WHERE #{sql}").build
  until plan.is_a?(Colonnade::Plan::Filter)
    plan = plan.children[0]
  end
  Colonnade::PhysicalExprCompiler.compile(plan.predicate, schema)
end

private def scan(table, columns = [0, 1, 2, 3], partitions = 1) : Colonnade::ExecutionPlan
  table.scan(columns, [] of Colonnade::LogicalExpr, nil).with_target_partitions(partitions)
end

private PREDICATES = {
  "n < 10",
  "n >= 10 AND n < 20 AND price < 5",
  "name = 'date'",
  "name LIKE 'a%' AND n > 40 AND id > 300",
  "n < 5 OR name = 'banana'",
  "n IS NULL",
  "name IS NOT NULL AND n IN (1, 2, 3)",
  "n + 1 = 7 AND id < 650",
  "price > 1000",
  "price >= 0",
  "n = 3 AND 10 / n = 3",
}

describe "ParquetScanExec with a row filter" do
  PREDICATES.each do |sql|
    it "returns the same rows as a separate filter for #{sql}" do
      with_checked_pool do |pool|
        [true, false].each do |nullable|
          with_table(pool, nullable: nullable) do |session, table|
            [[0, 1, 2, 3], [3, 2, 1, 0]].each do |columns|
              [1, 3].each do |partitions|
                source = scan(table, columns, partitions)
                predicate = compile(sql, session, source.schema)
                reference = rows_of(Colonnade::Physical::FilterExec.new(source, predicate), Colonnade::TaskContext.new(session.runtime_env))
                filtered = source.with_row_filter(predicate).not_nil!
                rows_of(filtered, Colonnade::TaskContext.new(session.runtime_env)).should eq(reference)
              end
            end
          end
        end
      end
    end
  end

  it "evaluates parts that may raise only on rows that pass the others" do
    with_checked_pool do |pool|
      with_table(pool, nullable: false) do |session, table|
        source = scan(table)
        predicate = compile("CAST(name AS INT) > 0 AND id < 0", session, source.schema)
        rows_of(source.with_row_filter(predicate).not_nil!, Colonnade::TaskContext.new(session.runtime_env)).should be_empty
      end
    end
  end

  it "combines filters, describes them, and reports its row count as unknown" do
    with_checked_pool do |pool|
      with_table(pool) do |session, table|
        source = scan(table)
        source.statistics.try(&.row_count).should eq(730)
        once = source.with_row_filter(compile("n < 10", session, source.schema)).not_nil!
        twice = once.with_row_filter(compile("id < 400", session, source.schema)).not_nil!
        twice.explain.should contain("filter=((n@1 < 10) AND (id@0 < 400))")
        twice.statistics.try(&.row_count).should be_nil
        context = Colonnade::TaskContext.new(session.runtime_env)
        rows_of(twice, context).should eq(rows_of(source, context).select { |r| (n = r.split('|')[1].to_i?) && n < 10 && r.to_i(strict: false) < 400 })
        # A limit applies before any filter above the scan.
        table.scan([0, 1], [] of Colonnade::LogicalExpr, 5_i64).with_row_filter(compile("n < 10", session, source.schema)).should be_nil
      end
    end
  end

  it "counts only the columns it reads towards the scan limit" do
    with_checked_pool do |pool|
      with_table(pool) do |session, table|
        source = scan(table)
        nothing = source.with_row_filter(compile("price > 1000", session, source.schema)).not_nil!
        context = Colonnade::TaskContext.new(session.runtime_env)
        rows_of(nothing, context).should be_empty
        all = Colonnade::TaskContext.new(session.runtime_env)
        rows_of(source.with_row_filter(compile("price >= 0", session, source.schema)).not_nil!, all)
        (0 < context.scanned_bytes < all.scanned_bytes).should be_true
        expect_raises(Colonnade::ScanLimitError) do
          rows_of(nothing, Colonnade::TaskContext.new(session.runtime_env, scan_bytes_limit: 100_i64))
        end
      end
    end
  end

  it "stops when its stream is closed early" do
    with_checked_pool do |pool|
      with_table(pool, rows: 5_000) do |session, table|
        source = scan(table)
        stream = source.with_row_filter(compile("n >= 0", session, source.schema)).not_nil!.execute(0, Colonnade::TaskContext.new(session.runtime_env))
        stream.next_message.as(Arrow::RecordBatch).release
        stream.close
        10.times { Fiber.yield }
      end
    end
  end
end

describe "ParquetScanExec with runtime filters" do
  it "drops rows and whole row groups without matching keys" do
    with_checked_pool do |pool|
      with_table(pool) do |session, table|
        source = scan(table, partitions: 2)
        keys = Arrow::Int64Array.from_values([5_i64, 250_i64, 251_i64], pool: pool)
        slot = Colonnade::Physical::RuntimeFilterSlot.new
        slot.resolve(Colonnade::Physical::RuntimeFilter.build(keys))
        keys.release
        filtered = source.with_runtime_filter(Colonnade::Physical::RuntimeFilterTarget.new(9_u64, 0, 0.1)).not_nil!
        filtered.explain.should contain("runtime_filters=[id]")

        context = Colonnade::TaskContext.new(session.runtime_env)
        probe = context.with_runtime_filters({9_u64 => slot})
        rows_of(filtered, probe).map(&.to_i(strict: false)).should eq([5, 250, 251])
        full = Colonnade::TaskContext.new(session.runtime_env)
        # Without a join that provides the filter, everything passes.
        rows_of(filtered, full).should eq(rows_of(source, Colonnade::TaskContext.new(session.runtime_env)))
        (context.scanned_bytes * 3 < full.scanned_bytes).should be_true
      end
    end
  end

  it "combines them with a row filter and accepts an empty one" do
    with_checked_pool do |pool|
      with_table(pool) do |session, table|
        source = scan(table)
        keys = Arrow::Int32Array.from_values([1, 2, 3, 30], pool: pool)
        some = Colonnade::Physical::RuntimeFilterSlot.new
        some.resolve(Colonnade::Physical::RuntimeFilter.build(keys))
        keys.release
        none = Colonnade::Physical::RuntimeFilterSlot.new
        none.resolve(Colonnade::Physical::RuntimeFilter.none)

        filtered = source.with_row_filter(compile("n < 10", session, source.schema)).not_nil!
          .with_runtime_filter(Colonnade::Physical::RuntimeFilterTarget.new(1_u64, 1, 0.1)).not_nil!
        context = Colonnade::TaskContext.new(session.runtime_env)
        expected = rows_of(source, context).select { |r| r.split('|')[1].in?("1", "2", "3") }
        expected.should_not be_empty
        rows_of(filtered, context.with_runtime_filters({1_u64 => some})).should eq(expected)
        rows_of(filtered, context.with_runtime_filters({1_u64 => none})).should be_empty
      end
    end
  end
end

describe "ParquetTable#statistics" do
  it "takes the ranges of numeric columns from the footer" do
    with_checked_pool do |pool|
      with_table(pool) do |_, table|
        stats = table.statistics.not_nil!
        stats.row_count.should eq(730)
        stats.column("id").try { |c| {c.min_value.try(&.value), c.max_value.try(&.value)} }.should eq({0_i64, 729_i64})
        stats.column("name").should be_nil
        scan(table, [3, 0]).column_domain(1).try(&.unique?).should be_true
        scan(table, [3, 1]).column_domain(1).try(&.distinct).should eq(50)
      end
    end
  end
end

describe Colonnade::IOFormat::Parquet::RowGroupQueue do
  it "lets a partition take over row groups, but only of running partitions" do
    groups = Array.new(10) { |i| Arrow::Parquet::RowGroupMeta.new([] of Arrow::Parquet::ColumnChunkMeta, 0_i64, i.to_i64) }
    queue = Colonnade::IOFormat::Parquet::RowGroupQueue.new(groups, 3, Colonnade::TaskContext.new)
    read = ->(reader : Colonnade::IOFormat::Parquet::RowGroupQueue::Reader) do
      rows = [] of Int64
      while group = reader.next?
        rows << group.num_rows
      end
      rows
    end
    first = queue.reader(0)
    second = queue.reader(1)
    queue.fully_claimed?.should be_false
    second.next?.try(&.num_rows).should eq(3)
    read.call(first).should eq([0, 1, 2, 4, 5])
    second.next?.should be_nil
    read.call(queue.reader(2)).should eq([6, 7, 8, 9])
    queue.fully_claimed?.should be_true
  end

  it "reads every row group once per execution, whichever partitions are executed" do
    with_checked_pool do |pool|
      with_table(pool) do |session, table|
        source = scan(table, [0], 4)
        context = Colonnade::TaskContext.new(session.runtime_env)
        ids = ->(partition : Int32, ctx : Colonnade::TaskContext) do
          batches = source.execute(partition, ctx).collect_batches
          batches.flat_map { |b| b[0].as(Arrow::Int64Array).to_a.map(&.not_nil!).tap { b.release } }
        end
        # Alone, a partition reads its share, every time.
        shares = Array.new(4) { |p| ids.call(p, Colonnade::TaskContext.new(session.runtime_env)) }
        shares.flatten.should eq((0_i64...730_i64).to_a)
        2.times { ids.call(1, context).should eq(shares[1]) }

        # Together, they read everything exactly once.
        2.times do
          streams = Array.new(4) { |p| source.execute(p, context) }
          all = streams.flat_map(&.collect_batches).flat_map { |b| b[0].as(Arrow::Int64Array).to_a.map(&.not_nil!).tap { b.release } }
          all.sort.should eq((0_i64...730_i64).to_a)
        end
      end
    end
  end
end
