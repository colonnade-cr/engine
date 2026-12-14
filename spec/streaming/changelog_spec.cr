require "../spec_helper"

private def make_changelog_batch(
  schema : Querious::Columnar::Schema,
  pool : Querious::Columnar::MemoryPool,
  regions : Array(String),
  amounts : Array(Float64),
  ops : Array(Querious::ChangelogOp)? = nil,
) : Querious::Columnar::RecordBatch
  ops_arr = ops ? Querious::Columnar::Int8Array.from_values(ops.map(&.value), pool: pool) : nil
  Querious::Columnar::RecordBatch.new(
    schema,
    [
      Querious::Columnar::Utf8ViewArray.from_values(regions, pool: pool),
      Querious::Columnar::Float64Array.from_values(amounts, pool: pool),
    ] of Querious::Columnar::ColumnArray,
    nil,
    nil,
    ops_arr
  )
end

describe "Querious Stateful Streaming Changelog / Retraction (EMIT CHANGES)" do
  orders_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
  ])

  it "emits +I, -U/+U updates, and -D deletions on an unbounded stream and recovers MIN/MAX on retraction" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("changelog-spec", maximum: 2)
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

      ch = Channel(Querious::StreamMessage).new(8)
      session.register_stream("orders", orders_schema, ch)

      ctx.spawn do
        # 1. Insert (east, 10.0) -> +I (east, total=10.0, max=10.0, cnt=1)
        ch.send(make_changelog_batch(orders_schema, pool, ["east"], [10.0]))
        # 2. Insert (east, 25.0) -> -U (10.0, 10.0, 1), +U (35.0, 25.0, 2)
        ch.send(make_changelog_batch(orders_schema, pool, ["east"], [25.0]))
        # 3. Retract (east, 25.0) -> MAX recovers back to 10.0! -U (35.0, 25.0, 2), +U (10.0, 10.0, 1)
        ch.send(make_changelog_batch(orders_schema, pool, ["east"], [25.0], [Querious::ChangelogOp::Delete]))
        # 4. Retract (east, 10.0) -> group becomes empty -> -D (10.0, 10.0, 1)
        ch.send(make_changelog_batch(orders_schema, pool, ["east"], [10.0], [Querious::ChangelogOp::Delete]))
        ch.send(Querious::EndOfStream.new)
      end

      sql = <<-SQL
        SELECT region, SUM(amount) AS total, MAX(amount) AS max_amt, COUNT(*) AS cnt
        FROM orders
        GROUP BY region
        EMIT CHANGES
      SQL

      events = [] of {String, String, Float64, Float64, Int64}
      stream = session.execute_stream(session.sql(sql))
      mv = Querious::MaterializedView.new(stream.schema)

      stream.each_batch do |b|
        begin
          mv.apply_batch(b)
          ops = b.ops.not_nil!
          reg = b["region"].as(Querious::Columnar::Utf8ViewArray)
          tot = b["total"].as(Querious::Columnar::Float64Array)
          mx = b["max_amt"].as(Querious::Columnar::Float64Array)
          cnt = b["cnt"].as(Querious::Columnar::Int64Array)
          b.row_count.times do |i|
            op = Querious::ChangelogOp.from_value(ops.raw_value(i))
            events << {op.tag, reg[i].not_nil!, tot[i].not_nil!, mx[i].not_nil!, cnt[i].not_nil!}
          end
        ensure
          b.release
        end
      end

      events.should eq([
        {"+I", "east", 10.0, 10.0, 1_i64},
        {"-U", "east", 10.0, 10.0, 1_i64},
        {"+U", "east", 35.0, 25.0, 2_i64},
        {"-U", "east", 35.0, 25.0, 2_i64},
        {"+U", "east", 10.0, 10.0, 1_i64},
        {"-D", "east", 10.0, 10.0, 1_i64},
      ])

      # All rows were retracted -> MaterializedView is cleanly empty!
      mv.row_count.should eq(0_i64)
      mv.rows.should be_empty
    end
  end

  it "chains two EMIT CHANGES aggregations via SQL CTE and keeps MaterializedView exact" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("chained-changelog", maximum: 2)
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

      ch = Channel(Querious::StreamMessage).new(8)
      session.register_stream("orders", orders_schema, ch)

      ctx.spawn do
        ch.send(make_changelog_batch(orders_schema, pool, ["east", "west"], [10.0, 20.0]))
        ch.send(make_changelog_batch(orders_schema, pool, ["east"], [30.0]))
        ch.send(make_changelog_batch(orders_schema, pool, ["west"], [20.0], [Querious::ChangelogOp::Delete]))
        ch.send(Querious::EndOfStream.new)
      end

      # Stage 1 computes live per-region totals; Stage 2 computes grand total & active region count
      # directly from Stage 1's +I / -U / +U / -D changelog stream!
      sql = <<-SQL
        WITH regional AS (
          SELECT region, SUM(amount) AS total
          FROM orders
          GROUP BY region
          EMIT CHANGES
        )
        SELECT SUM(total) AS grand_total, COUNT(*) AS active_regions
        FROM regional
        EMIT CHANGES
      SQL

      stream = session.execute_stream(session.sql(sql))
      mv = Querious::MaterializedView.new(stream.schema)
      mv.consume(stream)

      # Final live state: east=40.0, west deleted -> grand_total=40.0, active_regions=1!
      mv.row_count.should eq(1_i64)
      mv.rows.should eq([
        {"grand_total" => 40.0, "active_regions" => 1_i64},
      ])
    end
  end

  it "runs 4-partition parallel EMIT CHANGES with HAVING and matches batch SQL oracle" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("par-changelog", maximum: 4)
      session = Querious::Session.new(
        Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx, target_partitions: 4)
      )

      ch = Channel(Querious::StreamMessage).new(8)
      session.register_stream("orders", orders_schema, ch)

      ctx.spawn do
        ch.send(make_changelog_batch(orders_schema, pool, ["east", "west", "north", "south"], [10.0, 50.0, 5.0, 30.0]))
        ch.send(make_changelog_batch(orders_schema, pool, ["east", "north"], [25.0, 10.0]))
        ch.send(make_changelog_batch(orders_schema, pool, ["south"], [30.0], [Querious::ChangelogOp::Delete]))
        ch.send(Querious::EndOfStream.new)
      end

      sql = <<-SQL
        SELECT region, SUM(amount) AS total, AVG(amount) AS avg_amt
        FROM orders
        GROUP BY region
        HAVING SUM(amount) >= 20.0
        EMIT CHANGES
      SQL

      stream = session.execute_stream(session.sql(sql))
      mv = Querious::MaterializedView.new(stream.schema)
      mv.consume(stream)

      # east: 10+25=35 (avg=17.5) >= 20 -> IN
      # west: 50 (avg=50.0) >= 20 -> IN
      # north: 5+10=15 < 20 -> OUT
      # south: 30 then deleted -> retracted OUT!
      rows = mv.rows.sort_by { |r| r["region"].as(String) }
      rows.should eq([
        {"region" => "east", "total" => 35.0, "avg_amt" => 17.5},
        {"region" => "west", "total" => 50.0, "avg_amt" => 50.0},
      ])
    end
  end
end
