require "../spec_helper"

describe "QueryFlow Parallel Execution & PhysicalOptimizer" do
  sales_schema = Arrow::Schema.new([
    Arrow::Field.new("ts", Arrow::DataType.timestamp, nullable: false),
    Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
    Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
  ])

  it "validates streaming plans at plan time (rejects blocking Sort and unwindowed Agg on unbounded streams)" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      ch = Channel(QueryFlow::StreamMessage).new(4)
      session.register_stream("live", sales_schema, ch)

      expect_raises(QueryFlow::UnsupportedError, /blocking SortExec/) do
        session.create_physical_plan(session.sql("SELECT * FROM live ORDER BY ts"))
      end

      expect_raises(QueryFlow::UnsupportedError, /unwindowed HashAggregateExec/) do
        session.create_physical_plan(session.sql("SELECT region, SUM(amount) FROM live GROUP BY region"))
      end

      ch.close
    end
  end

  it "inserts RepartitionExec(Hash) and CoalescePartitionsExec automatically and runs 4-partition SQL GROUP BY" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("parallel-sql", maximum: 4)
      env = QueryFlow::RuntimeEnv.new(memory_pool: pool, execution_context: ctx, target_partitions: 4)
      session = QueryFlow::Session.new(env)

      # 4 batches x 2,500 rows = 10,000 rows across 10 regions
      batches = Array(Arrow::RecordBatch).new(4) do |b|
        n = 2_500
        ts = Arrow::Int64Array.from_values(Array(Int64).new(n) { |i| (b * n + i).to_i64 }, pool: pool, data_type: Arrow::DataType.timestamp)
        regs = Arrow::Utf8ViewArray.from_values(Array(String).new(n) { |i| "r#{i % 10}" }, pool: pool)
        amts = Arrow::Float64Array.from_values(Array(Float64).new(n) { |i| ((i % 10) + 1).to_f64 }, pool: pool)
        Arrow::RecordBatch.new(sales_schema, [ts, regs, amts] of Arrow::ColumnArray)
      end
      tbl = session.register_batches("sales", sales_schema, batches)

      # Without a SinglePartition consumer (no ORDER BY), 4-partition GROUP BY inserts Hash repartitioning.
      unsorted_sql = <<-SQL
        SELECT region, SUM(amount) AS total, AVG(amount) AS avg_amt, COUNT(*) AS cnt
        FROM sales
        GROUP BY region
      SQL
      unsorted_explained = session.create_physical_plan(session.sql(unsorted_sql)).explain
      unsorted_explained.should contain("HashAggregateExec: mode=Partial")
      unsorted_explained.should contain("HashAggregateExec: mode=Final")
      unsorted_explained.should contain("RepartitionExec: partitioning=Hash([region@0], 4)")

      # With ORDER BY (SinglePartition consumer) over a small bounded partial aggregate,
      # EnforceDistribution coalesces directly into a single Final HashAggregateExec.
      sql = <<-SQL
        SELECT region, SUM(amount) AS total, AVG(amount) AS avg_amt, COUNT(*) AS cnt
        FROM sales
        GROUP BY region
        ORDER BY total DESC
      SQL

      phys = session.create_physical_plan(session.sql(sql))
      explained = phys.explain
      explained.should contain("HashAggregateExec: mode=Partial")
      explained.should contain("HashAggregateExec: mode=Final")
      explained.should contain("CoalescePartitionsExec")
      explained.should_not contain("RepartitionExec: partitioning=Hash")

      out = session.collect(session.sql(sql))
      out.size.should eq(1)
      b = out[0]
      b.row_count.should eq(10)
      # r9 has 1,000 rows * 10.0 = 10,000.0 (avg=10.0); r0 has 1,000 rows * 1.0 = 1,000.0 (avg=1.0)
      b["region"].as(Arrow::Utf8ViewArray)[0].should eq("r9")
      b["total"].as(Arrow::Float64Array)[0].should eq(10_000.0)
      b["avg_amt"].as(Arrow::Float64Array)[0].should eq(10.0)
      b["cnt"].as(Arrow::Int64Array)[0].should eq(1_000_i64)
      b["region"].as(Arrow::Utf8ViewArray)[9].should eq("r0")
      b["total"].as(Arrow::Float64Array)[9].should eq(1_000.0)
      b["avg_amt"].as(Arrow::Float64Array)[9].should eq(1.0)

      out.each(&.release)
      tbl.release
    end
  end

  it "runs 4-partition parallel streaming TUMBLE window SQL with watermark broadcast and merging" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("parallel-tumble", maximum: 4)
      env = QueryFlow::RuntimeEnv.new(memory_pool: pool, execution_context: ctx, target_partitions: 4)
      session = QueryFlow::Session.new(env)

      ch = Channel(QueryFlow::StreamMessage).new(8)
      session.register_stream("events", sales_schema, ch)

      ctx.spawn do
        # Window [0, 10) and [10, 20) across 4 regions
        b1 = Arrow::RecordBatch.new(sales_schema, [
          Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64], pool: pool, data_type: Arrow::DataType.timestamp),
          Arrow::Utf8ViewArray.from_values(["east", "west", "north", "south", "east"], pool: pool),
          Arrow::Float64Array.from_values([10.0, 20.0, 30.0, 40.0, 15.0], pool: pool),
        ] of Arrow::ColumnArray)
        ch.send(b1)
        ch.send(QueryFlow::Watermark.new(10_i64))
        ch.send(QueryFlow::CheckpointBarrier.new(1_u64))

        b2 = Arrow::RecordBatch.new(sales_schema, [
          Arrow::Int64Array.from_values([12_i64, 15_i64], pool: pool, data_type: Arrow::DataType.timestamp),
          Arrow::Utf8ViewArray.from_values(["west", "north"], pool: pool),
          Arrow::Float64Array.from_values([50.0, 60.0], pool: pool),
        ] of Arrow::ColumnArray)
        ch.send(b2)
        ch.send(QueryFlow::Watermark.new(20_i64))
        ch.send(QueryFlow::EndOfStream.new)
      end

      sql = <<-SQL
        SELECT window_start, window_end, region, SUM(amount) AS rev
        FROM TUMBLE(TABLE events, DESCRIPTOR(ts), INTERVAL '10' NANOSECOND)
        GROUP BY window_start, window_end, region
      SQL

      rows = [] of {Int64, String, Float64}
      barriers = [] of UInt64
      watermarks = [] of Int64

      session.execute_stream(session.sql(sql)).each_message do |msg|
        case msg
        when Arrow::RecordBatch
          ws = msg["window_start"].as(Arrow::Int64Array)
          reg = msg["region"].as(Arrow::Utf8ViewArray)
          rev = msg["rev"].as(Arrow::Float64Array)
          msg.row_count.times { |i| rows << {ws[i].not_nil!, reg[i].not_nil!, rev[i].not_nil!} }
          msg.release
        when QueryFlow::CheckpointBarrier
          barriers << msg.epoch
        when QueryFlow::Watermark
          watermarks << msg.timestamp
        end
      end

      rows.sort_by! { |r| {r[0], r[1]} }
      rows.should eq([
        {0_i64, "east", 25.0},
        {0_i64, "north", 30.0},
        {0_i64, "south", 40.0},
        {0_i64, "west", 20.0},
        {10_i64, "north", 60.0},
        {10_i64, "west", 50.0},
      ])
      barriers.should eq([1_u64])
      watermarks.should contain(10_i64)
      watermarks.should contain(20_i64)
    end
  end

  it "eliminates redundant SortExec in EnforceSorting" do
    empty_src = QueryFlow::Physical::EmptyExec.new(sales_schema)
    col_ts = QueryFlow::PhysicalColumn.new("ts", 0, Arrow::DataType.timestamp, false)
    s1 = QueryFlow::Physical::SortExec.new(empty_src, [QueryFlow::Physical::PhysicalSortExpr.new(col_ts, asc: true)])
    s2 = QueryFlow::Physical::SortExec.new(s1, [QueryFlow::Physical::PhysicalSortExpr.new(col_ts, asc: true)])

    opt = QueryFlow::PhysicalOptimizer.default.optimize(s2, QueryFlow::PhysicalOptimizerConfig.new)
    opt.should be(s1)
  end

  it "scales effective_target_partitions adaptively under concurrent active queries and releases slots cleanly" do
    with_checked_pool do |pool|
      env = QueryFlow::RuntimeEnv.new(memory_pool: pool, target_partitions: 8)
      env.active_queries.should eq(0)
      env.effective_target_partitions(8).should eq(8)

      env.increment_active_queries.should eq(1)
      env.effective_target_partitions(8).should eq(8)

      env.increment_active_queries.should eq(2)
      env.effective_target_partitions(8).should eq(2)
      env.effective_target_partitions(16).should eq(4)

      env.increment_active_queries.should eq(3)
      env.effective_target_partitions(8).should eq(1)
      env.effective_target_partitions(16).should eq(2)

      env.increment_active_queries.should eq(4)
      env.effective_target_partitions(8).should eq(1)
      env.effective_target_partitions(16).should eq(1)

      4.times { env.decrement_active_queries }
      env.active_queries.should eq(0)

      # Verify execute_stream tracks and releases active_queries on completion
      sess = QueryFlow::Session.new(env, config: QueryFlow::SessionConfig.new(target_partitions: 4))
      b = Arrow::RecordBatch.new(sales_schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool, data_type: Arrow::DataType.timestamp),
        Arrow::Utf8ViewArray.from_values(["north", "south"], pool: pool),
        Arrow::Float64Array.from_values([10.0, 20.0], pool: pool),
      ] of Arrow::ColumnArray)
      begin
        sess.register_table("s", QueryFlow::MemoryTable.new(sales_schema, [b]))
        stream = sess.execute_stream(sess.sql("SELECT COUNT(*) FROM s").build)
        env.active_queries.should eq(1)
        res = stream.collect_batches
        res.each(&.release)
        env.active_queries.should eq(0)
      ensure
        b.release
      end
    end
  end

  it "avoids redundant Hash repartitioning for 1-partition bounded HashAggregateExec and handles colliding 1-key and 2-key UTF-8 groups" do
    with_checked_pool do |pool|
      env = QueryFlow::RuntimeEnv.new(memory_pool: pool, target_partitions: 8)
      sess = QueryFlow::Session.new(env, config: QueryFlow::SessionConfig.new(target_partitions: 8))

      schema = Arrow::Schema.new([
        Arrow::Field.new("op", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("sev", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("dur", Arrow::DataType.int64, nullable: false),
      ])

      # All 4 ops share the exact same 4-byte prefix ("GET ") and length (14) to
      # stress 2-way set-associative prefix+length caching in assign_single_utf8_groups
      # and assign_pair_utf8_groups.
      ops = ["GET /v1/orders", "GET /v1/search", "GET /v1/health", "GET /v1/status"]
      sevs = ["INFO", "WARN", "ERROR"]
      n = 1_200
      b = Arrow::RecordBatch.new(schema, [
        Arrow::Utf8ViewArray.from_values(Array(String).new(n) { |i| ops[i % ops.size] }, pool: pool),
        Arrow::Utf8ViewArray.from_values(Array(String).new(n) { |i| sevs[i % sevs.size] }, pool: pool),
        Arrow::Int64Array.from_values(Array(Int64).new(n) { |i| (i % 10 + 1).to_i64 }, pool: pool),
      ] of Arrow::ColumnArray)
      begin
        # Single-batch MemoryTable has 1 partition even with target_partitions=8
        sess.register_table("logs", QueryFlow::MemoryTable.new(schema, [b]))

        sql1 = "SELECT op, COUNT(*) AS cnt, SUM(dur) AS total FROM logs GROUP BY op ORDER BY op"
        phys1 = sess.create_physical_plan(sess.sql(sql1).build)
        phys1.explain.should_not contain("RepartitionExec")
        out1 = sess.collect(sess.sql(sql1).build)
        begin
          out1.size.should eq(1)
          out1[0].row_count.should eq(4)
          out1[0]["op"].as(Arrow::Utf8ViewArray).to_a.should eq(ops.sort)
          out1[0]["cnt"].as(Arrow::Int64Array).to_a.should eq([300_i64, 300_i64, 300_i64, 300_i64])
        ensure
          out1.each(&.release)
        end

        sql2 = "SELECT op, sev, COUNT(*) AS cnt FROM logs GROUP BY op, sev ORDER BY op, sev"
        phys2 = sess.create_physical_plan(sess.sql(sql2).build)
        phys2.explain.should_not contain("RepartitionExec")
        out2 = sess.collect(sess.sql(sql2).build)
        begin
          out2.size.should eq(1)
          out2[0].row_count.should eq(12)
          out2[0]["cnt"].as(Arrow::Int64Array).to_a.all? { |c| c == 100_i64 }.should be_true
        ensure
          out2.each(&.release)
        end

        # Verify execute_sql_stream hits cached LogicalPlan and reflects fresh data after re-registration
        2.times do
          out_cached = sess.execute_sql_stream(sql1).collect_batches
          begin
            out_cached[0]["cnt"].as(Arrow::Int64Array).to_a.should eq([300_i64, 300_i64, 300_i64, 300_i64])
          ensure
            out_cached.each(&.release)
          end
        end
        b2 = Arrow::RecordBatch.new(schema, [
          Arrow::Utf8ViewArray.from_values([ops[0]], pool: pool),
          Arrow::Utf8ViewArray.from_values([sevs[0]], pool: pool),
          Arrow::Int64Array.from_values([42_i64], pool: pool),
        ] of Arrow::ColumnArray)
        begin
          sess.register_table("logs", QueryFlow::MemoryTable.new(schema, [b2]))
          out_re = sess.execute_sql_stream(sql1).collect_batches
          begin
            out_re[0].row_count.should eq(1)
            out_re[0]["cnt"].as(Arrow::Int64Array)[0].should eq(1_i64)
            out_re[0]["total"].as(Arrow::Int64Array)[0].should eq(42_i64)
          ensure
            out_re.each(&.release)
          end
        ensure
          b2.release
        end
      ensure
        b.release
      end
    end
  end
end
