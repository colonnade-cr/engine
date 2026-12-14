require "../spec_helper"

describe "Querious SQL Frontend, Catalogs & Vectorized UDFs" do
  sales_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp, nullable: false),
    Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: true),
    Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: true),
    Querious::Columnar::Field.new("qty", Querious::Columnar::DataType.int64, nullable: false),
  ])

  it "respects SQL dialect differences and reports line:col parse errors" do
    # AnsiDialect rejects Postgres `::` cast syntax
    expect_raises(Querious::SQL::ParseError, /1:9/) do
      Querious::SQL::Parser.parse("SELECT x::INT FROM t", Querious::SQL::AnsiDialect.new)
    end

    # PostgresDialect and StreamingDialect accept `::` cast syntax
    stmt = Querious::SQL::Parser.parse("SELECT x::FLOAT64 FROM t", Querious::SQL::PostgresDialect.new)
    stmt.should be_a(Querious::SQL::QueryStatement)
  end

  it "executes full analytical SQL with WHERE, GROUP BY, HAVING, CASE, IS NOT NULL, ORDER BY, LIMIT" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      batch = Querious::Columnar::RecordBatch.new(sales_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64], pool: pool, data_type: Querious::Columnar::DataType.timestamp),
        Querious::Columnar::Utf8ViewArray.from_nullable(["east", "west", "east", "north", nil], pool: pool),
        Querious::Columnar::Float64Array.from_nullable([10.0, 100.0, 40.0, 20.0, 500.0], pool: pool),
        Querious::Columnar::Int64Array.from_values([2_i64, 1_i64, 3_i64, 1_i64, 1_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      tbl = session.register_batches("sales", sales_schema, [batch])

      sql = <<-SQL
        -- Revenue summary by region
        SELECT
          region,
          SUM(amount * qty) AS revenue,
          COUNT(*) AS orders,
          CASE WHEN SUM(amount * qty) >= 120.0 THEN 'high' ELSE 'normal' END AS tier
        FROM sales
        WHERE region IS NOT NULL AND amount IS NOT NULL
        GROUP BY region
        HAVING SUM(amount * qty) >= 50.0
        ORDER BY revenue DESC
        LIMIT 2
      SQL

      out = session.collect(session.sql(sql))
      out.size.should eq(1)
      b = out[0]

      # east: 10*2 + 40*3 = 140.0 ('high'), west: 100*1 = 100.0 ('normal'), north: 20.0 (excluded by HAVING)
      b["region"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["east", "west"])
      b["revenue"].as(Querious::Columnar::Float64Array).to_a.should eq([140.0, 100.0])
      b["orders"].as(Querious::Columnar::Int64Array).to_a.should eq([2_i64, 1_i64])
      b["tier"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["high", "normal"])

      out.each(&.release)
      tbl.release
    end
  end

  it "supports CTEs, multi-schema catalogs, JOINs, vectorized ScalarUDFs, and EXPLAIN VERBOSE" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      session.register_schema("analytics")

      users_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])
      orders_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("user_id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("total", Querious::Columnar::DataType.float64, nullable: false),
      ])

      u_batch = Querious::Columnar::RecordBatch.new(users_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["alice", "bob"], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      o_batch = Querious::Columnar::RecordBatch.new(orders_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 1_i64, 2_i64], pool: pool),
        Querious::Columnar::Float64Array.from_values([25.0, 75.0, 50.0], pool: pool),
      ] of Querious::Columnar::ColumnArray)

      u_tbl = session.register_batches("analytics.users", users_schema, [u_batch])
      o_tbl = session.register_batches("analytics.orders", orders_schema, [o_batch])

      # Register a vectorized block ScalarUDF
      session.register_udf("apply_tax", returns: Querious::Columnar::DataType.float64) do |args, mem_pool|
        Querious::Columnar::Kernels.mul_scalar(args[0].as(Querious::Columnar::Float64Array), 1.1, mem_pool)
      end

      query = <<-SQL
        WITH user_totals AS (
          SELECT u.name, SUM(o.total) AS subtotal
          FROM analytics.orders o
          JOIN analytics.users u ON o.user_id = u.id
          GROUP BY u.name
        )
        SELECT name, apply_tax(subtotal) AS taxed
        FROM user_totals
        ORDER BY taxed DESC
      SQL

      out = session.collect(session.sql(query))
      out[0]["name"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["alice", "bob"])
      taxed = out[0]["taxed"].as(Querious::Columnar::Float64Array).to_a
      taxed[0].not_nil!.should be_close(110.0, 1e-9)
      taxed[1].not_nil!.should be_close(55.0, 1e-9)
      out.each(&.release)

      # Verify EXPLAIN VERBOSE executes cleanly and returns logical, optimized, and physical plans
      exp = session.collect(session.sql("EXPLAIN VERBOSE #{query}"))
      plan_types = exp[0]["plan_type"].as(Querious::Columnar::Utf8ViewArray).to_a
      plan_types.should eq(["logical_plan", "optimized_logical_plan", "physical_plan"])
      exp[0]["plan"].as(Querious::Columnar::Utf8ViewArray)[2].not_nil!.should contain("HashJoinExec")
      exp.each(&.release)

      u_tbl.release
      o_tbl.release
    end
  end

  it "executes streaming SQL TUMBLE window TVF over an unbounded ChannelTable" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("sql-tumble-spec", maximum: 2)
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

      ch = Channel(Querious::StreamMessage).new(8)
      session.register_stream("events", sales_schema, ch)

      ctx.spawn do
        b1 = Querious::Columnar::RecordBatch.new(sales_schema, [
          Querious::Columnar::Int64Array.from_values([2_i64, 8_i64, 15_i64], pool: pool, data_type: Querious::Columnar::DataType.timestamp),
          Querious::Columnar::Utf8ViewArray.from_nullable(["east", "east", "west"], pool: pool),
          Querious::Columnar::Float64Array.from_nullable([10.0, 20.0, 50.0], pool: pool),
          Querious::Columnar::Int64Array.from_values([1_i64, 1_i64, 1_i64], pool: pool),
        ] of Querious::Columnar::ColumnArray)
        ch.send(b1)
        ch.send(Querious::Watermark.new(10_i64))
        ch.send(Querious::Watermark.new(20_i64))
        ch.send(Querious::EndOfStream.new)
      end

      sql = <<-SQL
        SELECT window_start, window_end, region, SUM(amount) AS rev, COUNT(*) AS cnt
        FROM TUMBLE(TABLE events, DESCRIPTOR(ts), INTERVAL '10' NANOSECOND)
        GROUP BY window_start, window_end, region
      SQL

      results = [] of {Int64, Int64, String?, Float64?, Int64?}
      session.execute_stream(session.sql(sql)).each_batch do |b|
        ws = b["window_start"].as(Querious::Columnar::Int64Array)
        we = b["window_end"].as(Querious::Columnar::Int64Array)
        reg = b["region"].as(Querious::Columnar::Utf8ViewArray)
        rev = b["rev"].as(Querious::Columnar::Float64Array)
        cnt = b["cnt"].as(Querious::Columnar::Int64Array)
        b.row_count.times { |i| results << {ws[i].not_nil!, we[i].not_nil!, reg[i], rev[i], cnt[i]} }
        b.release
      end

      results.should eq([
        {0_i64, 10_i64, "east", 30.0, 2_i64},
        {10_i64, 20_i64, "west", 50.0, 1_i64},
      ])
    end
  end

  it "compiles streaming SQL BETWEEN interval JOIN into SymmetricHashJoinExec with IntervalBound" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("sql-iv-join", maximum: 2)
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

      clicks_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("click_ts", Querious::Columnar::DataType.timestamp, nullable: false),
        Querious::Columnar::Field.new("ad_id", Querious::Columnar::DataType.int64, nullable: false),
      ])
      imps_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("imp_ts", Querious::Columnar::DataType.timestamp, nullable: false),
        Querious::Columnar::Field.new("ad_id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("campaign", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])

      c_ch = Channel(Querious::StreamMessage).new(4)
      i_ch = Channel(Querious::StreamMessage).new(4)
      session.register_stream("clicks", clicks_schema, c_ch)
      session.register_stream("impressions", imps_schema, i_ch)

      ctx.spawn do
        c_ch.send(Querious::Columnar::RecordBatch.new(clicks_schema, [
          Querious::Columnar::Int64Array.from_values([15_i64, 40_i64], pool: pool, data_type: Querious::Columnar::DataType.timestamp),
          Querious::Columnar::Int64Array.from_values([1_i64, 1_i64], pool: pool),
        ] of Querious::Columnar::ColumnArray))
        c_ch.send(Querious::EndOfStream.new)
      end

      ctx.spawn do
        i_ch.send(Querious::Columnar::RecordBatch.new(imps_schema, [
          Querious::Columnar::Int64Array.from_values([10_i64], pool: pool, data_type: Querious::Columnar::DataType.timestamp),
          Querious::Columnar::Int64Array.from_values([1_i64], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(["launch"], pool: pool),
        ] of Querious::Columnar::ColumnArray))
        i_ch.send(Querious::EndOfStream.new)
      end

      sql = <<-SQL
        SELECT c.click_ts, i.campaign
        FROM clicks c
        JOIN impressions i
          ON c.ad_id = i.ad_id
         AND c.click_ts BETWEEN i.imp_ts AND i.imp_ts + INTERVAL '10' NANOSECOND
      SQL

      plan = session.sql(sql)
      session.create_physical_plan(plan).explain.should contain("SymmetricHashJoinExec")

      matched_ts = [] of Int64
      session.execute_stream(plan).each_batch do |b|
        matched_ts.concat(b["click_ts"].as(Querious::Columnar::Int64Array).to_a.compact)
        b.release
      end
      matched_ts.should eq([15_i64])
    end
  end

  it "supports PERCENTILE, MEDIAN, and COALESCE in SQL queries (including empty tables)" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("v", Querious::Columnar::DataType.int64, nullable: false),
      ])
      batch = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_values([10_i64, 20_i64, 30_i64, 40_i64, 50_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      session.register_batches("nums", schema, [batch])

      out = session.collect(session.sql("SELECT MEDIAN(v) AS p50, PERCENTILE(v, 0.95) AS p95 FROM nums"))
      begin
        out.size.should eq(1)
        out[0]["p50"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(30.0, 0.01)
        out[0]["p95"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(48.0, 0.01)
      ensure
        out.each(&.release)
      end

      out_empty = session.collect(session.sql("SELECT COALESCE(PERCENTILE(v, 0.95), 0.0) AS p95 FROM nums WHERE v > 1000"))
      begin
        out_empty.size.should eq(1)
        out_empty[0]["p95"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(0.0, 0.001)
      ensure
        out_empty.each(&.release)
      end
      batch.release
    end
  end

  it "supports positional GROUP BY 1, 2, SELECT alias GROUP BY, and positional ORDER BY" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("http_request_method", Querious::Columnar::DataType.utf8_view, nullable: true),
        Querious::Columnar::Field.new("http_method", Querious::Columnar::DataType.utf8_view, nullable: true),
        Querious::Columnar::Field.new("http_route", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("duration_ns", Querious::Columnar::DataType.int64, nullable: false),
      ])
      batch = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Utf8ViewArray.from_nullable(["GET", nil, "POST", "GET"], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["GET", "GET", "POST", "GET"], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["/orders", "/orders", "/checkout", "/orders"], pool: pool),
        Querious::Columnar::Int64Array.from_values([100_000_000_i64, 200_000_000_i64, 500_000_000_i64, 300_000_000_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      session.register_batches("spans", schema, [batch])

      # Positional GROUP BY 1, 2 with COALESCE expression + ORDER BY alias
      sql1 = <<-SQL
        SELECT
          COALESCE(http_request_method, http_method, '') AS method,
          http_route AS route,
          COUNT(*) AS requests,
          SUM(CAST(duration_ns AS DOUBLE)) AS total_ns
        FROM spans
        GROUP BY 1, 2
        ORDER BY total_ns DESC
      SQL
      out1 = session.collect(session.sql(sql1))
      begin
        out1.size.should eq(1)
        out1[0].row_count.should eq(2)
        out1[0]["method"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("GET")
        out1[0]["route"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("/orders")
        out1[0]["requests"].as(Querious::Columnar::Int64Array)[0].should eq(3_i64)
        out1[0]["method"].as(Querious::Columnar::Utf8ViewArray)[1].should eq("POST")
        out1[0]["route"].as(Querious::Columnar::Utf8ViewArray)[1].should eq("/checkout")
        out1[0]["requests"].as(Querious::Columnar::Int64Array)[1].should eq(1_i64)
      ensure
        out1.each(&.release)
      end

      # SELECT alias GROUP BY + positional ORDER BY 2 DESC
      sql2 = <<-SQL
        SELECT
          CASE WHEN duration_ns >= 300000000 THEN 'slow' ELSE 'fast' END AS bucket,
          COUNT(*) AS cnt
        FROM spans
        GROUP BY bucket
        ORDER BY 1 ASC
      SQL
      out2 = session.collect(session.sql(sql2))
      begin
        out2.size.should eq(1)
        out2[0].row_count.should eq(2)
        out2[0]["bucket"].as(Querious::Columnar::Utf8ViewArray)[0].should eq("fast")
        out2[0]["cnt"].as(Querious::Columnar::Int64Array)[0].should eq(2_i64)
        out2[0]["bucket"].as(Querious::Columnar::Utf8ViewArray)[1].should eq("slow")
        out2[0]["cnt"].as(Querious::Columnar::Int64Array)[1].should eq(2_i64)
      ensure
        out2.each(&.release)
      end

      batch.release
    end
  end
end
