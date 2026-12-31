require "../spec_helper"

describe "QueryFlow SQL Frontend, Catalogs & Vectorized UDFs" do
  sales_schema = Arrow::Schema.new([
    Arrow::Field.new("ts", Arrow::DataType.timestamp, nullable: false),
    Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: true),
    Arrow::Field.new("amount", Arrow::DataType.float64, nullable: true),
    Arrow::Field.new("qty", Arrow::DataType.int64, nullable: false),
  ])

  it "respects SQL dialect differences and reports line:col parse errors" do
    # AnsiDialect rejects Postgres `::` cast syntax
    expect_raises(SqlParser::ParseError, /1:9/) do
      SqlParser::Parser.parse("SELECT x::INT FROM t", SqlParser::AnsiDialect.new)
    end

    # PostgresDialect and StreamingDialect accept `::` cast syntax
    stmt = SqlParser::Parser.parse("SELECT x::FLOAT64 FROM t", SqlParser::PostgresDialect.new)
    stmt.should be_a(SqlParser::QueryStatement)
  end

  it "executes full analytical SQL with WHERE, GROUP BY, HAVING, CASE, IS NOT NULL, ORDER BY, LIMIT" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      batch = Arrow::RecordBatch.new(sales_schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 5_i64], pool: pool, data_type: Arrow::DataType.timestamp),
        Arrow::Utf8ViewArray.from_nullable(["east", "west", "east", "north", nil], pool: pool),
        Arrow::Float64Array.from_nullable([10.0, 100.0, 40.0, 20.0, 500.0], pool: pool),
        Arrow::Int64Array.from_values([2_i64, 1_i64, 3_i64, 1_i64, 1_i64], pool: pool),
      ] of Arrow::ColumnArray)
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
      b["region"].as(Arrow::Utf8ViewArray).to_a.should eq(["east", "west"])
      b["revenue"].as(Arrow::Float64Array).to_a.should eq([140.0, 100.0])
      b["orders"].as(Arrow::Int64Array).to_a.should eq([2_i64, 1_i64])
      b["tier"].as(Arrow::Utf8ViewArray).to_a.should eq(["high", "normal"])

      out.each(&.release)
      tbl.release
    end
  end

  it "supports CTEs, multi-schema catalogs, JOINs, vectorized ScalarUDFs, and EXPLAIN VERBOSE" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      session.register_schema("analytics")

      users_schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: false),
      ])
      orders_schema = Arrow::Schema.new([
        Arrow::Field.new("user_id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("total", Arrow::DataType.float64, nullable: false),
      ])

      u_batch = Arrow::RecordBatch.new(users_schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["alice", "bob"], pool: pool),
      ] of Arrow::ColumnArray)
      o_batch = Arrow::RecordBatch.new(orders_schema, [
        Arrow::Int64Array.from_values([1_i64, 1_i64, 2_i64], pool: pool),
        Arrow::Float64Array.from_values([25.0, 75.0, 50.0], pool: pool),
      ] of Arrow::ColumnArray)

      u_tbl = session.register_batches("analytics.users", users_schema, [u_batch])
      o_tbl = session.register_batches("analytics.orders", orders_schema, [o_batch])

      # Register a vectorized block ScalarUDF
      session.register_udf("apply_tax", returns: Arrow::DataType.float64) do |args, mem_pool|
        Arrow::Kernels.mul_scalar(args[0].as(Arrow::Float64Array), 1.1, mem_pool)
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
      out[0]["name"].as(Arrow::Utf8ViewArray).to_a.should eq(["alice", "bob"])
      taxed = out[0]["taxed"].as(Arrow::Float64Array).to_a
      taxed[0].not_nil!.should be_close(110.0, 1e-9)
      taxed[1].not_nil!.should be_close(55.0, 1e-9)
      out.each(&.release)

      # Verify EXPLAIN VERBOSE executes cleanly and returns logical, optimized, and physical plans
      exp = session.collect(session.sql("EXPLAIN VERBOSE #{query}"))
      plan_types = exp[0]["plan_type"].as(Arrow::Utf8ViewArray).to_a
      plan_types.should eq(["logical_plan", "optimized_logical_plan", "physical_plan"])
      exp[0]["plan"].as(Arrow::Utf8ViewArray)[2].not_nil!.should contain("HashJoinExec")
      exp.each(&.release)

      u_tbl.release
      o_tbl.release
    end
  end

  it "executes streaming SQL TUMBLE window TVF over an unbounded ChannelTable" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("sql-tumble-spec", maximum: 2)
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

      ch = Channel(QueryFlow::StreamMessage).new(8)
      session.register_stream("events", sales_schema, ch)

      ctx.spawn do
        b1 = Arrow::RecordBatch.new(sales_schema, [
          Arrow::Int64Array.from_values([2_i64, 8_i64, 15_i64], pool: pool, data_type: Arrow::DataType.timestamp),
          Arrow::Utf8ViewArray.from_nullable(["east", "east", "west"], pool: pool),
          Arrow::Float64Array.from_nullable([10.0, 20.0, 50.0], pool: pool),
          Arrow::Int64Array.from_values([1_i64, 1_i64, 1_i64], pool: pool),
        ] of Arrow::ColumnArray)
        ch.send(b1)
        ch.send(QueryFlow::Watermark.new(10_i64))
        ch.send(QueryFlow::Watermark.new(20_i64))
        ch.send(QueryFlow::EndOfStream.new)
      end

      sql = <<-SQL
        SELECT window_start, window_end, region, SUM(amount) AS rev, COUNT(*) AS cnt
        FROM TUMBLE(TABLE events, DESCRIPTOR(ts), INTERVAL '10' NANOSECOND)
        GROUP BY window_start, window_end, region
      SQL

      results = [] of {Int64, Int64, String?, Float64?, Int64?}
      session.execute_stream(session.sql(sql)).each_batch do |b|
        ws = b["window_start"].as(Arrow::Int64Array)
        we = b["window_end"].as(Arrow::Int64Array)
        reg = b["region"].as(Arrow::Utf8ViewArray)
        rev = b["rev"].as(Arrow::Float64Array)
        cnt = b["cnt"].as(Arrow::Int64Array)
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
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

      clicks_schema = Arrow::Schema.new([
        Arrow::Field.new("click_ts", Arrow::DataType.timestamp, nullable: false),
        Arrow::Field.new("ad_id", Arrow::DataType.int64, nullable: false),
      ])
      imps_schema = Arrow::Schema.new([
        Arrow::Field.new("imp_ts", Arrow::DataType.timestamp, nullable: false),
        Arrow::Field.new("ad_id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("campaign", Arrow::DataType.utf8_view, nullable: false),
      ])

      c_ch = Channel(QueryFlow::StreamMessage).new(4)
      i_ch = Channel(QueryFlow::StreamMessage).new(4)
      session.register_stream("clicks", clicks_schema, c_ch)
      session.register_stream("impressions", imps_schema, i_ch)

      ctx.spawn do
        c_ch.send(Arrow::RecordBatch.new(clicks_schema, [
          Arrow::Int64Array.from_values([15_i64, 40_i64], pool: pool, data_type: Arrow::DataType.timestamp),
          Arrow::Int64Array.from_values([1_i64, 1_i64], pool: pool),
        ] of Arrow::ColumnArray))
        c_ch.send(QueryFlow::EndOfStream.new)
      end

      ctx.spawn do
        i_ch.send(Arrow::RecordBatch.new(imps_schema, [
          Arrow::Int64Array.from_values([10_i64], pool: pool, data_type: Arrow::DataType.timestamp),
          Arrow::Int64Array.from_values([1_i64], pool: pool),
          Arrow::Utf8ViewArray.from_values(["launch"], pool: pool),
        ] of Arrow::ColumnArray))
        i_ch.send(QueryFlow::EndOfStream.new)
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
        matched_ts.concat(b["click_ts"].as(Arrow::Int64Array).to_a.compact)
        b.release
      end
      matched_ts.should eq([15_i64])
    end
  end

  it "supports PERCENTILE, MEDIAN, and COALESCE in SQL queries (including empty tables)" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      schema = Arrow::Schema.new([
        Arrow::Field.new("v", Arrow::DataType.int64, nullable: false),
      ])
      batch = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64, 40_i64, 50_i64], pool: pool),
      ] of Arrow::ColumnArray)
      session.register_batches("nums", schema, [batch])

      out = session.collect(session.sql("SELECT MEDIAN(v) AS p50, PERCENTILE(v, 0.95) AS p95 FROM nums"))
      begin
        out.size.should eq(1)
        out[0]["p50"].as(Arrow::Float64Array)[0].not_nil!.should be_close(30.0, 0.01)
        out[0]["p95"].as(Arrow::Float64Array)[0].not_nil!.should be_close(48.0, 0.01)
      ensure
        out.each(&.release)
      end

      out_empty = session.collect(session.sql("SELECT COALESCE(PERCENTILE(v, 0.95), 0.0) AS p95 FROM nums WHERE v > 1000"))
      begin
        out_empty.size.should eq(1)
        out_empty[0]["p95"].as(Arrow::Float64Array)[0].not_nil!.should be_close(0.0, 0.001)
      ensure
        out_empty.each(&.release)
      end
      batch.release
    end
  end

  it "supports positional GROUP BY 1, 2, SELECT alias GROUP BY, and positional ORDER BY" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      schema = Arrow::Schema.new([
        Arrow::Field.new("http_request_method", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("http_method", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("http_route", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("duration_ns", Arrow::DataType.int64, nullable: false),
      ])
      batch = Arrow::RecordBatch.new(schema, [
        Arrow::Utf8ViewArray.from_nullable(["GET", nil, "POST", "GET"], pool: pool),
        Arrow::Utf8ViewArray.from_values(["GET", "GET", "POST", "GET"], pool: pool),
        Arrow::Utf8ViewArray.from_values(["/orders", "/orders", "/checkout", "/orders"], pool: pool),
        Arrow::Int64Array.from_values([100_000_000_i64, 200_000_000_i64, 500_000_000_i64, 300_000_000_i64], pool: pool),
      ] of Arrow::ColumnArray)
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
        out1[0]["method"].as(Arrow::Utf8ViewArray)[0].should eq("GET")
        out1[0]["route"].as(Arrow::Utf8ViewArray)[0].should eq("/orders")
        out1[0]["requests"].as(Arrow::Int64Array)[0].should eq(3_i64)
        out1[0]["method"].as(Arrow::Utf8ViewArray)[1].should eq("POST")
        out1[0]["route"].as(Arrow::Utf8ViewArray)[1].should eq("/checkout")
        out1[0]["requests"].as(Arrow::Int64Array)[1].should eq(1_i64)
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
        out2[0]["bucket"].as(Arrow::Utf8ViewArray)[0].should eq("fast")
        out2[0]["cnt"].as(Arrow::Int64Array)[0].should eq(2_i64)
        out2[0]["bucket"].as(Arrow::Utf8ViewArray)[1].should eq("slow")
        out2[0]["cnt"].as(Arrow::Int64Array)[1].should eq(2_i64)
      ensure
        out2.each(&.release)
      end

      batch.release
    end
  end
end
