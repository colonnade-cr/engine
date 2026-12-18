require "../spec_helper"

describe "SQL Completeness & Aggregates" do
  it "executes SELECT without FROM and CAST from utf8 to int, bigint, float, double, boolean, timestamp" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

      # Pure literal SELECT without FROM
      batches = session.collect(session.sql(<<-SQL))
        SELECT
          1 + 2 AS sum_val,
          CAST('42' AS INT) AS c_int,
          CAST('9876543210' AS BIGINT) AS c_bigint,
          CAST('3.5' AS FLOAT) AS c_float,
          CAST('2.71828' AS DOUBLE) AS c_double,
          CAST('true' AS BOOLEAN) AS c_bool,
          CAST('2025-01-15T12:30:00Z' AS TIMESTAMP) AS c_ts
      SQL
      begin
        batches.size.should eq(1)
        b = batches[0]
        b.row_count.should eq(1)
        b["sum_val"].as(Querious::Columnar::Int64Array)[0].should eq(3_i64)
        b["c_int"].as(Querious::Columnar::Int32Array)[0].should eq(42_i32)
        b["c_bigint"].as(Querious::Columnar::Int64Array)[0].should eq(9_876_543_210_i64)
        b["c_float"].as(Querious::Columnar::Float32Array)[0].should eq(3.5_f32)
        b["c_double"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(2.71828, 1e-6)
        b["c_bool"].as(Querious::Columnar::BooleanArray)[0].should eq(true)
        b["c_ts"].as(Querious::Columnar::Int64Array)[0].should eq(Time.utc(2025, 1, 15, 12, 30, 0).to_unix_ns.to_i64)
      ensure
        batches.each(&.release)
      end

      # Column-level CAST(utf8 AS ...)
      s_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("s_int", Querious::Columnar::DataType.utf8_view, nullable: true),
        Querious::Columnar::Field.new("s_flt", Querious::Columnar::DataType.utf8_view, nullable: true),
        Querious::Columnar::Field.new("s_bool", Querious::Columnar::DataType.utf8_view, nullable: true),
        Querious::Columnar::Field.new("s_ts", Querious::Columnar::DataType.utf8_view, nullable: true),
      ])
      sb = Querious::Columnar::RecordBatch.new(s_schema, [
        Querious::Columnar::Utf8ViewArray.from_nullable(["10", "-20", nil], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_nullable(["1.25", "2.5", nil], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_nullable(["true", "false", nil], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_nullable(["2025-06-01 00:00:00", "2025-06-02T00:00:00Z", nil], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      tbl = session.register_batches("raw_strings", s_schema, [sb])
      begin
        res = session.collect(session.sql(<<-SQL))
          SELECT
            CAST(s_int AS BIGINT) AS i,
            CAST(s_flt AS DOUBLE) AS f,
            CAST(s_bool AS BOOLEAN) AS b,
            CAST(s_ts AS TIMESTAMP) AS t
          FROM raw_strings
        SQL
        begin
          r = res[0]
          r["i"].as(Querious::Columnar::Int64Array).to_a.should eq([10_i64, -20_i64, nil])
          r["f"].as(Querious::Columnar::Float64Array).to_a.should eq([1.25, 2.5, nil])
          r["b"].as(Querious::Columnar::BooleanArray).to_a.should eq([true, false, nil])
          r["t"].as(Querious::Columnar::Int64Array)[0].should eq(Time.utc(2025, 6, 1, 0, 0, 0).to_unix_ns.to_i64)
          r["t"].as(Querious::Columnar::Int64Array)[1].should eq(Time.utc(2025, 6, 2, 0, 0, 0).to_unix_ns.to_i64)
          r["t"].null?(2).should be_true
        ensure
          res.each(&.release)
        end
      ensure
        tbl.release
      end
    end
  end

  it "supports SELECT DISTINCT, COUNT(DISTINCT), APPROX_COUNT_DISTINCT, and APPROX_PERCENTILE in single and parallel partial+final mode" do
    with_checked_pool do |pool|
      env = Querious::RuntimeEnv.new(memory_pool: pool, target_partitions: 2)
      session = Querious::Session.new(env)

      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("grp", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("uid", Querious::Columnar::DataType.int64, nullable: true),
        Querious::Columnar::Field.new("lat", Querious::Columnar::DataType.float64, nullable: false),
      ])

      # Two batches so target_partitions=2 triggers Partial -> Repartition -> Final!
      b1 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Utf8ViewArray.from_values(Array(String).new(100, "a") + Array(String).new(50, "b"), pool: pool),
        Querious::Columnar::Int64Array.from_nullable(Array(Int64?).new(100) { |i| (i % 40).to_i64 } + Array(Int64?).new(50) { |i| (i % 10).to_i64 }, pool: pool),
        Querious::Columnar::Float64Array.from_values(Array(Float64).new(100) { |i| (i + 1).to_f64 } + Array(Float64).new(50) { |i| (i * 2).to_f64 }, pool: pool),
      ] of Querious::Columnar::ColumnArray)
      b2 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Utf8ViewArray.from_values(Array(String).new(100, "a") + Array(String).new(50, "b"), pool: pool),
        Querious::Columnar::Int64Array.from_nullable(Array(Int64?).new(100) { |i| ((i % 40) + 20).to_i64 } + Array(Int64?).new(50) { |i| (i % 10).to_i64 }, pool: pool),
        Querious::Columnar::Float64Array.from_values(Array(Float64).new(100) { |i| (i + 101).to_f64 } + Array(Float64).new(50) { |i| (i * 2 + 1).to_f64 }, pool: pool),
      ] of Querious::Columnar::ColumnArray)

      tbl = session.register_batches("events", schema, [b1, b2])
      begin
        # Verify SELECT DISTINCT
        dist_out = session.collect(session.sql("SELECT DISTINCT grp FROM events ORDER BY grp ASC"))
        begin
          dist_out[0]["grp"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["a", "b"])
        ensure
          dist_out.each(&.release)
        end

        # Verify Partial -> Final merge for COUNT(DISTINCT), APPROX_COUNT_DISTINCT, APPROX_PERCENTILE, STDDEV, VARIANCE
        q = <<-SQL
          SELECT
            grp,
            COUNT(DISTINCT uid) AS exact_d,
            APPROX_COUNT_DISTINCT(uid) AS approx_d,
            APPROX_PERCENTILE(lat, 0.5) AS p50,
            APPROX_PERCENTILE(lat, 0.95) AS p95,
            STDDEV_POP(lat) AS sd_pop,
            STDDEV_SAMP(lat) AS sd_samp,
            VAR_POP(lat) AS v_pop,
            VARIANCE(lat) AS v_samp
          FROM events
          GROUP BY grp
          ORDER BY grp ASC
        SQL
        phys = session.create_physical_plan(session.sql(q))
        phys.explain.should contain("mode=Partial")
        phys.explain.should contain("mode=Final")

        res = session.collect(session.sql(q))
        begin
          r = res[0]
          r["grp"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["a", "b"])
          # Group "a" has uids 0..39 and 20..59 -> 60 distinct; "b" has 0..9 -> 10 distinct
          r["exact_d"].as(Querious::Columnar::Int64Array).to_a.should eq([60_i64, 10_i64])
          # HyperLogLog estimate should be close to 60 and 10
          r["approx_d"].as(Querious::Columnar::Int64Array)[0].not_nil!.should be_close(60_i64, 5_i64)
          r["approx_d"].as(Querious::Columnar::Int64Array)[1].not_nil!.should be_close(10_i64, 2_i64)
          # Group "a" lat is 1..200 -> p50 ~ 100.5, p95 ~ 190.5
          r["p50"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(100.5, 3.0)
          r["p95"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(190.5, 3.0)
          # Population variance of 1..200 is (200^2 - 1) / 12 = 3333.25
          r["v_pop"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(3333.25, 0.5)
          r["sd_pop"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(Math.sqrt(3333.25), 0.1)
          r["v_samp"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(3333.25 * 200.0 / 199.0, 0.5)
          r["sd_samp"].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(Math.sqrt(3333.25 * 200.0 / 199.0), 0.1)
        ensure
          res.each(&.release)
        end
      ensure
        tbl.release
      end
    end
  end

  it "executes UNION, UNION ALL, INTERSECT, EXCEPT set operations" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("v", Querious::Columnar::DataType.int64, nullable: false),
      ])
      t1 = session.register_batches("t1", schema, [
        Querious::Columnar::RecordBatch.new(schema, [Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 2_i64, 3_i64], pool: pool)] of Querious::Columnar::ColumnArray),
      ])
      t2 = session.register_batches("t2", schema, [
        Querious::Columnar::RecordBatch.new(schema, [Querious::Columnar::Int64Array.from_values([2_i64, 3_i64, 4_i64], pool: pool)] of Querious::Columnar::ColumnArray),
      ])

      begin
        u = session.collect(session.sql("SELECT v FROM t1 UNION SELECT v FROM t2 ORDER BY v ASC"))
        begin
          u[0]["v"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64, 4_i64])
        ensure
          u.each(&.release)
        end

        ua = session.collect(session.sql("SELECT v FROM t1 UNION ALL SELECT v FROM t2 ORDER BY v ASC"))
        begin
          ua[0]["v"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64, 2_i64, 2_i64, 3_i64, 3_i64, 4_i64])
        ensure
          ua.each(&.release)
        end

        inter = session.collect(session.sql("SELECT v FROM t1 INTERSECT SELECT v FROM t2 ORDER BY v ASC"))
        begin
          inter[0]["v"].as(Querious::Columnar::Int64Array).to_a.should eq([2_i64, 3_i64])
        ensure
          inter.each(&.release)
        end

        exc = session.collect(session.sql("SELECT v FROM t1 EXCEPT SELECT v FROM t2 ORDER BY v ASC"))
        begin
          exc[0]["v"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64])
        ensure
          exc.each(&.release)
        end

        exc_all = session.collect(session.sql("SELECT v FROM t1 EXCEPT ALL SELECT v FROM t2 ORDER BY v ASC"))
        begin
          exc_all[0]["v"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64])
        ensure
          exc_all.each(&.release)
        end
      ensure
        t1.release
        t2.release
      end
    end
  end

  it "executes IN/NOT IN lists, IN/NOT IN subqueries, EXISTS/NOT EXISTS, scalar subqueries, and LIKE/ILIKE" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      u_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("score", Querious::Columnar::DataType.int64, nullable: false),
      ])
      o_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("user_id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("total", Querious::Columnar::DataType.int64, nullable: false),
      ])

      u_tbl = session.register_batches("users", u_schema, [
        Querious::Columnar::RecordBatch.new(u_schema, [
          Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(["Alice", "bob_admin", "ALICE_dev", "charlie"], pool: pool),
          Querious::Columnar::Int64Array.from_values([10_i64, 50_i64, 80_i64, 30_i64], pool: pool),
        ] of Querious::Columnar::ColumnArray),
      ])
      o_tbl = session.register_batches("orders", o_schema, [
        Querious::Columnar::RecordBatch.new(o_schema, [
          Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 2_i64], pool: pool),
          Querious::Columnar::Int64Array.from_values([100_i64, 200_i64, 300_i64], pool: pool),
        ] of Querious::Columnar::ColumnArray),
      ])

      begin
        # LIKE / ILIKE / NOT LIKE / IN list / NOT IN list
        r1 = session.collect(session.sql(<<-SQL))
          SELECT id, name FROM users
          WHERE name ILIKE 'alice%' AND name NOT LIKE '%_dev' AND id IN (1, 2, 3) AND score NOT IN (99, 100)
          ORDER BY id ASC
        SQL
        begin
          r1[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64])
        ensure
          r1.each(&.release)
        end

        # IN (SELECT ...) and NOT IN (SELECT ...)
        r2 = session.collect(session.sql("SELECT id FROM users WHERE id IN (SELECT user_id FROM orders) ORDER BY id ASC"))
        begin
          r2[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64])
        ensure
          r2.each(&.release)
        end

        r3 = session.collect(session.sql("SELECT id FROM users WHERE id NOT IN (SELECT user_id FROM orders) ORDER BY id ASC"))
        begin
          r3[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([3_i64, 4_i64])
        ensure
          r3.each(&.release)
        end

        # Correlated EXISTS and NOT EXISTS
        r4 = session.collect(session.sql("SELECT u.id FROM users u WHERE EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id AND o.total >= 200) ORDER BY u.id ASC"))
        begin
          r4[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([2_i64])
        ensure
          r4.each(&.release)
        end

        r5 = session.collect(session.sql("SELECT u.id FROM users u WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.user_id = u.id) ORDER BY u.id ASC"))
        begin
          r5[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([3_i64, 4_i64])
        ensure
          r5.each(&.release)
        end

        # Scalar subquery in SELECT and WHERE
        r6 = session.collect(session.sql(<<-SQL))
          SELECT id, (SELECT MAX(total) FROM orders) AS max_ord
          FROM users
          WHERE score >= (SELECT AVG(score) FROM users)
          ORDER BY id ASC
        SQL
        begin
          # avg score = (10 + 50 + 80 + 30) / 4 = 42.5 -> users 2 (50) and 3 (80)
          r6[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([2_i64, 3_i64])
          r6[0]["max_ord"].as(Querious::Columnar::Int64Array).to_a.should eq([300_i64, 300_i64])
        ensure
          r6.each(&.release)
        end
      ensure
        u_tbl.release
        o_tbl.release
      end
    end
  end

  it "executes CROSS JOIN, UNNEST, STRING_AGG, and ARRAY_AGG" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      a_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("a", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])
      b_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("b", Querious::Columnar::DataType.int64, nullable: false),
      ])
      ta = session.register_batches("ta", a_schema, [
        Querious::Columnar::RecordBatch.new(a_schema, [Querious::Columnar::Utf8ViewArray.from_values(["x", "y"], pool: pool)] of Querious::Columnar::ColumnArray),
      ])
      tb = session.register_batches("tb", b_schema, [
        Querious::Columnar::RecordBatch.new(b_schema, [Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool)] of Querious::Columnar::ColumnArray),
      ])

      items_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("grp", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("tags", Querious::Columnar::DataType.list(Querious::Columnar::DataType.utf8_view), nullable: true),
      ])
      tags_col = Querious::Columnar::ListArray.from_utf8_lists([["a", "b"], ["c"], nil], pool: pool)
      ti = session.register_batches("items", items_schema, [
        Querious::Columnar::RecordBatch.new(items_schema, [
          Querious::Columnar::Utf8ViewArray.from_values(["g1", "g2", "g3"], pool: pool),
          tags_col,
        ] of Querious::Columnar::ColumnArray),
      ])

      begin
        # CROSS JOIN
        cj = session.collect(session.sql("SELECT a, b FROM ta CROSS JOIN tb ORDER BY a ASC, b ASC"))
        begin
          cj[0]["a"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["x", "x", "x", "y", "y", "y"])
          cj[0]["b"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64, 1_i64, 2_i64, 3_i64])
        ensure
          cj.each(&.release)
        end

        # CROSS JOIN UNNEST(...) + STRING_AGG
        un = session.collect(session.sql("SELECT grp, tag FROM items CROSS JOIN UNNEST(items.tags) AS tag ORDER BY grp ASC, tag ASC"))
        begin
          un[0]["grp"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["g1", "g1", "g2"])
          un[0]["tag"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["a", "b", "c"])
        ensure
          un.each(&.release)
        end

        # SELECT UNNEST(...) + STRING_AGG + ARRAY_AGG
        ag = session.collect(session.sql(<<-SQL))
          SELECT a, STRING_AGG(CAST(b AS VARCHAR), '-') AS joined, ARRAY_AGG(b) AS arr
          FROM ta CROSS JOIN tb
          GROUP BY a
          ORDER BY a ASC
        SQL
        begin
          ag[0]["a"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["x", "y"])
          ag[0]["joined"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["1-2-3", "1-2-3"])
          arr_col = ag[0]["arr"].as(Querious::Columnar::ListArray)
          arr_col.list_length(0).should eq(3)
          arr_col.list_length(1).should eq(3)
        ensure
          ag.each(&.release)
        end
      ensure
        ta.release
        tb.release
        ti.release
      end
    end
  end

  it "executes window MIN/MAX, LAG/LEAD defaults, and ROWS/RANGE BETWEEN frame bounds" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("grp", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("val", Querious::Columnar::DataType.int64, nullable: false),
      ])
      tbl = session.register_batches("series", schema, [
        Querious::Columnar::RecordBatch.new(schema, [
          Querious::Columnar::Utf8ViewArray.from_values(["a", "a", "a", "a"], pool: pool),
          Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 3_i64, 10_i64], pool: pool),
          Querious::Columnar::Int64Array.from_values([10_i64, 5_i64, 20_i64, 3_i64], pool: pool),
        ] of Querious::Columnar::ColumnArray),
      ])

      begin
        res = session.collect(session.sql(<<-SQL))
          SELECT
            ts,
            MIN(val) OVER (PARTITION BY grp ORDER BY ts) AS run_min,
            MAX(val) OVER (PARTITION BY grp ORDER BY ts) AS run_max,
            LAG(val, 1, -1) OVER (PARTITION BY grp ORDER BY ts) AS prev_v,
            LEAD(val, 1, 999) OVER (PARTITION BY grp ORDER BY ts) AS next_v,
            SUM(val) OVER (PARTITION BY grp ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS win_sum,
            SUM(val) OVER (PARTITION BY grp ORDER BY ts RANGE BETWEEN 2 PRECEDING AND CURRENT ROW) AS range_sum
          FROM series
          ORDER BY ts ASC
        SQL
        begin
          b = res[0]
          b["run_min"].as(Querious::Columnar::Int64Array).to_a.should eq([10_i64, 5_i64, 5_i64, 3_i64])
          b["run_max"].as(Querious::Columnar::Int64Array).to_a.should eq([10_i64, 10_i64, 20_i64, 20_i64])
          b["prev_v"].as(Querious::Columnar::Int64Array).to_a.should eq([-1_i64, 10_i64, 5_i64, 20_i64])
          b["next_v"].as(Querious::Columnar::Int64Array).to_a.should eq([5_i64, 20_i64, 3_i64, 999_i64])
          # ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING on [10, 5, 20, 3]: [15, 35, 28, 23]
          b["win_sum"].as(Querious::Columnar::Int64Array).to_a.should eq([15_i64, 35_i64, 28_i64, 23_i64])
          # RANGE BETWEEN 2 PRECEDING AND CURRENT ROW on ts=[1, 2, 3, 10]:
          # ts=1 -> [10]=10; ts=2 -> [10,5]=15; ts=3 -> [10,5,20]=35; ts=10 -> [3]=3
          b["range_sum"].as(Querious::Columnar::Int64Array).to_a.should eq([10_i64, 15_i64, 35_i64, 3_i64])
        ensure
          res.each(&.release)
        end
      ensure
        tbl.release
      end
    end
  end

  it "supports simple CASE, NULLIF, COALESCE with leading NULL, HAVING aliases, NOT IN empty subquery 3VL, FIRST_VALUE/LAST_VALUE, and window ORDER BY non-SELECT columns" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: true),
        Querious::Columnar::Field.new("grp", Querious::Columnar::DataType.utf8_view, nullable: true),
        Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8_view, nullable: true),
        Querious::Columnar::Field.new("val", Querious::Columnar::DataType.int64, nullable: true),
      ])
      tbl = session.register_batches("items", schema, [
        Querious::Columnar::RecordBatch.new(schema, [
          Querious::Columnar::Int64Array.from_nullable([1_i64, 2_i64, 3_i64, nil], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_nullable(["a", "a", "b", nil], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_nullable(["z", "m", "a", "k"], pool: pool),
          Querious::Columnar::Int64Array.from_nullable([10_i64, 0_i64, nil, 20_i64], pool: pool),
        ] of Querious::Columnar::ColumnArray),
      ])

      begin
        # 1. Simple CASE, NULLIF, COALESCE(NULL, ...)
        r1 = session.collect(session.sql(<<-SQL))
          SELECT
            CASE grp WHEN 'a' THEN 1 WHEN 'b' THEN 2 ELSE 0 END AS g_code,
            NULLIF(val, 0) AS nz_val,
            COALESCE(NULL, val, -1) AS c_val
          FROM items
          ORDER BY name ASC
        SQL
        begin
          # Ordered by name: "a"(id=3,grp="b",val=nil), "k"(id=nil,grp=nil,val=20), "m"(id=2,grp="a",val=0), "z"(id=1,grp="a",val=10)
          r1[0]["g_code"].as(Querious::Columnar::Int64Array).to_a.should eq([2_i64, 0_i64, 1_i64, 1_i64])
          r1[0]["nz_val"].as(Querious::Columnar::Int64Array).to_a.should eq([nil, 20_i64, nil, 10_i64])
          r1[0]["c_val"].as(Querious::Columnar::Int64Array).to_a.should eq([-1_i64, 20_i64, 0_i64, 10_i64])
        ensure
          r1.each(&.release)
        end

        # 2. HAVING referencing SELECT alias
        r2 = session.collect(session.sql("SELECT grp, COUNT(*) AS cnt FROM items GROUP BY grp HAVING cnt >= 2"))
        begin
          r2[0].row_count.should eq(1)
          phys_idx = r2[0].selection ? r2[0].selection.not_nil![0].to_i32 : 0
          r2[0]["grp"].as(Querious::Columnar::Utf8ViewArray)[phys_idx].should eq("a")
          r2[0]["cnt"].as(Querious::Columnar::Int64Array)[phys_idx].should eq(2_i64)
        ensure
          r2.each(&.release)
        end

        # 3. NOT IN (empty subquery) preserves NULL outer keys per SQL 3VL
        r3 = session.collect(session.sql("SELECT id FROM items WHERE id NOT IN (SELECT id FROM items WHERE id = -999)"))
        begin
          r3.sum(&.row_count).should eq(4)
        ensure
          r3.each(&.release)
        end

        # 4. FIRST_VALUE / LAST_VALUE and window query with ORDER BY non-SELECT column
        r4 = session.collect(session.sql(<<-SQL))
          SELECT
            id,
            FIRST_VALUE(val) OVER (PARTITION BY grp ORDER BY id ASC NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS fv,
            LAST_VALUE(val) OVER (PARTITION BY grp ORDER BY id ASC NULLS LAST ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS lv,
            ROW_NUMBER() OVER (ORDER BY id ASC NULLS LAST) AS rn
          FROM items
          ORDER BY name ASC
        SQL
        begin
          # Ordered by name: "a"(id=3,grp="b"), "k"(id=nil,grp=nil), "m"(id=2,grp="a"), "z"(id=1,grp="a")
          r4[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([3_i64, nil, 2_i64, 1_i64])
          r4[0]["fv"].as(Querious::Columnar::Int64Array).to_a.should eq([nil, 20_i64, 10_i64, 10_i64])
          r4[0]["lv"].as(Querious::Columnar::Int64Array).to_a.should eq([nil, 20_i64, 0_i64, 0_i64])
          r4[0]["rn"].as(Querious::Columnar::Int64Array).to_a.should eq([3_i64, 4_i64, 2_i64, 1_i64])
        ensure
          r4.each(&.release)
        end
      ensure
        tbl.release
      end
    end
  end
end
