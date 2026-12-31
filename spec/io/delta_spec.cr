require "../spec_helper"

describe "QueryFlow Delta Lake IO Adapter" do
  it "writes via Session#write_delta, queries via SQL, and time-travels across versions" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      store = QueryFlow::IOStore::MemoryObjectStore.new
      session.register_object_store("mem", store)

      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
      ])

      b0 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["us", "eu", "us"], pool: pool),
        Arrow::Float64Array.from_values([10.0, 20.0, 30.0], pool: pool),
      ] of Arrow::ColumnArray)
      t0 = session.register_batches("src0", schema, [b0])
      begin
        session.write_delta(session.table("src0"), "mem://lake/orders").should eq(3_i64)
      ensure
        t0.release
      end

      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([4_i64, 5_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["eu", "ap"], pool: pool),
        Arrow::Float64Array.from_values([40.0, 50.0], pool: pool),
      ] of Arrow::ColumnArray)
      t1 = session.register_batches("src1", schema, [b1])
      begin
        session.write_delta(session.table("src1"), "mem://lake/orders", mode: "append").should eq(2_i64)
      ensure
        t1.release
      end

      # Latest version sees all 5 rows
      tbl_latest = session.register_delta("orders_latest", "mem://lake/orders")
      tbl_latest.latest_version.should eq(1_i64)

      # Time-travel to version 0 sees only the first 3 rows
      session.register_delta("orders_v0", "mem://lake/orders", version: 0_i64)

      out_latest = session.collect(session.sql("SELECT region, SUM(amount) AS total FROM orders_latest GROUP BY region ORDER BY region"))
      begin
        out_latest.sum(&.row_count).should eq(3)
        regions = out_latest[0]["region"].as(Arrow::Utf8ViewArray).to_a
        totals = out_latest[0]["total"].as(Arrow::Float64Array).to_a
        regions.should eq(["ap", "eu", "us"])
        totals.should eq([50.0, 60.0, 40.0])
      ensure
        out_latest.each(&.release)
      end

      out_v0 = session.collect(session.sql("SELECT COUNT(*) AS cnt, SUM(amount) AS total FROM orders_v0"))
      begin
        out_v0[0]["cnt"].as(Arrow::Int64Array)[0].should eq(3_i64)
        out_v0[0]["total"].as(Arrow::Float64Array)[0].should eq(60.0)
      ensure
        out_v0.each(&.release)
      end

      # Overwrite replaces active files while preserving v0 & v1 for time-travel
      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([100_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["us"], pool: pool),
        Arrow::Float64Array.from_values([999.0], pool: pool),
      ] of Arrow::ColumnArray)
      t2 = session.register_batches("src2", schema, [b2])
      begin
        session.write_delta(session.table("src2"), "mem://lake/orders", mode: "overwrite").should eq(1_i64)
      ensure
        t2.release
      end

      out_after = session.collect(session.sql("SELECT COUNT(*) AS cnt, SUM(amount) AS total FROM orders_latest"))
      begin
        out_after[0]["cnt"].as(Arrow::Int64Array)[0].should eq(1_i64)
        out_after[0]["total"].as(Arrow::Float64Array)[0].should eq(999.0)
      ensure
        out_after.each(&.release)
      end

      # Pinned v0 via at_version remains unchanged
      pinned_v1 = tbl_latest.at_version(1_i64, pool: pool)
      session.register_table("orders_v1", pinned_v1)
      out_v1 = session.collect(session.sql("SELECT COUNT(*) AS cnt FROM orders_v1"))
      begin
        out_v1[0]["cnt"].as(Arrow::Int64Array)[0].should eq(5_i64)
      ensure
        out_v1.each(&.release)
      end
    end
  end

  it "prunes Delta files via JSON min/max stats and partition values during SQL pushdown" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      store = QueryFlow::IOStore::MemoryObjectStore.new
      session.register_object_store("mem", store)

      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
      ])

      log = QueryFlow::IOFormat::Delta::DeltaLog.new(store, "events")
      [
        {1_i64..10_i64, "us"},
        {101_i64..110_i64, "eu"},
        {201_i64..210_i64, "ap"},
      ].each do |range, region|
        ids = range.to_a
        regs = Array(String).new(ids.size, region)
        batch = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values(ids, pool: pool),
          Arrow::Utf8ViewArray.from_values(regs, pool: pool),
        ] of Arrow::ColumnArray)
        begin
          log.append(schema, [batch], pool: pool, partition_values: {"region" => region}, write_stats: true)
        ensure
          batch.release
        end
      end

      tbl = session.register_delta("events", "mem://events")

      # Verify file-level pruning directly on DeltaScanExec
      filter = QueryFlow::BinaryExpr.new(
        QueryFlow::ColumnExpr.new("id"),
        QueryFlow::BinaryOp::Gte,
        QueryFlow::LiteralExpr.new(QueryFlow::ScalarValue.new(Arrow::DataType.int64, 200_i64)),
      )
      exec = tbl.scan(nil, [filter] of QueryFlow::LogicalExpr, nil).as(QueryFlow::Delta::DeltaScanExec)
      exec.pruned_files.should eq(2)
      exec.active_files.size.should eq(1)

      # Verify SQL end-to-end with predicate + limit
      out = session.collect(session.sql("SELECT id, region FROM events WHERE region = 'eu' AND id >= 108 ORDER BY id"))
      begin
        out.sum(&.row_count).should eq(3)
        out[0]["id"].as(Arrow::Int64Array).to_a.should eq([108_i64, 109_i64, 110_i64])
        out[0]["region"].as(Arrow::Utf8ViewArray).to_a.should eq(["eu", "eu", "eu"])
      ensure
        out.each(&.release)
      end
    end
  end

  it "supports schema evolution via overwrite and bounded incremental DeltaStreamTable" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      store = QueryFlow::IOStore::MemoryObjectStore.new
      session.register_object_store("mem", store)

      s1 = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      ])
      s2 = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("tag", Arrow::DataType.utf8_view, nullable: true),
      ])

      log = QueryFlow::Delta::DeltaLog.new(store, "evo")
      b1 = Arrow::RecordBatch.new(s1, [Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool)] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(s2, [
        Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["alpha", nil] of String?, pool: pool),
      ] of Arrow::ColumnArray)
      begin
        log.append(s1, [b1], pool: pool)
        log.overwrite(s2, [b2], pool: pool)
      ensure
        b1.release
        b2.release
      end

      log.checkpoint(pool: pool)

      session.register_delta("evo_latest", "mem://evo")
      out = session.collect(session.sql("SELECT id, tag FROM evo_latest ORDER BY id"))
      begin
        out[0]["id"].as(Arrow::Int64Array).to_a.should eq([3_i64, 4_i64])
        out[0]["tag"].as(Arrow::Utf8ViewArray).to_a.should eq(["alpha", nil])
      ensure
        out.each(&.release)
      end

      # Bounded DeltaStreamTable starting at v1 reads only v1's added file
      stream_tbl = QueryFlow::Delta::DeltaStreamTable.new(log, starting_version: 1_i64, bounded: true)
      session.register_table("evo_stream", stream_tbl)
      sout = session.collect(session.sql("SELECT COUNT(*) AS cnt FROM evo_stream"))
      begin
        sout[0]["cnt"].as(Arrow::Int64Array)[0].should eq(2_i64)
      ensure
        sout.each(&.release)
      end
    end
  end
end
