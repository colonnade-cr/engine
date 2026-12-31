require "../spec_helper"

describe "QueryFlow DuckLake IO & Catalog Adapter" do
  it "executes federated SQL over Session#register_ducklake with stats pruning and metadata tables" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      store = QueryFlow::IOStore::MemoryObjectStore.new
      session.register_object_store("mem", store)

      cat = session.register_ducklake("lake", "mem://ducklake")
      cat.create_schema("sales")

      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
      ])
      cat.create_table("sales", "orders", schema)

      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["us", "us", "us"], pool: pool),
        Arrow::Float64Array.from_values([10.0, 20.0, 30.0], pool: pool),
      ] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([100_i64, 101_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["eu", "eu"], pool: pool),
        Arrow::Float64Array.from_values([100.0, 200.0], pool: pool),
      ] of Arrow::ColumnArray)
      begin
        cat.append_batches("sales", "orders", [b1], pool: pool)
        cat.append_batches("sales", "orders", [b2], pool: pool)
      ensure
        b1.release
        b2.release
      end

      # Verify file-level min/max stats pruning via DuckLakeScanExec
      tbl = cat.table("sales", "orders")
      filter = QueryFlow::BinaryExpr.new(
        QueryFlow::ColumnExpr.new("id"),
        QueryFlow::BinaryOp::Gte,
        QueryFlow::LiteralExpr.new(QueryFlow::ScalarValue.new(Arrow::DataType.int64, 50_i64)),
      )
      exec = tbl.scan(nil, [filter] of QueryFlow::LogicalExpr, nil).as(QueryFlow::DuckLake::DuckLakeScanExec)
      exec.pruned_files.should eq(1)
      exec.active_files.size.should eq(1)

      # SQL aggregation across catalog.schema.table
      out = session.collect(session.sql(<<-SQL))
        SELECT region, COUNT(*) AS cnt, SUM(amount) AS total
        FROM lake.sales.orders
        GROUP BY region
        ORDER BY region
      SQL
      begin
        out.sum(&.row_count).should eq(2)
        out[0]["region"].as(Arrow::Utf8ViewArray).to_a.should eq(["eu", "us"])
        out[0]["cnt"].as(Arrow::Int64Array).to_a.should eq([2_i64, 3_i64])
        out[0]["total"].as(Arrow::Float64Array).to_a.should eq([300.0, 60.0])
      ensure
        out.each(&.release)
      end

      # SQL introspection of ducklake_meta.* virtual metadata tables
      snaps = session.collect(session.sql("SELECT COUNT(*) AS cnt FROM lake.ducklake_meta.ducklake_snapshot"))
      begin
        snaps[0]["cnt"].as(Arrow::Int64Array)[0].not_nil!.should be >= 4_i64
      ensure
        snaps.each(&.release)
      end

      files_meta = session.collect(session.sql("SELECT COUNT(*) AS cnt, SUM(record_count) AS rows FROM lake.ducklake_meta.ducklake_data_file"))
      begin
        files_meta[0]["cnt"].as(Arrow::Int64Array)[0].should eq(2_i64)
        files_meta[0]["rows"].as(Arrow::Int64Array)[0].should eq(5_i64)
      ensure
        files_meta.each(&.release)
      end
    end
  end

  it "supports ACID time-travel, column-ID schema evolution, and positional deletes in SQL" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      store = QueryFlow::IOStore::MemoryObjectStore.new

      cat = QueryFlow::Catalogs::DuckLakeCatalog.open(store, data_prefix: "lake")
      cat.create_schema("analytics")

      s_v1 = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("val", Arrow::DataType.int64, nullable: false),
      ])
      cat.create_table("analytics", "metrics", s_v1)

      b1 = Arrow::RecordBatch.new(s_v1, [
        Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
        Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64], pool: pool),
      ] of Arrow::ColumnArray)
      snap1 = begin
        cat.append_batches("analytics", "metrics", [b1], pool: pool)
      ensure
        b1.release
      end

      # Schema evolution: add column + rename column
      cat.add_column("analytics", "metrics", "region", Arrow::DataType.utf8_view, nullable: true)
      cat.rename_column("analytics", "metrics", "val", "metric_value")

      s_v2 = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("metric_value", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: true),
      ])
      b2 = Arrow::RecordBatch.new(s_v2, [
        Arrow::Int64Array.from_values([4_i64, 5_i64], pool: pool),
        Arrow::Int64Array.from_values([40_i64, 50_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["us", "eu"] of String?, pool: pool),
      ] of Arrow::ColumnArray)
      begin
        cat.append_batches("analytics", "metrics", [b2], pool: pool)
      ensure
        b2.release
      end

      # Positional delete on first data file (delete row 1 -> id=2, val=20)
      first_file = cat.active_data_files("analytics", "metrics").first
      cat.write_delete_file("analytics", "metrics", first_file.data_file_id, [1_i64], pool: pool)

      session.register_ducklake("dl", cat)
      session.register_table("metrics_s1", cat.table_at_snapshot("analytics", "metrics", snap1))

      # Time-travel query sees original column name `val` and all 3 rows before delete
      out_s1 = session.collect(session.sql("SELECT COUNT(*) AS cnt, SUM(val) AS total FROM metrics_s1"))
      begin
        out_s1[0]["cnt"].as(Arrow::Int64Array)[0].should eq(3_i64)
        out_s1[0]["total"].as(Arrow::Int64Array)[0].should eq(60_i64)
      ensure
        out_s1.each(&.release)
      end

      # Latest evolved query sees renamed `metric_value`, null-filled `region`, and deleted row excluded
      out_latest = session.collect(session.sql(<<-SQL))
        SELECT COUNT(*) AS cnt, SUM(metric_value) AS total, COUNT(region) AS with_region
        FROM dl.analytics.metrics
      SQL
      begin
        out_latest[0]["cnt"].as(Arrow::Int64Array)[0].should eq(4_i64)
        out_latest[0]["total"].as(Arrow::Int64Array)[0].should eq(130_i64)
        out_latest[0]["with_region"].as(Arrow::Int64Array)[0].should eq(2_i64)
      ensure
        out_latest.each(&.release)
      end
    end
  end
end
