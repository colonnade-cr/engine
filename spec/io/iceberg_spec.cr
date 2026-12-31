require "http/server"
require "../spec_helper"

describe "QueryFlow Apache Iceberg v2 IO & REST Catalog Adapter" do
  it "writes via Session#write_iceberg, queries via SQL, and supports time-travel & position deletes" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      store = QueryFlow::IOStore::MemoryObjectStore.new
      session.register_object_store("mem", store)

      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("score", Arrow::DataType.float64, nullable: false),
      ])

      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["us", "eu", "us"], pool: pool),
        Arrow::Float64Array.from_values([10.0, 20.0, 30.0], pool: pool),
      ] of Arrow::ColumnArray)
      t1 = session.register_batches("s1", schema, [b1])
      begin
        session.write_iceberg(session.table("s1"), "mem://wh/scores").should eq(3_i64)
      ensure
        t1.release
      end

      tbl = session.register_iceberg("scores", "mem://wh/scores")
      snap1_id = tbl.snapshots.first.snapshot_id

      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([4_i64, 5_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["ap", "eu"], pool: pool),
        Arrow::Float64Array.from_values([40.0, 50.0], pool: pool),
      ] of Arrow::ColumnArray)
      t2 = session.register_batches("s2", schema, [b2])
      begin
        session.write_iceberg(session.table("s2"), "mem://wh/scores").should eq(2_i64)
      ensure
        t2.release
      end

      # Time-travel to snapshot 1
      session.register_iceberg("scores_s1", "mem://wh/scores", snapshot_id: snap1_id)

      out_s1 = session.collect(session.sql("SELECT COUNT(*) AS cnt, SUM(score) AS total FROM scores_s1"))
      begin
        out_s1[0]["cnt"].as(Arrow::Int64Array)[0].should eq(3_i64)
        out_s1[0]["total"].as(Arrow::Float64Array)[0].should eq(60.0)
      ensure
        out_s1.each(&.release)
      end

      out_cur = session.collect(session.sql("SELECT COUNT(*) AS cnt, SUM(score) AS total FROM scores"))
      begin
        out_cur[0]["cnt"].as(Arrow::Int64Array)[0].should eq(5_i64)
        out_cur[0]["total"].as(Arrow::Float64Array)[0].should eq(150.0)
      ensure
        out_cur.each(&.release)
      end

      # Apply a v2 position delete removing row index 1 (id=2, score=20.0) from first file
      tbl.refresh
      first_file = tbl.active_files.first
      tbl.write_position_deletes({first_file.file_path => [1_i64]}, pool: pool)

      out_after_del = session.collect(session.sql("SELECT id FROM scores ORDER BY id"))
      begin
        out_after_del[0]["id"].as(Arrow::Int64Array).to_a.should eq([1_i64, 3_i64, 4_i64, 5_i64])
      ensure
        out_after_del.each(&.release)
      end
    end
  end

  it "prunes partitioned Iceberg files and handles schema evolution with null-fill in SQL" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      store = QueryFlow::IOStore::MemoryObjectStore.new
      session.register_object_store("mem", store)

      v1_schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
      ])
      spec = QueryFlow::Iceberg::PartitionSpec.identity(v1_schema, ["region"])
      tbl = QueryFlow::Iceberg::IcebergTable.create(store, "wh/metrics", v1_schema, partition_spec: spec)

      b_us = Arrow::RecordBatch.new(v1_schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["us", "us"], pool: pool),
      ] of Arrow::ColumnArray)
      b_eu = Arrow::RecordBatch.new(v1_schema, [
        Arrow::Int64Array.from_values([100_i64, 101_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["eu", "eu"], pool: pool),
      ] of Arrow::ColumnArray)
      begin
        tbl.append([b_us], pool: pool, partition_values: {"region" => "us"})
        tbl.append([b_eu], pool: pool, partition_values: {"region" => "eu"})
      ensure
        b_us.release
        b_eu.release
      end

      # Evolve schema by adding a nullable column
      tbl.add_column("note", Arrow::DataType.utf8_view, nullable: true)
      v2_schema = tbl.schema
      b_ap = Arrow::RecordBatch.new(v2_schema, [
        Arrow::Int64Array.from_values([200_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["ap"], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["new-col"] of String?, pool: pool),
      ] of Arrow::ColumnArray)
      begin
        tbl.append([b_ap], pool: pool, partition_values: {"region" => "ap"})
      ensure
        b_ap.release
      end

      # Verify partition + stats pruning on IcebergScanExec
      filter = QueryFlow::BinaryExpr.new(
        QueryFlow::ColumnExpr.new("region"),
        QueryFlow::BinaryOp::Eq,
        QueryFlow::LiteralExpr.new(QueryFlow::ScalarValue.new(Arrow::DataType.utf8_view, "eu")),
      )
      exec = tbl.scan(nil, [filter] of QueryFlow::LogicalExpr, nil).as(QueryFlow::Iceberg::IcebergScanExec)
      exec.pruned_files.should eq(2)
      exec.active_files.size.should eq(1)

      # Verify evolved SQL query spans old (null-filled) and new files cleanly
      session.register_table("metrics", tbl)
      out = session.collect(session.sql("SELECT id, region, note FROM metrics ORDER BY id"))
      begin
        out.sum(&.row_count).should eq(5)
        ids = [] of Int64
        notes = [] of String?
        out.each do |b|
          b["id"].as(Arrow::Int64Array).to_a.each { |v| ids << v.not_nil! }
          b["note"].as(Arrow::Utf8ViewArray).to_a.each { |v| notes << v }
        end
        ids.should eq([1_i64, 2_i64, 100_i64, 101_i64, 200_i64])
        notes.should eq([nil, nil, nil, nil, "new-col"])
      ensure
        out.each(&.release)
      end
    end
  end

  it "federates SQL queries through IcebergRestCatalog backed by IcebergRestServer" do
    with_checked_pool do |pool|
      store = QueryFlow::IOStore::MemoryObjectStore.new
      rest_handler = QueryFlow::Catalogs::IcebergRestServer.new(
        store,
        warehouse_uri: "mem://wh",
        prefix: "prod",
        oauth_clients: {"svc" => "secret123"},
      )

      server = HTTP::Server.new([rest_handler])
      addr = server.bind_tcp("127.0.0.1", 0)
      spawn { server.listen }
      Fiber.yield

      begin
        session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
        session.register_object_store("mem", store)

        cat = QueryFlow::Catalogs::IcebergRestCatalog.new(
          "http://127.0.0.1:#{addr.port}",
          client_id: "svc",
          client_secret: "secret123",
          object_stores: session.object_stores,
          default_store: store,
        )
        cat.prefix.should eq("prod")
        cat.config.should_not be_nil

        cat.create_namespace(["analytics"], {"owner" => "data-team"})

        schema = Arrow::Schema.new([
          Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("v", Arrow::DataType.utf8_view, nullable: false),
        ])
        created = cat.create_table(["analytics"], "items", schema)
        created.metadata.table_uuid.should_not be_empty

        batch = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64], pool: pool),
          Arrow::Utf8ViewArray.from_values(["a", "b", "c"], pool: pool),
        ] of Arrow::ColumnArray)
        begin
          cat.append_batches(["analytics"], "items", [batch], pool: pool)
        ensure
          batch.release
        end

        session.register_catalog("ice", cat)
        out = session.collect(session.sql("SELECT k, v FROM ice.analytics.items WHERE k >= 20 ORDER BY k"))
        begin
          out.sum(&.row_count).should eq(2)
          out[0]["k"].as(Arrow::Int64Array).to_a.should eq([20_i64, 30_i64])
          out[0]["v"].as(Arrow::Utf8ViewArray).to_a.should eq(["b", "c"])
        ensure
          out.each(&.release)
        end
      ensure
        server.close
      end
    end
  end
end
