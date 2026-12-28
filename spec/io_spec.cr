require "./spec_helper"

describe "Colonnade ObjectStore, Streaming CSV & Binary QIPC I/O" do
  it "infers CSV schema, executes SQL with projection pushdown, and roundtrips via MemoryObjectStore" do
    with_checked_pool do |pool|
      session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
      mem_store = Colonnade::IOStore::MemoryObjectStore.new
      session.register_object_store("s3", mem_store)

      csv_data = <<-CSV
      id,region,amount,active,note
      1,east,10.5,true,"hello, world"
      2,west,25.0,false,"quoted ""text"""
      3,east,,true,
      4,north,50.0,true,ok
      CSV
      mem_store.put("bucket/sales.csv", csv_data.to_slice)

      tbl = session.register_csv("sales", "s3://bucket/sales.csv")
      tbl.schema.field("id").data_type.should eq(Arrow::DataType.int64)
      tbl.schema.field("amount").data_type.should eq(Arrow::DataType.float64)
      tbl.schema.field("active").data_type.should eq(Arrow::DataType.boolean)
      tbl.schema.field("note").data_type.should eq(Arrow::DataType.utf8_view)

      # Query SQL over s3:// CSV and write filtered result back to s3:// as CSV
      rows_written = session.write_csv(
        session.sql("SELECT region, SUM(amount) AS total FROM sales WHERE active = true GROUP BY region ORDER BY total DESC"),
        "s3://bucket/summary.csv"
      )
      rows_written.should eq(2_i64)

      # Read summary CSV back and verify
      session.register_csv("summary", "s3://bucket/summary.csv")
      out = session.collect(session.sql("SELECT * FROM summary"))
      out[0]["region"].as(Arrow::Utf8ViewArray).to_a.should eq(["north", "east"])
      out[0]["total"].as(Arrow::Float64Array).to_a.should eq([50.0, 10.5])
      out.each(&.release)
    end
  end

  it "roundtrips lossless QIPC binary streams with Timestamp, Utf8View, nulls, and projection pushdown" do
    with_checked_pool do |pool|
      session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
      schema = Arrow::Schema.new([
        Arrow::Field.new("ts", Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC"), nullable: false),
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("price", Arrow::DataType.float64, nullable: true),
      ])

      b = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([100_i64, 200_i64, 300_i64], pool: pool, data_type: schema[0].data_type),
        Arrow::Utf8ViewArray.from_nullable(["east", nil, "very-long-out-of-line-region-name"], pool: pool),
        Arrow::Float64Array.from_nullable([12.5, 99.0, nil], pool: pool),
      ] of Arrow::ColumnArray)
      mem_tbl = session.register_batches("src", schema, [b])

      # Write to mem:// binary IPC
      written = session.write_ipc(session.sql("SELECT * FROM src"), "mem://events.qipc")
      written.should eq(3_i64)

      # Register IPC table and verify exact schema metadata + projection/limit pushdown
      ipc_tbl = session.register_ipc("ipc_events", "mem://events.qipc")
      ipc_tbl.schema[0].data_type.timezone.should eq("UTC")

      plan = session.sql("SELECT ts, region FROM ipc_events LIMIT 2")
      session.create_physical_plan(plan).explain.should contain("projection=[ts, region]")

      out = session.collect(plan)
      out[0]["ts"].as(Arrow::Int64Array).to_a.should eq([100_i64, 200_i64])
      out[0]["region"].as(Arrow::Utf8ViewArray).to_a.should eq(["east", nil])

      out.each(&.release)
      mem_tbl.release
    end
  end
end
