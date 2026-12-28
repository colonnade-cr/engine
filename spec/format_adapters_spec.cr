require "./spec_helper"

describe "Colonnade Engine Arrow Format Adapters (Arrow IPC, Parquet, Avro, ORC)" do
  it "roundtrips SQL via Session#write_arrow_ipc and register_arrow_ipc (File and Stream)" do
    with_checked_pool do |pool|
      session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: true),
      ])
      batch = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["alice", nil, "carol"], pool: pool),
      ] of Arrow::ColumnArray)
      src = session.register_batches("src_ipc", schema, [batch])
      begin
        [true, false].each do |is_file|
          uri = "mem://test_#{is_file}.arrow"
          session.write_arrow_ipc(session.sql("SELECT * FROM src_ipc"), uri, file_format: is_file).should eq(3_i64)
          tbl = session.register_arrow_ipc("ipc_#{is_file}", uri)
          tbl.file_format?.should eq(is_file)

          out = session.collect(session.sql("SELECT id, name FROM ipc_#{is_file} ORDER BY id LIMIT 2"))
          begin
            out.sum(&.row_count).should eq(2)
            out[0]["id"].as(Arrow::Int64Array).to_a.should eq([1_i64, 2_i64])
            out[0]["name"].as(Arrow::Utf8ViewArray).to_a.should eq(["alice", nil])
          ensure
            out.each(&.release)
          end
        end
      ensure
        src.release
      end
    end
  end

  it "roundtrips SQL via Session#write_parquet and register_parquet with min/max & Bloom pruning" do
    with_checked_pool do |pool|
      session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("price", Arrow::DataType.float64, nullable: false),
        Arrow::Field.new("trace_id", Arrow::DataType.utf8_view, nullable: false),
      ])
      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Float64Array.from_values([5.0, 10.0], pool: pool),
        Arrow::Utf8ViewArray.from_values(["aaa", "zzz"], pool: pool),
      ] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
        Arrow::Float64Array.from_values([500.0, 600.0], pool: pool),
        Arrow::Utf8ViewArray.from_values(["aaa", "target-rg2"], pool: pool),
      ] of Arrow::ColumnArray)
      src = session.register_batches("src_pq", schema, [b1, b2])
      begin
        opts = Arrow::Parquet::WriterOptions.new(
          compression: Arrow::Parquet::Compression::Zstd,
          row_group_size: 2,
          bloom_filter_columns: ["trace_id"],
        )
        session.write_parquet(session.sql("SELECT * FROM src_pq"), "mem://sales.parquet", opts).should eq(4_i64)
        pq = session.register_parquet("pq_sales", "mem://sales.parquet")
        pq.metadata.row_groups.size.should eq(2)

        q1 = session.sql("SELECT id, price FROM pq_sales WHERE price > 250.0")
        exp1 = session.create_physical_plan(q1).explain
        exp1.should contain("row_groups=1/2")
        exp1.should contain("pruned=1")
        out1 = session.collect(q1)
        begin
          out1[0]["id"].as(Arrow::Int64Array).to_a.should eq([3_i64, 4_i64])
        ensure
          out1.each(&.release)
        end

        q2 = session.sql("SELECT id FROM pq_sales WHERE trace_id = 'target-rg2'")
        exp2 = session.create_physical_plan(q2).explain
        exp2.should contain("bloom_pruned=1")
        out2 = session.collect(q2)
        begin
          out2.sum(&.row_count).should eq(1)
          b2_mat = out2[0].selection ? Arrow::Kernels.compact(out2[0], pool) : out2[0].retain
          begin
            b2_mat["id"].as(Arrow::Int64Array).to_a.should eq([4_i64])
          ensure
            b2_mat.release
          end
        ensure
          out2.each(&.release)
        end
      ensure
        src.release
      end
    end
  end

  it "roundtrips SQL via Session#write_avro and register_avro" do
    with_checked_pool do |pool|
      session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
      ])
      batch = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["us", "eu", "us"], pool: pool),
        Arrow::Float64Array.from_values([10.0, 20.0, 30.0], pool: pool),
      ] of Arrow::ColumnArray)
      src = session.register_batches("src_avro", schema, [batch])
      begin
        session.write_avro(session.sql("SELECT * FROM src_avro"), "mem://sales.avro", codec: Arrow::Avro::OcfCodec::Snappy).should eq(3_i64)
        session.register_avro("avro_sales", "mem://sales.avro")
        out = session.collect(session.sql("SELECT region, SUM(amount) AS total FROM avro_sales GROUP BY region ORDER BY region"))
        begin
          out[0]["region"].as(Arrow::Utf8ViewArray).to_a.should eq(["eu", "us"])
          out[0]["total"].as(Arrow::Float64Array).to_a.should eq([20.0, 40.0])
        ensure
          out.each(&.release)
        end
      ensure
        src.release
      end
    end
  end

  it "roundtrips SQL via Session#write_orc and register_orc with stripe pruning" do
    with_checked_pool do |pool|
      session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: true),
        Arrow::Field.new("dept", Arrow::DataType.utf8_view, nullable: true),
      ])
      n = 200
      batch = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values((0...n).map(&.to_i64), pool: pool),
        Arrow::Utf8ViewArray.from_values((0...n).map { |i| i.even? ? "eng" : "ops" }, pool: pool),
      ] of Arrow::ColumnArray)
      src = session.register_batches("src_orc", schema, [batch])
      begin
        opts = Arrow::ORC::WriterOptions.new(compression: Arrow::ORC::CompressionKind::Zlib, stripe_rows: 50, row_index_stride: 25)
        session.write_orc(session.sql("SELECT * FROM src_orc"), "mem://emp.orc", opts).should eq(200_i64)
        tbl = session.register_orc("orc_emp", "mem://emp.orc")
        tbl.file_meta.stripe_count.should eq(4)

        q = session.sql("SELECT COUNT(*) AS cnt FROM orc_emp WHERE id >= 150")
        exp = session.create_physical_plan(q).explain
        exp.should contain("stripes=1/4")
        exp.should contain("pruned_stripes=3")
        out = session.collect(q)
        begin
          out[0]["cnt"].as(Arrow::Int64Array)[0].should eq(50_i64)
        ensure
          out.each(&.release)
        end
      ensure
        src.release
      end
    end
  end
end
