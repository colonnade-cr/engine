require "../spec_helper"

describe "QueryFlow VortexTable & VortexScanExec SQL Integration" do
  it "roundtrips SQL via Session#write_vortex and register_vortex with zone-map pruning, projection pushdown, and random access" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("price", Arrow::DataType.float64, nullable: false),
        Arrow::Field.new("unused", Arrow::DataType.utf8_view, nullable: false),
      ])

      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
        Arrow::Float64Array.from_values([5.0, 7.5, 10.0], pool: pool),
        Arrow::Utf8ViewArray.from_values(["a", "b", "c"], pool: pool),
      ] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([4_i64, 5_i64, 6_i64], pool: pool),
        Arrow::Float64Array.from_values([100.0, 105.0, 110.0], pool: pool),
        Arrow::Utf8ViewArray.from_values(["d", "e", "f"], pool: pool),
      ] of Arrow::ColumnArray)
      b3 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([7_i64, 8_i64, 9_i64], pool: pool),
        Arrow::Float64Array.from_values([500.0, 550.0, 600.0], pool: pool),
        Arrow::Utf8ViewArray.from_values(["g", "h", "i"], pool: pool),
      ] of Arrow::ColumnArray)

      src = session.register_batches("src", schema, [b1, b2, b3])
      begin
        opts = QueryFlow::Vortex::WriterOptions.new(chunk_rows: 3)
        session.write_vortex(session.sql("SELECT * FROM src"), "mem://sales.vortex", opts).should eq(9_i64)

        vtx = session.register_vortex("vtx_sales", "mem://sales.vortex")
        vtx.metadata.num_chunks.should eq(3)
        vtx.metadata.num_rows.should eq(9_i64)

        query = session.sql("SELECT id, price FROM vtx_sales WHERE price > 250.0")
        phys = session.create_physical_plan(query)
        explained = phys.explain
        explained.should contain("VortexScanExec")
        explained.should contain("chunks=1/3")
        explained.should contain("pruned=2")
        explained.should contain("projection=[id, price]")

        out = session.collect(query)
        begin
          out.size.should eq(1)
          out[0]["id"].as(Arrow::Int64Array).to_a.should eq([7_i64, 8_i64, 9_i64])
          out[0]["price"].as(Arrow::Float64Array).to_a.should eq([500.0, 550.0, 600.0])
        ensure
          out.each(&.release)
        end

        sl = vtx.read_slice(2_i64, 3_i64, pool, projection: [0, 2])
        begin
          sl["id"].as(Arrow::Int64Array).to_a.should eq([3_i64, 4_i64, 5_i64])
          sl["unused"].as(Arrow::Utf8ViewArray).to_a.should eq(["c", "d", "e"])
        ensure
          sl.release
        end

        taken = vtx.take_rows([0_i64, 2_i64, 7_i64, 8_i64], pool, projection: [0, 1])
        begin
          taken["id"].as(Arrow::Int64Array).to_a.should eq([1_i64, 3_i64, 8_i64, 9_i64])
          taken["price"].as(Arrow::Float64Array).to_a.should eq([5.0, 10.0, 550.0, 600.0])
        ensure
          taken.release
        end
      ensure
        src.release
      end
    end
  end

  it "supports multi-partition parallel VortexScanExec (output_partitioning / with_target_partitions) and enforces scan_bytes_limit" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([
        Arrow::Field.new("grp", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("val", Arrow::DataType.int64, nullable: false),
      ])

      batches = (0...8).map do |ci|
        grps = Array(String).new(10) { |i| "g#{i % 4}" }
        vals = Array(Int64).new(10) { |i| (ci * 10 + i + 1).to_i64 }
        Arrow::RecordBatch.new(schema, [
          Arrow::Utf8ViewArray.from_values(grps, pool: pool),
          Arrow::Int64Array.from_values(vals, pool: pool),
        ] of Arrow::ColumnArray)
      end

      store = QueryFlow::IOStore::MemoryObjectStore.new
      store.open_write("multi_chunk.vortex") do |io|
        QueryFlow::Vortex::Writer.write_batches(
          schema,
          batches,
          io,
          options: QueryFlow::Vortex::WriterOptions.new(chunk_rows: 10),
          pool: pool,
        )
      end
      batches.each(&.release)

      vtx_tbl = QueryFlow::Vortex::VortexTable.new(store, "multi_chunk.vortex", memory_pool: pool)
      vtx_tbl.metadata.num_chunks.should eq(8)

      base_exec = vtx_tbl.scan(nil, [] of QueryFlow::LogicalExpr, nil).as(QueryFlow::Vortex::VortexScanExec)
      base_exec.output_partitioning.partition_count.should eq(1)

      part_exec = base_exec.with_target_partitions(4).as(QueryFlow::Vortex::VortexScanExec)
      part_exec.output_partitioning.partition_count.should eq(4)
      part_exec.explain.should contain("partitions=4")

      ctx = QueryFlow::TaskContext.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      total_rows = 0_i64
      total_sum = 0_i64
      4.times do |p|
        out = part_exec.execute(p, ctx).collect_batches
        out.each do |b|
          total_rows += b.row_count.to_i64
          arr = b["val"].as(Arrow::Int64Array)
          b.row_count.times { |i| total_sum += arr.raw_value(i) }
          b.release
        end
      end
      total_rows.should eq(80_i64)
      total_sum.should eq((1..80).sum.to_i64)
      ctx.scanned_bytes.should be > 0_i64

      par_env = QueryFlow::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: 4)
      par_session = QueryFlow::Session.new(par_env)
      par_session.register_table("vtx_par", vtx_tbl)
      q = par_session.sql("SELECT grp, SUM(val) AS s, COUNT(*) AS c FROM vtx_par GROUP BY grp ORDER BY grp")
      phys = par_session.create_physical_plan(q)
      phys.explain.should contain("partitions=4")
      res = par_session.collect(q)
      begin
        sum_all = 0_i64
        cnt_all = 0_i64
        res.each do |b|
          s_col = b["s"].as(Arrow::Int64Array)
          c_col = b["c"].as(Arrow::Int64Array)
          b.row_count.times do |i|
            sum_all += s_col.raw_value(i)
            cnt_all += c_col.raw_value(i)
          end
        end
        cnt_all.should eq(80_i64)
        sum_all.should eq((1..80).sum.to_i64)
      ensure
        res.each(&.release)
      end

      tight_session = QueryFlow::Session.new(
        QueryFlow::RuntimeEnv.new(memory_pool: pool),
        config: QueryFlow::SessionConfig.new(scan_bytes_limit: 64_i64),
      )
      tight_session.register_table("vtx_tight", vtx_tbl)
      expect_raises(QueryFlow::ScanLimitError) do
        tight_session.collect(tight_session.sql("SELECT grp, val FROM vtx_tight"))
      end
    end
  end

  it "prunes SQL predicates on OR, !=, IN, NOT IN, BETWEEN, NOT BETWEEN, IS NULL, and IS NOT NULL" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      schema = Arrow::Schema.new([
        Arrow::Field.new("k", Arrow::DataType.int64, nullable: true),
        Arrow::Field.new("tag", Arrow::DataType.utf8_view, nullable: true),
      ])

      b0 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_nullable([10_i64, 10_i64, 10_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable([nil, nil, nil], pool: pool),
      ] of Arrow::ColumnArray)
      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_nullable([100_i64, 150_i64, 200_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["a", nil, "b"], pool: pool),
      ] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_nullable([500_i64, 600_i64, 700_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["x", "y", "z"], pool: pool),
      ] of Arrow::ColumnArray)

      store = QueryFlow::IOStore::MemoryObjectStore.new
      session.object_stores.register("zp", store)
      store.open_write("prune.vortex") do |io|
        QueryFlow::Vortex::Writer.write_batches(schema, [b0, b1, b2], io, QueryFlow::Vortex::WriterOptions.new(chunk_rows: 3), pool: pool)
      end
      b0.release
      b1.release
      b2.release

      session.register_vortex("p", "zp://prune.vortex")

      [
        {"SELECT k FROM p WHERE k = 10 OR k = 600", "pruned=1", 4},
        {"SELECT k FROM p WHERE k != 10", "pruned=1", 6},
        {"SELECT k FROM p WHERE k IN (10, 150)", "pruned=1", 4},
        {"SELECT k FROM p WHERE k NOT IN (10, 999)", "pruned=1", 6},
        {"SELECT k FROM p WHERE k BETWEEN 100 AND 200", "pruned=2", 3},
        {"SELECT k FROM p WHERE k NOT BETWEEN 50 AND 300", "pruned=1", 6},
        {"SELECT k FROM p WHERE tag IS NULL", "pruned=1", 4},
        {"SELECT k FROM p WHERE tag IS NOT NULL", "pruned=1", 5},
      ].each do |sql, exp_pruned, exp_rows|
        q = session.sql(sql)
        session.create_physical_plan(q).explain.should contain(exp_pruned)
        out = session.collect(q)
        begin
          out.sum(&.row_count).should eq(exp_rows)
        ensure
          out.each(&.release)
        end
      end
    end
  end

  it "supports fused FSST equality/LIKE late materialization and VortexScanExec#with_preserve_dictionary end-to-end" do
    with_checked_pool do |pool|
      n = 1_500
      services = ["api-gateway", "checkout-service", "auth-service-production-east", "billing-worker", "search-indexer"]
      regions = ["us-east-1", "eu-west-1", "ap-northeast-1"]

      raw_ids = Array(Int64).new(n) { |i| i.to_i64 }
      raw_tids = Array(String).new(n) { |i| sprintf("%032x", i // 4) }
      raw_svcs = Array(String?).new(n) { |i| i % 15 == 0 ? nil : services[i % services.size] }
      raw_regs = Array(String).new(n) { |i| regions[(i * 7) % regions.size] }
      raw_lat = Array(Int64).new(n) { |i| (i % 100 + 1).to_i64 }

      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("trace_id", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("latency", Arrow::DataType.int64, nullable: false),
      ])

      batch = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values(raw_ids, pool: pool),
        Arrow::Utf8ViewArray.from_values(raw_tids, pool: pool),
        Arrow::Utf8ViewArray.from_nullable(raw_svcs, pool: pool),
        Arrow::Utf8ViewArray.from_values(raw_regs, pool: pool),
        Arrow::Int64Array.from_values(raw_lat, pool: pool),
      ] of Arrow::ColumnArray)

      io = IO::Memory.new
      writer = QueryFlow::Vortex::Writer.new(io, schema, QueryFlow::Vortex::WriterOptions.new(chunk_rows: 500))
      begin
        writer.write_batch(batch, pool)
        writer.finish(pool)
      ensure
        batch.release
      end

      store = QueryFlow::IOStore::MemoryObjectStore.new
      store.put("spans.vortex", io.to_slice)

      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      session.object_stores.register("mem", store)
      tbl = session.register_vortex("spans", "mem://spans.vortex")

      # Equality late materialization
      target = sprintf("%032x", 150)
      out = session.collect(session.sql("SELECT id, trace_id, service FROM spans WHERE trace_id = '#{target}'"))
      begin
        out.sum(&.row_count).should eq(4)
      ensure
        out.each(&.release)
      end

      # LIKE with LIMIT
      like_out = session.collect(session.sql("SELECT id, trace_id FROM spans WHERE trace_id LIKE '%000000000000000%' LIMIT 10"))
      begin
        like_out.sum(&.row_count).should eq(10)
      ensure
        like_out.each(&.release)
      end

      # VortexScanExec#with_preserve_dictionary fed into HashAggregateExec
      agg_input = tbl.scan([2, 4], [] of QueryFlow::LogicalExpr, nil).as(QueryFlow::Vortex::VortexScanExec).with_preserve_dictionary(true)
      agg_schema = Arrow::Schema.new([
        Arrow::Field.new("service", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("cnt", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("sum_lat", Arrow::DataType.int64, nullable: true),
      ])
      agg_plan = QueryFlow::Physical::HashAggregateExec.new(
        agg_input,
        [QueryFlow::PhysicalColumn.new("service", 0, Arrow::DataType.utf8_view, true)] of QueryFlow::PhysicalExpr,
        [
          QueryFlow::Physical::PhysicalAggregateSpec.new(QueryFlow::AggregateFunc::Count, nil, "cnt"),
          QueryFlow::Physical::PhysicalAggregateSpec.new(
            QueryFlow::AggregateFunc::Sum,
            QueryFlow::PhysicalColumn.new("latency", 1, Arrow::DataType.int64, false),
            "sum_lat",
          ),
        ],
        agg_schema,
      )

      expected_counts = Hash(String?, Int64).new(0_i64)
      expected_sums = Hash(String?, Int64).new(0_i64)
      n.times do |i|
        expected_counts[raw_svcs[i]] += 1_i64
        expected_sums[raw_svcs[i]] += raw_lat[i]
      end

      ctx = QueryFlow::TaskContext.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      actual_counts = Hash(String?, Int64).new
      actual_sums = Hash(String?, Int64).new
      agg_stream = agg_plan.execute(0, ctx)
      begin
        agg_stream.each_batch do |b|
          begin
            svc_col = b["service"]
            cnt_col = b["cnt"].as(Arrow::Int64Array)
            sum_col = b["sum_lat"].as(Arrow::Int64Array)
            b.row_count.times do |r|
              key = case svc_col
                    when Arrow::DictionaryArray then svc_col.value_string_at?(r)
                    when Arrow::Utf8ViewArray   then svc_col[r]
                    else                             raise "Unexpected group column: #{svc_col.class}"
                    end
              actual_counts[key] = cnt_col.raw_value(r)
              actual_sums[key] = sum_col.raw_value(r)
            end
          ensure
            b.release
          end
        end
      ensure
        agg_stream.close
      end
      actual_counts.should eq(expected_counts)
      actual_sums.should eq(expected_sums)
    end
  end
end
