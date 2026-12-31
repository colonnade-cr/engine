require "../spec_helper"

# Custom TableProvider counting how many times #scan/#execute runs (for SharedCte tests)
# and supporting multi-partition scanning + custom TableStatistics (for CBO + Parallelism tests).
private class ScanCounter
  @count = Atomic(Int32).new(0)

  def inc : Nil
    @count.add(1)
  end

  def get : Int32
    @count.get
  end
end

private class CountingMultiPartitionTable
  include QueryFlow::TableProvider

  getter schema : Arrow::Schema
  getter batches : Array(Arrow::RecordBatch)
  getter scan_executions = ScanCounter.new
  @stats : QueryFlow::TableStatistics?

  def initialize(@schema, @batches, @stats = nil)
  end

  def statistics : QueryFlow::TableStatistics?
    @stats
  end

  def scan(
    projection : Array(Int32)?,
    filters : Array(QueryFlow::LogicalExpr),
    fetch : Int64?,
  ) : QueryFlow::ExecutionPlan
    CountingMultiPartExec.new(@schema, @batches, projection, fetch, @scan_executions, @stats)
  end
end

private class CountingMultiPartExec < QueryFlow::ExecutionPlan
  getter schema : Arrow::Schema

  def initialize(
    @full_schema : Arrow::Schema,
    @batches : Array(Arrow::RecordBatch),
    @projection : Array(Int32)?,
    @fetch : Int64?,
    @counter : ScanCounter,
    @stats : QueryFlow::TableStatistics?,
  )
    @schema = @projection ? @full_schema.project(@projection.not_nil!) : @full_schema
  end

  def boundedness : QueryFlow::Boundedness
    QueryFlow::Boundedness::Bounded
  end

  def statistics : QueryFlow::TableStatistics?
    @stats
  end

  def output_partitioning : QueryFlow::Partitioning
    QueryFlow::Partitioning::Unknown.new(Math.max(1, @batches.size))
  end

  def children : Array(QueryFlow::ExecutionPlan)
    [] of QueryFlow::ExecutionPlan
  end

  def execute(partition : Int32, context : QueryFlow::TaskContext) : QueryFlow::RecordBatchStream
    @counter.inc if partition == 0
    slice = partition < @batches.size ? [@batches[partition]] : [] of Arrow::RecordBatch
    QueryFlow::Physical::MemorySourceExec.new(@full_schema, slice, @projection, @fetch).execute(0, context)
  end

  def describe(io : IO, indent : Int32 = 0) : Nil
    write_line(io, indent, "CountingMultiPartExec: partitions=#{output_partitions}")
  end
end

describe "Production Readiness: CBO, FilterPushdown, SharedCTE, Spill, Timeouts, Thread Safety" do
  it "keeps MemoryCatalogProvider and MemorySchemaProvider thread-safe under concurrent register/lookup" do
    cat = QueryFlow::MemoryCatalogProvider.new
    schema_p = cat.schema?("public").not_nil!
    t_schema = Arrow::Schema.new([
      Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
    ])

    done = Channel(Nil).new(8)
    8.times do |w|
      spawn do
        25.times do |i|
          name = "tbl_#{w}_#{i}"
          schema_p.register_table(name, QueryFlow::MemoryTable.new(t_schema, [] of Arrow::RecordBatch))
          schema_p.table?(name).should_not be_nil
          schema_p.table_names.size.should be > 0
        end
        done.send(nil)
      end
    end
    8.times { done.receive }
    schema_p.table_names.size.should eq(200)
  end

  it "uses TableStatistics & ColumnStatistics in OptimizeJoinBuildSide and FilterExec selectivity" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      schema = Arrow::Schema.new([
        Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("v", Arrow::DataType.utf8_view, nullable: false),
      ])

      # Both tables have 1 batch of 2 rows in memory, but custom stats report left=10 rows (100B) and right=1_000_000 rows (10MB)
      small_stats = QueryFlow::TableStatistics.new(
        row_count: 10_i64,
        total_byte_size: 100_i64,
        column_statistics: {
          "k" => QueryFlow::ColumnStatistics.new(
            min_value: QueryFlow::ScalarValue.from(1_i64),
            max_value: QueryFlow::ScalarValue.from(10_i64),
            null_count: 0_i64,
            distinct_count: 10_i64,
          ),
        }
      )
      large_stats = QueryFlow::TableStatistics.new(
        row_count: 1_000_000_i64,
        total_byte_size: 10_000_000_i64,
        column_statistics: {
          "k" => QueryFlow::ColumnStatistics.new(
            min_value: QueryFlow::ScalarValue.from(1_i64),
            max_value: QueryFlow::ScalarValue.from(1_000_000_i64),
            null_count: 0_i64,
            distinct_count: 100_000_i64,
          ),
        }
      )

      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["a", "b"], pool: pool),
      ] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["x", "y"], pool: pool),
      ] of Arrow::ColumnArray)

      session.register_table("small_t", CountingMultiPartitionTable.new(schema, [b1], small_stats))
      session.register_table("large_t", CountingMultiPartitionTable.new(schema, [b2], large_stats))

      begin
        # OptimizeJoinBuildSide should choose build=left because small_t has smaller total_byte_size
        phys = session.create_physical_plan(session.sql("SELECT s.k, l.v FROM small_t s INNER JOIN large_t l ON s.k = l.k"))
        phys.explain.should contain("build=left")

        # FilterExec selectivity uses distinct_count (1_000_000 / 100_000 = 10) instead of hardcoded n // 2 (500_000)
        filt_phys = session.create_physical_plan(session.sql("SELECT k FROM large_t WHERE k = 42"))
        filt_phys.estimated_row_count.not_nil!.should eq(10_i64)
      ensure
        b1.release
        b2.release
      end
    end
  end

  it "pushes filters through Join, Aggregate, and Window in FilterPushdown" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("grp", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("val", Arrow::DataType.int64, nullable: false),
      ])
      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["a", "b", "a"], pool: pool),
        Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64], pool: pool),
      ] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["a", "b", "a"], pool: pool),
        Arrow::Int64Array.from_values([100_i64, 200_i64, 300_i64], pool: pool),
      ] of Arrow::ColumnArray)
      t1 = session.register_batches("left_t", schema, [b1])
      t2 = session.register_batches("right_t", schema, [b2])

      begin
        # 1. Push left-only and right-only predicates below Inner Join
        j_plan = session.optimize(session.sql("SELECT l.id, r.val FROM left_t l INNER JOIN right_t r ON l.id = r.id WHERE l.grp = 'a' AND r.val > 150"))
        exp = j_plan.explain
        # Filters must appear BELOW the Join node (higher indent than Join)
        join_line = exp.lines.index!(&.includes?("Join:"))
        filter_lines = exp.lines.each_with_index.select { |line, _| line.includes?("Filter:") }.map(&.[1]).to_a
        filter_lines.size.should eq(2)
        filter_lines.all? { |idx| idx > join_line }.should be_true

        # 2. Push group-key predicate below Aggregate
        agg_plan = session.optimize(session.sql("SELECT grp, s FROM (SELECT grp, SUM(val) AS s FROM left_t GROUP BY grp) sub WHERE grp = 'a'"))
        agg_exp = agg_plan.explain
        agg_line = agg_exp.lines.index!(&.includes?("Aggregate:"))
        agg_filter_line = agg_exp.lines.index!(&.includes?("Filter:"))
        agg_filter_line.should be > agg_line

        # 3. Push PARTITION BY predicate below Window
        win_plan = session.optimize(session.sql("SELECT grp, rn FROM (SELECT grp, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY val) AS rn FROM left_t) sub WHERE grp = 'a'"))
        win_exp = win_plan.explain
        win_line = win_exp.lines.index!(&.includes?("Window:"))
        win_filter_line = win_exp.lines.index!(&.includes?("Filter:"))
        win_filter_line.should be > win_line

        # Verify results remain exact
        res = session.collect(win_plan)
        begin
          res[0]["grp"].as(Arrow::Utf8ViewArray).to_a.should eq(["a", "a"])
          res[0]["rn"].as(Arrow::Int64Array).to_a.should eq([1_i64, 2_i64])
        ensure
          res.each(&.release)
        end
      ensure
        t1.release
        t2.release
      end
    end
  end

  it "materializes multi-referenced CTEs once via SharedCteExec and supports multi-partition leaf scans in CombinePartialFinalAggregate" do
    with_checked_pool do |pool|
      env = QueryFlow::RuntimeEnv.new(memory_pool: pool, target_partitions: 2)
      session = QueryFlow::Session.new(env)
      schema = Arrow::Schema.new([
        Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("v", Arrow::DataType.int64, nullable: false),
      ])
      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Int64Array.from_values([10_i64, 20_i64], pool: pool),
      ] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Int64Array.from_values([30_i64, 40_i64], pool: pool),
      ] of Arrow::ColumnArray)

      custom_tbl = CountingMultiPartitionTable.new(schema, [b1, b2])
      session.register_table("mp_data", custom_tbl)

      begin
        # 1. CombinePartialFinalAggregate works on custom non-MemorySourceExec multi-partition leaf scan
        agg_phys = session.create_physical_plan(session.sql("SELECT k, SUM(v) AS s FROM mp_data GROUP BY k ORDER BY k ASC"))
        agg_phys.explain.should contain("mode=Partial")
        agg_phys.explain.should contain("mode=Final")
        agg_out = session.collect(session.sql("SELECT k, SUM(v) AS s FROM mp_data GROUP BY k ORDER BY k ASC"))
        begin
          agg_out[0]["s"].as(Arrow::Int64Array).to_a.should eq([40_i64, 60_i64])
        ensure
          agg_out.each(&.release)
        end

        # 2. Multi-referenced CTE scans underlying table ONLY ONCE
        before_scans = custom_tbl.scan_executions.get
        cte_out = session.collect(session.sql(<<-SQL))
          WITH base AS (SELECT k, SUM(v) AS total FROM mp_data GROUP BY k)
          SELECT a.k, a.total + b.total AS doubled
          FROM base a
          INNER JOIN base b ON a.k = b.k
          ORDER BY a.k ASC
        SQL
        begin
          (custom_tbl.scan_executions.get - before_scans).should eq(1)
          cte_out[0]["doubled"].as(Arrow::Int64Array).to_a.should eq([80_i64, 120_i64])
        ensure
          cte_out.each(&.release)
        end

        # 3. RuntimeEnv.default_parallel constructs cleanly
        par_env = QueryFlow::RuntimeEnv.default_parallel(memory_pool: pool)
        par_env.target_partitions.should be >= 1
      ensure
        b1.release
        b2.release
      end
    end
  end

  it "streams ExternalSortExec, HashAggregateExec, and HashJoinExec spills to disk and supports nested spill codec" do
    with_checked_pool do |pool|
      disk = QueryFlow::DiskManager.new
      begin
        # 1. ColumnarSpillCodec round-trip for Int8/16/UInt8/16/32/64 + ListArray + StructArray + accurate string byte estimation
        nested_schema = Arrow::Schema.new([
          Arrow::Field.new("i8", Arrow::DataType.int8, nullable: false),
          Arrow::Field.new("u16", Arrow::DataType.uint16, nullable: false),
          Arrow::Field.new("str", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("lst", Arrow::DataType.list(Arrow::DataType.int64), nullable: true),
        ])
        nb = Arrow::RecordBatch.new(nested_schema, [
          Arrow::Int8Array.from_values([1_i8, -2_i8, 3_i8], pool: pool),
          Arrow::UInt16Array.from_values([100_u16, 200_u16, 300_u16], pool: pool),
          Arrow::Utf8ViewArray.from_values(["a" * 500, "b" * 500, "c" * 500], pool: pool),
          Arrow::ListArray.from_int64_lists([[1_i64, 2_i64], nil, [3_i64]], pool: pool),
        ] of Arrow::ColumnArray)
        begin
          # estimate_batch_bytes accounts for the 1500+ string outline bytes!
          QueryFlow::ColumnarSpillCodec.estimate_batch_bytes(nb).should be >= 1500_i64
          sf = disk.spill_batches([nb], pool)
          reader = disk.open_spill_reader(sf, nested_schema, pool)
          begin
            loaded = reader.next_batch.not_nil!
            begin
              loaded["i8"].as(Arrow::Int8Array).to_a.should eq([1_i8, -2_i8, 3_i8])
              loaded["u16"].as(Arrow::UInt16Array).to_a.should eq([100_u16, 200_u16, 300_u16])
              loaded["str"].as(Arrow::Utf8ViewArray)[0].should eq("a" * 500)
              loaded["lst"].as(Arrow::ListArray).list_length(0).should eq(2)
              loaded["lst"].null?(1).should be_true
            ensure
              loaded.release
            end
            reader.next_batch.should be_nil
          ensure
            reader.close
            disk.delete_spill(sf)
          end
        ensure
          nb.release
        end

        # 2. Wired ExternalSortExec + HashAggregateExec spill + HashJoinExec Grace Hash Join spill via RuntimeEnv + SessionConfig
        env = QueryFlow::RuntimeEnv.new(memory_pool: pool, disk_manager: disk, spill_memory_budget: 256_i64)
        cfg = QueryFlow::SessionConfig.new(spill_memory_budget: 256_i64, batch_size: 4)
        session = QueryFlow::Session.new(env, config: cfg)

        s_schema = Arrow::Schema.new([
          Arrow::Field.new("k", Arrow::DataType.int32, nullable: false),
          Arrow::Field.new("u8", Arrow::DataType.uint8, nullable: false),
          Arrow::Field.new("v", Arrow::DataType.int64, nullable: false),
        ])
        batches_in = (0...5).map do |bi|
          Arrow::RecordBatch.new(s_schema, [
            Arrow::Int32Array.from_values((0...10).map { |i| ((bi * 10 + i) % 15).to_i32 }, pool: pool),
            Arrow::UInt8Array.from_values((0...10).map { |i| ((bi * 10 + i) % 250).to_u8 }, pool: pool),
            Arrow::Int64Array.from_values((0...10).map { |i| (50 - (bi * 10 + i)).to_i64 }, pool: pool),
          ] of Arrow::ColumnArray)
        end
        tbl = session.register_batches("spill_t", s_schema, batches_in)

        dim_schema = Arrow::Schema.new([
          Arrow::Field.new("dk", Arrow::DataType.int32, nullable: false),
          Arrow::Field.new("label", Arrow::DataType.utf8_view, nullable: false),
        ])
        dim_batches = (0...3).map do |bi|
          Arrow::RecordBatch.new(dim_schema, [
            Arrow::Int32Array.from_values((0...5).map { |i| (bi * 5 + i).to_i32 }, pool: pool),
            Arrow::Utf8ViewArray.from_values((0...5).map { |i| "lbl_#{bi * 5 + i}" }, pool: pool),
          ] of Arrow::ColumnArray)
        end
        dim_tbl = session.register_batches("dim_t", dim_schema, dim_batches)

        begin
          # Sort plan wires ExternalSortExec automatically when disk_manager + spill_memory_budget configured!
          sort_phys = session.create_physical_plan(session.sql("SELECT k, u8, v FROM spill_t ORDER BY v ASC"))
          sort_phys.explain.should contain("ExternalSortExec")
          sorted = session.collect(session.sql("SELECT k, u8, v FROM spill_t ORDER BY v ASC"))
          begin
            all_v = sorted.flat_map { |b| b["v"].as(Arrow::Int64Array).to_a.compact }
            all_v.should eq((1_i64..50_i64).to_a)
          ensure
            sorted.each(&.release)
          end

          # Spilling HashAggregateExec produces exact results
          agg_spills_before = disk.spill_files_created
          agg_out = session.collect(session.sql("SELECT k, SUM(v) AS s, COUNT(*) AS c FROM spill_t GROUP BY k ORDER BY k ASC"))
          begin
            disk.spill_files_created.should be > agg_spills_before
            total_c = agg_out.sum { |b| b["c"].as(Arrow::Int64Array).to_a.compact.sum }
            total_c.should eq(50_i64)
          ensure
            agg_out.each(&.release)
          end

          # Spilling Grace HashJoinExec produces exact results
          join_spills_before = disk.spill_files_created
          join_out = session.collect(session.sql("SELECT s.k, d.label FROM spill_t s INNER JOIN dim_t d ON s.k = d.dk"))
          begin
            disk.spill_files_created.should be > join_spills_before
            total_joined = join_out.sum(&.row_count)
            total_joined.should eq(50)
          ensure
            join_out.each(&.release)
          end

          disk.active_spill_files.should eq(0_i64)
        ensure
          tbl.release
          dim_tbl.release
        end
      ensure
        disk.cleanup
      end
    end
  end

  it "enforces max_groups CardinalityLimitError, query_timeout QueryTimeoutError, and cooperative QueryCancelledError" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([
        Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("v", Arrow::DataType.int64, nullable: false),
      ])
      batch = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values((1_i64..20_i64).to_a, pool: pool),
        Arrow::Int64Array.from_values((1_i64..20_i64).to_a, pool: pool),
      ] of Arrow::ColumnArray)

      # 1. max_groups raises CardinalityLimitError
      cfg_card = QueryFlow::SessionConfig.new(max_groups: 5_i64)
      s_card = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool), config: cfg_card)
      t1 = s_card.register_batches("data", schema, [batch.retain])
      begin
        expect_raises(QueryFlow::CardinalityLimitError) do
          s_card.collect(s_card.sql("SELECT k, SUM(v) FROM data GROUP BY k"))
        end
      ensure
        t1.release
      end

      # 2. Cooperative cancellation aborts blocking operators immediately
      s_cancel = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      t2 = s_cancel.register_batches("data", schema, [batch.retain])
      begin
        tok = QueryFlow::CancellationToken.new
        tok.cancel("user aborted")
        expect_raises(QueryFlow::QueryCancelledError, /user aborted/) do
          s_cancel.execute_stream(s_cancel.sql("SELECT k, SUM(v) FROM data GROUP BY k"), tok).collect_batches
        end
        expect_raises(QueryFlow::QueryCancelledError) do
          s_cancel.execute_stream(s_cancel.sql("SELECT k, v FROM data ORDER BY v DESC"), tok).collect_batches
        end
        expect_raises(QueryFlow::QueryCancelledError) do
          s_cancel.execute_stream(s_cancel.sql("SELECT k, ROW_NUMBER() OVER (ORDER BY v) FROM data"), tok).collect_batches
        end
      ensure
        t2.release
      end

      # 3. Expired query_timeout raises QueryTimeoutError
      cfg_to = QueryFlow::SessionConfig.new(query_timeout: -1.millisecond)
      s_to = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool), config: cfg_to)
      t3 = s_to.register_batches("data", schema, [batch.retain])
      begin
        expect_raises(QueryFlow::QueryTimeoutError) do
          s_to.collect(s_to.sql("SELECT k, SUM(v) FROM data GROUP BY k"))
        end
      ensure
        t3.release
      end

      batch.release
    end
  end

  it "enforces per-query scan_bytes_limit (ScanLimitError), memory_limit_bytes, multi-worker DiskManager, RuntimeEnv#spawn_work, and Session thread safety" do
    with_checked_pool do |pool|
      # 1. Multi-worker DiskManager concurrent spill/read/delete with zero leaks
      disk = QueryFlow::DiskManager.new(io_workers: 4)
      disk.io_workers.should eq(4)
      begin
        s_schema = Arrow::Schema.new([
          Arrow::Field.new("v", Arrow::DataType.int64, nullable: false),
        ])
        env_par = QueryFlow::RuntimeEnv.default_parallel(memory_pool: pool)
        done = Channel(Nil).new(8)
        8.times do |w|
          env_par.spawn_work do
            b = Arrow::RecordBatch.new(s_schema, [
              Arrow::Int64Array.from_values([w.to_i64, (w * 10).to_i64], pool: pool),
            ] of Arrow::ColumnArray)
            begin
              sf = disk.spill_batches([b], pool)
              loaded = disk.read_spill(sf, s_schema, pool)
              begin
                loaded.size.should eq(1)
                loaded[0]["v"].as(Arrow::Int64Array).to_a.should eq([w.to_i64, (w * 10).to_i64])
              ensure
                loaded.each(&.release)
              end
              disk.delete_spill(sf)
            ensure
              b.release
            end
            done.send(nil)
          end
        end
        8.times { done.receive }
        disk.spill_files_created.should eq(8_i64)
        disk.active_spill_files.should eq(0_i64)
      ensure
        disk.cleanup
      end

      # 2. Per-query scan_bytes_limit raises ScanLimitError on MemorySourceExec & ChannelSourceExec with zero leaks
      schema = Arrow::Schema.new([
        Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("payload", Arrow::DataType.utf8_view, nullable: false),
      ])
      batches = (0...4).map do |i|
        Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values((0...16).map { |j| (i * 16 + j).to_i64 }, pool: pool),
          Arrow::Utf8ViewArray.from_values((0...16).map { |j| "x" * 64 + "#{i}_#{j}" }, pool: pool),
        ] of Arrow::ColumnArray)
      end

      begin
        # TaskContext atomic counter
        ctx = QueryFlow::TaskContext.new(QueryFlow::RuntimeEnv.new(memory_pool: pool), scan_bytes_limit: 500_i64)
        ctx.record_scan_bytes!(200_i64).should eq(200_i64)
        ctx.scanned_bytes.should eq(200_i64)
        err = expect_raises(QueryFlow::ScanLimitError) { ctx.record_scan_bytes!(400_i64) }
        err.scanned_bytes.should eq(600_i64)
        err.limit_bytes.should eq(500_i64)

        # Session with tight scan_bytes_limit aborts MemorySourceExec cleanly
        s_scan = QueryFlow::Session.new(
          QueryFlow::RuntimeEnv.new(memory_pool: pool),
          config: QueryFlow::SessionConfig.new(scan_bytes_limit: 512_i64)
        )
        t_scan = s_scan.register_batches("big", schema, batches.map(&.retain))
        begin
          expect_raises(QueryFlow::ScanLimitError) do
            s_scan.collect(s_scan.sql("SELECT k, payload FROM big"))
          end
        ensure
          t_scan.release
        end

        # ChannelSourceExec enforces scan_bytes_limit cleanly
        ch = Channel(QueryFlow::StreamMessage).new(4)
        ch.send(batches[0].retain)
        ch.send(QueryFlow::EndOfStream.new)
        s_ch = QueryFlow::Session.new(
          QueryFlow::RuntimeEnv.new(memory_pool: pool),
          config: QueryFlow::SessionConfig.new(scan_bytes_limit: 128_i64)
        )
        s_ch.register_stream("live_big", schema, ch)
        expect_raises(QueryFlow::ScanLimitError) do
          s_ch.collect(s_ch.table("live_big"))
        end

        # 3. Per-query memory_limit_bytes enforces MemoryLimitError cleanly
        s_mem = QueryFlow::Session.new(
          QueryFlow::RuntimeEnv.new(memory_pool: pool),
          config: QueryFlow::SessionConfig.new(memory_limit_bytes: 128_i64)
        )
        t_mem = s_mem.register_batches("big_mem", schema, batches.map(&.retain))
        begin
          expect_raises(QueryFlow::MemoryLimitError) do
            s_mem.collect(s_mem.sql("SELECT k, COUNT(*) FROM big_mem GROUP BY k"))
          end
        ensure
          t_mem.release
        end

        # 4. Concurrent Session#dialect= and Session#config= thread safety
        s_conc = QueryFlow::Session.new(QueryFlow::RuntimeEnv.default_parallel(memory_pool: pool))
        conc_done = Channel(Nil).new(4)
        4.times do |i|
          s_conc.runtime_env.spawn_work do
            20.times do |j|
              s_conc.config = QueryFlow::SessionConfig.new(batch_size: 1024 + i * 100 + j)
              s_conc.dialect = SqlParser::StreamingDialect.new
              s_conc.config.batch_size.should be >= 1024
              s_conc.dialect.should_not be_nil
            end
            conc_done.send(nil)
          end
        end
        4.times { conc_done.receive }
      ensure
        batches.each(&.release)
      end
    end
  end
end
