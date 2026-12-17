require "../spec_helper"

include Querious::DSL

private def make_sales_batch(
  schema : Querious::Columnar::Schema,
  pool : Querious::Columnar::MemoryPool,
  ts : Array(Int64),
  regions : Array(String?),
  amounts : Array(Float64?),
) : Querious::Columnar::RecordBatch
  Querious::Columnar::RecordBatch.new(schema, [
    Querious::Columnar::Int64Array.from_values(ts, pool: pool, data_type: Querious::Columnar::DataType.timestamp),
    Querious::Columnar::Utf8ViewArray.from_nullable(regions, pool: pool),
    Querious::Columnar::Float64Array.from_nullable(amounts, pool: pool),
  ] of Querious::Columnar::ColumnArray)
end

describe Querious::Physical::HashAggregateExec do
  sales_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp, nullable: false),
    Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: true),
    Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: true),
  ])

  it "computes bounded grouped aggregations across multiple batches with SQL null semantics" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      b1 = make_sales_batch(sales_schema, pool, [1_i64, 2_i64, 3_i64], ["east", "west", nil], [10.0, 20.0, nil])
      b2 = make_sales_batch(sales_schema, pool, [4_i64, 5_i64], ["east", "east"], [nil, 30.0])
      tbl = session.register_batches("sales", sales_schema, [b1, b2])

      plan = session.table("sales").aggregate(
        group_by: ["region"],
        aggs: [
          count_all.alias("cnt_all"),
          col("amount").count.alias("cnt_val"),
          col("amount").sum.alias("total"),
          col("amount").avg.alias("avg_amt"),
          col("amount").min.alias("min_amt"),
          col("amount").max.alias("max_amt"),
          col("amount").first.alias("first_amt"),
          col("amount").last.alias("last_amt"),
        ]
      )

      batches = session.collect(plan)
      batches.size.should eq(1)
      out = batches[0]

      rows = {} of String? => Hash(String, Int64 | Float64 | Nil)
      out.row_count.times do |i|
        key = out["region"].as(Querious::Columnar::Utf8ViewArray)[i]
        rows[key] = {
          "cnt_all"   => out["cnt_all"].as(Querious::Columnar::Int64Array)[i],
          "cnt_val"   => out["cnt_val"].as(Querious::Columnar::Int64Array)[i],
          "total"     => out["total"].as(Querious::Columnar::Float64Array)[i],
          "avg_amt"   => out["avg_amt"].as(Querious::Columnar::Float64Array)[i],
          "min_amt"   => out["min_amt"].as(Querious::Columnar::Float64Array)[i],
          "max_amt"   => out["max_amt"].as(Querious::Columnar::Float64Array)[i],
          "first_amt" => out["first_amt"].as(Querious::Columnar::Float64Array)[i],
          "last_amt"  => out["last_amt"].as(Querious::Columnar::Float64Array)[i],
        }
      end

      rows["east"].should eq({
        "cnt_all" => 3_i64, "cnt_val" => 2_i64, "total" => 40.0, "avg_amt" => 20.0,
        "min_amt" => 10.0, "max_amt" => 30.0, "first_amt" => 10.0, "last_amt" => 30.0,
      })
      rows["west"].should eq({
        "cnt_all" => 1_i64, "cnt_val" => 1_i64, "total" => 20.0, "avg_amt" => 20.0,
        "min_amt" => 20.0, "max_amt" => 20.0, "first_amt" => 20.0, "last_amt" => 20.0,
      })
      # All-null group has cnt_all=1, cnt_val=0, sum/avg/min/max=nil
      rows[nil].should eq({
        "cnt_all" => 1_i64, "cnt_val" => 0_i64, "total" => nil, "avg_amt" => nil,
        "min_amt" => nil, "max_amt" => nil, "first_amt" => nil, "last_amt" => nil,
      })

      batches.each(&.release)
      tbl.release
    end
  end

  it "computes global 0-key aggregation on empty input (1 row: COUNT=0, SUM=NULL)" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      tbl = session.register_batches("empty", sales_schema, [] of Querious::Columnar::RecordBatch)

      plan = session.table("empty").aggregate(
        group_by: [] of String,
        aggs: [count_all.alias("cnt"), col("amount").sum.alias("total")]
      )

      batches = session.collect(plan)
      batches.size.should eq(1)
      batches[0]["cnt"].as(Querious::Columnar::Int64Array).to_a.should eq([0_i64])
      batches[0]["total"].as(Querious::Columnar::Float64Array).to_a.should eq([nil])

      batches.each(&.release)
      tbl.release
    end
  end

  it "streams TumbleWindow aggregations, drops late data, and evicts closed windows on Watermark" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("tumble-spec", maximum: 2)
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

      ch = Channel(Querious::StreamMessage).new(8)
      session.register_stream("events", sales_schema, ch)

      ctx.spawn do
        # Window size = 10ns: [0, 10) and [10, 20)
        ch.send(make_sales_batch(sales_schema, pool, [2_i64, 5_i64, 12_i64], ["east", "east", "east"], [10.0, 15.0, 100.0]))
        # Advance watermark to 10 -> closes [0, 10) immediately!
        ch.send(Querious::Watermark.new(10_i64))
        # Late event at ts=4 (window [0, 10) already closed!) + on-time event at ts=18
        ch.send(make_sales_batch(sales_schema, pool, [4_i64, 18_i64], ["east", "west"], [999.0, 50.0]))
        # Advance watermark to 20 -> closes [10, 20)
        ch.send(Querious::Watermark.new(20_i64))
        ch.send(Querious::EndOfStream.new)
      end

      query = session.table("events").tumble(
        "ts",
        10.nanoseconds,
        group_by: ["region"],
        aggs: [col("amount").sum.alias("rev"), count_all.alias("cnt")]
      )

      emitted = [] of {Int64, Int64, String?, Float64?, Int64?}
      watermarks = [] of Int64

      session.execute_stream(query).each_message do |msg|
        case msg
        when Querious::Columnar::RecordBatch
          ws = msg["window_start"].as(Querious::Columnar::Int64Array)
          we = msg["window_end"].as(Querious::Columnar::Int64Array)
          reg = msg["region"].as(Querious::Columnar::Utf8ViewArray)
          rev = msg["rev"].as(Querious::Columnar::Float64Array)
          cnt = msg["cnt"].as(Querious::Columnar::Int64Array)
          msg.row_count.times do |i|
            emitted << {ws[i].not_nil!, we[i].not_nil!, reg[i], rev[i], cnt[i]}
          end
          msg.release
        when Querious::Watermark
          watermarks << msg.timestamp
        end
      end

      # Window [0, 10): east rev=25.0 cnt=2 (late 999.0 dropped!)
      # Window [10, 20): east rev=100.0 cnt=1, west rev=50.0 cnt=1
      emitted.sort_by! { |r| {r[0], r[2] || ""} }
      emitted.should eq([
        {0_i64, 10_i64, "east", 25.0, 2_i64},
        {10_i64, 20_i64, "east", 100.0, 1_i64},
        {10_i64, 20_i64, "west", 50.0, 1_i64},
      ])
      watermarks.should eq([10_i64, 20_i64])
    end
  end

  it "streams overlapping HopWindow aggregations cleanly" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      # Single event at ts=12 with size=10ns, slide=5ns falls into [5, 15) and [10, 20)
      b = make_sales_batch(sales_schema, pool, [12_i64], ["east"], [42.0])
      tbl = session.register_batches("events", sales_schema, [b])

      query = session.table("events").hop(
        "ts",
        size: 10.nanoseconds,
        slide: 5.nanoseconds,
        group_by: ["region"],
        aggs: [col("amount").sum.alias("rev")]
      )

      windows = [] of {Int64, Int64, Float64?}
      session.collect(query).each do |batch|
        ws = batch["window_start"].as(Querious::Columnar::Int64Array)
        we = batch["window_end"].as(Querious::Columnar::Int64Array)
        rev = batch["rev"].as(Querious::Columnar::Float64Array)
        batch.row_count.times { |i| windows << {ws[i].not_nil!, we[i].not_nil!, rev[i]} }
        batch.release
      end

      windows.should eq([
        {5_i64, 15_i64, 42.0},
        {10_i64, 20_i64, 42.0},
      ])
      tbl.release
    end
  end

  it "spills and hash-partition merges in Single, Partial, and Final modes under a tight spill_memory_budget with zero leaks" do
    with_checked_pool do |pool|
      disk = Querious::DiskManager.new
      begin
        agg_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("grp", Querious::Columnar::DataType.int32, nullable: false),
          Querious::Columnar::Field.new("val", Querious::Columnar::DataType.int64, nullable: false),
        ])

        # 8 batches x 40 rows across 64 distinct groups -> exceeds 16 spill partitions & triggers multiple spills!
        batches = (0...8).map do |bi|
          grps = (0...40).map { |i| ((bi * 40 + i) % 64).to_i32 }
          vals = (0...40).map { |i| ((bi * 40 + i) + 1).to_i64 }
          Querious::Columnar::RecordBatch.new(agg_schema, [
            Querious::Columnar::Int32Array.from_values(grps, pool: pool),
            Querious::Columnar::Int64Array.from_values(vals, pool: pool),
          ] of Querious::Columnar::ColumnArray)
        end

        # Compute exact expected sums & counts per group
        expected_sum = Hash(Int32, Int64).new(0_i64)
        expected_cnt = Hash(Int32, Int64).new(0_i64)
        320.times do |idx|
          g = (idx % 64).to_i32
          expected_sum[g] += (idx + 1).to_i64
          expected_cnt[g] += 1_i64
        end

        begin
          # 1. Single mode spill via Session (target_partitions: 1)
          env1 = Querious::RuntimeEnv.new(memory_pool: pool, disk_manager: disk, spill_memory_budget: 256_i64, target_partitions: 1)
          sess1 = Querious::Session.new(env1, config: Querious::SessionConfig.new(spill_memory_budget: 256_i64, target_partitions: 1))
          t1 = sess1.register_batches("agg_data", agg_schema, batches.map(&.retain))
          begin
            spills_before = disk.spill_files_created
            out1 = sess1.collect(sess1.sql("SELECT grp, SUM(val) AS s, COUNT(*) AS c, AVG(val) AS a FROM agg_data GROUP BY grp"))
            begin
              disk.spill_files_created.should be > spills_before
              got_sum = {} of Int32 => Int64
              got_cnt = {} of Int32 => Int64
              out1.each do |b|
                gcol = b["grp"].as(Querious::Columnar::Int32Array)
                scol = b["s"].as(Querious::Columnar::Int64Array)
                ccol = b["c"].as(Querious::Columnar::Int64Array)
                acol = b["a"].as(Querious::Columnar::Float64Array)
                b.row_count.times do |r|
                  k = gcol[r].not_nil!
                  got_sum[k] = scol[r].not_nil!
                  got_cnt[k] = ccol[r].not_nil!
                  acol[r].not_nil!.should be_close(expected_sum[k].to_f64 / expected_cnt[k].to_f64, 1e-6)
                end
              end
              got_sum.should eq(expected_sum)
              got_cnt.should eq(expected_cnt)
            ensure
              out1.each(&.release)
            end
            disk.active_spill_files.should eq(0_i64)
          ensure
            t1.release
          end

          # 2. Distributed two-phase Partial -> Repartition(Hash) -> Final mode spill (target_partitions: 4)
          env4 = Querious::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: 4, disk_manager: disk, spill_memory_budget: 256_i64)
          sess4 = Querious::Session.new(env4, config: Querious::SessionConfig.new(spill_memory_budget: 256_i64, target_partitions: 4))
          t4 = sess4.register_batches("agg_data", agg_schema, batches.map(&.retain))
          begin
            phys = sess4.create_physical_plan(sess4.sql("SELECT grp, SUM(val) AS s, COUNT(*) AS c, AVG(val) AS a FROM agg_data GROUP BY grp"))
            phys.explain.should contain("mode=Partial")
            phys.explain.should contain("mode=Final")

            spills_before = disk.spill_files_created
            out4 = sess4.collect(sess4.sql("SELECT grp, SUM(val) AS s, COUNT(*) AS c, AVG(val) AS a FROM agg_data GROUP BY grp"))
            begin
              disk.spill_files_created.should be > spills_before
              got_sum = {} of Int32 => Int64
              got_cnt = {} of Int32 => Int64
              out4.each do |b|
                gcol = b["grp"].as(Querious::Columnar::Int32Array)
                scol = b["s"].as(Querious::Columnar::Int64Array)
                ccol = b["c"].as(Querious::Columnar::Int64Array)
                acol = b["a"].as(Querious::Columnar::Float64Array)
                b.row_count.times do |r|
                  k = gcol[r].not_nil!
                  got_sum[k] = scol[r].not_nil!
                  got_cnt[k] = ccol[r].not_nil!
                  acol[r].not_nil!.should be_close(expected_sum[k].to_f64 / expected_cnt[k].to_f64, 1e-6)
                end
              end
              got_sum.should eq(expected_sum)
              got_cnt.should eq(expected_cnt)
            ensure
              out4.each(&.release)
            end
            disk.active_spill_files.should eq(0_i64)
          ensure
            t4.release
          end

          # 3. Direct Partial-only and Final-only operator spill verification
          grp_expr = Querious::PhysicalColumn.new("grp", 0, Querious::Columnar::DataType.int32, false).as(Querious::PhysicalExpr)
          val_expr = Querious::PhysicalColumn.new("val", 1, Querious::Columnar::DataType.int64, false).as(Querious::PhysicalExpr)
          partial_specs = [
            Querious::Physical::PhysicalAggregateSpec.new(Querious::AggregateFunc::Sum, val_expr, "s"),
            Querious::Physical::PhysicalAggregateSpec.new(Querious::AggregateFunc::CountAll, nil, "c"),
          ]
          partial_schema = Querious::Columnar::Schema.new([
            Querious::Columnar::Field.new("grp", Querious::Columnar::DataType.int32, nullable: false),
            Querious::Columnar::Field.new("__state_0_0", Querious::Columnar::DataType.int64, nullable: true),
            Querious::Columnar::Field.new("__state_1_0", Querious::Columnar::DataType.int64, nullable: false),
          ])
          src = Querious::Physical::MemorySourceExec.new(agg_schema, batches)
          partial_exec = Querious::Physical::HashAggregateExec.new(
            src, [grp_expr], partial_specs, partial_schema, nil, Querious::Physical::AggregateMode::Partial
          )
          ctx = Querious::TaskContext.new(env1, disk_manager: disk, spill_memory_budget: 128_i64)
          spills_before_partial = disk.spill_files_created
          partial_batches = partial_exec.execute(0, ctx).collect_batches
          begin
            disk.spill_files_created.should be > spills_before_partial
            disk.active_spill_files.should eq(0_i64)

            # Now feed partial_batches into a Final-mode HashAggregateExec with tight spill budget!
            final_specs = [
              Querious::Physical::PhysicalAggregateSpec.new(Querious::AggregateFunc::Sum, nil, "s", arg_type: Querious::Columnar::DataType.int64, state_indices: [1]),
              Querious::Physical::PhysicalAggregateSpec.new(Querious::AggregateFunc::CountAll, nil, "c", state_indices: [2]),
            ]
            final_schema = Querious::Columnar::Schema.new([
              Querious::Columnar::Field.new("grp", Querious::Columnar::DataType.int32, nullable: false),
              Querious::Columnar::Field.new("s", Querious::Columnar::DataType.int64, nullable: true),
              Querious::Columnar::Field.new("c", Querious::Columnar::DataType.int64, nullable: false),
            ])
            final_src = Querious::Physical::MemorySourceExec.new(partial_schema, partial_batches)
            final_exec = Querious::Physical::HashAggregateExec.new(
              final_src, [grp_expr], final_specs, final_schema, nil, Querious::Physical::AggregateMode::Final
            )
            spills_before_final = disk.spill_files_created
            final_batches = final_exec.execute(0, ctx).collect_batches
            begin
              disk.spill_files_created.should be > spills_before_final
              got_sum = {} of Int32 => Int64
              got_cnt = {} of Int32 => Int64
              final_batches.each do |b|
                gcol = b["grp"].as(Querious::Columnar::Int32Array)
                scol = b["s"].as(Querious::Columnar::Int64Array)
                ccol = b["c"].as(Querious::Columnar::Int64Array)
                b.row_count.times do |r|
                  k = gcol[r].not_nil!
                  got_sum[k] = scol[r].not_nil!
                  got_cnt[k] = ccol[r].not_nil!
                end
              end
              got_sum.should eq(expected_sum)
              got_cnt.should eq(expected_cnt)
              disk.active_spill_files.should eq(0_i64)
            ensure
              final_batches.each(&.release)
            end
          ensure
            partial_batches.each(&.release)
          end
        ensure
          batches.each(&.release)
        end
      ensure
        disk.cleanup
      end
    end
  end

  it "releases already-collected batches in RecordBatchStream#collect_batches when a later message raises" do
    with_checked_pool do |pool|
      stream = FailingAfterNBatchesStream.new(sales_schema, pool, ok_batches: 2)
      expect_raises(Querious::Error, /mid-stream failure/) do
        stream.collect_batches
      end
    end
  end

  it "enforces max_groups CardinalityLimitError in WindowedHashAggStream with zero leaks" do
    with_checked_pool do |pool|
      cfg = Querious::SessionConfig.new(max_groups: 2_i64)
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool), config: cfg)
      b = make_sales_batch(
        sales_schema,
        pool,
        [1_i64, 2_i64, 3_i64, 4_i64],
        ["north", "south", "east", "west"],
        [1.0, 2.0, 3.0, 4.0]
      )
      tbl = session.register_batches("win_events", sales_schema, [b])
      begin
        query = session.table("win_events").tumble(
          "ts",
          10.nanoseconds,
          group_by: ["region"],
          aggs: [col("amount").sum.alias("rev")]
        )
        expect_raises(Querious::CardinalityLimitError) do
          session.collect(query)
        end
      ensure
        tbl.release
      end
    end
  end

  it "leaks zero off-GC memory on HashAggregateExec error paths (initialize, Final take, and Changelog initialize)" do
    with_checked_pool do |pool|
      # 1. Final-mode take error mid-state-columns (AVG has 2 state columns: sum + count) on filtered batch
      final_in_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("grp", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("s_sum", Querious::Columnar::DataType.float64, nullable: true),
        Querious::Columnar::Field.new("s_cnt", Querious::Columnar::DataType.int64, nullable: false),
      ])
      sel = Querious::Columnar::SelectionVector.from_indices([0_u32, 1_u32, 2_u32, 3_u32], pool: pool)
      filtered_batch = Querious::Columnar::RecordBatch.new(final_in_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64], pool: pool),
        Querious::Columnar::Float64Array.from_values([10.0, 20.0, 30.0, 40.0], pool: pool),
        Querious::Columnar::Int64Array.from_values([1_i64, 1_i64, 1_i64, 1_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray, 4, sel)

      begin
        # Tight per-query pool fails during accumulator/take allocation and must release all prior allocations
        tight_pool = Querious::Columnar::MemoryPool.new(limit_bytes: 2048_i64, max_cache_bytes: 0_i64)
        src = Querious::Physical::MemorySourceExec.new(final_in_schema, [filtered_batch])
        grp_expr = Querious::PhysicalColumn.new("grp", 0, Querious::Columnar::DataType.int64, false).as(Querious::PhysicalExpr)
        avg_spec = Querious::Physical::PhysicalAggregateSpec.new(
          Querious::AggregateFunc::Avg,
          nil,
          "a",
          arg_type: Querious::Columnar::DataType.float64,
          state_indices: [1, 2],
        )
        out_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("grp", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("a", Querious::Columnar::DataType.float64, nullable: true),
        ])
        final_exec = Querious::Physical::HashAggregateExec.new(
          src, [grp_expr], [avg_spec], out_schema, nil, Querious::Physical::AggregateMode::Final
        )
        ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: tight_pool))
        expect_raises(Querious::MemoryLimitError) do
          final_exec.execute(0, ctx).collect_batches
        end
        tight_pool.used_bytes.should eq(0_i64)

        # 2. ChangelogHashAggStream init error (unsupported retractable aggregate after FlatGroupTable alloc)
        bad_spec = Querious::Physical::PhysicalAggregateSpec.new(
          Querious::AggregateFunc::ApproxCountDistinct,
          Querious::PhysicalColumn.new("s_cnt", 2, Querious::Columnar::DataType.int64, false).as(Querious::PhysicalExpr),
          "ndv"
        )
        bad_out_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("grp", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("ndv", Querious::Columnar::DataType.int64, nullable: false),
        ])
        bad_changelog = Querious::Physical::HashAggregateExec.new(
          src, [grp_expr], [bad_spec], bad_out_schema, nil, Querious::Physical::AggregateMode::Single, Querious::EmitMode::Changes
        )
        expect_raises(Querious::UnsupportedError) do
          bad_changelog.execute(0, Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool)))
        end
      ensure
        filtered_batch.release
      end
    end
  end
end

private class FailingAfterNBatchesStream < Querious::RecordBatchStream
  getter schema : Querious::Columnar::Schema
  @emitted = 0

  def initialize(@schema, @pool : Querious::Columnar::MemoryPool, @ok_batches : Int32)
  end

  def next_message : Querious::StreamMessage
    if @emitted >= @ok_batches
      raise Querious::Error.new("mid-stream failure")
    end
    @emitted += 1
    make_sales_batch(@schema, @pool, [@emitted.to_i64], ["east"], [10.0])
  end

  def close : Nil
  end
end
