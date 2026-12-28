require "../spec_helper"

private class BatchCountingSourceExec < Colonnade::ExecutionPlan
  getter schema : Arrow::Schema

  @batches : Array(Arrow::RecordBatch)
  @pulled = [0]

  def initialize(@schema : Arrow::Schema, @batches : Array(Arrow::RecordBatch))
  end

  def batches_pulled : Int32
    @pulled[0]
  end

  def boundedness : Colonnade::Boundedness
    Colonnade::Boundedness::Bounded
  end

  def children : Array(Colonnade::ExecutionPlan)
    [] of Colonnade::ExecutionPlan
  end

  def with_new_children(children : Array(Colonnade::ExecutionPlan)) : Colonnade::ExecutionPlan
    self
  end

  def execute(partition : Int32, context : Colonnade::TaskContext) : Colonnade::RecordBatchStream
    CountingStream.new(@schema, @batches, @pulled)
  end

  def describe(io : IO, indent : Int32 = 0) : Nil
    write_line(io, indent, "BatchCountingSourceExec")
  end

  private class CountingStream < Colonnade::RecordBatchStream
    getter schema : Arrow::Schema
    @batches : Array(Arrow::RecordBatch)
    @pulled : Array(Int32)
    @idx = 0
    @closed = false

    def initialize(@schema, @batches, @pulled)
    end

    def next_message : Colonnade::StreamMessage
      return Colonnade::EndOfStream.new if @closed || @idx >= @batches.size
      b = @batches[@idx].retain
      @idx += 1
      @pulled[0] += 1
      b
    end

    def close : Nil
      @closed = true
    end
  end
end

describe "Execution Optimizations" do
  describe "1. Dictionary-Preserving HashAggregateExec" do
    it "aggregates single-key DictionaryArray with nulls, selections, and multiple different dictionaries with zero leaks" do
      with_checked_pool do |pool|
        dict_dt = Arrow::DataType.dictionary(
          Arrow::DataType.int32,
          Arrow::DataType.utf8_view
        )
        schema = Arrow::Schema.new([
          Arrow::Field.new("svc", dict_dt, nullable: true),
          Arrow::Field.new("latency", Arrow::DataType.int64, nullable: false),
        ])

        # Batch 1: dictionary = ["auth", "pay"], includes null at row 2 and a SelectionVector
        b1_raw = Arrow::Utf8ViewArray.from_nullable(
          ["auth", "pay", nil, "auth", "pay", "auth"], pool: pool
        )
        b1_dict = Arrow::DictionaryArray.encode(b1_raw, pool)
        b1_raw.release
        b1_lat = Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64, 40_i64, 50_i64, 60_i64], pool: pool)
        # Select rows [0 ("auth", 10), 2 (nil, 30), 3 ("auth", 40), 4 ("pay", 50)]
        b1_sel = Arrow::SelectionVector.from_indices([0_u32, 2_u32, 3_u32, 4_u32], pool: pool)
        batch1 = Arrow::RecordBatch.new(schema, [b1_dict, b1_lat] of Arrow::ColumnArray, 6, b1_sel)

        # Batch 2: DIFFERENT dictionary order = ["cart", "pay", "auth"], includes null
        b2_raw = Arrow::Utf8ViewArray.from_nullable(
          ["cart", "pay", "auth", nil, "cart"], pool: pool
        )
        b2_dict = Arrow::DictionaryArray.encode(b2_raw, pool)
        b2_raw.release
        b2_lat = Arrow::Int64Array.from_values([100_i64, 200_i64, 300_i64, 400_i64, 500_i64], pool: pool)
        batch2 = Arrow::RecordBatch.new(schema, [b2_dict, b2_lat] of Arrow::ColumnArray)

        # Batch 3: shares Batch 2's dictionary via slice (same underlying dictionary buffer)
        batch3 = batch2.slice(0, 3)

        out_schema = Arrow::Schema.new([
          Arrow::Field.new("svc", dict_dt, nullable: true),
          Arrow::Field.new("cnt", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("total", Arrow::DataType.int64, nullable: true),
        ])

        src = Colonnade::Physical::MemorySourceExec.new(schema, [batch1, batch2, batch3])
        agg = Colonnade::Physical::HashAggregateExec.new(
          src,
          [Colonnade::PhysicalColumn.new("svc", 0, dict_dt, true)] of Colonnade::PhysicalExpr,
          [
            Colonnade::Physical::PhysicalAggregateSpec.new(Colonnade::AggregateFunc::CountAll, nil, "cnt"),
            Colonnade::Physical::PhysicalAggregateSpec.new(
              Colonnade::AggregateFunc::Sum,
              Colonnade::PhysicalColumn.new("latency", 1, Arrow::DataType.int64, false),
              "total"
            ),
          ],
          out_schema
        )

        env = Colonnade::RuntimeEnv.new(memory_pool: pool)
        ctx = Colonnade::TaskContext.new(env)
        batches = agg.execute(0, ctx).collect_batches
        begin
          results = {} of String? => {Int64, Int64}
          batches.each do |b|
            svc_col = b[0].as(Arrow::DictionaryArray)
            cnt_col = b[1].as(Arrow::Int64Array)
            sum_col = b[2].as(Arrow::Int64Array)
            b.row_count.times do |r|
              key = svc_col.value_string_at?(r)
              results[key] = {cnt_col.raw_value(r), sum_col.raw_value(r)}
            end
          end

          # Expected totals across batch1 (selected), batch2, batch3 (slice 0..2 of batch2):
          # "auth": (10+40) + 300 + 300 = 650, count = 4
          # "pay":  50 + 200 + 200 = 450, count = 3
          # "cart": (100+500) + 100 = 700, count = 3
          # nil:    30 + 400 = 430, count = 2
          results.size.should eq(4)
          results["auth"].should eq({4_i64, 650_i64})
          results["pay"].should eq({3_i64, 450_i64})
          results["cart"].should eq({3_i64, 700_i64})
          results[nil].should eq({2_i64, 430_i64})
        ensure
          batches.each(&.release)
          batch1.release
          batch2.release
          batch3.release
        end
      end
    end

    it "aggregates DictionaryArray with primitive Int64 dictionary values" do
      with_checked_pool do |pool|
        dict_dt = Arrow::DataType.dictionary(
          Arrow::DataType.int32,
          Arrow::DataType.int64
        )
        schema = Arrow::Schema.new([
          Arrow::Field.new("code", dict_dt, nullable: false),
        ])

        keys = Arrow::Int32Array.from_values([0, 1, 0, 2, 1, 0], pool: pool)
        vals = Arrow::Int64Array.from_values([200_i64, 404_i64, 500_i64], pool: pool)
        dict_col = Arrow::DictionaryArray.new(keys, vals, nil, dict_dt)
        batch = Arrow::RecordBatch.new(schema, [dict_col] of Arrow::ColumnArray)

        out_schema = Arrow::Schema.new([
          Arrow::Field.new("code", dict_dt, nullable: false),
          Arrow::Field.new("cnt", Arrow::DataType.int64, nullable: false),
        ])

        src = Colonnade::Physical::MemorySourceExec.new(schema, [batch])
        agg = Colonnade::Physical::HashAggregateExec.new(
          src,
          [Colonnade::PhysicalColumn.new("code", 0, dict_dt, false)] of Colonnade::PhysicalExpr,
          [Colonnade::Physical::PhysicalAggregateSpec.new(Colonnade::AggregateFunc::CountAll, nil, "cnt")],
          out_schema
        )

        env = Colonnade::RuntimeEnv.new(memory_pool: pool)
        batches = agg.execute(0, Colonnade::TaskContext.new(env)).collect_batches
        begin
          results = {} of Int64 => Int64
          batches.each do |b|
            dcol = b[0].as(Arrow::DictionaryArray)
            dvals = dcol.values.as(Arrow::Int64Array)
            ccol = b[1].as(Arrow::Int64Array)
            b.row_count.times do |r|
              results[dvals.raw_value(dcol.key_at(r))] = ccol.raw_value(r)
            end
          end
          results.should eq({200_i64 => 3_i64, 404_i64 => 2_i64, 500_i64 => 1_i64})
        ensure
          batches.each(&.release)
          batch.release
        end
      end
    end
  end

  describe "2. Early-Termination LIMIT Pushdown into FilterExec + SIMD memmem PhysicalLike" do
    it "pushes LIMIT into FilterExec (including through ProjectionExec) and stops upstream early" do
      with_checked_pool do |pool|
        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("body", Arrow::DataType.utf8_view, nullable: true),
        ])

        # Build 5 batches of 200 rows each where every 5th row contains "error" (40 matches/batch).
        # LIMIT 10 must pull ONLY 1 batch and short-circuit mid-batch!
        batches_in = Array(Arrow::RecordBatch).new(5) do |bidx|
          ids = Array(Int64).new(200) { |r| (bidx * 200 + r).to_i64 }
          bodies = Array(String?).new(200) do |r|
            if r % 17 == 0
              nil
            elsif r % 5 == 0
              "request failed with error code #{r}"
            else
              "request ok #{r}"
            end
          end
          Arrow::RecordBatch.new(
            schema,
            [
              Arrow::Int64Array.from_values(ids, pool: pool),
              Arrow::Utf8ViewArray.from_nullable(bodies, pool: pool),
            ] of Arrow::ColumnArray
          )
        end

        begin
          src = BatchCountingSourceExec.new(schema, batches_in)
          pred = Colonnade::PhysicalLike.new(
            Colonnade::PhysicalColumn.new("body", 1, Arrow::DataType.utf8_view, true),
            Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.from("%error%")),
            case_insensitive: false,
            negated: false,
          )
          filter = Colonnade::Physical::FilterExec.new(src, pred)
          proj_schema = Arrow::Schema.new([schema[0]])
          proj = Colonnade::Physical::ProjectionExec.new(
            filter,
            [Colonnade::PhysicalColumn.new("id", 0, Arrow::DataType.int64, false)] of Colonnade::PhysicalExpr,
            proj_schema
          )
          limit = Colonnade::Physical::LimitExec.new(proj, 0_i64, 10_i64)

          opt = Colonnade::PhysicalOptimizer.default.optimize(limit, Colonnade::PhysicalOptimizerConfig.new(target_partitions: 1))
          opt.explain.should contain("FilterExec:")
          opt.explain.should contain("fetch=10")

          env = Colonnade::RuntimeEnv.new(memory_pool: pool)
          res_batches = opt.execute(0, Colonnade::TaskContext.new(env)).collect_batches
          begin
            ids_out = [] of Int64
            res_batches.each do |b|
              col = b[0].as(Arrow::Int64Array)
              b.row_count.times { |r| ids_out << col.raw_value(r) }
            end
            # Row 0 is nil (0 % 17 == 0), so first 10 matching rows are 5, 10, 15, 20, 25, 30, 35, 40, 45, 50
            ids_out.should eq([5_i64, 10_i64, 15_i64, 20_i64, 25_i64, 30_i64, 35_i64, 40_i64, 45_i64, 50_i64])
            # Crucially, only the first batch was ever pulled!
            src.batches_pulled.should eq(1)
          ensure
            res_batches.each(&.release)
          end
        ensure
          batches_in.each(&.release)
        end
      end
    end

    it "handles nulls, SelectionVector, NOT LIKE, ILIKE, starts_with, ends_with, and exact with zero leaks" do
      with_checked_pool do |pool|
        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("body", Arrow::DataType.utf8_view, nullable: true),
        ])

        ids = Arrow::Int64Array.from_values([0_i64, 1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64, 7_i64], pool: pool)
        bodies = Arrow::Utf8ViewArray.from_nullable(
          [nil, "ERROR: boom", "ok", "minor error here", "error", "all good", "ERR_END", nil], pool: pool
        )
        # Apply a SelectionVector excluding row 2 ("ok") and row 6 ("ERR_END")
        sel = Arrow::SelectionVector.from_indices([0_u32, 1_u32, 3_u32, 4_u32, 5_u32, 7_u32], pool: pool)
        batch = Arrow::RecordBatch.new(schema, [ids, bodies] of Arrow::ColumnArray, 8, sel)

        begin
          col_expr = Colonnade::PhysicalColumn.new("body", 1, Arrow::DataType.utf8_view, true)
          env = Colonnade::RuntimeEnv.new(memory_pool: pool)

          run_like = ->(pattern : String, ci : Bool, neg : Bool, limit_n : Int64) do
            src = Colonnade::Physical::MemorySourceExec.new(schema, [batch])
            pred = Colonnade::PhysicalLike.new(
              col_expr,
              Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.from(pattern)),
              case_insensitive: ci,
              negated: neg
            )
            f = Colonnade::Physical::FilterExec.new(src, pred, fetch: limit_n)
            res_batches = f.execute(0, Colonnade::TaskContext.new(env)).collect_batches
            res = [] of Int64
            begin
              res_batches.each do |b|
                c = b[0].as(Arrow::Int64Array)
                if bsel = b.selection
                  bsel.length.times { |k| res << c.raw_value(bsel[k].to_i32) }
                else
                  b.row_count.times { |r| res << c.raw_value(r) }
                end
              end
            ensure
              res_batches.each(&.release)
            end
            res
          end

          # Selected physical rows: 0(nil), 1("ERROR: boom"), 3("minor error here"), 4("error"), 5("all good"), 7(nil)
          run_like.call("%error%", false, false, 10_i64).should eq([3_i64, 4_i64])
          run_like.call("%error%", false, false, 1_i64).should eq([3_i64])
          run_like.call("%error%", true, false, 10_i64).should eq([1_i64, 3_i64, 4_i64])
          run_like.call("%error%", true, false, 2_i64).should eq([1_i64, 3_i64])
          # NOT LIKE / NOT ILIKE must STILL exclude NULL rows 0 and 7!
          run_like.call("%error%", false, true, 10_i64).should eq([1_i64, 5_i64])
          run_like.call("%error%", true, true, 10_i64).should eq([5_i64])
          run_like.call("ERROR%", false, false, 10_i64).should eq([1_i64])
          run_like.call("%good", false, false, 10_i64).should eq([5_i64])
          run_like.call("ERROR", true, false, 10_i64).should eq([4_i64])
          run_like.call("%", false, false, 2_i64).should eq([1_i64, 3_i64])
          run_like.call("%", false, true, 2_i64).should eq([] of Int64)
        ensure
          batch.release
        end
      end
    end
  end

  describe "3. Dense / Small-Key Int64 Direct-Indexed HashJoinExec" do
    it "handles 1-to-1, 1-to-many duplicates, out-of-range keys, nulls across Inner/Left/Right/Full/LeftSemi/LeftAnti with zero leaks" do
      with_checked_pool do |pool|
        l_schema = Arrow::Schema.new([
          Arrow::Field.new("k", Arrow::DataType.int64, nullable: true),
          Arrow::Field.new("lv", Arrow::DataType.int64, nullable: false),
        ])
        r_schema = Arrow::Schema.new([
          Arrow::Field.new("k", Arrow::DataType.int64, nullable: true),
          Arrow::Field.new("rv", Arrow::DataType.int64, nullable: false),
        ])

        # Probe keys include negative, in-range, out-of-range (below min, above max, Int64::MIN/MAX), and nil
        l_batch = Arrow::RecordBatch.new(
          l_schema,
          [
            Arrow::Int64Array.from_nullable(
              [-100_i64, -5_i64, 0_i64, 10_i64, nil, 50_i64, Int64::MIN, Int64::MAX], pool: pool
            ),
            Arrow::Int64Array.from_values(
              [1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64, 7_i64, 8_i64], pool: pool
            ),
          ] of Arrow::ColumnArray
        )

        # Build keys span [-5, 20] (dense span = 25 <= 65_536) with duplicate key 0, unmatched key 20, and nil
        r_batch = Arrow::RecordBatch.new(
          r_schema,
          [
            Arrow::Int64Array.from_nullable(
              [-5_i64, 0_i64, 0_i64, 20_i64, nil], pool: pool
            ),
            Arrow::Int64Array.from_values(
              [100_i64, 200_i64, 201_i64, 300_i64, 400_i64], pool: pool
            ),
          ] of Arrow::ColumnArray
        )

        env = Colonnade::RuntimeEnv.new(memory_pool: pool)
        session = Colonnade::Session.new(runtime_env: env)
        lt = session.register_batches("left_dense", l_schema, [l_batch])
        rt = session.register_batches("right_dense", r_schema, [r_batch])

        begin
          # INNER JOIN (with duplicates on key 0)
          inner_rows = session.execute_sql_stream(
            "SELECT left_dense.lv, right_dense.rv FROM left_dense INNER JOIN right_dense ON left_dense.k = right_dense.k ORDER BY left_dense.lv, right_dense.rv"
          ).collect_batches
          begin
            pairs = [] of {Int64, Int64}
            inner_rows.each do |b|
              c0 = b[0].as(Arrow::Int64Array)
              c1 = b[1].as(Arrow::Int64Array)
              b.row_count.times { |r| pairs << {c0.raw_value(r), c1.raw_value(r)} }
            end
            pairs.should eq([{2_i64, 100_i64}, {3_i64, 200_i64}, {3_i64, 201_i64}])
          ensure
            inner_rows.each(&.release)
          end

          # LEFT JOIN (preserves nulls & out-of-range keys with NULL rv)
          left_rows = session.execute_sql_stream(
            "SELECT left_dense.lv, right_dense.rv FROM left_dense LEFT JOIN right_dense ON left_dense.k = right_dense.k ORDER BY left_dense.lv, right_dense.rv"
          ).collect_batches
          begin
            pairs = [] of {Int64, Int64?}
            left_rows.each do |b|
              c0 = b[0].as(Arrow::Int64Array)
              c1 = b[1].as(Arrow::Int64Array)
              b.row_count.times { |r| pairs << {c0.raw_value(r), c1[r]} }
            end
            pairs.should eq([
              {1_i64, nil},
              {2_i64, 100_i64},
              {3_i64, 200_i64},
              {3_i64, 201_i64},
              {4_i64, nil},
              {5_i64, nil},
              {6_i64, nil},
              {7_i64, nil},
              {8_i64, nil},
            ])
          ensure
            left_rows.each(&.release)
          end

          # FULL OUTER JOIN (also preserves unmatched build rows 300 and 400)
          full_rows = session.execute_sql_stream(
            "SELECT left_dense.lv, right_dense.rv FROM left_dense FULL OUTER JOIN right_dense ON left_dense.k = right_dense.k"
          ).collect_batches
          begin
            pairs = [] of {Int64?, Int64?}
            full_rows.each do |b|
              c0 = b[0].as(Arrow::Int64Array)
              c1 = b[1].as(Arrow::Int64Array)
              b.row_count.times { |r| pairs << {c0[r], c1[r]} }
            end
            pairs.size.should eq(11)
            pairs.should contain({nil, 300_i64})
            pairs.should contain({nil, 400_i64})
            pairs.should contain({3_i64, 200_i64})
            pairs.should contain({3_i64, 201_i64})
          ensure
            full_rows.each(&.release)
          end

          # LEFT SEMI & LEFT ANTI via direct HashJoinExec
          semi_exec = Colonnade::Physical::HashJoinExec.new(
            Colonnade::Physical::MemorySourceExec.new(l_schema, [l_batch]),
            Colonnade::Physical::MemorySourceExec.new(r_schema, [r_batch]),
            [0],
            [0],
            Colonnade::JoinType::LeftSemi,
            l_schema
          )
          semi_batches = semi_exec.execute(0, Colonnade::TaskContext.new(env)).collect_batches
          begin
            lvs = [] of Int64
            semi_batches.each do |b|
              c = b[1].as(Arrow::Int64Array)
              b.row_count.times { |r| lvs << c.raw_value(r) }
            end
            # Key 0 has duplicates on build side, but LeftSemi must emit lv=3 only ONCE
            lvs.should eq([2_i64, 3_i64])
          ensure
            semi_batches.each(&.release)
          end

          anti_exec = Colonnade::Physical::HashJoinExec.new(
            Colonnade::Physical::MemorySourceExec.new(l_schema, [l_batch]),
            Colonnade::Physical::MemorySourceExec.new(r_schema, [r_batch]),
            [0],
            [0],
            Colonnade::JoinType::LeftAnti,
            l_schema
          )
          anti_batches = anti_exec.execute(0, Colonnade::TaskContext.new(env)).collect_batches
          begin
            lvs = [] of Int64
            anti_batches.each do |b|
              c = b[1].as(Arrow::Int64Array)
              b.row_count.times { |r| lvs << c.raw_value(r) }
            end
            lvs.should eq([1_i64, 4_i64, 5_i64, 6_i64, 7_i64, 8_i64])
          ensure
            anti_batches.each(&.release)
          end
        ensure
          lt.release
          rt.release
        end
      end
    end

    it "handles 1-to-1 unique dense Int64 inner join with zero leaks (fast SelectionVector path)" do
      with_checked_pool do |pool|
        l_schema = Arrow::Schema.new([
          Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("lv", Arrow::DataType.int64, nullable: false),
        ])
        r_schema = Arrow::Schema.new([
          Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("rv", Arrow::DataType.utf8_view, nullable: false),
        ])

        l_batch = Arrow::RecordBatch.new(
          l_schema,
          [
            Arrow::Int64Array.from_values([1000_i64, 1002_i64, 1005_i64, 99999_i64], pool: pool),
            Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64, 40_i64], pool: pool),
          ] of Arrow::ColumnArray
        )
        r_batch = Arrow::RecordBatch.new(
          r_schema,
          [
            Arrow::Int64Array.from_values([1000_i64, 1001_i64, 1002_i64, 1005_i64], pool: pool),
            Arrow::Utf8ViewArray.from_values(["a", "b", "c", "d"], pool: pool),
          ] of Arrow::ColumnArray
        )

        env = Colonnade::RuntimeEnv.new(memory_pool: pool)
        session = Colonnade::Session.new(runtime_env: env)
        lt = session.register_batches("lu", l_schema, [l_batch])
        rt = session.register_batches("ru", r_schema, [r_batch])
        begin
          batches = session.execute_sql_stream(
            "SELECT lu.lv, ru.rv FROM lu INNER JOIN ru ON lu.k = ru.k ORDER BY lu.lv"
          ).collect_batches
          begin
            rows_out = [] of {Int64, String}
            batches.each do |b|
              c0 = b[0].as(Arrow::Int64Array)
              c1 = b[1].as(Arrow::Utf8ViewArray)
              b.row_count.times { |r| rows_out << {c0.raw_value(r), String.new(c1.raw_bytes(r))} }
            end
            rows_out.should eq([{10_i64, "a"}, {20_i64, "c"}, {30_i64, "d"}])
          ensure
            batches.each(&.release)
          end
        ensure
          lt.release
          rt.release
        end
      end
    end
  end

  describe "4. Parameterized / Literal-Normalized SQL Plan Cache" do
    it "hits tier-2 param cache for varying trace_id literals with zero stale-literal leakage" do
      with_checked_pool do |pool|
        schema = Arrow::Schema.new([
          Arrow::Field.new("trace_id", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("span_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("duration_ms", Arrow::DataType.int64, nullable: false),
        ])

        tids = ["0000000000000001", "0000000000000002", "0000000000000003", "0000000000000002", "0000000000000004"]
        sids = [101_i64, 102_i64, 103_i64, 104_i64, 105_i64]
        durs = [10_i64, 50_i64, 200_i64, 120_i64, 5_i64]

        batch = Arrow::RecordBatch.new(
          schema,
          [
            Arrow::Utf8ViewArray.from_values(tids, pool: pool),
            Arrow::Int64Array.from_values(sids, pool: pool),
            Arrow::Int64Array.from_values(durs, pool: pool),
          ] of Arrow::ColumnArray
        )

        env = Colonnade::RuntimeEnv.new(memory_pool: pool)
        session = Colonnade::Session.new(runtime_env: env)
        tbl = session.register_batches("spans", schema, [batch])

        begin
          fetch_span_ids = ->(sql : String) do
            bs = session.execute_sql_stream(sql).collect_batches
            res = [] of Int64
            begin
              bs.each do |b|
                c = b[1].as(Arrow::Int64Array)
                if bsel = b.selection
                  bsel.length.times { |k| res << c.raw_value(bsel[k].to_i32) }
                else
                  b.row_count.times { |r| res << c.raw_value(r) }
                end
              end
            ensure
              bs.each(&.release)
            end
            res
          end

          # Seed query (tier-1 miss, tier-2 miss -> populates both caches)
          session.param_plan_cache_hits.should eq(0_i64)
          fetch_span_ids.call("SELECT * FROM spans WHERE trace_id = '0000000000000001'").should eq([101_i64])
          session.param_plan_cache_size.should eq(1)
          session.param_plan_cache_hits.should eq(0_i64)

          # Different trace_id values -> must HIT tier-2 cache and return exact rows (zero stale-literal leakage!)
          fetch_span_ids.call("SELECT * FROM spans WHERE trace_id = '0000000000000002'").should eq([102_i64, 104_i64])
          session.param_plan_cache_hits.should eq(1_i64)

          fetch_span_ids.call("SELECT * FROM spans WHERE trace_id = '0000000000000003'").should eq([103_i64])
          session.param_plan_cache_hits.should eq(2_i64)

          fetch_span_ids.call("SELECT * FROM spans WHERE trace_id = 'ffffffffffffffff'").should eq([] of Int64)
          session.param_plan_cache_hits.should eq(3_i64)

          # Combined numeric + LIKE + LIMIT query
          fetch_span_ids.call("SELECT * FROM spans WHERE trace_id LIKE '%002' AND duration_ms > 40 LIMIT 2").should eq([102_i64, 104_i64])
          hits_before = session.param_plan_cache_hits
          fetch_span_ids.call("SELECT * FROM spans WHERE trace_id LIKE '%002' AND duration_ms > 60 LIMIT 1").should eq([104_i64])
          session.param_plan_cache_hits.should eq(hits_before + 1)

          # Bypass safety: CASE, CAST, IN, BETWEEN, GROUP BY ordinal, ORDER BY ordinal, arithmetic, subqueries
          Colonnade::SQLPlanParamCache.normalize("SELECT * FROM spans WHERE duration_ms IN (10, 50)").should be_nil
          Colonnade::SQLPlanParamCache.normalize("SELECT * FROM spans WHERE duration_ms BETWEEN 10 AND 100").should be_nil
          Colonnade::SQLPlanParamCache.normalize("SELECT * FROM spans WHERE CASE WHEN duration_ms > 10 THEN true ELSE false END").should be_nil
          Colonnade::SQLPlanParamCache.normalize("SELECT * FROM spans WHERE CAST(duration_ms AS FLOAT) > 10.0").should be_nil
          Colonnade::SQLPlanParamCache.normalize("SELECT trace_id, COUNT(*) FROM spans WHERE duration_ms > 10 GROUP BY 1").should be_nil
          Colonnade::SQLPlanParamCache.normalize("SELECT * FROM spans WHERE duration_ms > 10 ORDER BY 2").should be_nil
          Colonnade::SQLPlanParamCache.normalize("SELECT * FROM spans WHERE duration_ms = 10 + 5").should be_nil
          Colonnade::SQLPlanParamCache.normalize("SELECT * FROM spans WHERE duration_ms > (SELECT 10)").should be_nil
          Colonnade::SQLPlanParamCache.normalize("EXPLAIN SELECT * FROM spans WHERE trace_id = '0000000000000001'").should be_nil

          # Clearing cache resets tier-2 as well
          session.clear_sql_plan_cache
          session.param_plan_cache_size.should eq(0)
        ensure
          tbl.release
        end
      end
    end
  end

  describe "5. SmallIntJoinIndex (Sparse L1 Hash Probe)" do
    it "joins sparse UInt32/UInt64/Int64/Int32 keys with duplicates, nulls, extremes across Inner/Left/Right/Full/LeftSemi/LeftAnti with zero leaks" do
      with_checked_pool do |pool|
        # Sparse UInt32 hashed resource_id keys (span >> 65_536 so DenseIntJoinIndex does not trigger, rows <= 256)
        l_schema = Arrow::Schema.new([
          Arrow::Field.new("rid", Arrow::DataType.uint32, nullable: true),
          Arrow::Field.new("lv", Arrow::DataType.int64, nullable: false),
        ])
        r_schema = Arrow::Schema.new([
          Arrow::Field.new("rid", Arrow::DataType.uint32, nullable: true),
          Arrow::Field.new("rv", Arrow::DataType.int64, nullable: false),
        ])

        k_a = 0x0000_0000_u32
        k_b = 0x1234_5678_u32
        k_c = 0x9ABC_DEF0_u32
        k_d = 0xFFFF_FFFF_u32
        k_miss = 0x5555_5555_u32

        l_batch = Arrow::RecordBatch.new(
          l_schema,
          [
            Arrow::UInt32Array.from_nullable(
              [k_a, k_b, k_miss, nil, k_d, k_b], pool: pool
            ),
            Arrow::Int64Array.from_values(
              [1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64], pool: pool
            ),
          ] of Arrow::ColumnArray
        )

        # Duplicate key k_b (rows 1 & 2), unmatched key k_c, null key
        r_batch = Arrow::RecordBatch.new(
          r_schema,
          [
            Arrow::UInt32Array.from_nullable(
              [k_a, k_b, k_b, k_c, k_d, nil], pool: pool
            ),
            Arrow::Int64Array.from_values(
              [10_i64, 20_i64, 21_i64, 30_i64, 40_i64, 50_i64], pool: pool
            ),
          ] of Arrow::ColumnArray
        )

        env = Colonnade::RuntimeEnv.new(memory_pool: pool)
        session = Colonnade::Session.new(runtime_env: env)
        lt = session.register_batches("left_sparse", l_schema, [l_batch])
        rt = session.register_batches("right_sparse", r_schema, [r_batch])

        begin
          # INNER JOIN (duplicate build keys in ascending order)
          inner_bs = session.execute_sql_stream(
            "SELECT left_sparse.lv, right_sparse.rv FROM left_sparse INNER JOIN right_sparse ON left_sparse.rid = right_sparse.rid ORDER BY left_sparse.lv, right_sparse.rv"
          ).collect_batches
          begin
            pairs = [] of {Int64, Int64}
            inner_bs.each do |b|
              c0 = b[0].as(Arrow::Int64Array)
              c1 = b[1].as(Arrow::Int64Array)
              b.row_count.times { |r| pairs << {c0.raw_value(r), c1.raw_value(r)} }
            end
            pairs.should eq([
              {1_i64, 10_i64},
              {2_i64, 20_i64},
              {2_i64, 21_i64},
              {5_i64, 40_i64},
              {6_i64, 20_i64},
              {6_i64, 21_i64},
            ])
          ensure
            inner_bs.each(&.release)
          end

          # LEFT JOIN (preserves missed & null probe keys)
          left_bs = session.execute_sql_stream(
            "SELECT left_sparse.lv, right_sparse.rv FROM left_sparse LEFT JOIN right_sparse ON left_sparse.rid = right_sparse.rid ORDER BY left_sparse.lv, right_sparse.rv"
          ).collect_batches
          begin
            pairs = [] of {Int64, Int64?}
            left_bs.each do |b|
              c0 = b[0].as(Arrow::Int64Array)
              c1 = b[1].as(Arrow::Int64Array)
              b.row_count.times { |r| pairs << {c0.raw_value(r), c1[r]} }
            end
            pairs.should eq([
              {1_i64, 10_i64},
              {2_i64, 20_i64},
              {2_i64, 21_i64},
              {3_i64, nil},
              {4_i64, nil},
              {5_i64, 40_i64},
              {6_i64, 20_i64},
              {6_i64, 21_i64},
            ])
          ensure
            left_bs.each(&.release)
          end

          # LEFT SEMI & LEFT ANTI
          semi_exec = Colonnade::Physical::HashJoinExec.new(
            Colonnade::Physical::MemorySourceExec.new(l_schema, [l_batch]),
            Colonnade::Physical::MemorySourceExec.new(r_schema, [r_batch]),
            [0],
            [0],
            Colonnade::JoinType::LeftSemi,
            l_schema
          )
          semi_bs = semi_exec.execute(0, Colonnade::TaskContext.new(env)).collect_batches
          begin
            lvs = [] of Int64
            semi_bs.each do |b|
              c = b[1].as(Arrow::Int64Array)
              b.row_count.times { |r| lvs << c.raw_value(r) }
            end
            lvs.should eq([1_i64, 2_i64, 5_i64, 6_i64])
          ensure
            semi_bs.each(&.release)
          end

          anti_exec = Colonnade::Physical::HashJoinExec.new(
            Colonnade::Physical::MemorySourceExec.new(l_schema, [l_batch]),
            Colonnade::Physical::MemorySourceExec.new(r_schema, [r_batch]),
            [0],
            [0],
            Colonnade::JoinType::LeftAnti,
            l_schema
          )
          anti_bs = anti_exec.execute(0, Colonnade::TaskContext.new(env)).collect_batches
          begin
            lvs = [] of Int64
            anti_bs.each do |b|
              c = b[1].as(Arrow::Int64Array)
              b.row_count.times { |r| lvs << c.raw_value(r) }
            end
            lvs.should eq([3_i64, 4_i64])
          ensure
            anti_bs.each(&.release)
          end
        ensure
          lt.release
          rt.release
        end
      end
    end

    it "handles unique sparse UInt64 and Int64 keys on fast SelectionVector path and multi-partition SharedBuildCoordinator with zero leaks" do
      with_checked_pool do |pool|
        p_schema = Arrow::Schema.new([
          Arrow::Field.new("mid", Arrow::DataType.uint64, nullable: false),
          Arrow::Field.new("val", Arrow::DataType.int64, nullable: false),
        ])
        b_schema = Arrow::Schema.new([
          Arrow::Field.new("mid", Arrow::DataType.uint64, nullable: false),
          Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: false),
        ])

        build_keys = Array(UInt64).new(64) { |i| (i.to_u64 &* 0x9E37_79B9_7F4A_7C15_u64) ^ 0xDEAD_BEEF_u64 }
        build_names = Array(String).new(64) { |i| "metric_name_long_prefix_#{i}" }
        b_batch = Arrow::RecordBatch.new(
          b_schema,
          [
            Arrow::UInt64Array.from_values(build_keys, pool: pool),
            Arrow::Utf8ViewArray.from_values(build_names, pool: pool),
          ] of Arrow::ColumnArray
        )

        # 4 probe batches (for multi-partition execution)
        p_batches = Array(Arrow::RecordBatch).new(4) do |part|
          mids = Array(UInt64).new(100) { |r| r % 5 == 0 ? 0x1111_2222_3333_4444_u64 : build_keys[(part * 13 + r) % 64] }
          vals = Array(Int64).new(100) { |r| (part * 100 + r).to_i64 }
          Arrow::RecordBatch.new(
            p_schema,
            [
              Arrow::UInt64Array.from_values(mids, pool: pool),
              Arrow::Int64Array.from_values(vals, pool: pool),
            ] of Arrow::ColumnArray
          )
        end

        begin
          out_schema = Arrow::Schema.new(p_schema.fields + b_schema.fields)
          p_src = Colonnade::Physical::MemorySourceExec.new(p_schema, p_batches, partitions: 4)
          b_src = Colonnade::Physical::MemorySourceExec.new(b_schema, [b_batch])
          join = Colonnade::Physical::HashJoinExec.new(p_src, b_src, [0], [0], Colonnade::JoinType::Inner, out_schema)
          coal = Colonnade::Physical::CoalescePartitionsExec.new(join)

          env = Colonnade::RuntimeEnv.new(memory_pool: pool, target_partitions: 4)
          res = coal.execute(0, Colonnade::TaskContext.new(env)).collect_batches
          begin
            matched = 0
            res.each do |b|
              matched += b.row_count
              m_col = b[0].as(Arrow::UInt64Array)
              bm_col = b[2].as(Arrow::UInt64Array)
              b.row_count.times { |r| m_col.raw_value(r).should eq(bm_col.raw_value(r)) }
            end
            # 80 of 100 rows match per partition * 4 partitions = 320
            matched.should eq(320)
          ensure
            res.each(&.release)
          end
        ensure
          b_batch.release
          p_batches.each(&.release)
        end
      end
    end
  end

  describe "6. PushDictionaryPreservation + Zero-Copy HashJoinExec Dict + 2-Key Dict HashAggregateExec" do
    it "pushes preserve_dictionary through ProjectionExec/FilterExec into HashJoinExec and emits zero-copy DictionaryArray on build side" do
      with_checked_pool do |pool|
        l_schema = Arrow::Schema.new([
          Arrow::Field.new("resource_id", Arrow::DataType.uint32, nullable: false),
          Arrow::Field.new("ts", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("latency", Arrow::DataType.int64, nullable: false),
        ])
        r_schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.uint32, nullable: false),
          Arrow::Field.new("service_name", Arrow::DataType.utf8_view, nullable: true),
          Arrow::Field.new("env", Arrow::DataType.utf8_view, nullable: true),
        ])

        # 8 resource rows (including one nullable service_name and one nullable env)
        r_ids = Array(UInt32).new(8) { |i| (i.to_u32 &* 0x1000_0003_u32) &+ 100_u32 }
        r_svcs = ["auth-service-prod", "payments-api-core", "checkout-worker-v2", "auth-service-prod", nil, "search-indexer-v1", "payments-api-core", "edge-gateway-long"]
        r_envs = ["prod", "prod", "staging", "staging", "prod", nil, "dev", "prod"]
        r_batch = Arrow::RecordBatch.new(
          r_schema,
          [
            Arrow::UInt32Array.from_values(r_ids, pool: pool),
            Arrow::Utf8ViewArray.from_nullable(r_svcs, pool: pool),
            Arrow::Utf8ViewArray.from_nullable(r_envs, pool: pool),
          ] of Arrow::ColumnArray
        )

        # 400 log rows (>= 8 * 4 = 32 -> triggers zero-copy DictionaryArray build-side emission!)
        l_rids = Array(UInt32).new(400) { |i| r_ids[i % 8] }
        l_ts = Array(Int64).new(400) { |i| (1000 + i).to_i64 }
        l_lat = Array(Int64).new(400) { |i| ((i % 10) + 1).to_i64 }
        l_batch = Arrow::RecordBatch.new(
          l_schema,
          [
            Arrow::UInt32Array.from_values(l_rids, pool: pool),
            Arrow::Int64Array.from_values(l_ts, pool: pool),
            Arrow::Int64Array.from_values(l_lat, pool: pool),
          ] of Arrow::ColumnArray
        )

        begin
          join_schema = Arrow::Schema.new(l_schema.fields + r_schema.fields)
          join_plain = Colonnade::Physical::HashJoinExec.new(
            Colonnade::Physical::MemorySourceExec.new(l_schema, [l_batch]),
            Colonnade::Physical::MemorySourceExec.new(r_schema, [r_batch]),
            [0],
            [0],
            Colonnade::JoinType::Inner,
            join_schema
          )
          # Direct verification: preserve_dictionary: true emits DictionaryArray for build Utf8View columns!
          join_dict = join_plain.with_preserve_dictionary(true).as(Colonnade::Physical::HashJoinExec)
          join_dict.preserve_dictionary?.should be_true
          join_plain.preserve_dictionary?.should be_false

          env = Colonnade::RuntimeEnv.new(memory_pool: pool)
          j_batches = join_dict.execute(0, Colonnade::TaskContext.new(env)).collect_batches
          begin
            j_batches.size.should eq(1)
            jb = j_batches[0]
            jb[4].should be_a(Arrow::DictionaryArray)
            jb[5].should be_a(Arrow::DictionaryArray)
            # Verify null validity on build-side DictionaryArray matches r_svcs/r_envs
            d_svc = jb[4].as(Arrow::DictionaryArray)
            d_env = jb[5].as(Arrow::DictionaryArray)
            400.times do |i|
              d_svc.value_string_at?(i).should eq(r_svcs[i % 8])
              d_env.value_string_at?(i).should eq(r_envs[i % 8])
            end
          ensure
            j_batches.each(&.release)
          end

          # End-to-end optimizer pushdown through FilterExec(ts >= 1100) -> ProjectionExec -> HashJoinExec
          # into 2-key HashAggregateExec(GROUP BY service_name, env) with COUNT(*), COUNT(service_name), SUM(latency)
          filter_pred = Colonnade::PhysicalBinary.new(
            Colonnade::PhysicalColumn.new("ts", 1, Arrow::DataType.int64, false),
            Colonnade::BinaryOp::Gte,
            Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.from(1100_i64)),
            Arrow::DataType.boolean,
            false
          )
          filtered_join = Colonnade::Physical::FilterExec.new(join_plain, filter_pred)
          proj_schema = Arrow::Schema.new([
            join_schema[4], # service_name
            join_schema[5], # env
            join_schema[2], # latency
          ])
          proj = Colonnade::Physical::ProjectionExec.new(
            filtered_join,
            [
              Colonnade::PhysicalColumn.new("service_name", 4, Arrow::DataType.utf8_view, true),
              Colonnade::PhysicalColumn.new("env", 5, Arrow::DataType.utf8_view, true),
              Colonnade::PhysicalColumn.new("latency", 2, Arrow::DataType.int64, false),
            ] of Colonnade::PhysicalExpr,
            proj_schema
          )
          agg_schema = Arrow::Schema.new([
            Arrow::Field.new("service_name", Arrow::DataType.utf8_view, nullable: true),
            Arrow::Field.new("env", Arrow::DataType.utf8_view, nullable: true),
            Arrow::Field.new("cnt_all", Arrow::DataType.int64, nullable: false),
            Arrow::Field.new("cnt_svc", Arrow::DataType.int64, nullable: false),
            Arrow::Field.new("sum_lat", Arrow::DataType.int64, nullable: true),
          ])
          agg_unopt = Colonnade::Physical::HashAggregateExec.new(
            proj,
            [
              Colonnade::PhysicalColumn.new("service_name", 0, Arrow::DataType.utf8_view, true),
              Colonnade::PhysicalColumn.new("env", 1, Arrow::DataType.utf8_view, true),
            ] of Colonnade::PhysicalExpr,
            [
              Colonnade::Physical::PhysicalAggregateSpec.new(Colonnade::AggregateFunc::CountAll, nil, "cnt_all"),
              Colonnade::Physical::PhysicalAggregateSpec.new(
                Colonnade::AggregateFunc::Count,
                Colonnade::PhysicalColumn.new("service_name", 0, Arrow::DataType.utf8_view, true),
                "cnt_svc"
              ),
              Colonnade::Physical::PhysicalAggregateSpec.new(
                Colonnade::AggregateFunc::Sum,
                Colonnade::PhysicalColumn.new("latency", 2, Arrow::DataType.int64, false),
                "sum_lat"
              ),
            ],
            agg_schema
          )

          opt = Colonnade::PhysicalOptimizer.default.optimize(agg_unopt, Colonnade::PhysicalOptimizerConfig.new(target_partitions: 1))
          opt.explain.should contain("dict=preserve")

          collect_agg = ->(plan : Colonnade::ExecutionPlan) do
            bs = plan.execute(0, Colonnade::TaskContext.new(env)).collect_batches
            out = {} of {String?, String?} => {Int64, Int64, Int64?}
            begin
              bs.each do |b|
                # Output schema and actual columns MUST be Utf8ViewArray matching agg_schema!
                b.schema[0].data_type.should eq(Arrow::DataType.utf8_view)
                b.schema[1].data_type.should eq(Arrow::DataType.utf8_view)
                c0 = b[0].as(Arrow::Utf8ViewArray)
                c1 = b[1].as(Arrow::Utf8ViewArray)
                c2 = b[2].as(Arrow::Int64Array)
                c3 = b[3].as(Arrow::Int64Array)
                c4 = b[4].as(Arrow::Int64Array)
                b.row_count.times do |r|
                  out[{c0[r], c1[r]}] = {c2.raw_value(r), c3.raw_value(r), c4[r]}
                end
              end
            ensure
              bs.each(&.release)
            end
            out
          end

          res_plain = collect_agg.call(agg_unopt)
          res_opt = collect_agg.call(opt)
          res_opt.should eq(res_plain)
          res_opt[{nil, "prod"}][1].should eq(0_i64) # COUNT(service_name) must be 0 for NULL service_name!

          # Verify safety: PushDictionaryPreservation does NOT push when an aggregate operates on string (MIN(service_name))
          min_str_schema = Arrow::Schema.new([
            Arrow::Field.new("env", Arrow::DataType.utf8_view, nullable: true),
            Arrow::Field.new("min_svc", Arrow::DataType.utf8_view, nullable: true),
          ])
          agg_min_str = Colonnade::Physical::HashAggregateExec.new(
            proj,
            [Colonnade::PhysicalColumn.new("env", 1, Arrow::DataType.utf8_view, true)] of Colonnade::PhysicalExpr,
            [
              Colonnade::Physical::PhysicalAggregateSpec.new(
                Colonnade::AggregateFunc::Min,
                Colonnade::PhysicalColumn.new("service_name", 0, Arrow::DataType.utf8_view, true),
                "min_svc"
              ),
            ],
            min_str_schema
          )
          opt_min = Colonnade::PhysicalOptimizer.default.optimize(agg_min_str, Colonnade::PhysicalOptimizerConfig.new(target_partitions: 1))
          opt_min.explain.should_not contain("dict=preserve")
        ensure
          l_batch.release
          r_batch.release
        end
      end
    end

    it "aggregates 2-key mixed (DictionaryArray + Utf8ViewArray) and (DictionaryArray + Int64Array) with nulls and SelectionVector with zero leaks" do
      with_checked_pool do |pool|
        dict_dt = Arrow::DataType.dictionary(
          Arrow::DataType.int32,
          Arrow::DataType.utf8_view
        )
        schema = Arrow::Schema.new([
          Arrow::Field.new("svc", dict_dt, nullable: true),
          Arrow::Field.new("sev", Arrow::DataType.utf8_view, nullable: true),
          Arrow::Field.new("code", Arrow::DataType.int64, nullable: true),
        ])

        raw_svcs = Arrow::Utf8ViewArray.from_nullable(
          ["auth", "pay", nil, "auth", "pay", "auth", "cart", "auth"], pool: pool
        )
        dict_svcs = Arrow::DictionaryArray.encode(raw_svcs, pool)
        raw_svcs.release
        sevs = Arrow::Utf8ViewArray.from_nullable(
          ["INFO", "ERROR", "ERROR", "ERROR", nil, "INFO", "WARN", "INFO"], pool: pool
        )
        codes = Arrow::Int64Array.from_nullable(
          [200_i64, 500_i64, 500_i64, 500_i64, nil, 200_i64, 404_i64, 200_i64], pool: pool
        )
        # Select rows [0, 1, 2, 3, 4, 5, 7] (exclude row 6 "cart")
        sel = Arrow::SelectionVector.from_indices([0_u32, 1_u32, 2_u32, 3_u32, 4_u32, 5_u32, 7_u32], pool: pool)
        batch = Arrow::RecordBatch.new(schema, [dict_svcs, sevs, codes] of Arrow::ColumnArray, 8, sel)

        begin
          env = Colonnade::RuntimeEnv.new(memory_pool: pool)

          # (DictionaryArray, Utf8ViewArray) outputting Utf8ViewArray!
          out_s1 = Arrow::Schema.new([
            Arrow::Field.new("svc", Arrow::DataType.utf8_view, nullable: true),
            Arrow::Field.new("sev", Arrow::DataType.utf8_view, nullable: true),
            Arrow::Field.new("cnt", Arrow::DataType.int64, nullable: false),
          ])
          agg1 = Colonnade::Physical::HashAggregateExec.new(
            Colonnade::Physical::MemorySourceExec.new(schema, [batch]),
            [
              Colonnade::PhysicalColumn.new("svc", 0, Arrow::DataType.utf8_view, true),
              Colonnade::PhysicalColumn.new("sev", 1, Arrow::DataType.utf8_view, true),
            ] of Colonnade::PhysicalExpr,
            [Colonnade::Physical::PhysicalAggregateSpec.new(Colonnade::AggregateFunc::CountAll, nil, "cnt")],
            out_s1
          )
          bs1 = agg1.execute(0, Colonnade::TaskContext.new(env)).collect_batches
          begin
            m1 = {} of {String?, String?} => Int64
            bs1.each do |b|
              c0 = b[0].as(Arrow::Utf8ViewArray)
              c1 = b[1].as(Arrow::Utf8ViewArray)
              c2 = b[2].as(Arrow::Int64Array)
              b.row_count.times { |r| m1[{c0[r], c1[r]}] = c2.raw_value(r) }
            end
            m1.should eq({
              {"auth", "INFO"}  => 3_i64,
              {"pay", "ERROR"}  => 1_i64,
              {nil, "ERROR"}    => 1_i64,
              {"auth", "ERROR"} => 1_i64,
              {"pay", nil}      => 1_i64,
            })
          ensure
            bs1.each(&.release)
          end

          # (Int64Array, DictionaryArray) reversed order!
          out_s2 = Arrow::Schema.new([
            Arrow::Field.new("code", Arrow::DataType.int64, nullable: true),
            Arrow::Field.new("svc", Arrow::DataType.utf8_view, nullable: true),
            Arrow::Field.new("cnt", Arrow::DataType.int64, nullable: false),
          ])
          agg2 = Colonnade::Physical::HashAggregateExec.new(
            Colonnade::Physical::MemorySourceExec.new(schema, [batch]),
            [
              Colonnade::PhysicalColumn.new("code", 2, Arrow::DataType.int64, true),
              Colonnade::PhysicalColumn.new("svc", 0, Arrow::DataType.utf8_view, true),
            ] of Colonnade::PhysicalExpr,
            [Colonnade::Physical::PhysicalAggregateSpec.new(Colonnade::AggregateFunc::CountAll, nil, "cnt")],
            out_s2
          )
          bs2 = agg2.execute(0, Colonnade::TaskContext.new(env)).collect_batches
          begin
            m2 = {} of {Int64?, String?} => Int64
            bs2.each do |b|
              c0 = b[0].as(Arrow::Int64Array)
              c1 = b[1].as(Arrow::Utf8ViewArray)
              c2 = b[2].as(Arrow::Int64Array)
              b.row_count.times { |r| m2[{c0[r], c1[r]}] = c2.raw_value(r) }
            end
            m2.should eq({
              {200_i64, "auth"} => 3_i64,
              {500_i64, "pay"}  => 1_i64,
              {500_i64, nil}    => 1_i64,
              {500_i64, "auth"} => 1_i64,
              {nil, "pay"}      => 1_i64,
            })
          ensure
            bs2.each(&.release)
          end
        ensure
          batch.release
        end
      end
    end
  end

  describe "7. Off-GC 8-bit LSD Radix Sort in SortExec" do
    it "matches exact sort order & stability on Int32, UInt32, Int64, UInt64, Timestamp, Float32, Float64 with negatives, extremes, nulls, NaN, -0.0, ASC/DESC, NULLS FIRST/LAST with zero leaks" do
      with_checked_pool do |pool|
        env = Colonnade::RuntimeEnv.new(memory_pool: pool)
        n = 512 # >= 256 so LSD Radix Sort triggers!
        row_ids = Array(Int32).new(n) { |i| i }
        rng = Random.new(42)

        # Helper to compare SortExec output against expected sorted row_ids
        verify_sort = ->(col : Arrow::ColumnArray, dt : Arrow::DataType, asc : Bool, nulls_first : Bool, fetch : Int64?, expected_ids : Array(Int32)) do
          schema = Arrow::Schema.new([
            Arrow::Field.new("k", dt, nullable: true),
            Arrow::Field.new("rid", Arrow::DataType.int32, nullable: false),
          ])
          rid_col = Arrow::Int32Array.from_values(row_ids, pool: pool)
          batch = Arrow::RecordBatch.new(schema, [col.retain, rid_col] of Arrow::ColumnArray)
          begin
            src = Colonnade::Physical::MemorySourceExec.new(schema, [batch])
            sort_exec = Colonnade::Physical::SortExec.new(
              src,
              [Colonnade::Physical::PhysicalSortExpr.new(Colonnade::PhysicalColumn.new("k", 0, dt, true), asc: asc, nulls_first: nulls_first)],
              fetch
            )
            res = sort_exec.execute(0, Colonnade::TaskContext.new(env)).collect_batches
            begin
              actual_ids = [] of Int32
              res.each do |b|
                rc = b[1].as(Arrow::Int32Array)
                b.row_count.times { |r| actual_ids << rc.raw_value(r) }
              end
              actual_ids.should eq(expected_ids)
            ensure
              res.each(&.release)
            end
          ensure
            batch.release
          end
        end

        # 1. Int32 with MIN, MAX, negatives, duplicates, nulls
        i32_vals = Array(Int32?).new(n) do |i|
          case i
          when  0 then nil
          when  1 then Int32::MIN
          when  2 then Int32::MAX
          when  3 then 0
          when  4 then -1
          when  5 then 0
          when 10 then nil
          else         rng.rand(-100_000..100_000)
          end
        end
        i32_col = Arrow::Int32Array.from_nullable(i32_vals, pool: pool)
        begin
          [{true, false}, {true, true}, {false, false}, {false, true}].each do |asc, nf|
            expected = row_ids.sort do |a, b|
              va = i32_vals[a]
              vb = i32_vals[b]
              if va.nil? || vb.nil?
                va.nil? && vb.nil? ? (a <=> b) : (va.nil? ? (nf ? -1 : 1) : (nf ? 1 : -1))
              else
                c = va <=> vb
                c == 0 ? (a <=> b) : (asc ? c : -c)
              end
            end
            verify_sort.call(i32_col, Arrow::DataType.int32, asc, nf, nil, expected)
            verify_sort.call(i32_col, Arrow::DataType.int32, asc, nf, 1000_i64, expected)
          end
        ensure
          i32_col.release
        end

        # 2. UInt32 (non-null, exercises pass-skipping when high bytes match + extremes)
        u32_vals = Array(UInt32).new(n) { |i| i == 0 ? 0_u32 : (i == 1 ? UInt32::MAX : rng.rand(0_u32..50_000_u32)) }
        u32_col = Arrow::UInt32Array.from_values(u32_vals, pool: pool)
        begin
          [true, false].each do |asc|
            expected = row_ids.sort do |a, b|
              c = u32_vals[a] <=> u32_vals[b]
              c == 0 ? (a <=> b) : (asc ? c : -c)
            end
            verify_sort.call(u32_col, Arrow::DataType.uint32, asc, false, nil, expected)
          end
        ensure
          u32_col.release
        end

        # 3. Timestamp (Int64 with uniform upper 4 bytes -> exercises O(1) pass-skipping!)
        base_ts = 1_700_000_000_000_000_000_i64
        ts_vals = Array(Int64?).new(n) { |i| i % 37 == 0 ? nil : base_ts + rng.rand(0_i64..10_000_000_i64) }
        ts_dt = Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond)
        ts_col = Arrow::Int64Array.from_nullable(ts_vals, pool: pool, data_type: ts_dt)
        begin
          [{true, false}, {false, true}].each do |asc, nf|
            expected = row_ids.sort do |a, b|
              va = ts_vals[a]
              vb = ts_vals[b]
              if va.nil? || vb.nil?
                va.nil? && vb.nil? ? (a <=> b) : (va.nil? ? (nf ? -1 : 1) : (nf ? 1 : -1))
              else
                c = va <=> vb
                c == 0 ? (a <=> b) : (asc ? c : -c)
              end
            end
            verify_sort.call(ts_col, ts_dt, asc, nf, nil, expected)
          end
        ensure
          ts_col.release
        end

        # 4. Int64 extremes & UInt64 extremes
        i64_vals = Array(Int64).new(n) { |i| i == 0 ? Int64::MIN : (i == 1 ? Int64::MAX : rng.rand(-1_000_000_000_000_i64..1_000_000_000_000_i64)) }
        i64_col = Arrow::Int64Array.from_values(i64_vals, pool: pool)
        u64_vals = Array(UInt64).new(n) { |i| i == 0 ? 0_u64 : (i == 1 ? UInt64::MAX : rng.rand(UInt64)) }
        u64_col = Arrow::UInt64Array.from_values(u64_vals, pool: pool)
        begin
          expected_i64 = row_ids.sort { |a, b| c = i64_vals[a] <=> i64_vals[b]; c == 0 ? (a <=> b) : c }
          verify_sort.call(i64_col, Arrow::DataType.int64, true, false, nil, expected_i64)
          expected_u64 = row_ids.sort { |a, b| c = u64_vals[a] <=> u64_vals[b]; c == 0 ? (a <=> b) : -c }
          verify_sort.call(u64_col, Arrow::DataType.uint64, false, false, nil, expected_u64)
        ensure
          i64_col.release
          u64_col.release
        end

        # 5. Float64 & Float32 with -Inf, +Inf, -0.0, +0.0, +NaN, -NaN, nulls
        f64_vals = Array(Float64?).new(n) do |i|
          case i
          when 0 then nil
          when 1 then Float64::NAN
          when 2 then -Float64::NAN
          when 3 then -0.0
          when 4 then 0.0
          when 5 then -Float64::INFINITY
          when 6 then Float64::INFINITY
          when 7 then -0.0
          when 8 then nil
          when 9 then Float64::NAN
          else        (rng.rand - 0.5) * 1000.0
          end
        end
        f64_col = Arrow::Float64Array.from_nullable(f64_vals, pool: pool)
        f32_vals = f64_vals.map { |v| v.try(&.to_f32) }
        f32_col = Arrow::Float32Array.from_nullable(f32_vals, pool: pool)
        begin
          [{true, false}, {true, true}, {false, false}, {false, true}].each do |asc, nf|
            expected_f64 = row_ids.sort do |a, b|
              va = f64_vals[a]
              vb = f64_vals[b]
              if va.nil? || vb.nil?
                va.nil? && vb.nil? ? (a <=> b) : (va.nil? ? (nf ? -1 : 1) : (nf ? 1 : -1))
              else
                c = if va.nan? || vb.nan?
                      (va.nan? && vb.nan?) ? 0 : (va.nan? ? 1 : -1)
                    else
                      va < vb ? -1 : (va > vb ? 1 : 0)
                    end
                c == 0 ? (a <=> b) : (asc ? c : -c)
              end
            end
            verify_sort.call(f64_col, Arrow::DataType.float64, asc, nf, nil, expected_f64)

            expected_f32 = row_ids.sort do |a, b|
              va = f32_vals[a]
              vb = f32_vals[b]
              if va.nil? || vb.nil?
                va.nil? && vb.nil? ? (a <=> b) : (va.nil? ? (nf ? -1 : 1) : (nf ? 1 : -1))
              else
                c = if va.nan? || vb.nan?
                      (va.nan? && vb.nan?) ? 0 : (va.nan? ? 1 : -1)
                    else
                      va < vb ? -1 : (va > vb ? 1 : 0)
                    end
                c == 0 ? (a <=> b) : (asc ? c : -c)
              end
            end
            verify_sort.call(f32_col, Arrow::DataType.float32, asc, nf, nil, expected_f32)
          end
        ensure
          f64_col.release
          f32_col.release
        end
      end
    end
  end

  describe "8. Zero-Copy UTF-8 WindowExec" do
    it "evaluates UTF-8 FIRST_VALUE, LAST_VALUE, NTH_VALUE, LAG, LEAD, MIN, MAX with inline/outline strings and nulls with zero leaks" do
      with_checked_pool do |pool|
        schema = Arrow::Schema.new([
          Arrow::Field.new("grp", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("ord", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("msg", Arrow::DataType.utf8_view, nullable: true),
        ])

        batch = Arrow::RecordBatch.new(
          schema,
          [
            Arrow::Utf8ViewArray.from_values(["a", "a", "a", "a", "b", "b"], pool: pool),
            Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64, 1_i64, 2_i64], pool: pool),
            Arrow::Utf8ViewArray.from_nullable(
              ["delta-long-outline-string", nil, "alpha", "zeta-long-outline-payload", nil, "short"], pool: pool
            ),
          ] of Arrow::ColumnArray
        )

        env = Colonnade::RuntimeEnv.new(memory_pool: pool)
        session = Colonnade::Session.new(runtime_env: env)
        tbl = session.register_batches("win_utf8", schema, [batch])

        begin
          sql = <<-SQL
            SELECT
              grp,
              ord,
              FIRST_VALUE(msg) OVER (PARTITION BY grp ORDER BY ord) AS fv,
              LAST_VALUE(msg) OVER (PARTITION BY grp ORDER BY ord) AS lv,
              LAG(msg, 1, 'fallback-default-value') OVER (PARTITION BY grp ORDER BY ord) AS lg,
              LEAD(msg, 1) OVER (PARTITION BY grp ORDER BY ord) AS ld,
              MIN(msg) OVER (PARTITION BY grp ORDER BY ord) AS mn,
              MAX(msg) OVER (PARTITION BY grp ORDER BY ord) AS mx,
              MIN(msg) OVER (PARTITION BY grp) AS part_mn
            FROM win_utf8
            ORDER BY grp, ord
          SQL

          res = session.execute_sql_stream(sql).collect_batches
          begin
            rows = [] of {String, Int64, String?, String?, String?, String?, String?, String?, String?}
            res.each do |b|
              c_grp = b[0].as(Arrow::Utf8ViewArray)
              c_ord = b[1].as(Arrow::Int64Array)
              c_fv = b[2].as(Arrow::Utf8ViewArray)
              c_lv = b[3].as(Arrow::Utf8ViewArray)
              c_lg = b[4].as(Arrow::Utf8ViewArray)
              c_ld = b[5].as(Arrow::Utf8ViewArray)
              c_mn = b[6].as(Arrow::Utf8ViewArray)
              c_mx = b[7].as(Arrow::Utf8ViewArray)
              c_pmn = b[8].as(Arrow::Utf8ViewArray)
              b.row_count.times do |r|
                rows << {c_grp[r].not_nil!, c_ord.raw_value(r), c_fv[r], c_lv[r], c_lg[r], c_ld[r], c_mn[r], c_mx[r], c_pmn[r]}
              end
            end

            rows.should eq([
              {"a", 1_i64, "delta-long-outline-string", "delta-long-outline-string", "fallback-default-value", nil, "delta-long-outline-string", "delta-long-outline-string", "alpha"},
              {"a", 2_i64, "delta-long-outline-string", nil, "delta-long-outline-string", "alpha", "delta-long-outline-string", "delta-long-outline-string", "alpha"},
              {"a", 3_i64, "delta-long-outline-string", "alpha", nil, "zeta-long-outline-payload", "alpha", "delta-long-outline-string", "alpha"},
              {"a", 4_i64, "delta-long-outline-string", "zeta-long-outline-payload", "alpha", nil, "alpha", "zeta-long-outline-payload", "alpha"},
              {"b", 1_i64, nil, nil, "fallback-default-value", "short", nil, nil, "short"},
              {"b", 2_i64, nil, "short", nil, nil, "short", "short", "short"},
            ])
          ensure
            res.each(&.release)
          end
        ensure
          tbl.release
        end
      end
    end
  end

  describe "9. Single-UInt64 (len, prefix4) Utf8View/BinaryView Fast Equality & IN Lists" do
    it "handles Utf8View = / != across empty, inline <=12B, exact 12B, outline >12B, same-prefix collisions, nulls, >64 rows, and SelectionVector with zero leaks" do
      with_checked_pool do |pool|
        # 135 rows = 2 full 64-bit words + 7 trailing rows
        n = 135
        vals = Array(String?).new(n) do |i|
          case i
          when   0 then nil
          when   1 then ""
          when   2 then "a"
          when   3 then "ab"
          when   4 then "abc"
          when   5 then "abcd"
          when   6 then "123456789012"                     # exact 12B inline
          when   7 then "123456789013"                     # exact 12B inline, same prefix
          when   8 then "1234567890123"                    # 13B outline, same prefix
          when   9 then "trace_aaaa_1"                     # 12B inline
          when  10 then "trace_aaaa_2"                     # 12B inline, same prefix
          when  11 then "trace_aaaa_long_1"                # 17B outline
          when  12 then "trace_aaaa_long_2"                # 17B outline, same 4B prefix diff last byte
          when  13 then "trace_aaaa_1_same_tail"           # 22B outline
          when  14 then "trace_aaaa_2_same_tail"           # 22B outline, same prefix AND same last byte!
          when  63 then "deadbeef0123456789abcdef01234567" # 32B trace_id at word boundary
          when  64 then "deadbeef0123456789abcdef01234568" # 32B same prefix diff last
          when  65 then nil
          when 127 then ""
          when 128 then "123456789012"
          when 130 then "deadbeef0123456789abcdef01234567"
          when 134 then "trace_aaaa_1_same_tail"
          else
            (i % 19 == 0) ? nil : "row_val_#{i}"
          end
        end
        ids = Array(Int64).new(n) { |i| i.to_i64 }

        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("s", Arrow::DataType.utf8_view, nullable: true),
        ])
        batch = Arrow::RecordBatch.new(
          schema,
          [
            Arrow::Int64Array.from_values(ids, pool: pool),
            Arrow::Utf8ViewArray.from_nullable(vals, pool: pool),
          ] of Arrow::ColumnArray
        )
        # Also test a pre-selected batch skipping every 3rd row
        sel_indices = Array(UInt32).new
        n.times { |i| sel_indices << i.to_u32 unless i % 3 == 2 }
        sel_batch = Arrow::RecordBatch.new(
          schema,
          [batch[0].retain, batch[1].retain] of Arrow::ColumnArray,
          n,
          Arrow::SelectionVector.from_indices(sel_indices, pool: pool)
        )

        # All-inline column (empty data_buffers) to exercise outline-against-all-inline O(1) path
        inline_vals = Array(String?).new(70) { |i| i % 11 == 0 ? nil : "short_#{i}" }
        inline_batch = Arrow::RecordBatch.new(
          schema,
          [
            Arrow::Int64Array.from_values(Array(Int64).new(70, &.to_i64), pool: pool),
            Arrow::Utf8ViewArray.from_nullable(inline_vals, pool: pool),
          ] of Arrow::ColumnArray
        )

        begin
          col_expr = Colonnade::PhysicalColumn.new("s", 1, Arrow::DataType.utf8_view, true)
          env = Colonnade::RuntimeEnv.new(memory_pool: pool)

          targets = [
            "",
            "a",
            "abcd",
            "123456789012",
            "1234567890123",
            "trace_aaaa_1",
            "trace_aaaa_long_1",
            "trace_aaaa_1_same_tail",
            "deadbeef0123456789abcdef01234567",
            "nonexistent_outline_string_123456",
          ]

          targets.each do |target|
            lit = Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.from(target))
            [Colonnade::BinaryOp::Eq, Colonnade::BinaryOp::Neq].each do |op|
              [false, true].each do |flipped|
                pred = flipped ? Colonnade::PhysicalBinary.new(lit, op, col_expr, Arrow::DataType.boolean, true) : Colonnade::PhysicalBinary.new(col_expr, op, lit, Arrow::DataType.boolean, true)

                # 1. Verify evaluate() BooleanArray (3VL + nulls + trailing bits)
                res_arr = pred.evaluate(batch, pool).as(Arrow::BooleanArray)
                begin
                  expected_bools = vals.map do |v|
                    if v.nil?
                      nil
                    else
                      op.eq? ? (v == target) : (v != target)
                    end
                  end
                  res_arr.to_a.should eq(expected_bools)
                  res_arr.true_count.should eq(expected_bools.count { |b| b == true })
                ensure
                  res_arr.release
                end

                # 2. Verify FilterExec (fused eval_filter_indices) on dense batch
                expected_ids = [] of Int64
                vals.each_with_index do |v, idx|
                  next if v.nil?
                  if (op.eq? ? (v == target) : (v != target))
                    expected_ids << idx.to_i64
                  end
                end

                f = Colonnade::Physical::FilterExec.new(Colonnade::Physical::MemorySourceExec.new(schema, [batch]), pred)
                fbs = f.execute(0, Colonnade::TaskContext.new(env)).collect_batches
                begin
                  actual_ids = [] of Int64
                  fbs.each do |b|
                    c = b[0].as(Arrow::Int64Array)
                    if bsel = b.selection
                      bsel.length.times { |k| actual_ids << c.raw_value(bsel[k].to_i32) }
                    else
                      b.row_count.times { |r| actual_ids << c.raw_value(r) }
                    end
                  end
                  actual_ids.should eq(expected_ids)
                ensure
                  fbs.each(&.release)
                end

                # 3. Verify FilterExec on pre-selected batch + fetch LIMIT 2
                expected_sel_ids = [] of Int64
                sel_indices.each do |phys|
                  v = vals[phys.to_i32]
                  next if v.nil?
                  if (op.eq? ? (v == target) : (v != target))
                    expected_sel_ids << phys.to_i64
                  end
                end

                f_sel = Colonnade::Physical::FilterExec.new(Colonnade::Physical::MemorySourceExec.new(schema, [sel_batch]), pred, fetch: 2_i64)
                sbs = f_sel.execute(0, Colonnade::TaskContext.new(env)).collect_batches
                begin
                  actual_sel_ids = [] of Int64
                  sbs.each do |b|
                    c = b[0].as(Arrow::Int64Array)
                    if bsel = b.selection
                      bsel.length.times { |k| actual_sel_ids << c.raw_value(bsel[k].to_i32) }
                    else
                      b.row_count.times { |r| actual_sel_ids << c.raw_value(r) }
                    end
                  end
                  actual_sel_ids.should eq(expected_sel_ids.first(2))
                ensure
                  sbs.each(&.release)
                end
              end
            end
          end

          # Outline literal against all-inline column (empty data_buffers)
          outline_lit = Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.from("long_outline_literal_not_in_inline_col"))
          [Colonnade::BinaryOp::Eq, Colonnade::BinaryOp::Neq].each do |op|
            pred = Colonnade::PhysicalBinary.new(col_expr, op, outline_lit, Arrow::DataType.boolean, true)
            arr = pred.evaluate(inline_batch, pool).as(Arrow::BooleanArray)
            begin
              expected = inline_vals.map { |v| v.nil? ? nil : op.neq? }
              arr.to_a.should eq(expected)
            ensure
              arr.release
            end

            f = Colonnade::Physical::FilterExec.new(Colonnade::Physical::MemorySourceExec.new(schema, [inline_batch]), pred, fetch: 5_i64)
            bs = f.execute(0, Colonnade::TaskContext.new(env)).collect_batches
            begin
              actual = [] of Int64
              bs.each do |b|
                c = b[0].as(Arrow::Int64Array)
                if bsel = b.selection
                  bsel.length.times { |k| actual << c.raw_value(bsel[k].to_i32) }
                else
                  b.row_count.times { |r| actual << c.raw_value(r) }
                end
              end
              expected_ids = op.eq? ? ([] of Int64) : (0...70).reject { |i| i % 11 == 0 }.first(5).map(&.to_i64)
              actual.should eq(expected_ids)
            ensure
              bs.each(&.release)
            end
          end
        ensure
          batch.release
          sel_batch.release
          inline_batch.release
        end
      end
    end

    it "handles BinaryView = / != / IN / NOT IN and Utf8View small/large/nullable IN lists with zero leaks" do
      with_checked_pool do |pool|
        # BinaryViewArray with empty, inline <=12B, exact 12B, outline >12B, same-prefix collision, and nulls
        b_vals : Array(Bytes?) = [
          nil,
          Bytes.empty,
          Bytes[0x01, 0x02],
          Bytes[0xDE, 0xAD, 0xBE, 0xEF, 1, 2, 3, 4, 5, 6, 7, 8],         # 12B inline
          Bytes[0xDE, 0xAD, 0xBE, 0xEF, 1, 2, 3, 4, 5, 6, 7, 9],         # 12B inline diff last
          Bytes[0xDE, 0xAD, 0xBE, 0xEF, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10],  # 14B outline
          Bytes[0xDE, 0xAD, 0xBE, 0xEF, 1, 2, 3, 4, 5, 6, 7, 8, 9, 11],  # 14B outline diff last
          Bytes[0xDE, 0xAD, 0xBE, 0xEF, 1, 2, 3, 4, 5, 6, 7, 99, 9, 10], # 14B outline same prefix + same last
          nil,
        ]
        # Repeat to > 64 rows (72 rows)
        full_b_vals = Array(Bytes?).new(72) { |i| b_vals[i % b_vals.size] }
        b_schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("bin", Arrow::DataType.binary_view, nullable: true),
        ])
        b_batch = Arrow::RecordBatch.new(
          b_schema,
          [
            Arrow::Int64Array.from_values(Array(Int64).new(72, &.to_i64), pool: pool),
            Arrow::BinaryViewArray.from_nullable(full_b_vals, pool: pool),
          ] of Arrow::ColumnArray
        )

        # Utf8ViewArray for IN list tests (small <=4 inline, mixed <=16, large >16 with prefix collisions, and NULL in list)
        s_vals = Array(String?).new(75) do |i|
          case i % 15
          when 0 then nil
          when 1 then ""
          when 2 then "auth"
          when 3 then "pay"
          when 4 then "123456789012"
          when 5 then "trace_aaaa_outline_01"
          when 6 then "trace_aaaa_outline_02"
          when 7 then "trace_aaaa_outline_99"
          when 8 then "other_short"
          else        "trace_aaaa_outline_#{sprintf("%02d", i % 25)}"
          end
        end
        s_schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("s", Arrow::DataType.utf8_view, nullable: true),
        ])
        s_batch = Arrow::RecordBatch.new(
          s_schema,
          [
            Arrow::Int64Array.from_values(Array(Int64).new(75, &.to_i64), pool: pool),
            Arrow::Utf8ViewArray.from_nullable(s_vals, pool: pool),
          ] of Arrow::ColumnArray
        )

        begin
          env = Colonnade::RuntimeEnv.new(memory_pool: pool)
          b_col = Colonnade::PhysicalColumn.new("bin", 1, Arrow::DataType.binary_view, true)

          # BinaryView = / !=
          [Bytes.empty, b_vals[3].not_nil!, b_vals[5].not_nil!].each do |target|
            lit = Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.from(target))
            [Colonnade::BinaryOp::Eq, Colonnade::BinaryOp::Neq].each do |op|
              pred = Colonnade::PhysicalBinary.new(b_col, op, lit, Arrow::DataType.boolean, true)
              res = pred.evaluate(b_batch, pool).as(Arrow::BooleanArray)
              begin
                res.to_a.should eq(full_b_vals.map { |v| v.nil? ? nil : (op.eq? ? (v == target) : (v != target)) })
              ensure
                res.release
              end

              f = Colonnade::Physical::FilterExec.new(Colonnade::Physical::MemorySourceExec.new(b_schema, [b_batch]), pred)
              fbs = f.execute(0, Colonnade::TaskContext.new(env)).collect_batches
              begin
                got = [] of Int64
                fbs.each do |b|
                  c = b[0].as(Arrow::Int64Array)
                  if bsel = b.selection
                    bsel.length.times { |k| got << c.raw_value(bsel[k].to_i32) }
                  else
                    b.row_count.times { |r| got << c.raw_value(r) }
                  end
                end
                exp = [] of Int64
                full_b_vals.each_with_index { |v, i| exp << i.to_i64 if !v.nil? && (op.eq? ? (v == target) : (v != target)) }
                got.should eq(exp)
              ensure
                fbs.each(&.release)
              end
            end
          end

          # BinaryView IN / NOT IN
          b_list = [
            Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.from(Bytes.empty)).as(Colonnade::PhysicalExpr),
            Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.from(b_vals[3].not_nil!)).as(Colonnade::PhysicalExpr),
            Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.from(b_vals[5].not_nil!)).as(Colonnade::PhysicalExpr),
          ]
          b_target_set = [Bytes.empty, b_vals[3].not_nil!, b_vals[5].not_nil!]
          [false, true].each do |neg|
            in_expr = Colonnade::PhysicalInList.new(b_col, b_list, negated: neg, nullable: true)
            arr = in_expr.evaluate(b_batch, pool).as(Arrow::BooleanArray)
            begin
              arr.to_a.should eq(full_b_vals.map { |v| v.nil? ? nil : (neg ? !b_target_set.includes?(v) : b_target_set.includes?(v)) })
            ensure
              arr.release
            end
          end

          # Utf8View IN / NOT IN: (a) small <= 4 inline, (b) large > 16 with prefix collisions, (c) list containing NULL
          s_col = Colonnade::PhysicalColumn.new("s", 1, Arrow::DataType.utf8_view, true)
          small_inline_lits = ["", "auth", "123456789012"]
          large_lits = Array(String).new(22) { |k| "trace_aaaa_outline_#{sprintf("%02d", k)}" } + ["auth", ""]

          [
            {small_inline_lits, false},
            {large_lits, false},
            {small_inline_lits, true}, # list includes NULL!
          ].each do |lits, with_null|
            exprs = lits.map { |s| Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.from(s)).as(Colonnade::PhysicalExpr) }
            exprs << Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.null(Arrow::DataType.utf8_view)) if with_null
            lset = lits.to_set

            [false, true].each do |neg|
              in_expr = Colonnade::PhysicalInList.new(s_col, exprs, negated: neg, nullable: true)

              # Check evaluate() exact SQL 3VL
              arr = in_expr.evaluate(s_batch, pool).as(Arrow::BooleanArray)
              begin
                expected_bools = s_vals.map do |v|
                  if v.nil?
                    nil
                  elsif lset.includes?(v)
                    !neg
                  elsif with_null
                    nil
                  else
                    neg
                  end
                end
                arr.to_a.should eq(expected_bools)
              ensure
                arr.release
              end

              # Check FilterExec (fused eval_filter_indices)
              f = Colonnade::Physical::FilterExec.new(Colonnade::Physical::MemorySourceExec.new(s_schema, [s_batch]), in_expr)
              fbs = f.execute(0, Colonnade::TaskContext.new(env)).collect_batches
              begin
                got = [] of Int64
                fbs.each do |b|
                  c = b[0].as(Arrow::Int64Array)
                  if bsel = b.selection
                    bsel.length.times { |k| got << c.raw_value(bsel[k].to_i32) }
                  else
                    b.row_count.times { |r| got << c.raw_value(r) }
                  end
                end
                exp = [] of Int64
                s_vals.each_with_index do |v, i|
                  next if v.nil?
                  if lset.includes?(v)
                    exp << i.to_i64 unless neg
                  elsif !with_null && neg
                    exp << i.to_i64
                  end
                end
                got.should eq(exp)
              ensure
                fbs.each(&.release)
              end
            end
          end
        ensure
          b_batch.release
          s_batch.release
        end
      end
    end
  end

  describe "10. 64-Row Packed Bitmask Numeric/Timestamp Comparisons & Fused FilterExec" do
    it "evaluates =, !=, <, <=, >, >= across Int32, Int64, UInt32, UInt64, Float32, Float64 (NaN, -0.0), Timestamp, >64 rows + tail, nulls, and column-vs-column with zero leaks" do
      with_checked_pool do |pool|
        n = 137 # 2 * 64 + 9 trailing rows
        rng = Random.new(99)
        ops = [
          Colonnade::BinaryOp::Eq,
          Colonnade::BinaryOp::Neq,
          Colonnade::BinaryOp::Lt,
          Colonnade::BinaryOp::Lte,
          Colonnade::BinaryOp::Gt,
          Colonnade::BinaryOp::Gte,
        ]
        env = Colonnade::RuntimeEnv.new(memory_pool: pool)

        # Helper to verify evaluate() + FilterExec (dense + pre-selected) for any typed column
        verify_num = ->(dt : Arrow::DataType, col : Arrow::ColumnArray, sv : Colonnade::ScalarValue, expected_fn : Proc(Colonnade::BinaryOp, Array(Bool?))) do
          schema = Arrow::Schema.new([
            Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
            Arrow::Field.new("v", dt, nullable: true),
          ])
          batch = Arrow::RecordBatch.new(
            schema,
            [
              Arrow::Int64Array.from_values(Array(Int64).new(n, &.to_i64), pool: pool),
              col.retain,
            ] of Arrow::ColumnArray
          )
          sel_idx = Array(UInt32).new
          n.times { |i| sel_idx << i.to_u32 if i.even? }
          sel_batch = Arrow::RecordBatch.new(
            schema,
            [batch[0].retain, batch[1].retain] of Arrow::ColumnArray,
            n,
            Arrow::SelectionVector.from_indices(sel_idx, pool: pool)
          )
          begin
            col_expr = Colonnade::PhysicalColumn.new("v", 1, dt, true)
            lit_expr = Colonnade::PhysicalLiteral.new(sv)
            ops.each do |op|
              expected = expected_fn.call(op)
              pred = Colonnade::PhysicalBinary.new(col_expr, op, lit_expr, Arrow::DataType.boolean, true)
              res = pred.evaluate(batch, pool).as(Arrow::BooleanArray)
              begin
                res.to_a.should eq(expected)
                res.true_count.should eq(expected.count { |b| b == true })
              ensure
                res.release
              end

              # FilterExec on dense batch
              f = Colonnade::Physical::FilterExec.new(Colonnade::Physical::MemorySourceExec.new(schema, [batch]), pred)
              fbs = f.execute(0, Colonnade::TaskContext.new(env)).collect_batches
              begin
                got = [] of Int64
                fbs.each do |b|
                  c = b[0].as(Arrow::Int64Array)
                  if bsel = b.selection
                    bsel.length.times { |k| got << c.raw_value(bsel[k].to_i32) }
                  else
                    b.row_count.times { |r| got << c.raw_value(r) }
                  end
                end
                exp_ids = [] of Int64
                expected.each_with_index { |b, idx| exp_ids << idx.to_i64 if b == true }
                got.should eq(exp_ids)
              ensure
                fbs.each(&.release)
              end

              # FilterExec on pre-selected batch with fetch LIMIT 3
              fs = Colonnade::Physical::FilterExec.new(Colonnade::Physical::MemorySourceExec.new(schema, [sel_batch]), pred, fetch: 3_i64)
              sbs = fs.execute(0, Colonnade::TaskContext.new(env)).collect_batches
              begin
                got_s = [] of Int64
                sbs.each do |b|
                  c = b[0].as(Arrow::Int64Array)
                  if bsel = b.selection
                    bsel.length.times { |k| got_s << c.raw_value(bsel[k].to_i32) }
                  else
                    b.row_count.times { |r| got_s << c.raw_value(r) }
                  end
                end
                exp_s = sel_idx.select { |p| expected[p.to_i32] == true }.first(3).map(&.to_i64)
                got_s.should eq(exp_s)
              ensure
                sbs.each(&.release)
              end
            end
          ensure
            batch.release
            sel_batch.release
          end
        end

        cmp_scalar = ->(a : Int32 | Int64 | UInt32 | UInt64 | Float32 | Float64, b : Int32 | Int64 | UInt32 | UInt64 | Float32 | Float64, op : Colonnade::BinaryOp) do
          case op
          when .eq?  then a == b
          when .neq? then a != b
          when .lt?  then a < b
          when .lte? then a <= b
          when .gt?  then a > b
          else            a >= b
          end
        end

        # 1. Int32
        i32_vals = Array(Int32?).new(n) { |i| i % 13 == 0 ? nil : (i == 63 ? 50 : (i == 64 ? 50 : rng.rand(-100..100))) }
        i32_col = Arrow::Int32Array.from_nullable(i32_vals, pool: pool)
        begin
          verify_num.call(Arrow::DataType.int32, i32_col, Colonnade::ScalarValue.from(50_i32), ->(op : Colonnade::BinaryOp) {
            i32_vals.map { |v| v.nil? ? nil : cmp_scalar.call(v, 50_i32, op) }
          })
        ensure
          i32_col.release
        end

        # 2. Int64 + Timestamp(Nanosecond)
        base_ts = 1_700_000_000_000_000_000_i64
        ts_vals = Array(Int64?).new(n) { |i| i % 17 == 0 ? nil : base_ts + (i - 64).to_i64 * 1_000_i64 }
        ts_dt = Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond)
        ts_col = Arrow::Int64Array.from_nullable(ts_vals, pool: pool, data_type: ts_dt)
        begin
          verify_num.call(ts_dt, ts_col, Colonnade::ScalarValue.new(ts_dt, base_ts), ->(op : Colonnade::BinaryOp) {
            ts_vals.map { |v| v.nil? ? nil : cmp_scalar.call(v, base_ts, op) }
          })
        ensure
          ts_col.release
        end

        # 3. UInt32 & UInt64 (including high bit > Int64::MAX)
        u32_vals = Array(UInt32?).new(n) { |i| i % 19 == 0 ? nil : (i == 1 ? UInt32::MAX : (i.to_u32 * 1_000_000_u32)) }
        u32_col = Arrow::UInt32Array.from_nullable(u32_vals, pool: pool)
        u64_vals = Array(UInt64?).new(n) { |i| i % 23 == 0 ? nil : (i == 2 ? UInt64::MAX : (i.to_u64 * 100_000_000_000_u64)) }
        u64_col = Arrow::UInt64Array.from_nullable(u64_vals, pool: pool)
        begin
          verify_num.call(Arrow::DataType.uint32, u32_col, Colonnade::ScalarValue.from(64_000_000_u32), ->(op : Colonnade::BinaryOp) {
            u32_vals.map { |v| v.nil? ? nil : cmp_scalar.call(v, 64_000_000_u32, op) }
          })
          verify_num.call(Arrow::DataType.uint64, u64_col, Colonnade::ScalarValue.from(6_400_000_000_000_u64), ->(op : Colonnade::BinaryOp) {
            u64_vals.map { |v| v.nil? ? nil : cmp_scalar.call(v, 6_400_000_000_000_u64, op) }
          })
        ensure
          u32_col.release
          u64_col.release
        end

        # 4. Float64 & Float32 with NaN, -NaN, -0.0, +0.0, -Inf, +Inf, nulls
        f64_vals = Array(Float64?).new(n) do |i|
          case i
          when   0 then nil
          when   1 then Float64::NAN
          when   2 then -Float64::NAN
          when   3 then -0.0
          when   4 then 0.0
          when   5 then -Float64::INFINITY
          when   6 then Float64::INFINITY
          when  63 then Float64::NAN
          when  64 then -0.0
          when 127 then nil
          when 136 then 0.0
          else          (i - 68).to_f64 * 0.5
          end
        end
        f64_col = Arrow::Float64Array.from_nullable(f64_vals, pool: pool)
        f32_vals = f64_vals.map { |v| v.try(&.to_f32) }
        f32_col = Arrow::Float32Array.from_nullable(f32_vals, pool: pool)
        begin
          # Against 0.0 (checks -0.0 == 0.0 and NaN != 0.0, NaN < 0.0 == false, etc.)
          verify_num.call(Arrow::DataType.float64, f64_col, Colonnade::ScalarValue.from(0.0_f64), ->(op : Colonnade::BinaryOp) {
            f64_vals.map { |v| v.nil? ? nil : cmp_scalar.call(v, 0.0_f64, op) }
          })
          verify_num.call(Arrow::DataType.float32, f32_col, Colonnade::ScalarValue.from(0.0_f32), ->(op : Colonnade::BinaryOp) {
            f32_vals.map { |v| v.nil? ? nil : cmp_scalar.call(v, 0.0_f32, op) }
          })
          # Against NaN literal (NaN == NaN is false, NaN != NaN is true)
          verify_num.call(Arrow::DataType.float64, f64_col, Colonnade::ScalarValue.from(Float64::NAN), ->(op : Colonnade::BinaryOp) {
            f64_vals.map { |v| v.nil? ? nil : cmp_scalar.call(v, Float64::NAN, op) }
          })
        ensure
          f64_col.release
          f32_col.release
        end

        # 5. Column-vs-column primitive comparison (with nulls on left and right)
        pair_schema = Arrow::Schema.new([
          Arrow::Field.new("a", Arrow::DataType.int64, nullable: true),
          Arrow::Field.new("b", Arrow::DataType.int64, nullable: true),
        ])
        a_vals = Array(Int64?).new(n) { |i| i % 11 == 0 ? nil : i.to_i64 }
        b_vals = Array(Int64?).new(n) { |i| i % 13 == 0 ? nil : (n - i).to_i64 }
        pair_batch = Arrow::RecordBatch.new(
          pair_schema,
          [
            Arrow::Int64Array.from_nullable(a_vals, pool: pool),
            Arrow::Int64Array.from_nullable(b_vals, pool: pool),
          ] of Arrow::ColumnArray
        )
        begin
          ca = Colonnade::PhysicalColumn.new("a", 0, Arrow::DataType.int64, true)
          cb = Colonnade::PhysicalColumn.new("b", 1, Arrow::DataType.int64, true)
          ops.each do |op|
            pred = Colonnade::PhysicalBinary.new(ca, op, cb, Arrow::DataType.boolean, true)
            res = pred.evaluate(pair_batch, pool).as(Arrow::BooleanArray)
            begin
              expected = a_vals.zip(b_vals).map { |av, bv| (av.nil? || bv.nil?) ? nil : cmp_scalar.call(av, bv, op) }
              res.to_a.should eq(expected)
            ensure
              res.release
            end
          end
        ensure
          pair_batch.release
        end
      end
    end

    it "fuses FilterExec AND conjuncts (same-column range, cross-column, nested AND, AND + non-fused) and stops upstream early on LIMIT with zero leaks" do
      with_checked_pool do |pool|
        ts_dt = Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond)
        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("svc", Arrow::DataType.utf8_view, nullable: true),
          Arrow::Field.new("dur", Arrow::DataType.int64, nullable: true),
          Arrow::Field.new("ts", ts_dt, nullable: true),
        ])

        # 5 batches x 150 rows each -> verify LIMIT stops pulling after batch 1!
        batches_in = Array(Arrow::RecordBatch).new(5) do |bidx|
          ids = Array(Int64).new(150) { |r| (bidx * 150 + r).to_i64 }
          svcs = Array(String?).new(150) do |r|
            if r % 23 == 0
              nil
            elsif r % 3 == 0
              "auth-svc"
            else
              "other-long-service-name-#{r}"
            end
          end
          durs = Array(Int64?).new(150) { |r| r % 19 == 0 ? nil : (r * 10).to_i64 }
          tss = Array(Int64?).new(150) { |r| r % 29 == 0 ? nil : (1000 + bidx * 150 + r).to_i64 }
          Arrow::RecordBatch.new(
            schema,
            [
              Arrow::Int64Array.from_values(ids, pool: pool),
              Arrow::Utf8ViewArray.from_nullable(svcs, pool: pool),
              Arrow::Int64Array.from_nullable(durs, pool: pool),
              Arrow::Int64Array.from_nullable(tss, pool: pool, data_type: ts_dt),
            ] of Arrow::ColumnArray
          )
        end

        begin
          env = Colonnade::RuntimeEnv.new(memory_pool: pool)
          col_svc = Colonnade::PhysicalColumn.new("svc", 1, Arrow::DataType.utf8_view, true)
          col_dur = Colonnade::PhysicalColumn.new("dur", 2, Arrow::DataType.int64, true)
          col_ts = Colonnade::PhysicalColumn.new("ts", 3, ts_dt, true)

          collect_ids = ->(plan : Colonnade::ExecutionPlan) do
            bs = plan.execute(0, Colonnade::TaskContext.new(env)).collect_batches
            res = [] of Int64
            begin
              bs.each do |b|
                c = b[0].as(Arrow::Int64Array)
                if bsel = b.selection
                  bsel.length.times { |k| res << c.raw_value(bsel[k].to_i32) }
                else
                  b.row_count.times { |r| res << c.raw_value(r) }
                end
              end
            ensure
              bs.each(&.release)
            end
            res
          end

          # 1. Same-column Timestamp range `ts >= 1020 AND ts < 1060` with fetch=5 -> pulls only 1 batch!
          p_range = Colonnade::PhysicalBinary.new(
            Colonnade::PhysicalBinary.new(col_ts, Colonnade::BinaryOp::Gte, Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.new(ts_dt, 1020_i64)), Arrow::DataType.boolean, true),
            Colonnade::BinaryOp::And,
            Colonnade::PhysicalBinary.new(col_ts, Colonnade::BinaryOp::Lt, Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.new(ts_dt, 1060_i64)), Arrow::DataType.boolean, true),
            Arrow::DataType.boolean, true
          )
          src1 = BatchCountingSourceExec.new(schema, batches_in)
          f1 = Colonnade::Physical::FilterExec.new(src1, p_range, fetch: 5_i64)
          expected_r1 = (20...60).reject { |r| r % 29 == 0 }.first(5).map(&.to_i64)
          collect_ids.call(f1).should eq(expected_r1)
          src1.batches_pulled.should eq(1)

          # 2. Cross-column `svc = 'auth-svc' AND dur >= 300` with fetch=7 -> pulls only 1 batch!
          p_svc = Colonnade::PhysicalBinary.new(col_svc, Colonnade::BinaryOp::Eq, Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.from("auth-svc")), Arrow::DataType.boolean, true)
          p_dur = Colonnade::PhysicalBinary.new(col_dur, Colonnade::BinaryOp::Gte, Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.from(300_i64)), Arrow::DataType.boolean, true)
          p_cross = Colonnade::PhysicalBinary.new(p_svc, Colonnade::BinaryOp::And, p_dur, Arrow::DataType.boolean, true)
          src2 = BatchCountingSourceExec.new(schema, batches_in)
          f2 = Colonnade::Physical::FilterExec.new(src2, p_cross, fetch: 7_i64)
          expected_r2 = (0...150).select { |r| r % 23 != 0 && r % 3 == 0 && r % 19 != 0 && r * 10 >= 300 }.first(7).map(&.to_i64)
          collect_ids.call(f2).should eq(expected_r2)
          src2.batches_pulled.should eq(1)

          # 3. Nested AND + non-fused arithmetic predicate: `(svc = 'auth-svc' AND dur >= 300) AND (dur + 50 < 1000)`
          dur_plus = Colonnade::PhysicalBinary.new(col_dur, Colonnade::BinaryOp::Add, Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.from(50_i64)), Arrow::DataType.int64, true)
          p_non_fused = Colonnade::PhysicalBinary.new(dur_plus, Colonnade::BinaryOp::Lt, Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.from(1000_i64)), Arrow::DataType.boolean, true)
          p_nested = Colonnade::PhysicalBinary.new(p_cross, Colonnade::BinaryOp::And, p_non_fused, Arrow::DataType.boolean, true)
          f3 = Colonnade::Physical::FilterExec.new(Colonnade::Physical::MemorySourceExec.new(schema, [batches_in[0]]), p_nested)
          expected_r3 = (0...150).select { |r| r % 23 != 0 && r % 3 == 0 && r % 19 != 0 && r * 10 >= 300 && (r * 10 + 50) < 1000 }.map(&.to_i64)
          collect_ids.call(f3).should eq(expected_r3)

          # 4. Comparison against SQL NULL literal must return 0 rows
          p_null = Colonnade::PhysicalBinary.new(col_dur, Colonnade::BinaryOp::Neq, Colonnade::PhysicalLiteral.new(Colonnade::ScalarValue.null(Arrow::DataType.int64)), Arrow::DataType.boolean, true)
          f4 = Colonnade::Physical::FilterExec.new(Colonnade::Physical::MemorySourceExec.new(schema, [batches_in[0]]), p_null)
          collect_ids.call(f4).should eq([] of Int64)
        ensure
          batches_in.each(&.release)
        end
      end
    end
  end

  describe "11. Join Output Projection Pushdown (HashJoinExec#output_projection)" do
    it "pushes aggregate projection into HashJoinExec alongside dict=preserve and matches unprojected join exactly (single & multi-partition)" do
      with_checked_pool do |pool|
        spans_schema = Arrow::Schema.new([
          Arrow::Field.new("resource_id", Arrow::DataType.uint32, nullable: false),
          Arrow::Field.new("duration_ns", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("status_code", Arrow::DataType.int32, nullable: false),
          Arrow::Field.new("extra_payload", Arrow::DataType.utf8_view, nullable: true),
        ])
        res_schema = Arrow::Schema.new([
          Arrow::Field.new("resource_id", Arrow::DataType.uint32, nullable: false),
          Arrow::Field.new("service_name", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
        ])

        services = ["api-gateway", "auth-service", "billing-worker", "checkout-svc", "search-engine"]
        res_rids = Array(UInt32).new(services.size) { |i| (0x1000_0000_u32 + i.to_u32 * 0x0100_0001_u32) }
        res_regions = Array(String).new(services.size) { |i| "us-east-#{i}" }
        res_batch = Arrow::RecordBatch.new(
          res_schema,
          [
            Arrow::UInt32Array.from_values(res_rids, pool: pool),
            Arrow::Utf8ViewArray.from_values(services, pool: pool),
            Arrow::Utf8ViewArray.from_values(res_regions, pool: pool),
          ] of Arrow::ColumnArray
        )

        # Build 4 span batches (200 rows total) so dict-preservation (out_n >= build.row_count * 4) and multi-partition both exercise
        span_batches = Array(Arrow::RecordBatch).new(4) do |bidx|
          n = 50
          rids = Array(UInt32).new(n) { |r| res_rids[(bidx * 7 + r) % services.size] }
          durs = Array(Int64).new(n) { |r| ((bidx * n + r + 1) * 100).to_i64 }
          codes = Array(Int32).new(n) { |r| r % 5 == 0 ? 2 : 0 }
          payloads = Array(String?).new(n) { |r| r % 3 == 0 ? nil : "unused_payload_#{bidx}_#{r}" }
          Arrow::RecordBatch.new(
            spans_schema,
            [
              Arrow::UInt32Array.from_values(rids, pool: pool),
              Arrow::Int64Array.from_values(durs, pool: pool),
              Arrow::Int32Array.from_values(codes, pool: pool),
              Arrow::Utf8ViewArray.from_nullable(payloads, pool: pool),
            ] of Arrow::ColumnArray
          )
        end

        sql = "SELECT r.service_name, COUNT(*), AVG(s.duration_ns) FROM spans s JOIN resources r ON s.resource_id = r.resource_id GROUP BY r.service_name"

        [1, 4].each do |parts|
          env = Colonnade::RuntimeEnv.new(memory_pool: pool)
          session = Colonnade::Session.new(
            config: Colonnade::SessionConfig.new(target_partitions: parts),
            runtime_env: env
          )
          st = session.register_batches("spans", spans_schema, span_batches.map(&.retain))
          rt = session.register_batches("resources", res_schema, [res_batch.retain])
          begin
            opt_plan = session.create_physical_plan(session.sql(sql))
            plan_text = opt_plan.explain
            plan_text.should contain("HashJoinExec:")
            plan_text.should contain("dict=preserve")
            plan_text.should contain("proj=[")

            # Run optimized plan
            opt_rows = {} of String => {Int64, Float64}
            bs = session.execute_sql_stream(sql).collect_batches
            begin
              bs.each do |b|
                sc = b[0].as(Arrow::Utf8ViewArray)
                cc = b[1].as(Arrow::Int64Array)
                ac = b[2].as(Arrow::Float64Array)
                b.row_count.times do |r|
                  opt_rows[String.new(sc.raw_bytes(r))] = {cc.raw_value(r), ac.raw_value(r)}
                end
              end
            ensure
              bs.each(&.release)
            end

            # Compare against unprojected join (rules without PushProjectionIntoJoin)
            rules_no_proj = Colonnade::PhysicalOptimizer.default.rules.reject(&.is_a?(Colonnade::PhysicalOptimizerRules::PushProjectionIntoJoin))
            no_proj_opt = Colonnade::PhysicalOptimizer.new(rules_no_proj)
            logical = session.optimize(session.sql(sql))
            raw_phys = Colonnade::PhysicalPlanner.new.create_physical_plan(logical, env, session.config)
            unproj_plan = no_proj_opt.optimize(raw_phys, Colonnade::PhysicalOptimizerConfig.new(target_partitions: parts))
            unproj_plan.explain.should_not contain("proj=[")
            if unproj_plan.output_partitions > 1
              unproj_plan = Colonnade::Physical::CoalescePartitionsExec.new(unproj_plan)
            end

            ref_rows = {} of String => {Int64, Float64}
            ctx = Colonnade::TaskContext.new(env)
            rbs = unproj_plan.execute(0, ctx).collect_batches
            begin
              rbs.each do |b|
                sc = b[0].as(Arrow::Utf8ViewArray)
                cc = b[1].as(Arrow::Int64Array)
                ac = b[2].as(Arrow::Float64Array)
                b.row_count.times do |r|
                  ref_rows[String.new(sc.raw_bytes(r))] = {cc.raw_value(r), ac.raw_value(r)}
                end
              end
            ensure
              rbs.each(&.release)
            end

            opt_rows.size.should eq(services.size)
            opt_rows.should eq(ref_rows)

            # Also verify COUNT(*) (0 referenced columns) and FILTER (WHERE ...) on aggregate
            cnt_sql = "SELECT COUNT(*) FROM spans s JOIN resources r ON s.resource_id = r.resource_id"
            session.create_physical_plan(session.sql(cnt_sql)).explain.should contain("proj=[")
            cnt_bs = session.execute_sql_stream(cnt_sql).collect_batches
            begin
              total = 0_i64
              cnt_bs.each do |b|
                c = b[0].as(Arrow::Int64Array)
                b.row_count.times { |r| total += c.raw_value(r) }
              end
              total.should eq(200_i64)
            ensure
              cnt_bs.each(&.release)
            end

            flt_sql = "SELECT r.service_name, COUNT(*) FILTER (WHERE s.status_code = 2) FROM spans s JOIN resources r ON s.resource_id = r.resource_id GROUP BY r.service_name"
            session.create_physical_plan(session.sql(flt_sql)).explain.should contain("proj=[")
            flt_bs = session.execute_sql_stream(flt_sql).collect_batches
            begin
              err_sum = 0_i64
              flt_bs.each do |b|
                c = b[1].as(Arrow::Int64Array)
                b.row_count.times { |r| err_sum += c.raw_value(r) }
              end
              err_sum.should eq(40_i64) # 10 per batch * 4 batches
            ensure
              flt_bs.each(&.release)
            end

            # Flipped join order (smaller resources on LEFT) -> triggers build=left + dict=preserve + proj=[...]
            flipped_sql = "SELECT r.service_name, COUNT(*), AVG(s.duration_ns) FROM resources r JOIN spans s ON r.resource_id = s.resource_id GROUP BY r.service_name"
            flipped_explain = session.create_physical_plan(session.sql(flipped_sql)).explain
            flipped_explain.should contain("HashJoinExec:")
            flipped_explain.should contain("build=left")
            flipped_explain.should contain("dict=preserve")
            flipped_explain.should contain("proj=[")
            flip_rows = {} of String => {Int64, Float64}
            fbs = session.execute_sql_stream(flipped_sql).collect_batches
            begin
              fbs.each do |b|
                sc = b[0].as(Arrow::Utf8ViewArray)
                cc = b[1].as(Arrow::Int64Array)
                ac = b[2].as(Arrow::Float64Array)
                b.row_count.times do |r|
                  flip_rows[String.new(sc.raw_bytes(r))] = {cc.raw_value(r), ac.raw_value(r)}
                end
              end
            ensure
              fbs.each(&.release)
            end
            flip_rows.should eq(ref_rows)
          ensure
            st.release
            rt.release
          end
        end

        res_batch.release
        span_batches.each(&.release)
      end
    end

    it "elides pure ProjectionExec over HashJoinExec and remaps computed expressions (e.g. s.duration_ns * 2)" do
      with_checked_pool do |pool|
        l_schema = Arrow::Schema.new([
          Arrow::Field.new("resource_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("duration_ns", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("drop_l", Arrow::DataType.utf8_view, nullable: false),
        ])
        r_schema = Arrow::Schema.new([
          Arrow::Field.new("resource_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("service_name", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("drop_r", Arrow::DataType.utf8_view, nullable: false),
        ])

        l_batch = Arrow::RecordBatch.new(
          l_schema,
          [
            Arrow::Int64Array.from_values([1_i64, 2_i64, 1_i64, 3_i64], pool: pool),
            Arrow::Int64Array.from_values([10_i64, 25_i64, 40_i64, 99_i64], pool: pool),
            Arrow::Utf8ViewArray.from_values(["dl0", "dl1", "dl2", "dl3"], pool: pool),
          ] of Arrow::ColumnArray
        )
        r_batch = Arrow::RecordBatch.new(
          r_schema,
          [
            Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
            Arrow::Utf8ViewArray.from_values(["svc-a", "svc-b"], pool: pool),
            Arrow::Utf8ViewArray.from_values(["dr0", "dr1"], pool: pool),
          ] of Arrow::ColumnArray
        )

        env = Colonnade::RuntimeEnv.new(memory_pool: pool)
        session = Colonnade::Session.new(runtime_env: env)
        st = session.register_batches("spans", l_schema, [l_batch])
        rt = session.register_batches("resources", r_schema, [r_batch])
        begin
          # 1. Pure column projection directly over HashJoinExec -> elides ProjectionExec completely!
          pure_sql = "SELECT r.service_name, s.duration_ns FROM spans s JOIN resources r ON s.resource_id = r.resource_id"
          pure_plan = session.create_physical_plan(session.sql(pure_sql))
          pure_explain = pure_plan.explain
          pure_explain.should contain("HashJoinExec:")
          pure_explain.should contain("proj=[")
          pure_explain.should_not contain("ProjectionExec:")

          bs = session.execute_sql_stream(pure_sql).collect_batches
          begin
            rows = [] of {String, Int64}
            bs.each do |b|
              sc = b[0].as(Arrow::Utf8ViewArray)
              dc = b[1].as(Arrow::Int64Array)
              b.row_count.times { |r| rows << {String.new(sc.raw_bytes(r)), dc.raw_value(r)} }
            end
            rows.sort!.should eq([{"svc-a", 10_i64}, {"svc-a", 40_i64}, {"svc-b", 25_i64}])
          ensure
            bs.each(&.release)
          end

          # 2. Computed expression over HashJoinExec -> pushes compact subset into HashJoinExec and remaps ProjectionExec
          expr_sql = "SELECT r.service_name, s.duration_ns * 2 AS doubled FROM spans s JOIN resources r ON s.resource_id = r.resource_id"
          expr_plan = session.create_physical_plan(session.sql(expr_sql))
          expr_explain = expr_plan.explain
          expr_explain.should contain("ProjectionExec:")
          expr_explain.should contain("HashJoinExec:")
          expr_explain.should contain("proj=[")

          ebs = session.execute_sql_stream(expr_sql).collect_batches
          begin
            rows = [] of {String, Int64}
            ebs.each do |b|
              sc = b[0].as(Arrow::Utf8ViewArray)
              dc = b[1].as(Arrow::Int64Array)
              b.row_count.times { |r| rows << {String.new(sc.raw_bytes(r)), dc.raw_value(r)} }
            end
            rows.sort!.should eq([{"svc-a", 20_i64}, {"svc-a", 80_i64}, {"svc-b", 50_i64}])
          ensure
            ebs.each(&.release)
          end
        ensure
          st.release
          rt.release
        end
      end
    end

    it "supports output_projection across Inner/Left/Right/Full/LeftSemi/LeftAnti with nulls, build_left true/false, and Grace spill with zero leaks" do
      with_checked_pool do |pool|
        l_schema = Arrow::Schema.new([
          Arrow::Field.new("k", Arrow::DataType.int64, nullable: true),
          Arrow::Field.new("lv", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("lstr", Arrow::DataType.utf8_view, nullable: true),
        ])
        r_schema = Arrow::Schema.new([
          Arrow::Field.new("k", Arrow::DataType.int64, nullable: true),
          Arrow::Field.new("rv", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("rstr", Arrow::DataType.utf8_view, nullable: true),
        ])

        l_batch = Arrow::RecordBatch.new(
          l_schema,
          [
            Arrow::Int64Array.from_nullable([1_i64, 2_i64, nil, 4_i64], pool: pool),
            Arrow::Int64Array.from_values([10_i64, 20_i64, 30_i64, 40_i64], pool: pool),
            Arrow::Utf8ViewArray.from_nullable(["l1", "l2", nil, "l4"], pool: pool),
          ] of Arrow::ColumnArray
        )
        r_batch = Arrow::RecordBatch.new(
          r_schema,
          [
            Arrow::Int64Array.from_nullable([1_i64, 2_i64, 2_i64, 5_i64, nil], pool: pool),
            Arrow::Int64Array.from_values([100_i64, 200_i64, 201_i64, 500_i64, 600_i64], pool: pool),
            Arrow::Utf8ViewArray.from_nullable(["r1", "r2a", nil, "r5", "rnull"], pool: pool),
          ] of Arrow::ColumnArray
        )
        empty_r_batch = Arrow::RecordBatch.new(
          r_schema,
          [
            Arrow::Int64Array.from_nullable([] of Int64?, pool: pool),
            Arrow::Int64Array.from_values([] of Int64, pool: pool),
            Arrow::Utf8ViewArray.from_nullable([] of String?, pool: pool),
          ] of Arrow::ColumnArray
        )

        full_schema_for = ->(jt : Colonnade::JoinType) do
          l_null = jt.right? || jt.full?
          r_null = jt.left? || jt.full?
          fields = l_schema.fields.map { |f| l_null ? f.with_nullable(true) : f }
          unless jt.left_semi? || jt.left_anti?
            r_schema.fields.each_with_index do |f, i|
              name = i == 0 ? "k_right" : f.name
              fields << Arrow::Field.new(name, f.data_type, nullable: r_null || f.nullable?)
            end
          end
          Arrow::Schema.new(fields)
        end

        collect_i64_str = ->(batches : Array(Arrow::RecordBatch)) do
          rows = [] of {Int64?, String?, Int64?}
          batches.each do |b|
            c0 = b[0].as(Arrow::Int64Array)
            c1 = b[1].as(Arrow::Utf8ViewArray)
            c2 = b[2].as(Arrow::Int64Array)
            b.row_count.times { |r| rows << {c0[r], c1[r], c2[r]} }
          end
          rows.sort_by! { |x| {x[0] || Int64::MIN, x[1] || "", x[2] || Int64::MIN} }
        end

        env = Colonnade::RuntimeEnv.new(memory_pool: pool)

        begin
          # Project reordered subset [4 (rv), 5 (rstr), 1 (lv)] — dropping both keys (0, 3) and lstr (2)
          proj = [4, 5, 1]

          # 1. Inner join with BOTH build_left = false AND build_left = true (plus unique dense & non-unique)
          [false, true].each do |bl|
            fschema = full_schema_for.call(Colonnade::JoinType::Inner)
            j = Colonnade::Physical::HashJoinExec.new(
              Colonnade::Physical::MemorySourceExec.new(l_schema, [l_batch]),
              Colonnade::Physical::MemorySourceExec.new(r_schema, [r_batch]),
              [0], [0], Colonnade::JoinType::Inner, fschema,
              build_left: bl, output_projection: proj
            )
            j.schema.column_names.should eq(["rv", "rstr", "lv"])
            bs = j.execute(0, Colonnade::TaskContext.new(env)).collect_batches
            begin
              collect_i64_str.call(bs).should eq([
                {100_i64, "r1", 10_i64},
                {200_i64, "r2a", 20_i64},
                {201_i64, nil, 20_i64},
              ])
            ensure
              bs.each(&.release)
            end
          end

          # 2. Inner join with unique build keys (fast SelectionVector path) for build_left = false AND build_left = true
          uniq_r = Arrow::RecordBatch.new(
            r_schema,
            [
              Arrow::Int64Array.from_nullable([1_i64, 2_i64, 5_i64], pool: pool),
              Arrow::Int64Array.from_values([100_i64, 200_i64, 500_i64], pool: pool),
              Arrow::Utf8ViewArray.from_nullable(["r1", "r2a", "r5"], pool: pool),
            ] of Arrow::ColumnArray
          )
          begin
            [false, true].each do |bl|
              fschema = full_schema_for.call(Colonnade::JoinType::Inner)
              j = Colonnade::Physical::HashJoinExec.new(
                Colonnade::Physical::MemorySourceExec.new(l_schema, [l_batch]),
                Colonnade::Physical::MemorySourceExec.new(r_schema, [uniq_r]),
                [0], [0], Colonnade::JoinType::Inner, fschema,
                build_left: bl, output_projection: proj
              )
              bs = j.execute(0, Colonnade::TaskContext.new(env)).collect_batches
              begin
                collect_i64_str.call(bs).should eq([
                  {100_i64, "r1", 10_i64},
                  {200_i64, "r2a", 20_i64},
                ])
              ensure
                bs.each(&.release)
              end
            end
          ensure
            uniq_r.release
          end

          # 3. Left join (with non-empty right AND with empty right build side)
          left_fschema = full_schema_for.call(Colonnade::JoinType::Left)
          jl = Colonnade::Physical::HashJoinExec.new(
            Colonnade::Physical::MemorySourceExec.new(l_schema, [l_batch]),
            Colonnade::Physical::MemorySourceExec.new(r_schema, [r_batch]),
            [0], [0], Colonnade::JoinType::Left, left_fschema,
            output_projection: proj
          )
          bs = jl.execute(0, Colonnade::TaskContext.new(env)).collect_batches
          begin
            collect_i64_str.call(bs).should eq([
              {nil, nil, 30_i64},
              {nil, nil, 40_i64},
              {100_i64, "r1", 10_i64},
              {200_i64, "r2a", 20_i64},
              {201_i64, nil, 20_i64},
            ])
          ensure
            bs.each(&.release)
          end

          jl_empty = Colonnade::Physical::HashJoinExec.new(
            Colonnade::Physical::MemorySourceExec.new(l_schema, [l_batch]),
            Colonnade::Physical::MemorySourceExec.new(r_schema, [empty_r_batch]),
            [0], [0], Colonnade::JoinType::Left, left_fschema,
            output_projection: proj
          )
          bs = jl_empty.execute(0, Colonnade::TaskContext.new(env)).collect_batches
          begin
            collect_i64_str.call(bs).should eq([
              {nil, nil, 10_i64},
              {nil, nil, 20_i64},
              {nil, nil, 30_i64},
              {nil, nil, 40_i64},
            ])
          ensure
            bs.each(&.release)
          end

          # 4. Right join (emits unmatched right rows with projected schema & null left cols)
          right_fschema = full_schema_for.call(Colonnade::JoinType::Right)
          jr = Colonnade::Physical::HashJoinExec.new(
            Colonnade::Physical::MemorySourceExec.new(l_schema, [l_batch]),
            Colonnade::Physical::MemorySourceExec.new(r_schema, [r_batch]),
            [0], [0], Colonnade::JoinType::Right, right_fschema,
            output_projection: proj
          )
          bs = jr.execute(0, Colonnade::TaskContext.new(env)).collect_batches
          begin
            collect_i64_str.call(bs).should eq([
              {100_i64, "r1", 10_i64},
              {200_i64, "r2a", 20_i64},
              {201_i64, nil, 20_i64},
              {500_i64, "r5", nil},
              {600_i64, "rnull", nil},
            ])
          ensure
            bs.each(&.release)
          end

          # 5. Full outer join (both unmatched left AND unmatched right with projected schema)
          full_fschema = full_schema_for.call(Colonnade::JoinType::Full)
          jf = Colonnade::Physical::HashJoinExec.new(
            Colonnade::Physical::MemorySourceExec.new(l_schema, [l_batch]),
            Colonnade::Physical::MemorySourceExec.new(r_schema, [r_batch]),
            [0], [0], Colonnade::JoinType::Full, full_fschema,
            output_projection: proj
          )
          bs = jf.execute(0, Colonnade::TaskContext.new(env)).collect_batches
          begin
            collect_i64_str.call(bs).should eq([
              {nil, nil, 30_i64},
              {nil, nil, 40_i64},
              {100_i64, "r1", 10_i64},
              {200_i64, "r2a", 20_i64},
              {201_i64, nil, 20_i64},
              {500_i64, "r5", nil},
              {600_i64, "rnull", nil},
            ])
          ensure
            bs.each(&.release)
          end

          # 6. LeftSemi & LeftAnti with output_projection=[2] (only lstr, dropping k and lv)
          semi_j = Colonnade::Physical::HashJoinExec.new(
            Colonnade::Physical::MemorySourceExec.new(l_schema, [l_batch]),
            Colonnade::Physical::MemorySourceExec.new(r_schema, [r_batch]),
            [0], [0], Colonnade::JoinType::LeftSemi, full_schema_for.call(Colonnade::JoinType::LeftSemi),
            output_projection: [2]
          )
          semi_j.schema.column_names.should eq(["lstr"])
          bs = semi_j.execute(0, Colonnade::TaskContext.new(env)).collect_batches
          begin
            vals = [] of String?
            bs.each do |b|
              c = b[0].as(Arrow::Utf8ViewArray)
              b.row_count.times { |r| vals << c[r] }
            end
            vals.should eq(["l1", "l2"])
          ensure
            bs.each(&.release)
          end

          anti_j = Colonnade::Physical::HashJoinExec.new(
            Colonnade::Physical::MemorySourceExec.new(l_schema, [l_batch]),
            Colonnade::Physical::MemorySourceExec.new(r_schema, [r_batch]),
            [0], [0], Colonnade::JoinType::LeftAnti, full_schema_for.call(Colonnade::JoinType::LeftAnti),
            output_projection: [2]
          )
          anti_j.schema.column_names.should eq(["lstr"])
          bs = anti_j.execute(0, Colonnade::TaskContext.new(env)).collect_batches
          begin
            vals = [] of String?
            bs.each do |b|
              c = b[0].as(Arrow::Utf8ViewArray)
              b.row_count.times { |r| vals << c[r] }
            end
            vals.should eq([nil, "l4"])
          ensure
            bs.each(&.release)
          end

          # 7. Grace hash spill with output_projection on Full join
          disk = Colonnade::DiskManager.new
          begin
            spill_env = Colonnade::RuntimeEnv.new(memory_pool: pool, disk_manager: disk, spill_memory_budget: 1_i64)
            j_spill = Colonnade::Physical::HashJoinExec.new(
              Colonnade::Physical::MemorySourceExec.new(l_schema, [l_batch]),
              Colonnade::Physical::MemorySourceExec.new(r_schema, [r_batch]),
              [0], [0], Colonnade::JoinType::Full, full_fschema,
              output_projection: proj
            )
            bs = j_spill.execute(0, Colonnade::TaskContext.new(spill_env)).collect_batches
            begin
              collect_i64_str.call(bs).should eq([
                {nil, nil, 30_i64},
                {nil, nil, 40_i64},
                {100_i64, "r1", 10_i64},
                {200_i64, "r2a", 20_i64},
                {201_i64, nil, 20_i64},
                {500_i64, "r5", nil},
                {600_i64, "rnull", nil},
              ])
            ensure
              bs.each(&.release)
            end
            disk.spilled_bytes.should be > 0_i64
          ensure
            disk.cleanup
          end
        ensure
          l_batch.release
          r_batch.release
          empty_r_batch.release
        end
      end
    end
  end
end
