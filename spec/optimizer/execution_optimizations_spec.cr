require "../spec_helper"

private class BatchCountingSourceExec < Querious::ExecutionPlan
  getter schema : Querious::Columnar::Schema

  @batches : Array(Querious::Columnar::RecordBatch)
  @pulled = [0]

  def initialize(@schema : Querious::Columnar::Schema, @batches : Array(Querious::Columnar::RecordBatch))
  end

  def batches_pulled : Int32
    @pulled[0]
  end

  def boundedness : Querious::Boundedness
    Querious::Boundedness::Bounded
  end

  def children : Array(Querious::ExecutionPlan)
    [] of Querious::ExecutionPlan
  end

  def with_new_children(children : Array(Querious::ExecutionPlan)) : Querious::ExecutionPlan
    self
  end

  def execute(partition : Int32, context : Querious::TaskContext) : Querious::RecordBatchStream
    CountingStream.new(@schema, @batches, @pulled)
  end

  def describe(io : IO, indent : Int32 = 0) : Nil
    write_line(io, indent, "BatchCountingSourceExec")
  end

  private class CountingStream < Querious::RecordBatchStream
    getter schema : Querious::Columnar::Schema
    @batches : Array(Querious::Columnar::RecordBatch)
    @pulled : Array(Int32)
    @idx = 0
    @closed = false

    def initialize(@schema, @batches, @pulled)
    end

    def next_message : Querious::StreamMessage
      return Querious::EndOfStream.new if @closed || @idx >= @batches.size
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
        dict_dt = Querious::Columnar::DataType.dictionary(
          Querious::Columnar::DataType.int32,
          Querious::Columnar::DataType.utf8_view
        )
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("svc", dict_dt, nullable: true),
          Querious::Columnar::Field.new("latency", Querious::Columnar::DataType.int64, nullable: false),
        ])

        # Batch 1: dictionary = ["auth", "pay"], includes null at row 2 and a SelectionVector
        b1_raw = Querious::Columnar::Utf8ViewArray.from_nullable(
          ["auth", "pay", nil, "auth", "pay", "auth"], pool: pool
        )
        b1_dict = Querious::Columnar::DictionaryArray.encode(b1_raw, pool)
        b1_raw.release
        b1_lat = Querious::Columnar::Int64Array.from_values([10_i64, 20_i64, 30_i64, 40_i64, 50_i64, 60_i64], pool: pool)
        # Select rows [0 ("auth", 10), 2 (nil, 30), 3 ("auth", 40), 4 ("pay", 50)]
        b1_sel = Querious::Columnar::SelectionVector.from_indices([0_u32, 2_u32, 3_u32, 4_u32], pool: pool)
        batch1 = Querious::Columnar::RecordBatch.new(schema, [b1_dict, b1_lat] of Querious::Columnar::ColumnArray, 6, b1_sel)

        # Batch 2: DIFFERENT dictionary order = ["cart", "pay", "auth"], includes null
        b2_raw = Querious::Columnar::Utf8ViewArray.from_nullable(
          ["cart", "pay", "auth", nil, "cart"], pool: pool
        )
        b2_dict = Querious::Columnar::DictionaryArray.encode(b2_raw, pool)
        b2_raw.release
        b2_lat = Querious::Columnar::Int64Array.from_values([100_i64, 200_i64, 300_i64, 400_i64, 500_i64], pool: pool)
        batch2 = Querious::Columnar::RecordBatch.new(schema, [b2_dict, b2_lat] of Querious::Columnar::ColumnArray)

        # Batch 3: shares Batch 2's dictionary via slice (same underlying dictionary buffer)
        batch3 = batch2.slice(0, 3)

        out_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("svc", dict_dt, nullable: true),
          Querious::Columnar::Field.new("cnt", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("total", Querious::Columnar::DataType.int64, nullable: true),
        ])

        src = Querious::Physical::MemorySourceExec.new(schema, [batch1, batch2, batch3])
        agg = Querious::Physical::HashAggregateExec.new(
          src,
          [Querious::PhysicalColumn.new("svc", 0, dict_dt, true)] of Querious::PhysicalExpr,
          [
            Querious::Physical::PhysicalAggregateSpec.new(Querious::AggregateFunc::CountAll, nil, "cnt"),
            Querious::Physical::PhysicalAggregateSpec.new(
              Querious::AggregateFunc::Sum,
              Querious::PhysicalColumn.new("latency", 1, Querious::Columnar::DataType.int64, false),
              "total"
            ),
          ],
          out_schema
        )

        env = Querious::RuntimeEnv.new(memory_pool: pool)
        ctx = Querious::TaskContext.new(env)
        batches = agg.execute(0, ctx).collect_batches
        begin
          results = {} of String? => {Int64, Int64}
          batches.each do |b|
            svc_col = b[0].as(Querious::Columnar::DictionaryArray)
            cnt_col = b[1].as(Querious::Columnar::Int64Array)
            sum_col = b[2].as(Querious::Columnar::Int64Array)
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
        dict_dt = Querious::Columnar::DataType.dictionary(
          Querious::Columnar::DataType.int32,
          Querious::Columnar::DataType.int64
        )
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("code", dict_dt, nullable: false),
        ])

        keys = Querious::Columnar::Int32Array.from_values([0, 1, 0, 2, 1, 0], pool: pool)
        vals = Querious::Columnar::Int64Array.from_values([200_i64, 404_i64, 500_i64], pool: pool)
        dict_col = Querious::Columnar::DictionaryArray.new(keys, vals, nil, dict_dt)
        batch = Querious::Columnar::RecordBatch.new(schema, [dict_col] of Querious::Columnar::ColumnArray)

        out_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("code", dict_dt, nullable: false),
          Querious::Columnar::Field.new("cnt", Querious::Columnar::DataType.int64, nullable: false),
        ])

        src = Querious::Physical::MemorySourceExec.new(schema, [batch])
        agg = Querious::Physical::HashAggregateExec.new(
          src,
          [Querious::PhysicalColumn.new("code", 0, dict_dt, false)] of Querious::PhysicalExpr,
          [Querious::Physical::PhysicalAggregateSpec.new(Querious::AggregateFunc::CountAll, nil, "cnt")],
          out_schema
        )

        env = Querious::RuntimeEnv.new(memory_pool: pool)
        batches = agg.execute(0, Querious::TaskContext.new(env)).collect_batches
        begin
          results = {} of Int64 => Int64
          batches.each do |b|
            dcol = b[0].as(Querious::Columnar::DictionaryArray)
            dvals = dcol.values.as(Querious::Columnar::Int64Array)
            ccol = b[1].as(Querious::Columnar::Int64Array)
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
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("body", Querious::Columnar::DataType.utf8_view, nullable: true),
        ])

        # Build 5 batches of 200 rows each where every 5th row contains "error" (40 matches/batch).
        # LIMIT 10 must pull ONLY 1 batch and short-circuit mid-batch!
        batches_in = Array(Querious::Columnar::RecordBatch).new(5) do |bidx|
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
          Querious::Columnar::RecordBatch.new(
            schema,
            [
              Querious::Columnar::Int64Array.from_values(ids, pool: pool),
              Querious::Columnar::Utf8ViewArray.from_nullable(bodies, pool: pool),
            ] of Querious::Columnar::ColumnArray
          )
        end

        begin
          src = BatchCountingSourceExec.new(schema, batches_in)
          pred = Querious::PhysicalLike.new(
            Querious::PhysicalColumn.new("body", 1, Querious::Columnar::DataType.utf8_view, true),
            Querious::PhysicalLiteral.new(Querious::ScalarValue.from("%error%")),
            case_insensitive: false,
            negated: false,
          )
          filter = Querious::Physical::FilterExec.new(src, pred)
          proj_schema = Querious::Columnar::Schema.new([schema[0]])
          proj = Querious::Physical::ProjectionExec.new(
            filter,
            [Querious::PhysicalColumn.new("id", 0, Querious::Columnar::DataType.int64, false)] of Querious::PhysicalExpr,
            proj_schema
          )
          limit = Querious::Physical::LimitExec.new(proj, 0_i64, 10_i64)

          opt = Querious::PhysicalOptimizer.default.optimize(limit, Querious::PhysicalOptimizerConfig.new(target_partitions: 1))
          opt.explain.should contain("FilterExec:")
          opt.explain.should contain("fetch=10")

          env = Querious::RuntimeEnv.new(memory_pool: pool)
          res_batches = opt.execute(0, Querious::TaskContext.new(env)).collect_batches
          begin
            ids_out = [] of Int64
            res_batches.each do |b|
              col = b[0].as(Querious::Columnar::Int64Array)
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
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("body", Querious::Columnar::DataType.utf8_view, nullable: true),
        ])

        ids = Querious::Columnar::Int64Array.from_values([0_i64, 1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64, 7_i64], pool: pool)
        bodies = Querious::Columnar::Utf8ViewArray.from_nullable(
          [nil, "ERROR: boom", "ok", "minor error here", "error", "all good", "ERR_END", nil], pool: pool
        )
        # Apply a SelectionVector excluding row 2 ("ok") and row 6 ("ERR_END")
        sel = Querious::Columnar::SelectionVector.from_indices([0_u32, 1_u32, 3_u32, 4_u32, 5_u32, 7_u32], pool: pool)
        batch = Querious::Columnar::RecordBatch.new(schema, [ids, bodies] of Querious::Columnar::ColumnArray, 8, sel)

        begin
          col_expr = Querious::PhysicalColumn.new("body", 1, Querious::Columnar::DataType.utf8_view, true)
          env = Querious::RuntimeEnv.new(memory_pool: pool)

          run_like = ->(pattern : String, ci : Bool, neg : Bool, limit_n : Int64) do
            src = Querious::Physical::MemorySourceExec.new(schema, [batch])
            pred = Querious::PhysicalLike.new(
              col_expr,
              Querious::PhysicalLiteral.new(Querious::ScalarValue.from(pattern)),
              case_insensitive: ci,
              negated: neg
            )
            f = Querious::Physical::FilterExec.new(src, pred, fetch: limit_n)
            res_batches = f.execute(0, Querious::TaskContext.new(env)).collect_batches
            res = [] of Int64
            begin
              res_batches.each do |b|
                c = b[0].as(Querious::Columnar::Int64Array)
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
        l_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("k", Querious::Columnar::DataType.int64, nullable: true),
          Querious::Columnar::Field.new("lv", Querious::Columnar::DataType.int64, nullable: false),
        ])
        r_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("k", Querious::Columnar::DataType.int64, nullable: true),
          Querious::Columnar::Field.new("rv", Querious::Columnar::DataType.int64, nullable: false),
        ])

        # Probe keys include negative, in-range, out-of-range (below min, above max, Int64::MIN/MAX), and nil
        l_batch = Querious::Columnar::RecordBatch.new(
          l_schema,
          [
            Querious::Columnar::Int64Array.from_nullable(
              [-100_i64, -5_i64, 0_i64, 10_i64, nil, 50_i64, Int64::MIN, Int64::MAX], pool: pool
            ),
            Querious::Columnar::Int64Array.from_values(
              [1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64, 7_i64, 8_i64], pool: pool
            ),
          ] of Querious::Columnar::ColumnArray
        )

        # Build keys span [-5, 20] (dense span = 25 <= 65_536) with duplicate key 0, unmatched key 20, and nil
        r_batch = Querious::Columnar::RecordBatch.new(
          r_schema,
          [
            Querious::Columnar::Int64Array.from_nullable(
              [-5_i64, 0_i64, 0_i64, 20_i64, nil], pool: pool
            ),
            Querious::Columnar::Int64Array.from_values(
              [100_i64, 200_i64, 201_i64, 300_i64, 400_i64], pool: pool
            ),
          ] of Querious::Columnar::ColumnArray
        )

        env = Querious::RuntimeEnv.new(memory_pool: pool)
        session = Querious::Session.new(runtime_env: env)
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
              c0 = b[0].as(Querious::Columnar::Int64Array)
              c1 = b[1].as(Querious::Columnar::Int64Array)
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
              c0 = b[0].as(Querious::Columnar::Int64Array)
              c1 = b[1].as(Querious::Columnar::Int64Array)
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
              c0 = b[0].as(Querious::Columnar::Int64Array)
              c1 = b[1].as(Querious::Columnar::Int64Array)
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
          semi_exec = Querious::Physical::HashJoinExec.new(
            Querious::Physical::MemorySourceExec.new(l_schema, [l_batch]),
            Querious::Physical::MemorySourceExec.new(r_schema, [r_batch]),
            [0],
            [0],
            Querious::JoinType::LeftSemi,
            l_schema
          )
          semi_batches = semi_exec.execute(0, Querious::TaskContext.new(env)).collect_batches
          begin
            lvs = [] of Int64
            semi_batches.each do |b|
              c = b[1].as(Querious::Columnar::Int64Array)
              b.row_count.times { |r| lvs << c.raw_value(r) }
            end
            # Key 0 has duplicates on build side, but LeftSemi must emit lv=3 only ONCE
            lvs.should eq([2_i64, 3_i64])
          ensure
            semi_batches.each(&.release)
          end

          anti_exec = Querious::Physical::HashJoinExec.new(
            Querious::Physical::MemorySourceExec.new(l_schema, [l_batch]),
            Querious::Physical::MemorySourceExec.new(r_schema, [r_batch]),
            [0],
            [0],
            Querious::JoinType::LeftAnti,
            l_schema
          )
          anti_batches = anti_exec.execute(0, Querious::TaskContext.new(env)).collect_batches
          begin
            lvs = [] of Int64
            anti_batches.each do |b|
              c = b[1].as(Querious::Columnar::Int64Array)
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
        l_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("k", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("lv", Querious::Columnar::DataType.int64, nullable: false),
        ])
        r_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("k", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("rv", Querious::Columnar::DataType.utf8_view, nullable: false),
        ])

        l_batch = Querious::Columnar::RecordBatch.new(
          l_schema,
          [
            Querious::Columnar::Int64Array.from_values([1000_i64, 1002_i64, 1005_i64, 99999_i64], pool: pool),
            Querious::Columnar::Int64Array.from_values([10_i64, 20_i64, 30_i64, 40_i64], pool: pool),
          ] of Querious::Columnar::ColumnArray
        )
        r_batch = Querious::Columnar::RecordBatch.new(
          r_schema,
          [
            Querious::Columnar::Int64Array.from_values([1000_i64, 1001_i64, 1002_i64, 1005_i64], pool: pool),
            Querious::Columnar::Utf8ViewArray.from_values(["a", "b", "c", "d"], pool: pool),
          ] of Querious::Columnar::ColumnArray
        )

        env = Querious::RuntimeEnv.new(memory_pool: pool)
        session = Querious::Session.new(runtime_env: env)
        lt = session.register_batches("lu", l_schema, [l_batch])
        rt = session.register_batches("ru", r_schema, [r_batch])
        begin
          batches = session.execute_sql_stream(
            "SELECT lu.lv, ru.rv FROM lu INNER JOIN ru ON lu.k = ru.k ORDER BY lu.lv"
          ).collect_batches
          begin
            rows_out = [] of {Int64, String}
            batches.each do |b|
              c0 = b[0].as(Querious::Columnar::Int64Array)
              c1 = b[1].as(Querious::Columnar::Utf8ViewArray)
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
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("trace_id", Querious::Columnar::DataType.utf8_view, nullable: false),
          Querious::Columnar::Field.new("span_id", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("duration_ms", Querious::Columnar::DataType.int64, nullable: false),
        ])

        tids = ["0000000000000001", "0000000000000002", "0000000000000003", "0000000000000002", "0000000000000004"]
        sids = [101_i64, 102_i64, 103_i64, 104_i64, 105_i64]
        durs = [10_i64, 50_i64, 200_i64, 120_i64, 5_i64]

        batch = Querious::Columnar::RecordBatch.new(
          schema,
          [
            Querious::Columnar::Utf8ViewArray.from_values(tids, pool: pool),
            Querious::Columnar::Int64Array.from_values(sids, pool: pool),
            Querious::Columnar::Int64Array.from_values(durs, pool: pool),
          ] of Querious::Columnar::ColumnArray
        )

        env = Querious::RuntimeEnv.new(memory_pool: pool)
        session = Querious::Session.new(runtime_env: env)
        tbl = session.register_batches("spans", schema, [batch])

        begin
          fetch_span_ids = ->(sql : String) do
            bs = session.execute_sql_stream(sql).collect_batches
            res = [] of Int64
            begin
              bs.each do |b|
                c = b[1].as(Querious::Columnar::Int64Array)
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
          Querious::SQLPlanParamCache.normalize("SELECT * FROM spans WHERE duration_ms IN (10, 50)").should be_nil
          Querious::SQLPlanParamCache.normalize("SELECT * FROM spans WHERE duration_ms BETWEEN 10 AND 100").should be_nil
          Querious::SQLPlanParamCache.normalize("SELECT * FROM spans WHERE CASE WHEN duration_ms > 10 THEN true ELSE false END").should be_nil
          Querious::SQLPlanParamCache.normalize("SELECT * FROM spans WHERE CAST(duration_ms AS FLOAT) > 10.0").should be_nil
          Querious::SQLPlanParamCache.normalize("SELECT trace_id, COUNT(*) FROM spans WHERE duration_ms > 10 GROUP BY 1").should be_nil
          Querious::SQLPlanParamCache.normalize("SELECT * FROM spans WHERE duration_ms > 10 ORDER BY 2").should be_nil
          Querious::SQLPlanParamCache.normalize("SELECT * FROM spans WHERE duration_ms = 10 + 5").should be_nil
          Querious::SQLPlanParamCache.normalize("SELECT * FROM spans WHERE duration_ms > (SELECT 10)").should be_nil
          Querious::SQLPlanParamCache.normalize("EXPLAIN SELECT * FROM spans WHERE trace_id = '0000000000000001'").should be_nil

          # Clearing cache resets tier-2 as well
          session.clear_sql_plan_cache
          session.param_plan_cache_size.should eq(0)
        ensure
          tbl.release
        end
      end
    end
  end
end
