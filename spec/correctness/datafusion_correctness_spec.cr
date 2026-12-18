require "../spec_helper"

private def collect_col_i64(session : Querious::Session, sql : String, col : Int32 = 0) : Array(Int64?)
  out = [] of Int64?
  batches = session.collect(session.sql(sql))
  begin
    batches.each do |b|
      arr = b[col].as(Querious::Columnar::Int64Array)
      b.row_count.times { |r| out << arr[r] }
    end
  ensure
    batches.each(&.release)
  end
  out
end

private def collect_col_f64(session : Querious::Session, sql : String, col : Int32 = 0) : Array(Float64?)
  out = [] of Float64?
  batches = session.collect(session.sql(sql))
  begin
    batches.each do |b|
      arr = b[col].as(Querious::Columnar::Float64Array)
      b.row_count.times { |r| out << arr[r] }
    end
  ensure
    batches.each(&.release)
  end
  out
end

private def collect_col_bool(session : Querious::Session, sql : String, col : Int32 = 0) : Array(Bool?)
  out = [] of Bool?
  batches = session.collect(session.sql(sql))
  begin
    batches.each do |b|
      arr = b[col].as(Querious::Columnar::BooleanArray)
      b.row_count.times { |r| out << arr[r] }
    end
  ensure
    batches.each(&.release)
  end
  out
end

private def collect_col_str(session : Querious::Session, sql : String, col : Int32 = 0) : Array(String?)
  out = [] of String?
  batches = session.collect(session.sql(sql))
  begin
    batches.each do |b|
      arr = b[col].as(Querious::Columnar::Utf8ViewArray)
      b.row_count.times { |r| out << arr[r] }
    end
  ensure
    batches.each(&.release)
  end
  out
end

describe "DataFusion Core Correctness Fixes" do
  it "evaluates Boolean=Boolean, Utf8View, BinaryView, Decimal128, IS [NOT] DISTINCT FROM, %, ||, bitwise ops, IS [NOT] TRUE|FALSE, NULL operands, ARRAY[...], a[i], s.field" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

      struct_dt = Querious::Columnar::DataType.struct_type([
        {"x", Querious::Columnar::DataType.int64},
        {"tag", Querious::Columnar::DataType.utf8_view},
      ])
      dec_dt = Querious::Columnar::DataType.decimal128(10_u8, 2_i8)
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("b1", Querious::Columnar::DataType.boolean, nullable: true),
        Querious::Columnar::Field.new("b2", Querious::Columnar::DataType.boolean, nullable: true),
        Querious::Columnar::Field.new("s1", Querious::Columnar::DataType.utf8_view, nullable: true),
        Querious::Columnar::Field.new("s2", Querious::Columnar::DataType.utf8_view, nullable: true),
        Querious::Columnar::Field.new("bin1", Querious::Columnar::DataType.binary_view, nullable: true),
        Querious::Columnar::Field.new("bin2", Querious::Columnar::DataType.binary_view, nullable: true),
        Querious::Columnar::Field.new("d1", dec_dt, nullable: true),
        Querious::Columnar::Field.new("d2", dec_dt, nullable: true),
        Querious::Columnar::Field.new("n", Querious::Columnar::DataType.int64, nullable: true),
        Querious::Columnar::Field.new("st", struct_dt, nullable: true),
      ])

      b1 = Querious::Columnar::BooleanArray.from_nullable([true, false, nil], pool: pool)
      b2 = Querious::Columnar::BooleanArray.from_nullable([true, true, nil], pool: pool)
      s1 = Querious::Columnar::Utf8ViewArray.from_nullable(["foo", "bar", nil], pool: pool)
      s2 = Querious::Columnar::Utf8ViewArray.from_nullable(["foo", "baz", "x"], pool: pool)
      bin1 = Querious::Columnar::BinaryViewArray.from_nullable([Bytes[1, 2], Bytes[3, 4], nil], pool: pool)
      bin2 = Querious::Columnar::BinaryViewArray.from_nullable([Bytes[1, 2], Bytes[9, 9], nil], pool: pool)
      d1 = Querious::Columnar::Decimal128Array.from_nullable([1250_i128, 3000_i128, nil], precision: 10_u8, scale: 2_i8, pool: pool)
      d2 = Querious::Columnar::Decimal128Array.from_nullable([1250_i128, 1000_i128, nil], precision: 10_u8, scale: 2_i8, pool: pool)
      n = Querious::Columnar::Int64Array.from_nullable([10_i64, 7_i64, nil], pool: pool)
      st_x = Querious::Columnar::Int64Array.from_nullable([100_i64, 200_i64, 300_i64], pool: pool)
      st_tag = Querious::Columnar::Utf8ViewArray.from_nullable(["alpha", "beta", "gamma"], pool: pool)
      st = Querious::Columnar::StructArray.new(
        ["x", "tag"],
        [st_x, st_tag] of Querious::Columnar::ColumnArray,
        3
      )

      batch = Querious::Columnar::RecordBatch.new(schema, [b1, b2, s1, s2, bin1, bin2, d1, d2, n, st] of Querious::Columnar::ColumnArray)
      tbl = session.register_batches("ops", schema, [batch])
      begin
        collect_col_bool(session, "SELECT b1 = b2 FROM ops").should eq([true, false, nil])
        collect_col_bool(session, "SELECT b1 IS NOT DISTINCT FROM b2 FROM ops").should eq([true, false, true])
        collect_col_bool(session, "SELECT b1 IS DISTINCT FROM b2 FROM ops").should eq([false, true, false])
        collect_col_bool(session, "SELECT s1 = s2 FROM ops").should eq([true, false, nil])
        collect_col_bool(session, "SELECT bin1 = bin2 FROM ops").should eq([true, false, nil])
        collect_col_bool(session, "SELECT d1 = d2 FROM ops").should eq([true, false, nil])
        collect_col_bool(session, "SELECT d1 > d2 FROM ops").should eq([false, true, nil])
        collect_col_bool(session, "SELECT b1 IS TRUE FROM ops").should eq([true, false, false])
        collect_col_bool(session, "SELECT b1 IS NOT FALSE FROM ops").should eq([true, false, true])
        collect_col_bool(session, "SELECT n = NULL FROM ops").should eq([nil, nil, nil])
        collect_col_i64(session, "SELECT n + NULL FROM ops").should eq([nil, nil, nil])
        collect_col_i64(session, "SELECT n % 4 FROM ops").should eq([2_i64, 3_i64, nil])
        collect_col_str(session, "SELECT s1 || '-' || s2 FROM ops").should eq(["foo-foo", "bar-baz", nil])
        collect_col_i64(session, "SELECT (n & 6) | 1 FROM ops").should eq([3_i64, 7_i64, nil])
        collect_col_i64(session, "SELECT (n ^ 3) << 1 FROM ops").should eq([18_i64, 8_i64, nil])
        collect_col_i64(session, "SELECT n >> 1 FROM ops").should eq([5_i64, 3_i64, nil])
        collect_col_i64(session, "SELECT ARRAY[n, n + 1, n + 2][2] FROM ops").should eq([11_i64, 8_i64, nil])
        collect_col_i64(session, "SELECT st.x FROM ops").should eq([100_i64, 200_i64, 300_i64])
        collect_col_str(session, "SELECT st.tag FROM ops").should eq(["alpha", "beta", "gamma"])
      ensure
        tbl.release
      end
    end
  end

  it "produces valid NULL arrays in outer joins over List, Struct, Map, Dictionary, Decimal128, BinaryView, Interval, Null" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

      l_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      ])
      l_batch = Querious::Columnar::RecordBatch.new(l_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 2_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)

      list_dt = Querious::Columnar::DataType.list(Querious::Columnar::DataType.int64)
      struct_dt = Querious::Columnar::DataType.struct_type([{"a", Querious::Columnar::DataType.int64}])
      map_dt = Querious::Columnar::DataType.map(Querious::Columnar::DataType.utf8_view, Querious::Columnar::DataType.int64)
      dict_dt = Querious::Columnar::DataType.dictionary(Querious::Columnar::DataType.int32, Querious::Columnar::DataType.utf8_view)
      dec_dt = Querious::Columnar::DataType.decimal128(10_u8, 2_i8)
      iv_dt = Querious::Columnar::DataType.interval(Querious::Columnar::IntervalUnit::MonthDayNano)

      r_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("rid", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("lst", list_dt, nullable: true),
        Querious::Columnar::Field.new("st", struct_dt, nullable: true),
        Querious::Columnar::Field.new("mp", map_dt, nullable: true),
        Querious::Columnar::Field.new("dc", dict_dt, nullable: true),
        Querious::Columnar::Field.new("dec", dec_dt, nullable: true),
        Querious::Columnar::Field.new("bin", Querious::Columnar::DataType.binary_view, nullable: true),
        Querious::Columnar::Field.new("iv", iv_dt, nullable: true),
        Querious::Columnar::Field.new("nl", Querious::Columnar::DataType.null, nullable: true),
      ])

      r_id = Querious::Columnar::Int64Array.from_values([1_i64], pool: pool)
      r_lst = Querious::ScalarValue.null(list_dt).to_array(1, pool)
      r_st = Querious::ScalarValue.null(struct_dt).to_array(1, pool)
      r_mp = Querious::ScalarValue.null(map_dt).to_array(1, pool)
      r_dc = Querious::ScalarValue.null(dict_dt).to_array(1, pool)
      r_dec = Querious::Columnar::Decimal128Array.from_nullable([999_i128], precision: 10_u8, scale: 2_i8, pool: pool)
      r_bin = Querious::Columnar::BinaryViewArray.from_nullable([Bytes[42]], pool: pool)
      r_iv = Querious::Columnar::IntervalArray.from_month_day_nano([Querious::Columnar::IntervalMonthDayNano.new(1, 2, 3_i64)], pool: pool)
      r_nl = Querious::Columnar::NullColumnArray.new(1)

      r_batch = Querious::Columnar::RecordBatch.new(r_schema, [r_id, r_lst, r_st, r_mp, r_dc, r_dec, r_bin, r_iv, r_nl] of Querious::Columnar::ColumnArray)
      lt = session.register_batches("left_t", l_schema, [l_batch])
      rt = session.register_batches("right_t", r_schema, [r_batch])
      begin
        batches = session.collect(session.sql("SELECT * FROM left_t LEFT JOIN right_t ON left_t.id = right_t.rid ORDER BY id"))
        begin
          total_rows = batches.sum(&.row_count)
          total_rows.should eq(2)
          b = batches[0]
          b.column_count.should eq(10)
          # Row 1 (id=2) is unmatched so every right column must be NULL
          (1...10).each do |c|
            b[c].null?(1).should be_true
          end
          b[6].as(Querious::Columnar::Decimal128Array)[0].should eq(999_i128)
        ensure
          batches.each(&.release)
        end
      ensure
        lt.release
        rt.release
      end
    end
  end

  it "enforces SQL-standard WindowExec default peer-group frame, NULL-safe & exact Int64 RANGE offsets, and NTILE/PERCENT_RANK/CUME_DIST/NTH_VALUE" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("k", Querious::Columnar::DataType.int64, nullable: true),
        Querious::Columnar::Field.new("v", Querious::Columnar::DataType.int64, nullable: true),
      ])
      # k has peer ties (10, 10) and values > 2^53 to verify exact Int64 RANGE arithmetic
      big_base = 9_007_199_254_740_992_i64 # 2^53
      batch = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_nullable([10_i64, 10_i64, 20_i64, 30_i64], pool: pool),
        Querious::Columnar::Int64Array.from_nullable([1_i64, 2_i64, 3_i64, 4_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      tbl = session.register_batches("win_t", schema, [batch])

      big_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.int64, nullable: true),
        Querious::Columnar::Field.new("v", Querious::Columnar::DataType.int64, nullable: false),
      ])
      big_batch = Querious::Columnar::RecordBatch.new(big_schema, [
        Querious::Columnar::Int64Array.from_nullable([nil, big_base + 1, big_base + 2, big_base + 5], pool: pool),
        Querious::Columnar::Int64Array.from_values([100_i64, 10_i64, 20_i64, 30_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      btbl = session.register_batches("big_t", big_schema, [big_batch])
      begin
        # Default frame with ORDER BY must be RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW (peers 10,10 both see sum=3!)
        collect_col_i64(session, "SELECT SUM(v) OVER (ORDER BY k) AS s FROM win_t ORDER BY k, v").should eq([3_i64, 3_i64, 6_i64, 10_i64])
        # NTILE(2) over 4 rows -> [1, 1, 2, 2]
        collect_col_i64(session, "SELECT NTILE(2) OVER (ORDER BY k, v) AS nt FROM win_t ORDER BY k, v").should eq([1_i64, 1_i64, 2_i64, 2_i64])
        # PERCENT_RANK over [10, 10, 20, 30] -> [0.0, 0.0, 2/3, 1.0]
        pr = collect_col_f64(session, "SELECT PERCENT_RANK() OVER (ORDER BY k) AS pr FROM win_t ORDER BY k, v")
        pr[0].not_nil!.should be_close(0.0, 1e-9)
        pr[1].not_nil!.should be_close(0.0, 1e-9)
        pr[2].not_nil!.should be_close(2.0 / 3.0, 1e-9)
        pr[3].not_nil!.should be_close(1.0, 1e-9)
        # CUME_DIST over [10, 10, 20, 30] -> [0.5, 0.5, 0.75, 1.0]
        cd = collect_col_f64(session, "SELECT CUME_DIST() OVER (ORDER BY k) AS cd FROM win_t ORDER BY k, v")
        cd[0].not_nil!.should be_close(0.5, 1e-9)
        cd[1].not_nil!.should be_close(0.5, 1e-9)
        cd[2].not_nil!.should be_close(0.75, 1e-9)
        cd[3].not_nil!.should be_close(1.0, 1e-9)
        # NTH_VALUE(v, 2) over full frame
        collect_col_i64(session, "SELECT NTH_VALUE(v, 2) OVER (ORDER BY k, v ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS nv FROM win_t ORDER BY k, v").should eq([2_i64, 2_i64, 2_i64, 2_i64])

        # NULL-safe & exact Int64 RANGE offset > 2^53 (big_base+2 minus 1 == big_base+1, distinct from big_base+2!)
        r_sums = collect_col_i64(session, "SELECT SUM(v) OVER (ORDER BY ts NULLS FIRST RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS rs FROM big_t ORDER BY ts NULLS FIRST")
        r_sums.should eq([100_i64, 10_i64, 30_i64, 30_i64])
      ensure
        tbl.release
        btbl.release
      end
    end
  end

  it "rescales Timestamp units, casts Date32/Decimal128/Binary/Interval, and computes Timestamp/Date32 +/- INTERVAL" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

      # Date32 + 1 month / -1 week / Cast Date32 <-> Timestamp / Timestamp unit rescaling
      batches = session.collect(session.sql(<<-SQL))
        SELECT
          CAST(DATE '2024-01-31' + INTERVAL '1' MONTH AS VARCHAR) AS d_plus_1m,
          CAST(DATE '2024-03-15' - INTERVAL '2' WEEK AS VARCHAR) AS d_minus_2w,
          CAST(TIMESTAMP '2024-03-15 10:00:00' + INTERVAL '1 day 2 hours' AS VARCHAR) AS ts_plus,
          CAST('123.45' AS DECIMAL(10, 2)) AS dec_val,
          CAST('hello' AS BYTEA) AS bin_val,
          CAST('1 month 2 days' AS INTERVAL) AS iv_val
      SQL
      begin
        b = batches[0]
        b[0].as(Querious::Columnar::Utf8ViewArray)[0].should eq("2024-02-29")
        b[1].as(Querious::Columnar::Utf8ViewArray)[0].should eq("2024-03-01")
        b[2].as(Querious::Columnar::Utf8ViewArray)[0].not_nil!.starts_with?("2024-03-16").should be_true
        b[3].as(Querious::Columnar::Decimal128Array)[0].should eq(12345_i128)
        b[4].as(Querious::Columnar::BinaryViewArray)[0].should eq("hello".to_slice)
        iv = b[5].as(Querious::Columnar::IntervalArray)[0].not_nil!
        iv.months.should eq(1)
        iv.days.should eq(2)
      ensure
        batches.each(&.release)
      end

      # Direct PhysicalCast Timestamp unit rescaling: Seconds -> Milliseconds -> Nanoseconds -> Seconds
      ts_s_dt = Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Second)
      ts_ms_dt = Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Millisecond)
      ts_ns_dt = Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond)
      in_schema = Querious::Columnar::Schema.new([Querious::Columnar::Field.new("t", ts_s_dt)])
      in_arr = Querious::Columnar::Int64Array.from_values([1_700_000_000_i64], data_type: ts_s_dt, pool: pool)
      in_batch = Querious::Columnar::RecordBatch.new(in_schema, [in_arr] of Querious::Columnar::ColumnArray)
      begin
        cast_ms = Querious::PhysicalCast.new(Querious::PhysicalColumn.new("t", 0, ts_s_dt, false), ts_ms_dt)
        ms_arr = cast_ms.evaluate(in_batch, pool).as(Querious::Columnar::Int64Array)
        begin
          ms_arr[0].should eq(1_700_000_000_000_i64)
          ms_schema = Querious::Columnar::Schema.new([Querious::Columnar::Field.new("t", ts_ms_dt)])
          ms_batch = Querious::Columnar::RecordBatch.new(ms_schema, [ms_arr.retain] of Querious::Columnar::ColumnArray)
          begin
            cast_ns = Querious::PhysicalCast.new(Querious::PhysicalColumn.new("t", 0, ts_ms_dt, false), ts_ns_dt)
            ns_arr = cast_ns.evaluate(ms_batch, pool).as(Querious::Columnar::Int64Array)
            begin
              ns_arr[0].should eq(1_700_000_000_000_000_000_i64)
            ensure
              ns_arr.release
            end
          ensure
            ms_batch.release
          end
        ensure
          ms_arr.release
        end
      ensure
        in_batch.release
      end
    end
  end

  it "fixes accumulators (MIN/MAX Bool/Date32/Decimal128, ARRAY_AGG preserving NULLs, SUM(UInt64) no wrap) and adds new aggregates + FILTER + ORDER BY + DISTINCT" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      dec_dt = Querious::Columnar::DataType.decimal128(10_u8, 2_i8)
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("g", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("b", Querious::Columnar::DataType.boolean, nullable: true),
        Querious::Columnar::Field.new("dt", Querious::Columnar::DataType.date32, nullable: true),
        Querious::Columnar::Field.new("dec", dec_dt, nullable: true),
        Querious::Columnar::Field.new("u", Querious::Columnar::DataType.uint64, nullable: true),
        Querious::Columnar::Field.new("x", Querious::Columnar::DataType.int64, nullable: true),
        Querious::Columnar::Field.new("y", Querious::Columnar::DataType.float64, nullable: true),
        Querious::Columnar::Field.new("s", Querious::Columnar::DataType.utf8_view, nullable: true),
      ])

      big_u = 6_000_000_000_000_000_000_u64 # 6e18 -> 2 * 6e18 = 1.2e19 > Int64::MAX!
      batch = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 1_i64, 1_i64, 1_i64], pool: pool),
        Querious::Columnar::BooleanArray.from_nullable([true, false, true, nil], pool: pool),
        Querious::Columnar::Int32Array.from_nullable([19000_i32, 19500_i32, 19200_i32, nil], data_type: Querious::Columnar::DataType.date32, pool: pool),
        Querious::Columnar::Decimal128Array.from_nullable([500_i128, 1500_i128, 1000_i128, nil], precision: 10_u8, scale: 2_i8, pool: pool),
        Querious::Columnar::UInt64Array.from_nullable([big_u, big_u, 1_u64, nil], pool: pool),
        Querious::Columnar::Int64Array.from_nullable([2_i64, 2_i64, 6_i64, nil], pool: pool),
        Querious::Columnar::Float64Array.from_nullable([4.0, 4.0, 12.0, nil], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_nullable(["b", "a", "c", nil], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      tbl = session.register_batches("agg_t", schema, [batch])
      begin
        batches = session.collect(session.sql(<<-SQL))
          SELECT
            MIN(b), MAX(b), BOOL_AND(b), BOOL_OR(b),
            MIN(dt), MAX(dt),
            MIN(dec), MAX(dec), SUM(dec),
            SUM(u),
            BIT_AND(x), BIT_OR(x), BIT_XOR(x),
            CORR(y, CAST(x AS DOUBLE)),
            COVAR_POP(y, CAST(x AS DOUBLE)),
            COVAR_SAMP(y, CAST(x AS DOUBLE)),
            ANY_VALUE(s),
            PERCENTILE_DISC(x, 0.5),
            SUM(DISTINCT x), AVG(DISTINCT x),
            COUNT(*) FILTER (WHERE x > 2),
            SUM(x) FILTER (WHERE s != 'b'),
            ARRAY_AGG(x),
            STRING_AGG(s, '-' ORDER BY s DESC)
          FROM agg_t
        SQL
        begin
          b = batches[0]
          b[0].as(Querious::Columnar::BooleanArray)[0].should eq(false)
          b[1].as(Querious::Columnar::BooleanArray)[0].should eq(true)
          b[2].as(Querious::Columnar::BooleanArray)[0].should eq(false)
          b[3].as(Querious::Columnar::BooleanArray)[0].should eq(true)
          b[4].as(Querious::Columnar::Int32Array)[0].should eq(19000_i32)
          b[5].as(Querious::Columnar::Int32Array)[0].should eq(19500_i32)
          b[6].as(Querious::Columnar::Decimal128Array)[0].should eq(500_i128)
          b[7].as(Querious::Columnar::Decimal128Array)[0].should eq(1500_i128)
          b[8].as(Querious::Columnar::Decimal128Array)[0].should eq(3000_i128)
          # SUM(UInt64) must not overflow/wrap signed Int64!
          b[9].as(Querious::Columnar::UInt64Array)[0].should eq(big_u * 2 + 1)
          # Bitwise over [2, 2, 6]: AND=2, OR=6, XOR=6
          b[10].as(Querious::Columnar::Int64Array)[0].should eq(2_i64)
          b[11].as(Querious::Columnar::Int64Array)[0].should eq(6_i64)
          b[12].as(Querious::Columnar::Int64Array)[0].should eq(6_i64)
          # y = 2 * x -> perfect correlation 1.0
          b[13].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(1.0, 1e-9)
          b[14].as(Querious::Columnar::Float64Array)[0].not_nil!.should be > 0.0
          b[15].as(Querious::Columnar::Float64Array)[0].not_nil!.should be > 0.0
          b[16].as(Querious::Columnar::Utf8ViewArray)[0].should_not be_nil
          b[17].as(Querious::Columnar::Float64Array)[0].should eq(2.0)
          # SUM(DISTINCT x) over [2, 2, 6, NULL] = 8, AVG(DISTINCT x) = 4.0
          b[18].as(Querious::Columnar::Int64Array)[0].should eq(8_i64)
          b[19].as(Querious::Columnar::Float64Array)[0].not_nil!.should be_close(4.0, 1e-9)
          # FILTER (WHERE ...)
          b[20].as(Querious::Columnar::Int64Array)[0].should eq(1_i64)
          b[21].as(Querious::Columnar::Int64Array)[0].should eq(8_i64)
          # ARRAY_AGG preserves NULLs! (4 rows -> 4 elements, last is NULL)
          lst = b[22].as(Querious::Columnar::ListArray)
          s_off, e_off = lst.value_range(0)
          (e_off - s_off).should eq(4)
          vals = (s_off...e_off).map { |i| lst.values.as(Querious::Columnar::Int64Array)[i] }
          vals.should eq([2_i64, 2_i64, 6_i64, nil])
          # STRING_AGG ORDER BY DESC
          b[23].as(Querious::Columnar::Utf8ViewArray)[0].should eq("c-b-a")
        ensure
          batches.each(&.release)
        end
      ensure
        tbl.release
      end
    end
  end

  it "broadcasts 0-arg non-volatile UDFs and invokes volatile 0-arg UDFs per row" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      const_calls = 0
      session.register_udf("const_42", Querious::Columnar::DataType.int64, nullable: false, volatile: false) do |_args, p|
        const_calls += 1
        Querious::Columnar::Int64Array.from_values([42_i64], pool: p)
      end

      seq = 0_i64
      session.register_udf("next_seq", Querious::Columnar::DataType.int64, nullable: false, volatile: true) do |_args, p|
        seq += 1
        Querious::Columnar::Int64Array.from_values([seq], pool: p)
      end

      schema = Querious::Columnar::Schema.new([Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false)])
      batch = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      tbl = session.register_batches("u_t", schema, [batch])
      begin
        collect_col_i64(session, "SELECT const_42() FROM u_t").should eq([42_i64, 42_i64, 42_i64, 42_i64])
        const_calls.should eq(1)
        collect_col_i64(session, "SELECT next_seq() FROM u_t").should eq([1_i64, 2_i64, 3_i64, 4_i64])
      ensure
        tbl.release
      end
    end
  end

  it "sorts spilled runs with binary min-heap ExternalSortExec including complex types (List, Struct, Decimal128, BinaryView)" do
    with_checked_pool do |pool|
      dm = Querious::DiskManager.new
      begin
        dec_dt = Querious::Columnar::DataType.decimal128(10_u8, 2_i8)
        list_dt = Querious::Columnar::DataType.list(Querious::Columnar::DataType.int64)
        struct_dt = Querious::Columnar::DataType.struct_type([{"v", Querious::Columnar::DataType.int64}])
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("k", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("dec", dec_dt, nullable: true),
          Querious::Columnar::Field.new("bin", Querious::Columnar::DataType.binary_view, nullable: true),
          Querious::Columnar::Field.new("lst", list_dt, nullable: true),
          Querious::Columnar::Field.new("st", struct_dt, nullable: true),
        ])

        # Build 4 small batches with tiny spill budget to force >= 4 spilled runs merged via min-heap
        batches = [
          [9_i64, 3_i64],
          [7_i64, 1_i64],
          [8_i64, 2_i64],
          [6_i64, 4_i64],
        ].map do |keys|
          k_arr = Querious::Columnar::Int64Array.from_values(keys, pool: pool)
          d_arr = Querious::Columnar::Decimal128Array.from_nullable(keys.map { |k| k.to_i128 * 100 }, precision: 10_u8, scale: 2_i8, pool: pool)
          b_arr = Querious::Columnar::BinaryViewArray.from_nullable(keys.map { |k| Bytes[k.to_u8] }, pool: pool)
          l_offs_buf = Querious::Columnar::AlignedBuffer.allocate(3_i64 * sizeof(Int32), pool: pool)
          l_offs_ptr = l_offs_buf.as_ptr(Int32)
          l_offs_ptr[0] = 0_i32
          l_offs_ptr[1] = 1_i32
          l_offs_ptr[2] = 2_i32
          l_vals = Querious::Columnar::Int64Array.from_values(keys, pool: pool)
          l_arr = Querious::Columnar::ListArray.new(l_offs_buf, l_vals, keys.size)
          s_child = Querious::Columnar::Int64Array.from_values(keys, pool: pool)
          s_arr = Querious::Columnar::StructArray.new(["v"], [s_child] of Querious::Columnar::ColumnArray, keys.size)
          Querious::Columnar::RecordBatch.new(schema, [k_arr, d_arr, b_arr, l_arr, s_arr] of Querious::Columnar::ColumnArray)
        end

        env = Querious::RuntimeEnv.new(memory_pool: pool, disk_manager: dm, spill_memory_budget: 1_i64)
        session = Querious::Session.new(env)
        tbl = session.register_batches("ext_t", schema, batches)
        begin
          out_batches = session.collect(session.sql("SELECT k, dec, bin, lst, st FROM ext_t ORDER BY k"))
          begin
            ks = [] of Int64
            decs = [] of Int128?
            out_batches.each do |ob|
              ka = ob[0].as(Querious::Columnar::Int64Array)
              da = ob[1].as(Querious::Columnar::Decimal128Array)
              ob.row_count.times do |r|
                ks << ka.raw_value(r)
                decs << da[r]
              end
            end
            ks.should eq([1_i64, 2_i64, 3_i64, 4_i64, 6_i64, 7_i64, 8_i64, 9_i64])
            decs.should eq([100_i128, 200_i128, 300_i128, 400_i128, 600_i128, 700_i128, 800_i128, 900_i128])
          ensure
            out_batches.each(&.release)
          end
        ensure
          tbl.release
        end
      ensure
        dm.cleanup
      end
    end
  end
end
