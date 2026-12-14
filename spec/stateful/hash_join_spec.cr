require "../spec_helper"

include Querious::DSL

describe "Querious HashJoinExec & SymmetricHashJoinExec" do
  orders_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("order_id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("user_id", Querious::Columnar::DataType.int64, nullable: true),
    Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
  ])

  users_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: true),
    Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8_view, nullable: false),
  ])

  it "supports Inner, Left, Right, Full, LeftSemi, and LeftAnti HashJoin with SQL NULL rules" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

      orders_b = Querious::Columnar::RecordBatch.new(orders_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64], pool: pool),
        Querious::Columnar::Int64Array.from_nullable([10_i64, 20_i64, nil, 99_i64], pool: pool),
        Querious::Columnar::Float64Array.from_values([100.0, 200.0, 300.0, 400.0], pool: pool),
      ] of Querious::Columnar::ColumnArray)

      users_b = Querious::Columnar::RecordBatch.new(users_schema, [
        Querious::Columnar::Int64Array.from_nullable([10_i64, nil, 30_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["alice", "ghost", "charlie"], pool: pool),
      ] of Querious::Columnar::ColumnArray)

      orders_tbl = session.register_batches("orders", orders_schema, [orders_b])
      users_tbl = session.register_batches("users", users_schema, [users_b])

      # 1. Inner join: only user_id=10 matches (NULL != NULL)
      inner = session.collect(
        session.table("orders").join(session.table("users"), on: [{"user_id", "id"}], type: Querious::JoinType::Inner)
      )
      inner.size.should eq(1)
      inner[0]["order_id"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64])
      inner[0]["name"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["alice"])
      inner.each(&.release)

      # 2. Left join: all 4 orders; unmatched get NULL name
      left = session.collect(
        session.table("orders").join(session.table("users"), on: [{"user_id", "id"}], type: Querious::JoinType::Left)
      )
      left[0]["order_id"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64, 4_i64])
      left[0]["name"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["alice", nil, nil, nil])
      left.each(&.release)

      # 3. Full join: 4 left rows + 2 unmatched right rows ("ghost", "charlie")
      full = session.collect(
        session.table("orders").join(session.table("users"), on: [{"user_id", "id"}], type: Querious::JoinType::Full)
      )
      full_pairs = [] of {Int64?, String?}
      full.each do |b|
        oids = b["order_id"].as(Querious::Columnar::Int64Array)
        names = b["name"].as(Querious::Columnar::Utf8ViewArray)
        b.row_count.times { |i| full_pairs << {oids[i], names[i]} }
        b.release
      end
      full_pairs.should eq([
        {1_i64, "alice"},
        {2_i64, nil},
        {3_i64, nil},
        {4_i64, nil},
        {nil, "ghost"},
        {nil, "charlie"},
      ])

      # 4. LeftSemi & LeftAnti
      semi = session.collect(
        session.table("orders").join(session.table("users"), on: [{"user_id", "id"}], type: Querious::JoinType::LeftSemi)
      )
      semi[0].schema.column_names.should eq(["order_id", "user_id", "amount"])
      semi[0]["order_id"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64])
      semi.each(&.release)

      anti = session.collect(
        session.table("orders").join(session.table("users"), on: [{"user_id", "id"}], type: Querious::JoinType::LeftAnti)
      )
      anti[0]["order_id"].as(Querious::Columnar::Int64Array).to_a.should eq([2_i64, 3_i64, 4_i64])
      anti.each(&.release)

      orders_tbl.release
      users_tbl.release
    end
  end

  it "streams unbounded SymmetricHashJoinExec with event-time interval bounds and watermark eviction" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("sym-join-spec", maximum: 2)
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

      clicks_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("click_ts", Querious::Columnar::DataType.timestamp, nullable: false),
        Querious::Columnar::Field.new("ad_id", Querious::Columnar::DataType.int64, nullable: false),
      ])

      imps_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("imp_ts", Querious::Columnar::DataType.timestamp, nullable: false),
        Querious::Columnar::Field.new("ad_id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("campaign", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])

      clicks_ch = Channel(Querious::StreamMessage).new(8)
      imps_ch = Channel(Querious::StreamMessage).new(8)
      session.register_stream("clicks", clicks_schema, clicks_ch)
      session.register_stream("impressions", imps_schema, imps_ch)

      # Interval: impression happened 0..10ns BEFORE click (`imp_ts <= click_ts <= imp_ts + 10`)
      interval = Querious::IntervalBound.new("click_ts", "imp_ts", 0_i64, 10_i64)

      # Left arrives BEFORE right for ad_id=1 (click_ts=15, imp_ts=10 -> diff=5, MATCH)
      # Right arrives BEFORE left for ad_id=2 (imp_ts=100, click_ts=108 -> diff=8, MATCH)
      # Out-of-interval pair for ad_id=3 (imp_ts=10, click_ts=30 -> diff=20 > 10, NO MATCH)
      left_wm_200_sent = Channel(Nil).new(1)

      ctx.spawn do
        clicks_ch.send(Querious::Columnar::RecordBatch.new(clicks_schema, [
          Querious::Columnar::Int64Array.from_values([15_i64, 30_i64], pool: pool, data_type: Querious::Columnar::DataType.timestamp),
          Querious::Columnar::Int64Array.from_values([1_i64, 3_i64], pool: pool),
        ] of Querious::Columnar::ColumnArray))
        clicks_ch.send(Querious::Watermark.new(50_i64))
        clicks_ch.send(Querious::Columnar::RecordBatch.new(clicks_schema, [
          Querious::Columnar::Int64Array.from_values([108_i64], pool: pool, data_type: Querious::Columnar::DataType.timestamp),
          Querious::Columnar::Int64Array.from_values([2_i64], pool: pool),
        ] of Querious::Columnar::ColumnArray))
        clicks_ch.send(Querious::Watermark.new(200_i64))
        left_wm_200_sent.send(nil)
        clicks_ch.send(Querious::EndOfStream.new)
      end

      ctx.spawn do
        imps_ch.send(Querious::Columnar::RecordBatch.new(imps_schema, [
          Querious::Columnar::Int64Array.from_values([10_i64, 10_i64, 100_i64], pool: pool, data_type: Querious::Columnar::DataType.timestamp),
          Querious::Columnar::Int64Array.from_values([1_i64, 3_i64, 2_i64], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(["camp-a", "camp-c", "camp-b"], pool: pool),
        ] of Querious::Columnar::ColumnArray))
        imps_ch.send(Querious::Watermark.new(120_i64))
        # Hold EOS until left sends Watermark(200) so joint min(200, 120) = 120 is observed deterministically
        left_wm_200_sent.receive
        imps_ch.send(Querious::EndOfStream.new)
      end

      query = session.table("clicks").join(
        session.table("impressions"),
        on: [{"ad_id", "ad_id"}],
        type: Querious::JoinType::Inner,
        interval: interval
      )

      matches = [] of {Int64, Int64, String}
      watermarks = [] of Int64

      session.execute_stream(query).each_message do |msg|
        case msg
        when Querious::Columnar::RecordBatch
          cts = msg["click_ts"].as(Querious::Columnar::Int64Array)
          aid = msg["ad_id"].as(Querious::Columnar::Int64Array)
          camp = msg["campaign"].as(Querious::Columnar::Utf8ViewArray)
          msg.row_count.times do |i|
            matches << {cts[i].not_nil!, aid[i].not_nil!, camp[i].not_nil!}
          end
          msg.release
        when Querious::Watermark
          watermarks << msg.timestamp
        end
      end

      matches.sort_by! { |m| m[0] }
      matches.should eq([
        {15_i64, 1_i64, "camp-a"},
        {108_i64, 2_i64, "camp-b"},
      ])
      # Joint watermarks are strictly monotonic, come only from valid frontier points,
      # and advance to at least 120 as both streams progress.
      watermarks.empty?.should be_false
      watermarks.each_cons_pair { |a, b| a.should be < b }
      watermarks.all? { |w| w == 50_i64 || w == 120_i64 || w == 200_i64 }.should be_true
      watermarks.last.should be >= 120_i64
    end
  end
end
