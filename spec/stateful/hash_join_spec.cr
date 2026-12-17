require "../spec_helper"

include Querious::DSL

private class CountingBuildExec < Querious::ExecutionPlan
  @counter = Atomic(Int32).new(0)

  def initialize(@inner : Querious::ExecutionPlan)
  end

  def count : Int32
    @counter.get
  end

  def reset : Nil
    @counter.set(0)
  end

  def schema : Querious::Columnar::Schema
    @inner.schema
  end

  def boundedness : Querious::Boundedness
    @inner.boundedness
  end

  def output_partitioning : Querious::Partitioning
    Querious::Partitioning::Unknown.new(1)
  end

  def children : Array(Querious::ExecutionPlan)
    [@inner] of Querious::ExecutionPlan
  end

  def execute(partition : Int32, context : Querious::TaskContext) : Querious::RecordBatchStream
    raise ArgumentError.new("expected build partition 0, got #{partition}") unless partition == 0
    @counter.add(1)
    @inner.execute(0, context)
  end

  def describe(io : IO, indent : Int32 = 0) : Nil
    @inner.describe(io, indent)
  end
end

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

  it "executes multi-partition HashJoinExec (P=4 probe x 1 build) sharing a single build execution with zero leaks" do
    with_checked_pool do |pool|
      # 4 probe batches (4 partitions) x 1 build batch (1 partition)
      probe_batches = (0...4).map do |p|
        base = (p * 3 + 1).to_i64
        Querious::Columnar::RecordBatch.new(orders_schema, [
          Querious::Columnar::Int64Array.from_values([base, base + 1, base + 2], pool: pool),
          Querious::Columnar::Int64Array.from_nullable([10_i64, 20_i64, 99_i64], pool: pool),
          Querious::Columnar::Float64Array.from_values([10.0 * base, 20.0 * base, 30.0 * base], pool: pool),
        ] of Querious::Columnar::ColumnArray)
      end

      build_batch = Querious::Columnar::RecordBatch.new(users_schema, [
        Querious::Columnar::Int64Array.from_nullable([10_i64, 20_i64, 30_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["alice", "bob", "charlie"], pool: pool),
      ] of Querious::Columnar::ColumnArray)

      begin
        probe_exec = Querious::Physical::MemorySourceExec.new(orders_schema, probe_batches, partitions: 4)
        probe_exec.output_partitions.should eq(4)
        build_raw = Querious::Physical::MemorySourceExec.new(users_schema, [build_batch], partitions: 1)
        build_exec = CountingBuildExec.new(build_raw)

        out_schema = Querious::Columnar::Schema.new(orders_schema.fields + users_schema.fields)
        env = Querious::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: 4)

        # 1. Inner Join: P=4 probe x 1 build via CoalescePartitionsExec
        build_exec.reset
        join_inner = Querious::Physical::HashJoinExec.new(
          probe_exec, build_exec, [1], [0], Querious::JoinType::Inner, out_schema, build_left: false
        )
        join_inner.output_partitions.should eq(4)
        coalesced = Querious::Physical::CoalescePartitionsExec.new(join_inner)
        ctx = Querious::TaskContext.new(env)
        inner_rows = [] of {Int64, String}
        coalesced.execute(0, ctx).each_batch do |b|
          oids = b["order_id"].as(Querious::Columnar::Int64Array)
          names = b["name"].as(Querious::Columnar::Utf8ViewArray)
          b.row_count.times { |i| inner_rows << {oids[i].not_nil!, names[i].not_nil!} }
          b.release
        end
        build_exec.count.should eq(1)
        inner_rows.size.should eq(8) # 4 partitions * 2 matching rows (10 & 20)
        inner_rows.count { |_, n| n == "alice" }.should eq(4)
        inner_rows.count { |_, n| n == "bob" }.should eq(4)

        # 2. Full Outer Join: emits unmatched right row ("charlie") EXACTLY ONCE across all 4 partitions!
        build_exec.reset
        full_out_schema = Querious::Columnar::Schema.new(
          (orders_schema.fields + users_schema.fields).map { |f| Querious::Columnar::Field.new(f.name, f.data_type, nullable: true) }
        )
        join_full = Querious::Physical::HashJoinExec.new(
          probe_exec, build_exec, [1], [0], Querious::JoinType::Full, full_out_schema, build_left: false
        )
        coalesced_full = Querious::Physical::CoalescePartitionsExec.new(join_full)
        ctx_full = Querious::TaskContext.new(env)
        full_rows = [] of {Int64?, String?}
        coalesced_full.execute(0, ctx_full).each_batch do |b|
          oids = b["order_id"].as(Querious::Columnar::Int64Array)
          names = b["name"].as(Querious::Columnar::Utf8ViewArray)
          b.row_count.times { |i| full_rows << {oids[i], names[i]} }
          b.release
        end
        build_exec.count.should eq(1)
        full_rows.size.should eq(13) # 8 matched + 4 unmatched left (99) + 1 unmatched right ("charlie")
        full_rows.count { |oid, n| oid.nil? && n == "charlie" }.should eq(1)

        # 3. build_left=true: 1 left build partition x 4 right probe partitions
        build_exec.reset
        swapped_schema = Querious::Columnar::Schema.new(users_schema.fields + orders_schema.fields)
        join_build_left = Querious::Physical::HashJoinExec.new(
          build_exec, probe_exec, [0], [1], Querious::JoinType::Inner, swapped_schema, build_left: true
        )
        join_build_left.output_partitions.should eq(4)
        coalesced_bl = Querious::Physical::CoalescePartitionsExec.new(join_build_left)
        ctx_bl = Querious::TaskContext.new(env)
        bl_count = 0
        coalesced_bl.execute(0, ctx_bl).each_batch do |b|
          bl_count += b.row_count
          b.release
        end
        build_exec.count.should eq(1)
        bl_count.should eq(8)
      ensure
        probe_batches.each(&.release)
        build_batch.release
      end
    end
  end
end
