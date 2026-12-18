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

  it "prevents concurrent close vs next_message UAF in CoalescePartitionsExec on early close and error" do
    with_checked_pool do |pool|
      env = Querious::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: 4)

      # 1. Early close (LIMIT-style): producers exit cooperatively and close their own streams without racing next_message
      src = RaceDetectingMultiPartExec.new(users_schema, partitions: 4, batches_per_part: 20, fail_partition: nil)
      coalesced = Querious::Physical::CoalescePartitionsExec.new(src)
      ctx = Querious::TaskContext.new(env)
      stream = coalesced.execute(0, ctx)
      first = stream.next_message
      first.should be_a(Querious::Columnar::RecordBatch)
      first.as(Querious::Columnar::RecordBatch).release
      stream.close

      # Wait for background producer fibers to complete their clean shutdown
      deadline = Time.instant + 3.seconds
      while src.closed_count < 4 && Time.instant < deadline
        sleep 2.milliseconds
      end
      src.closed_count.should eq(4)
      src.race_detected?.should be_false

      # 2. Upstream error on partition 2: cancels siblings, waits for all producers, leaks 0 bytes
      err_src = RaceDetectingMultiPartExec.new(users_schema, partitions: 4, batches_per_part: 10, fail_partition: 2)
      err_coalesced = Querious::Physical::CoalescePartitionsExec.new(err_src)
      err_ctx = Querious::TaskContext.new(env)
      expect_raises(Querious::Error, /partition 2 boom/) do
        err_coalesced.execute(0, err_ctx).collect_batches
      end
      err_src.closed_count.should eq(4)
      err_src.race_detected?.should be_false
    end
  end

  it "releases SharedBuildCoordinator resources cleanly when probe_plan.execute raises mid-startup and handles concurrent HashJoinStream#close" do
    with_checked_pool do |pool|
      probe_batches = (0...4).map do |p|
        base = (p * 2 + 1).to_i64
        Querious::Columnar::RecordBatch.new(orders_schema, [
          Querious::Columnar::Int64Array.from_values([base, base + 1], pool: pool),
          Querious::Columnar::Int64Array.from_nullable([10_i64, 20_i64], pool: pool),
          Querious::Columnar::Float64Array.from_values([1.0, 2.0], pool: pool),
        ] of Querious::Columnar::ColumnArray)
      end

      build_batch = Querious::Columnar::RecordBatch.new(users_schema, [
        Querious::Columnar::Int64Array.from_nullable([10_i64, 20_i64, 30_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["alice", "bob", "charlie"], pool: pool),
      ] of Querious::Columnar::ColumnArray)

      begin
        failing_probe = FailingPartitionProbeExec.new(orders_schema, probe_batches, fail_partition: 2)
        build_exec = Querious::Physical::MemorySourceExec.new(users_schema, [build_batch], partitions: 1)
        out_schema = Querious::Columnar::Schema.new(orders_schema.fields + users_schema.fields)
        join = Querious::Physical::HashJoinExec.new(
          failing_probe, build_exec, [1], [0], Querious::JoinType::Inner, out_schema, build_left: false
        )
        env = Querious::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: 4)

        # Case 1: CoalescePartitionsExec fails when opening partition 2 -> closes partitions 0..1 -> 0 leaks
        expect_raises(Querious::Error, /probe partition 2 failed/) do
          Querious::Physical::CoalescePartitionsExec.new(join).execute(0, Querious::TaskContext.new(env))
        end

        # Case 2: Partition 0 actually triggers shared build, then partition 2 fails to start;
        # closing started partitions (including concurrent close on Atomic(Bool) @closed) releases 100% of build memory!
        ctx = Querious::TaskContext.new(env)
        s0 = join.execute(0, ctx)
        s1 = join.execute(1, ctx)
        b0 = s0.next_message
        b0.should be_a(Querious::Columnar::RecordBatch)
        b0.as(Querious::Columnar::RecordBatch).release

        expect_raises(Querious::Error, /probe partition 2 failed/) do
          join.execute(2, ctx)
        end

        # Concurrent close calls on s0 and s1
        close_done = Channel(Nil).new(4)
        4.times do
          env.spawn_work do
            s0.close
            s1.close
            close_done.send(nil)
          end
        end
        4.times { close_done.receive }
      ensure
        probe_batches.each(&.release)
        build_batch.release
      end
    end
  end

  it "preserves 100% of build-side rows across multi-batch Grace-Hash disk spill (single and multi-partition)" do
    with_checked_pool do |pool|
      spill_dir = File.tempname("q_hj_grace_spill")
      Dir.mkdir_p(spill_dir)
      begin
        # 10 build batches x 1000 rows = 10,000 distinct keys; tiny 32 KiB budget forces spill on batch ~2
        build_batches = (0...10).map do |bi|
          ids = Array(Int64).new(1000) { |i| (bi * 1000 + i).to_i64 }
          names = Array(String).new(1000) { |i| "u_#{bi}_#{i}" }
          Querious::Columnar::RecordBatch.new(users_schema, [
            Querious::Columnar::Int64Array.from_values(ids, pool: pool),
            Querious::Columnar::Utf8ViewArray.from_values(names, pool: pool),
          ] of Querious::Columnar::ColumnArray)
        end
        probe_batches = (0...10).map do |bi|
          oids = Array(Int64).new(1000) { |i| (bi * 1000 + i).to_i64 }
          uids = Array(Int64).new(1000) { |i| (bi * 1000 + i).to_i64 }
          amts = Array(Float64).new(1000) { |i| (bi * 1000 + i).to_f64 }
          Querious::Columnar::RecordBatch.new(orders_schema, [
            Querious::Columnar::Int64Array.from_values(oids, pool: pool),
            Querious::Columnar::Int64Array.from_values(uids, pool: pool),
            Querious::Columnar::Float64Array.from_values(amts, pool: pool),
          ] of Querious::Columnar::ColumnArray)
        end

        begin
          out_schema = Querious::Columnar::Schema.new(orders_schema.fields + users_schema.fields)
          [1, 4].each do |parts|
            disk = Querious::DiskManager.new(spill_dir)
            begin
              env = Querious::RuntimeEnv.default_parallel(
                memory_pool: pool,
                target_partitions: parts,
                disk_manager: disk,
                spill_memory_budget: 32_i64 * 1024_i64,
              )
              probe_exec = Querious::Physical::MemorySourceExec.new(orders_schema, probe_batches, partitions: parts)
              build_exec = Querious::Physical::MemorySourceExec.new(users_schema, build_batches, partitions: 1)
              join = Querious::Physical::HashJoinExec.new(
                probe_exec, build_exec, [1], [0], Querious::JoinType::Inner, out_schema, build_left: false
              )
              plan = parts > 1 ? Querious::Physical::CoalescePartitionsExec.new(join) : join
              total_rows = 0_i64
              plan.execute(0, Querious::TaskContext.new(env)).each_batch do |b|
                total_rows += b.row_count
                b.release
              end
              total_rows.should eq(10_000_i64)
              disk.spilled_bytes.should be > 0_i64
              Dir.children(spill_dir).should be_empty
            ensure
              disk.cleanup
            end
          end
        ensure
          build_batches.each(&.release)
          probe_batches.each(&.release)
        end
      ensure
        FileUtils.rm_rf(spill_dir)
      end
    end
  end
end

private class RaceDetectingMultiPartExec < Querious::ExecutionPlan
  getter schema : Querious::Columnar::Schema
  @closed = Atomic(Int32).new(0)
  @race_detected = Atomic(Bool).new(false)

  def initialize(@schema, @partitions : Int32, @batches_per_part : Int32, @fail_partition : Int32?)
  end

  def closed_count : Int32
    @closed.get
  end

  def race_detected? : Bool
    @race_detected.get
  end

  def boundedness : Querious::Boundedness
    Querious::Boundedness::Bounded
  end

  def output_partitioning : Querious::Partitioning
    Querious::Partitioning::Unknown.new(@partitions)
  end

  def children : Array(Querious::ExecutionPlan)
    [] of Querious::ExecutionPlan
  end

  def execute(partition : Int32, context : Querious::TaskContext) : Querious::RecordBatchStream
    RaceDetectingStream.new(
      @schema,
      context,
      @batches_per_part,
      @fail_partition == partition,
      pointerof(@closed),
      pointerof(@race_detected)
    )
  end

  def describe(io : IO, indent : Int32 = 0) : Nil
    write_line(io, indent, "RaceDetectingMultiPartExec")
  end

  private class RaceDetectingStream < Querious::RecordBatchStream
    @in_next = Atomic(Bool).new(false)
    @stream_closed = Atomic(Bool).new(false)
    @emitted = 0

    def initialize(
      @s : Querious::Columnar::Schema,
      @ctx : Querious::TaskContext,
      @limit : Int32,
      @should_fail : Bool,
      @closed_counter : Pointer(Atomic(Int32)),
      @race_flag : Pointer(Atomic(Bool)),
    )
    end

    def schema : Querious::Columnar::Schema
      @s
    end

    def next_message : Querious::StreamMessage
      return Querious::EndOfStream.new if @stream_closed.get || @ctx.cancelled?
      @in_next.set(true)
      begin
        sleep 2.milliseconds
        return Querious::EndOfStream.new if @ctx.cancelled?
        if @should_fail && @emitted >= 1
          raise Querious::Error.new("partition 2 boom")
        end
        return Querious::EndOfStream.new if @emitted >= @limit
        @emitted += 1
        pool = @ctx.memory_pool
        Querious::Columnar::RecordBatch.new(@s, [
          Querious::Columnar::Int64Array.from_nullable([@emitted.to_i64], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(["row-#{@emitted}"], pool: pool),
        ] of Querious::Columnar::ColumnArray)
      ensure
        @in_next.set(false)
      end
    end

    def close : Nil
      if @in_next.get
        @race_flag.value.set(true)
      end
      return if @stream_closed.swap(true)
      @closed_counter.value.add(1)
    end
  end
end

private class FailingPartitionProbeExec < Querious::ExecutionPlan
  getter schema : Querious::Columnar::Schema

  def initialize(
    @schema : Querious::Columnar::Schema,
    @batches : Array(Querious::Columnar::RecordBatch),
    @fail_partition : Int32,
  )
  end

  def boundedness : Querious::Boundedness
    Querious::Boundedness::Bounded
  end

  def output_partitioning : Querious::Partitioning
    Querious::Partitioning::Unknown.new(@batches.size)
  end

  def children : Array(Querious::ExecutionPlan)
    [] of Querious::ExecutionPlan
  end

  def execute(partition : Int32, context : Querious::TaskContext) : Querious::RecordBatchStream
    if partition == @fail_partition
      raise Querious::Error.new("probe partition #{partition} failed")
    end
    Querious::Physical::MemorySourceExec.new(@schema, [@batches[partition]], partitions: 1).execute(0, context)
  end

  def describe(io : IO, indent : Int32 = 0) : Nil
    write_line(io, indent, "FailingPartitionProbeExec")
  end
end
