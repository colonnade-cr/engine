require "../spec_helper"
require "file_utils"

describe "SymmetricHashJoinExec StateStore Checkpointing" do
  left_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("l_id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("l_val", Querious::Columnar::DataType.utf8_view, nullable: false),
  ])

  right_schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("r_id", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("r_val", Querious::Columnar::DataType.utf8_view, nullable: false),
  ])

  out_schema = Querious::Columnar::Schema.new(left_schema.fields + right_schema.fields)

  it "aligns CheckpointBarrier across both sides, snapshots to StateStore, and restores join continuity with zero leaks" do
    with_checked_pool do |pool|
      store = Querious::MemoryStateStore.new
      env = Querious::RuntimeEnv.new(memory_pool: pool, state_store: store)

      # Phase 1:
      # Left sends L1(id=1:"L1", id=2:"L2"), CheckpointBarrier(1), then post-barrier L_post(id=3:"L3-post")
      # Right sends R1(id=1:"R1"), CheckpointBarrier(1), then terminates (simulating crash right after barrier).
      # Barrier alignment MUST snapshot ONLY L1 & R1 (NOT L_post!), emit exactly one CheckpointBarrier(1).
      l_ch1 = Channel(Querious::StreamMessage).new(8)
      r_ch1 = Channel(Querious::StreamMessage).new(8)

      l_ch1.send(Querious::Columnar::RecordBatch.new(left_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["L1", "L2"], pool: pool),
      ] of Querious::Columnar::ColumnArray))
      l_ch1.send(Querious::CheckpointBarrier.new(1_u64))
      l_ch1.send(Querious::Columnar::RecordBatch.new(left_schema, [
        Querious::Columnar::Int64Array.from_values([3_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["L3-post"], pool: pool),
      ] of Querious::Columnar::ColumnArray))
      l_ch1.send(Querious::EndOfStream.new)

      r_ch1.send(Querious::Columnar::RecordBatch.new(right_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["R1"], pool: pool),
      ] of Querious::Columnar::ColumnArray))
      r_ch1.send(Querious::CheckpointBarrier.new(1_u64))
      r_ch1.send(Querious::EndOfStream.new)

      l_src1 = Querious::Physical::ChannelSourceExec.new(left_schema, l_ch1)
      r_src1 = Querious::Physical::ChannelSourceExec.new(right_schema, r_ch1)
      shj1 = Querious::Physical::SymmetricHashJoinExec.new(
        l_src1, r_src1, [0], [0], out_schema,
        state_store: store,
        operator_id: "orders_users_shj"
      )

      phase1_matches = [] of {Int64, String, String}
      phase1_barriers = [] of UInt64
      ctx1 = Querious::TaskContext.new(env)
      shj1.execute(0, ctx1).each_message do |msg|
        case msg
        when Querious::Columnar::RecordBatch
          ids = msg["l_id"].as(Querious::Columnar::Int64Array)
          lv = msg["l_val"].as(Querious::Columnar::Utf8ViewArray)
          rv = msg["r_val"].as(Querious::Columnar::Utf8ViewArray)
          msg.row_count.times { |i| phase1_matches << {ids[i].not_nil!, lv[i].not_nil!, rv[i].not_nil!} }
          msg.release
        when Querious::CheckpointBarrier
          phase1_barriers << msg.epoch
        end
      end

      phase1_matches.should eq([{1_i64, "L1", "R1"}])
      phase1_barriers.should eq([1_u64])
      store.commit_epoch(1_u64)

      # Verify checkpoint was stored under "#{operator_id}/checkpoint/#{epoch}"
      raw_ckpt = store.get(1_u64, "orders_users_shj/checkpoint/1", 0)
      raw_ckpt.should_not be_nil
      raw_ckpt.not_nil!.empty?.should be_false

      # Phase 2A: Restore via explicit `restore_from_checkpoint(1_u64, pool)`
      # Feed:
      # - Right sends id=2:"R2" (must match restored L2!), id=3:"R3" (must NOT match pre-crash L3-post because L3-post was after barrier!)
      # - Left sends id=1:"L1-new" (must match restored R1!), id=4:"L4"
      # - Right sends id=4:"R4" (matches L4)
      l_ch2 = Channel(Querious::StreamMessage).new(8)
      r_ch2 = Channel(Querious::StreamMessage).new(8)

      l_ch2.send(Querious::Columnar::RecordBatch.new(left_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 4_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["L1-new", "L4"], pool: pool),
      ] of Querious::Columnar::ColumnArray))
      l_ch2.send(Querious::EndOfStream.new)

      r_ch2.send(Querious::Columnar::RecordBatch.new(right_schema, [
        Querious::Columnar::Int64Array.from_values([2_i64, 3_i64, 4_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["R2", "R3", "R4"], pool: pool),
      ] of Querious::Columnar::ColumnArray))
      r_ch2.send(Querious::EndOfStream.new)

      l_src2 = Querious::Physical::ChannelSourceExec.new(left_schema, l_ch2)
      r_src2 = Querious::Physical::ChannelSourceExec.new(right_schema, r_ch2)
      shj2 = Querious::Physical::SymmetricHashJoinExec.new(
        l_src2, r_src2, [0], [0], out_schema,
        state_store: store,
        operator_id: "orders_users_shj"
      )
      shj2.restore_from_checkpoint(1_u64, pool).should be_true
      shj2.restore_from_checkpoint(99_u64, pool).should be_false

      # Re-point to epoch 1 (restore_from_checkpoint(99) did not overwrite valid restore_epoch)
      phase2_matches = [] of {Int64, String, String}
      ctx2 = Querious::TaskContext.new(env)
      shj2.execute(0, ctx2).each_batch do |b|
        ids = b["l_id"].as(Querious::Columnar::Int64Array)
        lv = b["l_val"].as(Querious::Columnar::Utf8ViewArray)
        rv = b["r_val"].as(Querious::Columnar::Utf8ViewArray)
        b.row_count.times { |i| phase2_matches << {ids[i].not_nil!, lv[i].not_nil!, rv[i].not_nil!} }
        b.release
      end

      phase2_matches.sort_by! { |m| {m[0], m[1], m[2]} }
      phase2_matches.should eq([
        {1_i64, "L1-new", "R1"},
        {2_i64, "L2", "R2"},
        {4_i64, "L4", "R4"},
      ])

      # Phase 2B: Auto-restore via `TaskContext(restore_epoch: 1_u64)`
      l_ch3 = Channel(Querious::StreamMessage).new(4)
      r_ch3 = Channel(Querious::StreamMessage).new(4)
      l_ch3.send(Querious::EndOfStream.new)
      r_ch3.send(Querious::Columnar::RecordBatch.new(right_schema, [
        Querious::Columnar::Int64Array.from_values([2_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["R2-auto"], pool: pool),
      ] of Querious::Columnar::ColumnArray))
      r_ch3.send(Querious::EndOfStream.new)

      shj3 = Querious::Physical::SymmetricHashJoinExec.new(
        Querious::Physical::ChannelSourceExec.new(left_schema, l_ch3),
        Querious::Physical::ChannelSourceExec.new(right_schema, r_ch3),
        [0], [0], out_schema,
        operator_id: "orders_users_shj"
      )
      ctx3 = Querious::TaskContext.new(env, state_store: store, restore_epoch: 1_u64)
      auto_matches = [] of {Int64, String, String}
      shj3.execute(0, ctx3).each_batch do |b|
        ids = b["l_id"].as(Querious::Columnar::Int64Array)
        lv = b["l_val"].as(Querious::Columnar::Utf8ViewArray)
        rv = b["r_val"].as(Querious::Columnar::Utf8ViewArray)
        b.row_count.times { |i| auto_matches << {ids[i].not_nil!, lv[i].not_nil!, rv[i].not_nil!} }
        b.release
      end
      auto_matches.should eq([{2_i64, "L2", "R2-auto"}])
    end
  end

  it "persists watermarks to FileStateStore and evicts restored expired batches after watermark advances" do
    tmp_dir = File.join(Dir.tempdir, "querious-shj-ckpt-#{Process.pid}-#{Random.rand(100_000)}")
    begin
      with_checked_pool do |pool|
        store = Querious::FileStateStore.new(tmp_dir)
        env = Querious::RuntimeEnv.new(memory_pool: pool, state_store: store)

        clicks_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("click_ts", Querious::Columnar::DataType.timestamp, nullable: false),
          Querious::Columnar::Field.new("ad_id", Querious::Columnar::DataType.int64, nullable: false),
        ])
        imps_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("imp_ts", Querious::Columnar::DataType.timestamp, nullable: false),
          Querious::Columnar::Field.new("ad_id", Querious::Columnar::DataType.int64, nullable: false),
          Querious::Columnar::Field.new("camp", Querious::Columnar::DataType.utf8_view, nullable: false),
        ])
        join_schema = Querious::Columnar::Schema.new(clicks_schema.fields + imps_schema.fields)
        # imp_ts <= click_ts <= imp_ts + 10
        interval = Querious::IntervalBound.new("click_ts", "imp_ts", 0_i64, 10_i64)

        # Phase 1: buffer click(ts=55, ad=2) and imp(ts=10, ad=1), advance both watermarks to 40, checkpoint epoch 1
        c_ch1 = Channel(Querious::StreamMessage).new(8)
        i_ch1 = Channel(Querious::StreamMessage).new(8)

        c_ch1.send(Querious::Columnar::RecordBatch.new(clicks_schema, [
          Querious::Columnar::Int64Array.from_values([15_i64, 55_i64], pool: pool, data_type: Querious::Columnar::DataType.timestamp),
          Querious::Columnar::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        ] of Querious::Columnar::ColumnArray))
        c_ch1.send(Querious::Watermark.new(40_i64))
        c_ch1.send(Querious::CheckpointBarrier.new(1_u64))
        c_ch1.send(Querious::EndOfStream.new)

        i_ch1.send(Querious::Columnar::RecordBatch.new(imps_schema, [
          Querious::Columnar::Int64Array.from_values([10_i64], pool: pool, data_type: Querious::Columnar::DataType.timestamp),
          Querious::Columnar::Int64Array.from_values([1_i64], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(["camp-1"], pool: pool),
        ] of Querious::Columnar::ColumnArray))
        i_ch1.send(Querious::Watermark.new(40_i64))
        i_ch1.send(Querious::CheckpointBarrier.new(1_u64))
        i_ch1.send(Querious::EndOfStream.new)

        shj1 = Querious::Physical::SymmetricHashJoinExec.new(
          Querious::Physical::ChannelSourceExec.new(clicks_schema, c_ch1),
          Querious::Physical::ChannelSourceExec.new(imps_schema, i_ch1),
          [1], [1], join_schema,
          interval: interval,
          state_store: store,
          operator_id: "ad_join"
        )
        p1_rows = 0
        shj1.execute(0, Querious::TaskContext.new(env)).each_batch do |b|
          p1_rows += b.row_count
          b.release
        end
        p1_rows.should eq(1) # ad_id=1 matched
        store.commit_epoch(1_u64)

        # Phase 2: Restore from FileStateStore epoch 1!
        # Step A: Advance right watermark to 100 BEFORE sending late imp(ts=50, ad=2).
        #   Right watermark 100 => cutoff_left = 100 + 0 = 100 > 55 => restored left batch (max_ts=55) MUST be evicted!
        #   So late imp(ts=50, ad=2) arrives after eviction and must NOT match click(ts=55, ad=2).
        # Step B: Send fresh in-window click(ts=115, ad=9) + imp(ts=110, ad=9) => MUST match!
        # Step C: Also send stale Watermark(30) => must NOT regress emitted watermark below restored 40!
        c_ch2 = Channel(Querious::StreamMessage).new(8)
        i_ch2 = Channel(Querious::StreamMessage).new(8)

        # Synchronize so right sends Watermark(100) before sending late imp(ts=50, ad=2),
        # and left sends stale Watermark(30) + Watermark(100) + fresh click(115, ad=9).
        i_ch2.send(Querious::Watermark.new(100_i64))
        i_ch2.send(Querious::Columnar::RecordBatch.new(imps_schema, [
          Querious::Columnar::Int64Array.from_values([50_i64, 110_i64], pool: pool, data_type: Querious::Columnar::DataType.timestamp),
          Querious::Columnar::Int64Array.from_values([2_i64, 9_i64], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(["camp-2-late", "camp-9"], pool: pool),
        ] of Querious::Columnar::ColumnArray))
        i_ch2.send(Querious::EndOfStream.new)

        c_ch2.send(Querious::Watermark.new(30_i64))
        c_ch2.send(Querious::Watermark.new(100_i64))
        c_ch2.send(Querious::Columnar::RecordBatch.new(clicks_schema, [
          Querious::Columnar::Int64Array.from_values([115_i64], pool: pool, data_type: Querious::Columnar::DataType.timestamp),
          Querious::Columnar::Int64Array.from_values([9_i64], pool: pool),
        ] of Querious::Columnar::ColumnArray))
        c_ch2.send(Querious::EndOfStream.new)

        shj2 = Querious::Physical::SymmetricHashJoinExec.new(
          Querious::Physical::ChannelSourceExec.new(clicks_schema, c_ch2),
          Querious::Physical::ChannelSourceExec.new(imps_schema, i_ch2),
          [1], [1], join_schema,
          interval: interval,
          state_store: store,
          operator_id: "ad_join",
          restore_epoch: 1_u64
        )

        p2_matches = [] of {Int64, String}
        p2_wms = [] of Int64
        shj2.execute(0, Querious::TaskContext.new(env)).each_message do |msg|
          case msg
          when Querious::Columnar::RecordBatch
            aids = msg["ad_id"].as(Querious::Columnar::Int64Array)
            camps = msg["camp"].as(Querious::Columnar::Utf8ViewArray)
            msg.row_count.times { |i| p2_matches << {aids[i].not_nil!, camps[i].not_nil!} }
            msg.release
          when Querious::Watermark
            p2_wms << msg.timestamp
          end
        end

        # ad_id=2 was evicted by Watermark(100) before imp(50, ad=2) was processed; only ad_id=9 matches!
        p2_matches.should eq([{9_i64, "camp-9"}])
        # Watermark(30) was ignored because emitted_wm was restored to 40; only 100 was emitted!
        p2_wms.should eq([100_i64])
      end
    ensure
      FileUtils.rm_rf(tmp_dir) if Dir.exists?(tmp_dir)
    end
  end

  it "handles back-to-back barriers, EOS during alignment, and early cancellation with zero MemoryPool leaks" do
    with_checked_pool do |pool|
      store = Querious::MemoryStateStore.new
      env = Querious::RuntimeEnv.new(memory_pool: pool, state_store: store)

      # Case 1: Back-to-back barriers (epoch 1 and epoch 2) on left while right ends after epoch 1
      l_ch = Channel(Querious::StreamMessage).new(10)
      r_ch = Channel(Querious::StreamMessage).new(10)

      l_ch.send(Querious::Columnar::RecordBatch.new(left_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["A"], pool: pool),
      ] of Querious::Columnar::ColumnArray))
      l_ch.send(Querious::CheckpointBarrier.new(1_u64))
      l_ch.send(Querious::Columnar::RecordBatch.new(left_schema, [
        Querious::Columnar::Int64Array.from_values([2_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["B"], pool: pool),
      ] of Querious::Columnar::ColumnArray))
      l_ch.send(Querious::CheckpointBarrier.new(2_u64))
      l_ch.send(Querious::EndOfStream.new)

      r_ch.send(Querious::Columnar::RecordBatch.new(right_schema, [
        Querious::Columnar::Int64Array.from_values([1_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["X"], pool: pool),
      ] of Querious::Columnar::ColumnArray))
      r_ch.send(Querious::CheckpointBarrier.new(1_u64))
      r_ch.send(Querious::EndOfStream.new) # Ends without sending barrier 2 -> unblocks barrier 2 cleanly

      shj = Querious::Physical::SymmetricHashJoinExec.new(
        Querious::Physical::ChannelSourceExec.new(left_schema, l_ch),
        Querious::Physical::ChannelSourceExec.new(right_schema, r_ch),
        [0], [0], out_schema,
        state_store: store,
        operator_id: "multi_ep"
      )

      barriers = [] of UInt64
      shj.execute(0, Querious::TaskContext.new(env)).each_message do |msg|
        case msg
        when Querious::Columnar::RecordBatch
          msg.release
        when Querious::CheckpointBarrier
          barriers << msg.epoch
        end
      end

      barriers.should eq([1_u64, 2_u64])
      store.get(1_u64, "multi_ep/checkpoint/1", 0).should_not be_nil
      store.get(2_u64, "multi_ep/checkpoint/2", 0).should_not be_nil

      # Case 2: Early close while buffered post-barrier batches exist -> zero leaks!
      l_ch2 = Channel(Querious::StreamMessage).new(8)
      r_ch2 = Channel(Querious::StreamMessage).new(8)
      l_ch2.send(Querious::CheckpointBarrier.new(1_u64))
      l_ch2.send(Querious::Columnar::RecordBatch.new(left_schema, [
        Querious::Columnar::Int64Array.from_values([10_i64, 20_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["buf1", "buf2"], pool: pool),
      ] of Querious::Columnar::ColumnArray))
      l_ch2.send(Querious::EndOfStream.new)
      r_ch2.send(Querious::Columnar::RecordBatch.new(right_schema, [
        Querious::Columnar::Int64Array.from_values([10_i64], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["r10"], pool: pool),
      ] of Querious::Columnar::ColumnArray))
      r_ch2.send(Querious::EndOfStream.new)

      shj_early = Querious::Physical::SymmetricHashJoinExec.new(
        Querious::Physical::ChannelSourceExec.new(left_schema, l_ch2),
        Querious::Physical::ChannelSourceExec.new(right_schema, r_ch2),
        [0], [0], out_schema,
        state_store: store,
        operator_id: "early_close"
      )
      stream = shj_early.execute(0, Querious::TaskContext.new(env))
      stream.close
      # Wait deterministically for background pump fibers to drain & release on closed mux
      deadline = Time.instant + 1.second
      while pool.used_bytes > 0 && Time.instant < deadline
        sleep 2.milliseconds
      end
    end
  end
end
