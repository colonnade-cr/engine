require "../spec_helper"
require "file_utils"

describe "Querious Durability (StateStore & BarrierAligner) and Disk Spilling" do
  it "persists, commits, recovers, and prunes checkpoints in MemoryStateStore and FileStateStore" do
    # 1. MemoryStateStore
    mem = Querious::MemoryStateStore.new
    mem.put(1_u64, "agg_1", 0, "state-v1".to_slice)
    mem.commit_epoch(1_u64)
    mem.put(2_u64, "agg_1", 0, "state-v2".to_slice)
    mem.commit_epoch(2_u64)

    mem.latest_epoch.should eq(2_u64)
    String.new(mem.get(2_u64, "agg_1", 0).not_nil!).should eq("state-v2")
    mem.prune_before(2_u64)
    mem.get(1_u64, "agg_1", 0).should be_nil

    # 2. FileStateStore (atomic rename commits)
    tmp_dir = File.join(Dir.tempdir, "querious-chk-spec-#{Process.pid}-#{Random.rand(100_000)}")
    begin
      fs = Querious::FileStateStore.new(tmp_dir)
      fs.put(1_u64, "hash_agg", 0, "epoch1-bytes".to_slice)
      fs.latest_epoch.should be_nil # uncommitted yet
      fs.commit_epoch(1_u64)
      fs.latest_epoch.should eq(1_u64)

      fs.put(2_u64, "hash_agg", 0, "epoch2-bytes".to_slice)
      fs.commit_epoch(2_u64)
      fs.latest_epoch.should eq(2_u64)
      String.new(fs.get(2_u64, "hash_agg", 0).not_nil!).should eq("epoch2-bytes")

      fs.prune_before(2_u64)
      fs.get(1_u64, "hash_agg", 0).should be_nil
    ensure
      FileUtils.rm_rf(tmp_dir) if Dir.exists?(tmp_dir)
    end
  end

  it "aligns Chandy-Lamport CheckpointBarriers across channels in BarrierAligner without leaking" do
    with_checked_pool do |pool|
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("v", Querious::Columnar::DataType.int64, nullable: false),
      ])
      make_b = ->(val : Int64) do
        Querious::Columnar::RecordBatch.new(schema, [
          Querious::Columnar::Int64Array.from_values([val], pool: pool),
        ] of Querious::Columnar::ColumnArray)
      end

      aligner = Querious::BarrierAligner.new(2)
      emitted = [] of String

      record = ->(m : Querious::StreamMessage) do
        case m
        when Querious::Columnar::RecordBatch
          emitted << "batch(#{m["v"].as(Querious::Columnar::Int64Array)[0]})"
          m.release
        when Querious::CheckpointBarrier
          emitted << "barrier(#{m.epoch})"
        end
      end

      # Channel 0 sends pre-barrier batch(1), then barrier(1), then post-barrier batch(2) (MUST buffer!)
      aligner.process(0, make_b.call(1_i64)) { |m| record.call(m) }
      aligner.process(0, Querious::CheckpointBarrier.new(1_u64)) { |m| record.call(m) }
      aligner.blocked?(0).should be_true
      aligner.process(0, make_b.call(2_i64)) { |m| record.call(m) }
      emitted.should eq(["batch(1)"]) # batch(2) buffered until channel 1 reaches barrier(1)!

      # Channel 1 sends pre-barrier batch(10), then barrier(1) -> barrier aligns, then batch(2) replays!
      aligner.process(1, make_b.call(10_i64)) { |m| record.call(m) }
      aligner.process(1, Querious::CheckpointBarrier.new(1_u64)) { |m| record.call(m) }

      emitted.should eq(["batch(1)", "batch(10)", "barrier(1)", "batch(2)"])
      aligner.release
    end
  end

  it "spills and merges sorted runs via ExternalSortExec on Fiber::ExecutionContext::Isolated with zero leaks" do
    with_checked_pool do |pool|
      disk = Querious::DiskManager.new
      begin
        schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("k", Querious::Columnar::DataType.int64, nullable: true),
          Querious::Columnar::Field.new("label", Querious::Columnar::DataType.utf8_view, nullable: true),
        ])

        # 5 unsorted batches -> tiny 256-byte budget forces multiple disk spills!
        batches = [
          Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Int64Array.from_nullable([50_i64, 10_i64, nil, 30_i64], pool: pool),
            Querious::Columnar::Utf8ViewArray.from_nullable(["fifty", "ten", "null-a", "thirty-long-string-payload"], pool: pool),
          ] of Querious::Columnar::ColumnArray),
          Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Int64Array.from_nullable([20_i64, 40_i64, 5_i64, 60_i64], pool: pool),
            Querious::Columnar::Utf8ViewArray.from_nullable(["twenty", "forty", "five", "sixty"], pool: pool),
          ] of Querious::Columnar::ColumnArray),
          Querious::Columnar::RecordBatch.new(schema, [
            Querious::Columnar::Int64Array.from_nullable([15_i64, 25_i64, 35_i64, nil], pool: pool),
            Querious::Columnar::Utf8ViewArray.from_nullable(["fifteen", "twentyfive", "thirtyfive", "null-b"], pool: pool),
          ] of Querious::Columnar::ColumnArray),
        ]

        src = Querious::Physical::MemorySourceExec.new(schema, batches)
        k_col = Querious::PhysicalColumn.new("k", 0, Querious::Columnar::DataType.int64, true)
        ext_sort = Querious::Physical::ExternalSortExec.new(
          src,
          [Querious::Physical::PhysicalSortExpr.new(k_col, asc: false, nulls_first: true)],
          disk_manager: disk,
          memory_budget_bytes: 64_i64,
          output_batch_size: 4
        )

        ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))
        out_keys = [] of Int64?
        out_labels = [] of String?

        ext_sort.execute(0, ctx).each_batch do |b|
          out_keys.concat(b["k"].as(Querious::Columnar::Int64Array).to_a)
          out_labels.concat(b["label"].as(Querious::Columnar::Utf8ViewArray).to_a)
          b.release
        end

        # Verify actual disk spilling occurred AND all spill files were cleaned up!
        disk.spill_files_created.should be >= 2_i64
        disk.spilled_bytes.should be > 0_i64
        disk.active_spill_files.should eq(0_i64)

        out_keys.should eq([nil, nil, 60_i64, 50_i64, 40_i64, 35_i64, 30_i64, 25_i64, 20_i64, 15_i64, 10_i64, 5_i64])
        out_labels[2].should eq("sixty")
        out_labels[6].should eq("thirty-long-string-payload")
        out_labels[11].should eq("five")

        batches.each(&.release)
      ensure
        disk.cleanup
      end
    end
  end
end
