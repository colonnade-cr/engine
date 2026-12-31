require "../spec_helper"

include QueryFlow::DSL

private def make_events_batch(
  schema : Arrow::Schema,
  pool : Arrow::MemoryPool,
  timestamps : Array(Int64),
  regions : Array(String),
  prices : Array(Float64),
  qtys : Array(Int64),
) : Arrow::RecordBatch
  ts_col = Arrow::Int64Array.from_values(timestamps, pool: pool, data_type: Arrow::DataType.timestamp)
  reg_col = Arrow::Utf8ViewArray.from_values(regions, pool: pool)
  price_col = Arrow::Float64Array.from_values(prices, pool: pool)
  qty_col = Arrow::Int64Array.from_values(qtys, pool: pool)
  Arrow::RecordBatch.new(schema, [ts_col, reg_col, price_col, qty_col] of Arrow::ColumnArray)
end

describe "QueryFlow Streaming Execution Engine" do
  events_schema = Arrow::Schema.new([
    Arrow::Field.new("ts", Arrow::DataType.timestamp, nullable: false),
    Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
    Arrow::Field.new("price", Arrow::DataType.float64, nullable: false),
    Arrow::Field.new("qty", Arrow::DataType.int64, nullable: false),
  ])

  it "executes a bounded Session pipeline with optimization, coercion, and zero memory leaks" do
    with_checked_pool do |pool|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))

      b1 = make_events_batch(events_schema, pool, [100_i64, 200_i64, 300_i64], ["east", "west", "east"], [10.0, 50.0, 20.0], [2_i64, 1_i64, 3_i64])
      b2 = make_events_batch(events_schema, pool, [400_i64, 500_i64], ["east", "north"], [30.0, 40.0], [4_i64, 5_i64])
      tbl = session.register_batches("events", events_schema, [b1, b2])

      # Note: `price * qty` automatically coerces Int64 qty -> Float64!
      query = session.table("events")
        .filter(col("region").eq("east"))
        .project(col("region"), (col("price") * col("qty")).alias("revenue"))
        .limit(fetch: 2, skip: 1)

      batches = session.collect(query)
      revenues = [] of Float64
      batches.each do |b|
        revenues.concat(b["revenue"].as(Arrow::Float64Array).to_a.compact)
        b.release
      end

      # Matching east rows: 10*2=20.0, 20*3=60.0, 30*4=120.0; skip=1, fetch=2 => [60.0, 120.0]
      revenues.should eq([60.0, 120.0])
      tbl.release
    end
  end

  it "streams live batches, monotonic Watermarks, and CheckpointBarriers from an unbounded ChannelTable" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("streaming-spec", maximum: 2)
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

      ch = Channel(QueryFlow::StreamMessage).new(4)
      session.register_stream("live_events", events_schema, ch)

      # Producer fiber feeds 3 live batches + a CheckpointBarrier + EndOfStream
      ctx.spawn do
        # Batch 1: max ts = 1000, lateness = 200 -> Watermark(800); contains 1 matching "east" row
        ch.send(make_events_batch(events_schema, pool, [900_i64, 1000_i64], ["east", "west"], [10.0, 20.0], [2_i64, 1_i64]))
        # Batch 2: max ts = 1500, lateness = 200 -> Watermark(1300); NO matching "east" rows,
        # yet Watermark(1300) MUST still advance because Filter stays above WatermarkAssign!
        ch.send(make_events_batch(events_schema, pool, [1500_i64], ["west"], [99.0], [1_i64]))
        ch.send(QueryFlow::CheckpointBarrier.new(1_u64))
        # Batch 3: out-of-order max ts = 1200 -> watermark does NOT regress; 1 matching "east" row
        ch.send(make_events_batch(events_schema, pool, [1200_i64], ["east"], [5.0], [4_i64]))
        ch.send(QueryFlow::EndOfStream.new)
      end

      query = session.table("live_events")
        .with_watermark("ts", 200.nanoseconds)
        .filter(col("region").eq("east"))
        .project(col("ts"), (col("price") * col("qty")).alias("rev"))

      seen_watermarks = [] of Int64
      seen_barriers = [] of UInt64
      seen_revs = [] of Float64

      stream = session.execute_stream(query)
      stream.each_message do |msg|
        case msg
        when Arrow::RecordBatch
          seen_revs.concat(msg["rev"].as(Arrow::Float64Array).to_a.compact)
          msg.release
        when QueryFlow::Watermark
          seen_watermarks << msg.timestamp
        when QueryFlow::CheckpointBarrier
          seen_barriers << msg.epoch
        end
      end

      seen_revs.should eq([20.0, 20.0])
      seen_watermarks.should eq([800_i64, 1300_i64])
      seen_barriers.should eq([1_u64])
    end
  end

  it "cancels an unbounded producer cleanly on Limit without deadlocking or leaking buffers" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("cancel-spec", maximum: 2)
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool, execution_context: ctx))

      ch = Channel(QueryFlow::StreamMessage).new(2)
      session.register_stream("infinite_events", events_schema, ch)

      producer_exited = Channel(Bool).new(1)
      ctx.spawn do
        i = 0_i64
        loop do
          batch = make_events_batch(events_schema, pool, [i, i + 1], ["east", "east"], [1.0, 2.0], [1_i64, 1_i64])
          begin
            ch.send(batch)
          rescue Channel::ClosedError
            batch.release
            break
          end
          i += 2
        end
        producer_exited.send(true)
      end

      query = session.table("infinite_events").limit(fetch: 5)
      batches = session.collect(query)
      total_rows = batches.sum(&.row_count)
      batches.each(&.release)

      total_rows.should eq(5)
      # Wait for background producer to notice closure and release its in-flight batch
      producer_exited.receive.should be_true
    end
  end

  it "safely avoids evaluating division on rows already excluded by a SelectionVector" do
    with_checked_pool do |pool|
      div_schema = Arrow::Schema.new([
        Arrow::Field.new("x", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("y", Arrow::DataType.int64, nullable: false),
      ])

      xs = Arrow::Int64Array.from_values([0_i64, 2_i64, 5_i64, 0_i64, 10_i64], pool: pool)
      ys = Arrow::Int64Array.from_values([100_i64, 100_i64, 100_i64, 100_i64, 100_i64], pool: pool)
      batch = Arrow::RecordBatch.new(div_schema, [xs, ys] of Arrow::ColumnArray)

      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      tbl = session.register_batches("nums", div_schema, [batch])

      # First filter creates a SelectionVector (60% selectivity -> stays lazy, not compacted);
      # second filter divides `y / x` and MUST NOT see the excluded `x == 0` rows!
      src = QueryFlow::Physical::MemorySourceExec.new(div_schema, [batch])
      f1 = QueryFlow::Physical::FilterExec.new(src, QueryFlow::PhysicalExprCompiler.compile(col("x").neq(0_i64), div_schema))
      f2 = QueryFlow::Physical::FilterExec.new(f1, QueryFlow::PhysicalExprCompiler.compile((col("y") / col("x")) >= 20_i64, div_schema))

      task_ctx = QueryFlow::TaskContext.new(session.runtime_env)
      out_batches = f2.execute(0, task_ctx).collect_batches
      results = [] of Int64
      out_batches.each do |b|
        compacted = Arrow::Kernels.compact(b, pool)
        results.concat(compacted["x"].as(Arrow::Int64Array).to_a.compact)
        compacted.release
        b.release
      end

      # 100/2=50 (>=20), 100/5=20 (>=20), 100/10=10 (<20)
      results.should eq([2_i64, 5_i64])
      tbl.release
    end
  end

  it "coalesces small batches and flushes before Watermarks and on max_latency timeout" do
    with_checked_pool do |pool|
      ctx = Fiber::ExecutionContext::Parallel.new("coalesce-spec", maximum: 2)
      env = QueryFlow::RuntimeEnv.new(memory_pool: pool, execution_context: ctx)

      ch = Channel(QueryFlow::StreamMessage).new(8)
      src = QueryFlow::Physical::ChannelSourceExec.new(events_schema, ch)
      coalesce = QueryFlow::Physical::CoalesceBatchesExec.new(src, target_batch_size: 100, max_latency: 15.milliseconds)

      ctx.spawn do
        # Two tiny batches -> should coalesce into 1 batch of 3 rows and flush BEFORE Watermark(500)
        ch.send(make_events_batch(events_schema, pool, [100_i64, 200_i64], ["east", "east"], [1.0, 2.0], [1_i64, 1_i64]))
        ch.send(make_events_batch(events_schema, pool, [300_i64], ["east"], [3.0], [1_i64]))
        ch.send(QueryFlow::Watermark.new(500_i64))
        # One tiny batch followed by idle pause -> flushed by max_latency timer!
        ch.send(make_events_batch(events_schema, pool, [600_i64], ["west"], [4.0], [1_i64]))
        sleep 40.milliseconds
        ch.send(QueryFlow::EndOfStream.new)
      end

      order = [] of String
      stream = coalesce.execute(0, QueryFlow::TaskContext.new(env))
      stream.each_message do |msg|
        case msg
        when Arrow::RecordBatch
          order << "batch(#{msg.row_count})"
          msg.release
        when QueryFlow::Watermark
          order << "wm(#{msg.timestamp})"
        end
      end

      order.should eq(["batch(3)", "wm(500)", "batch(1)"])
    end
  end

  it "propagates producer exceptions cleanly through ChannelBatchStream without leaking" do
    with_checked_pool do |pool|
      env = QueryFlow::RuntimeEnv.new(memory_pool: pool)
      task_ctx = QueryFlow::TaskContext.new(env)

      stream = QueryFlow::ChannelBatchStream.spawn(events_schema, task_ctx) do |sender|
        b = make_events_batch(events_schema, pool, [1_i64], ["east"], [1.0], [1_i64])
        sender.send(b)
        raise QueryFlow::Error.new("upstream boom")
      end

      expect_raises(QueryFlow::Error, "upstream boom") do
        stream.each_batch(&.release)
      end
    end
  end
end
