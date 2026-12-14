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
end
