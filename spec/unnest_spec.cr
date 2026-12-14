require "./spec_helper"

include Querious
include Querious::Columnar

describe Physical::UnnestExec do
  it "explodes ListArray rows while repeating sibling columns with zero leaks" do
    with_checked_pool do |pool|
      schema = Schema.new([
        Field.new("id", DataType.int64, nullable: false),
        Field.new("tags", DataType.list(DataType.utf8_view), nullable: true),
        Field.new("score", DataType.float64, nullable: false),
      ])

      ids = Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64], pool: pool)
      tags = ListArray.from_utf8_lists(
        [
          ["crystal", "columnar"],
          [] of String,
          nil,
          ["streaming", "sql", "analytics_engine_long_tag"],
        ],
        pool: pool
      )
      scores = Float64Array.from_values([10.5, 20.0, 30.0, 40.25], pool: pool)

      batch = RecordBatch.new(schema, [ids.as(ColumnArray), tags.as(ColumnArray), scores.as(ColumnArray)])
      begin
        src = Physical::MemorySourceExec.new(schema, [batch])
        unnest = Physical::UnnestExec.new(src, 1, "tag")
        unnest.schema.column_names.should eq(["id", "tag", "score"])
        unnest.schema[1].data_type.should eq(DataType.utf8_view)

        env = RuntimeEnv.new(memory_pool: pool)
        ctx = TaskContext.new(env)
        out_batches = unnest.execute(0, ctx).collect_batches
        begin
          out_batches.size.should eq(1)
          out = out_batches[0]
          out.row_count.should eq(5)
          out["id"].as(Int64Array).to_a.should eq([1_i64, 1_i64, 4_i64, 4_i64, 4_i64])
          out["tag"].as(Utf8ViewArray).to_a.should eq([
            "crystal",
            "columnar",
            "streaming",
            "sql",
            "analytics_engine_long_tag",
          ])
          out["score"].as(Float64Array).to_a.should eq([10.5, 10.5, 40.25, 40.25, 40.25])
        ensure
          out_batches.each(&.release)
        end
      ensure
        batch.release
      end
    end
  end
end
