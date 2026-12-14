require "../spec_helper"

describe "Querious SQL Window Functions (OVER)" do
  it "evaluates ROW_NUMBER, RANK, DENSE_RANK, LAG, LEAD, running SUM/AVG, and partition COUNT" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.float64, nullable: false),
      ])

      # east: (ts=1, 10), (ts=2, 10), (ts=3, 30)
      # west: (ts=1, 50), (ts=2, 20)
      batch = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Utf8ViewArray.from_values(["east", "west", "east", "east", "west"], pool: pool),
        Querious::Columnar::Int64Array.from_values([1_i64, 1_i64, 2_i64, 3_i64, 2_i64], pool: pool),
        Querious::Columnar::Float64Array.from_values([10.0, 50.0, 10.0, 30.0, 20.0], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      tbl = session.register_batches("sales", schema, [batch])

      sql = <<-SQL
        SELECT
          region,
          ts,
          amount,
          ROW_NUMBER() OVER (PARTITION BY region ORDER BY ts ASC) AS rn,
          RANK() OVER (PARTITION BY region ORDER BY amount ASC) AS rnk,
          DENSE_RANK() OVER (PARTITION BY region ORDER BY amount ASC) AS drnk,
          LAG(amount, 1) OVER (PARTITION BY region ORDER BY ts ASC) AS prev_amt,
          LEAD(amount, 1) OVER (PARTITION BY region ORDER BY ts ASC) AS next_amt,
          SUM(amount) OVER (PARTITION BY region ORDER BY ts ASC) AS run_sum,
          AVG(amount) OVER (PARTITION BY region ORDER BY ts ASC) AS run_avg,
          COUNT(*) OVER (PARTITION BY region) AS part_cnt
        FROM sales
        ORDER BY region ASC, ts ASC
      SQL

      out = session.collect(session.sql(sql))
      b = out[0]

      b["region"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["east", "east", "east", "west", "west"])
      b["ts"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64, 1_i64, 2_i64])
      b["rn"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64, 1_i64, 2_i64])

      # east amounts [10, 10, 30] -> RANK=[1, 1, 3], DENSE_RANK=[1, 1, 2]
      # west amounts [50, 20] -> RANK=[2, 1], DENSE_RANK=[2, 1]
      b["rnk"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 1_i64, 3_i64, 2_i64, 1_i64])
      b["drnk"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 1_i64, 2_i64, 2_i64, 1_i64])

      b["prev_amt"].as(Querious::Columnar::Float64Array).to_a.should eq([nil, 10.0, 10.0, nil, 50.0])
      b["next_amt"].as(Querious::Columnar::Float64Array).to_a.should eq([10.0, 30.0, nil, 20.0, nil])
      b["run_sum"].as(Querious::Columnar::Float64Array).to_a.should eq([10.0, 20.0, 50.0, 50.0, 70.0])
      b["part_cnt"].as(Querious::Columnar::Int64Array).to_a.should eq([3_i64, 3_i64, 3_i64, 2_i64, 2_i64])

      avgs = b["run_avg"].as(Querious::Columnar::Float64Array).to_a
      avgs[0].not_nil!.should be_close(10.0, 1e-9)
      avgs[1].not_nil!.should be_close(10.0, 1e-9)
      avgs[2].not_nil!.should be_close(50.0 / 3.0, 1e-9)
      avgs[3].not_nil!.should be_close(50.0, 1e-9)
      avgs[4].not_nil!.should be_close(35.0, 1e-9)

      out.each(&.release)
      tbl.release
    end
  end
end
