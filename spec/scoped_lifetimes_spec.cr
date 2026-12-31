require "./spec_helper"

describe "QueryFlow scoped Session and DataFrame lifetimes" do
  it "owns registered tables in Session.open and streams auto-releasing batches" do
    pool = Arrow::MemoryPool.new
    env = QueryFlow::RuntimeEnv.new(memory_pool: pool)

    total_rows = QueryFlow::Session.open(runtime_env: env) do |session|
      session.register("sales",
        region: ["east", "west", "east", "north"],
        amount: [10.0, 25.0, 15.0, 40.0],
      )

      sql_rows = 0
      session.each_batch("SELECT region, SUM(amount) AS total FROM sales GROUP BY region") do |batch|
        sql_rows += batch.row_count
      end
      sql_rows.should eq(3)

      cursor_rows = session.with_batches("SELECT * FROM sales") do |cursor|
        cursor.sum(&.row_count)
      end
      cursor_rows.should eq(4)

      collected_rows = session.collect("SELECT * FROM sales WHERE amount >= 25.0") do |batches|
        batches.sum(&.row_count)
      end
      collected_rows.should eq(2)

      df = session.dataframe("sales").filter(QueryFlow.col("amount") > 10.0)
      df.count.should eq(3_i64)

      df_rows = 0
      df.each_batch { |b| df_rows += b.row_count }
      df_rows.should eq(3)

      df.collect { |batches| batches.sum(&.row_count) }.should eq(3)

      sql_rows + cursor_rows
    end

    total_rows.should eq(7)
    pool.used_bytes.should eq(0)
    pool.cached_bytes.should eq(0)
  end
end
