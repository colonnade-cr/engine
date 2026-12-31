require "../spec_helper"

private alias Cell = String?

private def with_prices(partitions : Int32 = 1, &)
  with_checked_pool do |pool|
    session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: partitions))
    schema = Arrow::Schema.new([
      Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
      Arrow::Field.new("price", Arrow::DataType.decimal128(15, 2), nullable: true),
      Arrow::Field.new("qty", Arrow::DataType.decimal128(10, 0), nullable: true),
    ])
    batches = [
      { {1_i64, 1000_i128, 3_i128}, {1_i64, 2000_i128, 7_i128}, {2_i64, nil, 1_i128} },
      { {2_i64, -550_i128, 2_i128}, {1_i64, 3001_i128, nil}, {3_i64, nil, nil} },
    ].map do |rows|
      Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values(rows.map(&.[0]).to_a, pool: pool),
        Arrow::Decimal128Array.from_nullable(rows.map(&.[1]).to_a, 15, 2, pool: pool),
        Arrow::Decimal128Array.from_nullable(rows.map(&.[2]).to_a, 10, 0, pool: pool),
      ] of Arrow::ColumnArray)
    end
    session.register_batches("sales", schema, batches.to_a)
    begin
      yield session
    ensure
      session.deregister_table("sales", release_memory: true)
    end
  end
end

# Runs `sql`, checks every column has its declared type, and returns cells as text.
private def query(session, sql : String) : Array(Array(Cell))
  plan = session.sql(sql)
  types = plan.schema.fields.map(&.data_type)
  rows = [] of Array(Cell)
  batches = session.collect(plan)
  begin
    batches.each do |batch|
      batch.columns.map(&.data_type).should eq(types)
      sel = batch.selection
      batch.row_count.times do |r|
        phys = sel ? sel[r].to_i32 : r
        rows << batch.columns.map do |c|
          next nil if c.null?(phys)
          case c
          when Arrow::Decimal128Array then c.format_value(phys)
          when Arrow::Float64Array    then c.raw_value(phys).round(6).to_s
          when Arrow::Int64Array      then c.raw_value(phys).to_s
          else                             raise "unexpected #{c.class}"
          end.as(Cell)
        end
      end
    end
  ensure
    batches.each(&.release)
  end
  rows
end

describe "SQL over DECIMAL columns" do
  it "declares the same type for sums and differences as it computes" do
    with_prices do |session|
      query(session, "SELECT price + price AS a, price - qty AS b, price + 1 AS c, -price AS d FROM sales WHERE k = 1 AND qty = 3")
        .should eq([["20.00", "7.00", "11.00", "-10.00"]])
      session.sql("SELECT price + price AS a FROM sales").schema[0].data_type.should eq(Arrow::DataType.decimal128(16, 2))
    end
  end

  it "keeps 4 more fractional digits when dividing" do
    with_prices do |session|
      query(session, "SELECT price / qty AS a, price / price AS b, price / 3 AS c, 1 / qty AS d FROM sales WHERE k = 1 AND qty = 3")
        .should eq([["3.333333", "1.000000", "3.333333", "0.3333"]])
      query(session, "SELECT SUM(price) / SUM(qty) AS a FROM sales WHERE k = 1").should eq([["6.001000"]])
      expect_raises(Exception, /division by zero/) { query(session, "SELECT price / (qty - qty) AS a FROM sales WHERE qty = 3") }
    end
  end

  {1, 4}.each do |partitions|
    it "aggregates with #{partitions} partition(s)" do
      with_prices(partitions) do |session|
        query(session, "SELECT k, SUM(price) AS s, AVG(price) AS a, MIN(price) AS lo, MAX(price) AS hi, COUNT(price) AS n FROM sales GROUP BY k ORDER BY k")
          .should eq([
            ["1", "60.01", "20.003333", "10.00", "30.01", "3"],
            ["2", "-5.50", "-5.5", "-5.50", "-5.50", "1"],
            ["3", nil, nil, nil, nil, "0"],
          ])
        query(session, "SELECT AVG(DISTINCT qty) AS a, STDDEV_POP(qty) AS b, VAR_POP(qty) AS c, MEDIAN(qty) AS d, CORR(qty, qty) AS e, COVAR_POP(qty, price) AS f FROM sales WHERE qty <> 1")
          .should eq([["4.0", "2.160247", "4.666667", "3.0", "1.0", "20.333333"]])
      end
    end
  end

  it "evaluates window functions exactly" do
    with_prices do |session|
      query(session, <<-SQL).should eq([
        SELECT price, SUM(price) OVER (ORDER BY price) AS running, SUM(price) OVER () AS total,
               AVG(price) OVER () AS mean,
               MIN(price) OVER (ORDER BY price ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS lo,
               MAX(price) OVER (PARTITION BY k) AS hi,
               SUM(price) OVER (ORDER BY price ROWS BETWEEN 1 PRECEDING AND 1 PRECEDING) AS prev
        FROM sales WHERE price IS NOT NULL ORDER BY price
        SQL
        ["-5.50", "-5.50", "54.51", "13.6275", "-5.50", "-5.50", nil],
        ["10.00", "4.50", "54.51", "13.6275", "-5.50", "30.01", "-5.50"],
        ["20.00", "24.50", "54.51", "13.6275", "10.00", "30.01", "10.00"],
        ["30.01", "54.51", "54.51", "13.6275", "20.00", "30.01", "20.00"],
      ])
    end
  end
end
