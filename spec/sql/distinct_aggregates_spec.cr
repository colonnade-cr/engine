require "../spec_helper"

private def with_sales(partitions : Int32, values : Array({Int64?, String?, Int64?, Int128?}), &)
  with_checked_pool do |pool|
    session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: partitions))
    schema = Arrow::Schema.new([
      Arrow::Field.new("g", Arrow::DataType.int64, nullable: true),
      Arrow::Field.new("s", Arrow::DataType.utf8_view, nullable: true),
      Arrow::Field.new("n", Arrow::DataType.int64, nullable: true),
      Arrow::Field.new("d", Arrow::DataType.decimal128(12, 2), nullable: true),
    ])
    batches = values.each_slice(100).map do |rows|
      Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_nullable(rows.map(&.[0]), pool: pool),
        Arrow::Utf8ViewArray.from_nullable(rows.map(&.[1]), pool: pool),
        Arrow::Int64Array.from_nullable(rows.map(&.[2]), pool: pool),
        Arrow::Decimal128Array.from_nullable(rows.map(&.[3]), 12, 2, pool: pool),
      ] of Arrow::ColumnArray)
    end.to_a
    session.register_batches("sales", schema, batches)
    yield session
    session.deregister_table("sales", release_memory: true)
  end
end

private def cells(session, sql : String) : Array(Array(String?))
  plan = session.sql(sql)
  rows = [] of Array(String?)
  session.collect(plan).each do |raw|
    batch = Arrow::Kernels.compact(raw)
    raw.release
    batch.columns.map(&.data_type).should eq(plan.schema.fields.map(&.data_type))
    batch.row_count.times do |r|
      rows << batch.columns.map do |c|
        next if c.null?(r)
        case c
        when Arrow::Decimal128Array then c.format_value(r)
        when Arrow::Utf8ViewArray   then String.new(c.raw_bytes(r))
        when Arrow::Int64Array      then c.raw_value(r).to_s
        when Arrow::Float64Array    then c.raw_value(r).round(6).to_s
        else                             raise "unexpected #{c.class}"
        end.as(String?)
      end
    end
    batch.release
  end
  rows
end

private def random_sales : Array({Int64?, String?, Int64?, Int128?})
  rng = Random.new(5)
  Array.new(2000) do
    group = rng.rand(10) == 0 ? nil : rng.rand(4).to_i64
    missing = group == 3
    {group, missing || rng.rand(9) == 0 ? nil : "name-#{rng.rand(40)}", missing ? nil : rng.rand(50).to_i64, missing || rng.rand(9) == 0 ? nil : rng.rand(30).to_i128 * 25}
  end.map { |row| {row[0].as(Int64?), row[1].as(String?), row[2].as(Int64?), row[3].as(Int128?)} }
end

private def money(cents : Int128) : String
  Arrow::Decimal128Array.format_i128(cents, 2)
end

describe "aggregates over DISTINCT values" do
  [1, 4].each do |partitions|
    it "are exact for strings and decimals in groups with #{partitions} partitions" do
      sales = random_sales
      with_sales(partitions, sales) do |session|
        expected = sales.group_by(&.[0]).map do |group, rows|
          names = rows.compact_map(&.[1])
          numbers = rows.compact_map(&.[2])
          [group.try(&.to_s), names.uniq.size.to_s, names.min?, rows.size.to_s, names.size.to_s, numbers.empty? ? nil : numbers.sum.to_s] of String?
        end
        cells(session, "SELECT g, COUNT(DISTINCT s) AS a, MIN(s) AS b, COUNT(*) AS c, COUNT(s) AS d, SUM(n) AS e FROM sales GROUP BY g")
          .to_set.should eq(expected.to_set)

        expected = sales.group_by(&.[0]).map do |group, rows|
          prices = rows.compact_map(&.[3]).uniq
          [group.try(&.to_s), prices.size.to_s, prices.empty? ? nil : money(prices.sum)] of String?
        end
        cells(session, "SELECT g, COUNT(DISTINCT d) AS a, SUM(DISTINCT d) AS b FROM sales GROUP BY g").to_set.should eq(expected.to_set)
      end
    end

    it "are exact without groups with #{partitions} partitions" do
      sales = random_sales
      with_sales(partitions, sales) do |session|
        names = sales.compact_map(&.[1])
        prices = sales.compact_map(&.[3]).uniq
        average = (prices.sum.to_f64 / prices.size / 100).round(6)
        cells(session, "SELECT COUNT(DISTINCT s) AS a, MAX(s) AS b FROM sales").should eq([[names.uniq.size.to_s, names.max]])
        cells(session, "SELECT COUNT(DISTINCT s) AS a, COUNT(*) AS b FROM sales").should eq([[names.uniq.size.to_s, "2000"]])
        cells(session, "SELECT SUM(DISTINCT d) AS a FROM sales").should eq([[money(prices.sum)]])
        cells(session, "SELECT AVG(DISTINCT d) AS a FROM sales").should eq([[average.to_s]])
        cells(session, "SELECT COUNT(DISTINCT s) AS a, COUNT(DISTINCT d) AS b FROM sales").should eq([[names.uniq.size.to_s, prices.size.to_s]])
        cells(session, "SELECT COUNT(DISTINCT s) AS a, SUM(DISTINCT d) AS b FROM sales").should eq([[names.uniq.size.to_s, money(prices.sum)]])
        cells(session, "SELECT COUNT(DISTINCT s) AS a, COUNT(DISTINCT s) FILTER (WHERE n < 5) AS b FROM sales")
          .should eq([[names.uniq.size.to_s, sales.select { |row| row[2].try(&.< 5) }.compact_map(&.[1]).uniq.size.to_s]])
      end
    end

    it "return a row for no input with #{partitions} partitions" do
      with_sales(partitions, random_sales) do |session|
        cells(session, "SELECT COUNT(DISTINCT s) AS a, MAX(s) AS b FROM sales WHERE n > 100").should eq([["0", nil]])
        cells(session, "SELECT COUNT(DISTINCT s) AS a, COUNT(*) AS b FROM sales WHERE n > 100").should eq([["0", "0"]])
        cells(session, "SELECT g, COUNT(DISTINCT s) AS a FROM sales WHERE n > 100 GROUP BY g").should be_empty
      end
    end
  end

  it "are planned as two aggregations unless there are few distinct integers" do
    with_sales(4, random_sales) do |session|
      aggregations = ->(sql : String) { session.create_physical_plan(session.sql(sql).build).explain.scan("mode=Partial").size }
      aggregations.call("SELECT COUNT(DISTINCT s) AS a FROM sales").should eq(2)
      aggregations.call("SELECT COUNT(DISTINCT s) AS a, COUNT(DISTINCT d) AS b FROM sales").should eq(1)
      aggregations.call("SELECT COUNT(DISTINCT CAST(n AS SMALLINT)) AS a FROM sales").should eq(1)
    end
  end
end
