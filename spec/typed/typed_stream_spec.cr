require "../spec_helper"

Colonnade.define_schema RegionSummaryRow,
  region: String,
  revenue: Float64,
  orders: Int64

describe "Colonnade.define_schema compile-time typed streams" do
  it "streams compile-time typed Row structs from SQL queries with zero leaked buffers" do
    with_checked_pool do |pool|
      session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
      schema = Arrow::Schema.new([
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
      ])

      batch = Arrow::RecordBatch.new(schema, [
        Arrow::Utf8ViewArray.from_nullable(["east", "west", "east"], pool: pool),
        Arrow::Float64Array.from_values([12.5, 40.0, 17.5], pool: pool),
      ] of Arrow::ColumnArray)
      tbl = session.register_batches("sales", schema, [batch])

      query = session.sql(<<-SQL)
        SELECT region, SUM(amount) AS revenue, COUNT(*) AS orders
        FROM sales
        GROUP BY region
        ORDER BY revenue DESC
      SQL

      rows = session.stream_typed(RegionSummaryRow, query).to_a
      rows.should eq([
        RegionSummaryRow::Row.new(region: "west", revenue: 40.0, orders: 1_i64),
        RegionSummaryRow::Row.new(region: "east", revenue: 30.0, orders: 2_i64),
      ])
      rows[0].region.should eq("west")
      rows[0].revenue.should eq(40.0)
      rows[0].orders.should eq(1_i64)

      tbl.release
    end
  end

  it "validates schema types up front and closes the stream cleanly on mismatch" do
    with_checked_pool do |pool|
      session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
      bad_schema = Arrow::Schema.new([
        Arrow::Field.new("region", Arrow::DataType.int64, nullable: false), # wrong type!
        Arrow::Field.new("revenue", Arrow::DataType.float64, nullable: false),
        Arrow::Field.new("orders", Arrow::DataType.int64, nullable: false),
      ])
      tbl = session.register_batches("bad", bad_schema, [] of Arrow::RecordBatch)

      expect_raises(Colonnade::TypeError, /expected column region/) do
        session.stream_typed(RegionSummaryRow, session.sql("SELECT * FROM bad"))
      end

      tbl.release
    end
  end
end
