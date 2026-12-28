require "../spec_helper"

private def results(sql : String, partitions : Int32 = 1) : Array(Array(String))
  rows = [] of Array(String)
  with_checked_pool do |pool|
    session = Colonnade::Session.new(Colonnade::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: partitions))
    schema = Arrow::Schema.new([
      Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      Arrow::Field.new("a", Arrow::DataType.int64, nullable: true),
      Arrow::Field.new("s", Arrow::DataType.utf8_view, nullable: true),
      Arrow::Field.new("d", Arrow::DataType.decimal128(10, 2), nullable: true),
    ])
    columns = [
      Arrow::Int64Array.from_values((0_i64...12_i64).to_a, pool: pool),
      Arrow::Int64Array.from_nullable(Array.new(12) { |i| i % 4 == 3 ? nil : (i % 4).to_i64.as(Int64?) }, pool: pool),
      Arrow::Utf8ViewArray.from_nullable(Array.new(12) { |i| i % 5 == 4 ? nil : "a rather long string #{i}".as(String?) }, pool: pool),
      Arrow::Decimal128Array.from_nullable(Array.new(12) { |i| i % 6 == 5 ? nil : (i * 100).to_i128.as(Int128?) }, 10, 2, pool: pool),
    ] of Arrow::ColumnArray
    session.register_batches("t", schema, [Arrow::RecordBatch.new(schema, columns)])
    session.collect(session.sql(sql)).each do |raw|
      batch = Arrow::Kernels.compact(raw)
      raw.release
      batch.row_count.times do |r|
        rows << batch.columns.map do |column|
          next "NULL" if column.null?(r)
          column.is_a?(Arrow::Decimal128Array) ? column.format_value(r) : column.is_a?(Arrow::Utf8ViewArray) ? String.new(column.raw_bytes(r)) : column.is_a?(Arrow::Int64Array | Arrow::Float64Array | Arrow::BooleanArray) ? column.raw_value(r).to_s : "?"
        end
      end
      batch.release
    end
    session.deregister_table("t", release_memory: true)
  end
  rows
end

describe Colonnade::PhysicalCase do
  it "takes the first true branch, and NULL if there is none" do
    a = ->(i : Int32) { i % 4 == 3 ? nil : i % 4 }
    results("SELECT id, CASE WHEN a = 0 THEN 100 WHEN a < 2 THEN id WHEN a IS NULL THEN a + 1 END AS r FROM t").should eq(
      Array.new(12) { |i| [i.to_s, a.call(i) == 0 ? "100" : a.call(i) == 1 ? i.to_s : "NULL"] }
    )
    results("SELECT CASE WHEN a > 100 THEN id END AS r FROM t").should eq(Array.new(12) { ["NULL"] })
    results("SELECT CASE WHEN id >= 0 THEN id ELSE 7 END AS r FROM t").should eq(Array.new(12) { |i| [i.to_s] })
  end

  it "combines columns, literals and expressions of any type, also of filtered rows" do
    kept = (0...12).select { |i| i % 4 != 3 && i > 1 }
    results("SELECT CASE WHEN a = 0 THEN s WHEN a = 1 THEN 'one' ELSE NULL END AS s, CASE WHEN a = 1 THEN d ELSE d + d END AS d, CASE WHEN a = 2 THEN id * 0.5 ELSE 0.25 END AS f, CASE WHEN a = 2 THEN id > 5 ELSE false END AS b FROM t WHERE a IS NOT NULL AND id > 1").should eq(
      kept.map do |i|
        text = i % 4 == 1 ? "one" : i % 4 == 0 && i % 5 != 4 ? "a rather long string #{i}" : "NULL"
        price = i % 6 == 5 ? "NULL" : "#{i % 4 == 1 ? i : 2 * i}.00"
        [text, price, i % 4 == 2 ? (i * 0.5).to_s : "0.25", (i % 4 == 2 && i > 5).to_s]
      end
    )
  end

  it "does not evaluate results or later conditions for other rows" do
    results("SELECT id, CASE WHEN a = 0 THEN 0 ELSE id / a END AS r FROM t WHERE a IS NOT NULL").should eq(
      (0...12).reject { |i| i % 4 == 3 }.map { |i| [i.to_s, (i % 4 == 0 ? 0 : i // (i % 4)).to_s] }
    )
    results("SELECT SUM(CASE WHEN a = 0 THEN 0 WHEN 10 / a > 5 THEN 1 ELSE 0 END) AS r FROM t").should eq([["3"]])
  end

  it "nests" do
    results("SELECT CASE WHEN id < 6 THEN CASE WHEN a = 1 THEN id ELSE -id END ELSE CASE WHEN a = 1 THEN 1 END END AS r FROM t", 4).should eq(
      Array.new(12) { |i| [i < 6 ? (i % 4 == 1 ? i : -i).to_s : i % 4 == 1 ? "1" : "NULL"] }
    )
  end
end
