require "../spec_helper"

describe "Querious::Columnar RowEncoder & FlatGroupTable" do
  it "roundtrips mixed types and canonicalizes -0.0 and NaN floats" do
    with_checked_pool do |pool|
      ints = Querious::Columnar::Int64Array.from_nullable([1_i64, nil, 1_i64, 1_i64], pool: pool)
      floats = Querious::Columnar::Float64Array.from_nullable([-0.0, 2.5, 0.0, Float64::NAN], pool: pool)
      strs = Querious::Columnar::Utf8ViewArray.from_nullable(["east", nil, "east", "very-long-out-of-line-region"], pool: pool)
      bools = Querious::Columnar::BooleanArray.from_nullable([true, false, true, nil], pool: pool)

      cols = [ints, floats, strs, bools] of Querious::Columnar::ColumnArray
      encoded = Querious::Columnar::RowEncoder.encode(cols, 4, pool)

      # Row 0 (-0.0) and Row 2 (+0.0) MUST encode to identical canonical bytes!
      encoded.row_bytes(0).should eq(encoded.row_bytes(2))

      decoded = Querious::Columnar::RowEncoder.decode(
        encoded.data.data_ptr,
        encoded.offsets_ptr,
        4,
        cols.map(&.data_type),
        pool
      )

      decoded[0].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, nil, 1_i64, 1_i64])
      decoded[1].as(Querious::Columnar::Float64Array)[0].should eq(0.0)
      decoded[1].as(Querious::Columnar::Float64Array)[1].should eq(2.5)
      decoded[1].as(Querious::Columnar::Float64Array)[3].not_nil!.nan?.should be_true
      decoded[2].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["east", nil, "east", "very-long-out-of-line-region"])
      decoded[3].as(Querious::Columnar::BooleanArray).to_a.should eq([true, false, true, nil])

      decoded.each(&.release)
      encoded.release
      cols.each(&.release)
    end
  end

  it "grows and rehashes FlatGroupTable across thousands of keys with zero leaks" do
    with_checked_pool do |pool|
      tbl = Querious::Columnar::FlatGroupTable.new(16, pool: pool)
      n = 3_000
      keys = Querious::Columnar::Int64Array.from_values(Array(Int64).new(n) { |i| (i % 1_000).to_i64 }, pool: pool)
      encoded = Querious::Columnar::RowEncoder.encode([keys] of Querious::Columnar::ColumnArray, n, pool)

      n.times do |i|
        ptr = encoded.row_ptr(i)
        len = encoded.row_len(i)
        h = Querious::Columnar::RowEncoder.hash_bytes(ptr, len)
        gid, inserted = tbl.find_or_insert(ptr, len, h)
        if i < 1_000
          inserted.should be_true
          gid.should eq(i)
        else
          inserted.should be_false
          gid.should eq(i % 1_000)
        end
      end

      tbl.group_count.should eq(1_000)
      decoded = tbl.decode_keys([Querious::Columnar::DataType.int64], pool)
      decoded[0].as(Querious::Columnar::Int64Array).to_a.should eq((0_i64...1_000_i64).to_a)

      decoded.each(&.release)
      encoded.release
      keys.release
      tbl.release
    end
  end
end
