require "../spec_helper"

# Runs `sql` over `l` and `r`, each a table of `{k, s}` rows spread over many
# batches, and returns the sorted rows of the result.
private def rows_of(sql : String, left, right, partitions : Int32, right_type = Arrow::DataType.int64) : Array(String)
  rows = [] of String
  with_checked_pool do |pool|
    session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: partitions))
    {% for name in %w(l r) %}
      type = {{name}} == "r" ? right_type : Arrow::DataType.int64
      schema = Arrow::Schema.new([
        Arrow::Field.new("k", type, nullable: true),
        Arrow::Field.new("s", Arrow::DataType.utf8_view, nullable: true),
      ])
      batches = {{name == "l" ? "left".id : "right".id}}.in_slices_of(50).map do |slice|
        k = if type.kind.int32?
              Arrow::Int32Array.from_nullable(slice.map(&.[0].try(&.to_i32).as(Int32?)), pool: pool)
            else
              Arrow::Int64Array.from_nullable(slice.map(&.[0].as(Int64?)), pool: pool)
            end
        Arrow::RecordBatch.new(schema, [k, Arrow::Utf8ViewArray.from_nullable(slice.map(&.[1].as(String?)), pool: pool)] of Arrow::ColumnArray)
      end
      session.register_batches({{name}}, schema, batches)
    {% end %}
    session.collect(session.sql(sql)).each do |raw|
      batch = Arrow::Kernels.compact(raw)
      raw.release
      batch.row_count.times do |i|
        rows << batch.columns.join('|') do |column|
          case column
          when Arrow::Int64Array, Arrow::Int32Array then column.null?(i) ? "NULL" : column.raw_value(i).to_s
          when Arrow::Utf8ViewArray                 then column.null?(i) ? "NULL" : String.new(column.raw_bytes(i))
          else                                           raise "unexpected #{column.data_type}"
          end
        end
      end
      batch.release
    end
    %w(l r).each { |name| session.deregister_table(name, release_memory: true) }
  end
  rows.sort!
end

private alias Row = {Int64?, String?}

private def text(row : Row) : String
  "#{row[0] || "NULL"}|#{row[1] || "NULL"}"
end

private def table(count : Int32, distinct : Int32, offset : Int32) : Array(Row)
  Array.new(count) do |i|
    n = (i * 7919 + offset) % distinct + offset
    {n % 11 == 0 ? nil : n.to_i64, n % 13 == 0 ? nil : n.even? ? "s#{n % 40}" : "a string that is not inlined #{n % 40}"}.as(Row)
  end
end

# Rows of `left` that are, or are not, matched by one of `right`, counting duplicates.
private def multiset(left : Array(String), right : Array(String), *, except : Bool) : Array(String)
  counts = right.tally
  left.reject do |row|
    found = counts.fetch(row, 0) > 0
    counts[row] -= 1 if found
    found == except
  end.sort!
end

describe "set operations" do
  left = table(1000, 300, 0)
  right = table(700, 250, 100)
  l = left.map { |row| text(row) }
  r = right.map { |row| text(row) }

  {1, 4, 7}.each do |partitions|
    it "treats NULLs as equal and counts duplicates in #{partitions} partitions" do
      query = ->(op : String) { rows_of("SELECT k, s FROM l #{op} SELECT k, s FROM r", left, right, partitions) }
      query.call("UNION ALL").should eq((l + r).sort)
      query.call("UNION").should eq((l | r).sort)
      query.call("INTERSECT").should eq((l & r).sort)
      query.call("EXCEPT").should eq((l.uniq - r).sort)
      query.call("INTERSECT ALL").should eq(multiset(l, r, except: false))
      query.call("EXCEPT ALL").should eq(multiset(l, r, except: true))
    end

    it "matches equal numbers of different types in #{partitions} partitions" do
      a = left.map { |row| (row[0] || "NULL").to_s }
      b = right.map { |row| (row[0] || "NULL").to_s }
      query = ->(op : String) { rows_of("SELECT k FROM l #{op} SELECT k FROM r", left, right, partitions, Arrow::DataType.int32) }
      query.call("UNION").should eq((a | b).sort)
      query.call("INTERSECT").should eq((a & b).sort)
      query.call("EXCEPT").should eq((a.uniq - b).sort)
    end

    it "handles inputs with different partitions or no rows in #{partitions} partitions" do
      few = "(SELECT k, s FROM r ORDER BY k, s LIMIT 20)"
      rows = rows_of("SELECT k, s FROM r ORDER BY k, s LIMIT 20", left, right, partitions)
      rows_of("SELECT k, s FROM l INTERSECT SELECT k, s FROM #{few} AS f", left, right, partitions).should eq((l & rows).sort)
      rows_of("SELECT k, s FROM #{few} AS f EXCEPT SELECT k, s FROM l", left, right, partitions).should eq((rows.uniq - l).sort)
      rows_of("SELECT k, s FROM #{few} AS f UNION ALL SELECT k, s FROM l", left, right, partitions).should eq((rows + l).sort)
      rows_of("SELECT k, s FROM l EXCEPT SELECT k, s FROM r WHERE k < 0", left, right, partitions).should eq(l.uniq.sort)
      rows_of("SELECT k, s FROM l INTERSECT SELECT k, s FROM r WHERE k < 0", left, right, partitions).should be_empty
    end
  end

  it "runs in parallel on hash partitions of both inputs" do
    schema = Arrow::Schema.new([Arrow::Field.new("k", Arrow::DataType.int64)])
    narrow = Arrow::Schema.new([Arrow::Field.new("k", Arrow::DataType.int32)])
    scan = QueryFlow::Physical::MemorySourceExec.new(schema, [] of Arrow::RecordBatch)
    kind = ::SqlParser::SetOpKind::Except
    except = QueryFlow::Physical::SetOpExec.create(scan, scan, kind, schema)
    except.required_input_distribution.all?(QueryFlow::Distribution::HashPartitioned).should be_true
    other = QueryFlow::Physical::MemorySourceExec.new(narrow, [] of Arrow::RecordBatch)
    except = QueryFlow::Physical::SetOpExec.create(scan, other, kind, schema)
    except.required_input_distribution.all?(QueryFlow::Distribution::SinglePartition).should be_true
  end
end

describe "joins on keys compared by their bytes" do
  # A string key, unique or not, and a key of two columns.
  left = table(400, 300, 0)
  right = table(120, 250, 100)
  keys = {"s" => ->(row : Row) { row[1] }, "k, s" => ->(row : Row) { row[0] && row[1] ? text(row) : nil }}

  keys.each do |columns, key|
    {1, 4}.each do |partitions|
      it "matches #{columns} in #{partitions} partitions" do
        on = columns.split(", ").join(" AND ") { |c| "l.#{c} = r.#{c}" }
        pairs = left.flat_map { |a| right.select { |b| key.call(a) && key.call(a) == key.call(b) }.map { |b| {a, b} } }
        inner = pairs.map { |a, b| "#{text(a)}|#{text(b)}" }
        matched_l = left.select { |a| right.any? { |b| key.call(a) && key.call(a) == key.call(b) } }
        matched_r = right.select { |b| left.any? { |a| key.call(a) && key.call(a) == key.call(b) } }
        lonely_l = (left - matched_l).map { |a| "#{text(a)}|NULL|NULL" }
        lonely_r = (right - matched_r).map { |b| "NULL|NULL|#{text(b)}" }
        join = ->(type : String) { rows_of("SELECT l.k, l.s, r.k AS k2, r.s AS s2 FROM l #{type} JOIN r ON #{on}", left, right, partitions) }
        join.call("INNER").should eq(inner.sort)
        join.call("LEFT").should eq((inner + lonely_l).sort)
        join.call("RIGHT").should eq((inner + lonely_r).sort)
        join.call("FULL").should eq((inner + lonely_l + lonely_r).sort)
        condition = "(SELECT 1 FROM r WHERE #{on})"
        rows_of("SELECT k, s FROM l WHERE EXISTS #{condition}", left, right, partitions).should eq(matched_l.map { |a| text(a) }.sort!)
        rows_of("SELECT k, s FROM l WHERE NOT EXISTS #{condition}", left, right, partitions).should eq((left - matched_l).map { |a| text(a) }.sort!)
        rows_of("SELECT l.k, l.s, r.k AS k2, r.s AS s2 FROM l RIGHT JOIN r ON #{on} AND l.k < r.k", left, right, partitions).size.should eq(
          (kept = pairs.select { |a, b| (x = a[0]) && (y = b[0]) && x < y }).size + (right.size - right.count { |b| kept.any? { |pair| pair[1] == b } })
        )
      end
    end
  end

  it "matches a unique string key" do
    names = right.uniq(&.[1])
    expected = left.flat_map { |a| names.select { |b| a[1] && a[1] == b[1] }.map { |b| "#{text(a)}|#{b[0] || "NULL"}" } }.sort!
    rows_of("SELECT l.k, l.s, r.k AS k2 FROM l JOIN r ON l.s = r.s", left, names, 4).should eq(expected)
  end
end
