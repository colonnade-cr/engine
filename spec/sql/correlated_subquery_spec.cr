require "../spec_helper"

private I64 = Arrow::DataType.int64

private def table(session, pool, name : String, cols : Array(String), rows : Array(Array(Int64?))) : Nil
  schema = Arrow::Schema.new(cols.map { |c| Arrow::Field.new(c, I64, nullable: true) })
  arrays = cols.map_with_index { |_, i| Arrow::Int64Array.from_nullable(rows.map(&.[i]), pool: pool).as(Arrow::ColumnArray) }
  session.register_batches(name, schema, [Arrow::RecordBatch.new(schema, arrays)])
end

private def rows(*values) : Array(Array(Int64?))
  values.to_a.map { |row| row.to_a.map { |v| v.try(&.to_i64).as(Int64?) } }
end

private def query(session, sql : String) : Array(Array(Int64?))
  found = [] of Array(Int64?)
  batches = session.collect(session.sql(sql))
  begin
    batches.each do |batch|
      sel = batch.selection
      batch.row_count.times do |r|
        phys = sel ? sel[r].to_i32 : r
        found << batch.columns.map do |c|
          ints = c.as(Arrow::Int64Array)
          (ints.valid?(phys) ? ints.raw_value(phys) : nil).as(Int64?)
        end
      end
    end
  ensure
    batches.each(&.release)
  end
  found
end

# `orders(id, cust, amt)` and `lines(ord, supp, amt)`: note the shared `amt`.
private def with_tables(&)
  {1, 4}.each do |partitions|
    with_checked_pool do |pool|
      session = Colonnade::Session.new(Colonnade::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: partitions))
      table(session, pool, "orders", %w(id cust amt), rows({1, 10, 5}, {2, 10, 7}, {3, 20, 7}, {4, 30, nil}, {5, nil, 1}))
      table(session, pool, "lines", %w(ord supp amt), rows({1, 100, 5}, {1, 101, 9}, {2, 100, 7}, {3, 102, 1}, {3, 102, 2}, {nil, 100, 7}))
      table(session, pool, "supps", %w(supp region), rows({100, 1}, {101, 2}, {102, 1}))
      begin
        yield session
      ensure
        %w(orders lines supps).each { |name| session.deregister_table(name, release_memory: true) }
      end
    end
  end
end

describe "Correlated subqueries" do
  it "supports EXISTS with non-equality predicates on outer columns" do
    with_tables do |session|
      query(session, <<-SQL).should eq(rows({1, 100}, {1, 101}))
        SELECT l1.ord, l1.supp FROM lines l1
        WHERE EXISTS (SELECT * FROM lines l2 WHERE l2.ord = l1.ord AND l2.supp <> l1.supp)
        ORDER BY 1, 2
        SQL
      query(session, <<-SQL).should eq(rows({2, 100}, {3, 102}, {3, 102}, {nil, 100}))
        SELECT l1.ord, l1.supp FROM lines l1
        WHERE NOT EXISTS (SELECT * FROM lines l2 WHERE l2.ord = l1.ord AND l2.supp <> l1.supp)
        ORDER BY ord, supp
        SQL
    end
  end

  it "supports EXISTS without any equality predicate" do
    with_tables do |session|
      query(session, "SELECT id FROM orders o WHERE EXISTS (SELECT 1 FROM lines l WHERE l.amt > o.amt) ORDER BY id")
        .should eq(rows({1}, {2}, {3}, {5}))
      query(session, "SELECT id FROM orders o WHERE NOT EXISTS (SELECT 1 FROM lines l WHERE l.amt BETWEEN o.amt AND o.amt + 1) ORDER BY id")
        .should eq(rows({4}))
    end
  end

  it "resolves names against the subquery's own tables before the outer query" do
    with_tables do |session|
      # `amt` and `supp` exist on both sides; unqualified they belong to the subquery.
      query(session, "SELECT id FROM orders WHERE EXISTS (SELECT 1 FROM lines WHERE ord = id AND amt = 9)").should eq(rows({1}))
      query(session, "SELECT DISTINCT l.ord FROM lines l WHERE EXISTS (SELECT 1 FROM lines, supps s WHERE lines.supp = s.supp AND ord = 3) ORDER BY l.ord")
        .should eq(rows({1}, {2}, {3}, {nil}))
      query(session, "SELECT id FROM orders WHERE amt = (SELECT MAX(amt) FROM lines WHERE ord = id) ORDER BY id").should eq(rows({2}))
    end
  end

  it "supports joins inside correlated subqueries" do
    with_tables do |session|
      query(session, <<-SQL).should eq(rows({1, 5}, {2, 7}, {3, 1}, {4, nil}, {5, nil}))
        SELECT id, (SELECT MIN(l.amt) FROM lines l, supps s WHERE l.ord = o.id AND l.supp = s.supp AND s.region = 1) AS low
        FROM orders o ORDER BY id
        SQL
      query(session, "SELECT id FROM orders o WHERE EXISTS (SELECT 1 FROM lines l JOIN supps s ON l.supp = s.supp WHERE l.ord = o.id AND s.region = 2)")
        .should eq(rows({1}))
      query(session, "SELECT id FROM orders o WHERE amt IN (SELECT l.amt FROM lines l JOIN supps s ON l.supp = s.supp WHERE l.ord = o.id) ORDER BY id")
        .should eq(rows({1}, {2}))
      query(session, "SELECT id FROM orders o WHERE amt IN (SELECT amt FROM lines l WHERE l.ord < o.id) ORDER BY id")
        .should eq(rows({3}, {5}))
    end
  end

  it "supports subqueries nested inside correlated subqueries" do
    with_tables do |session|
      query(session, <<-SQL).should eq(rows({1}))
        SELECT id FROM orders o
        WHERE EXISTS (SELECT 1 FROM lines l WHERE l.ord = o.id AND l.supp IN (SELECT supp FROM supps WHERE region = 2))
        SQL
    end
  end

  it "rejects unsupported correlation instead of ignoring it" do
    with_tables do |session|
      expect_raises(Colonnade::UnsupportedError, /only support equality/) do
        session.sql("SELECT id FROM orders o WHERE amt = (SELECT MAX(amt) FROM lines l WHERE l.ord < o.id)")
      end
      expect_raises(Colonnade::SchemaError) do
        session.sql("SELECT id FROM orders o WHERE EXISTS (SELECT MAX(l.ord) FROM lines l WHERE l.ord = o.id HAVING COUNT(*) > 1)")
      end
    end
  end
end

describe "HAVING with a scalar subquery" do
  it "compares groups against the subquery without exposing its value" do
    with_tables do |session|
      query(session, "SELECT ord, SUM(amt) AS total FROM lines GROUP BY ord HAVING SUM(amt) > (SELECT AVG(amt) FROM lines) ORDER BY ord")
        .should eq(rows({1, 14}, {2, 7}, {nil, 7}))
      plan = session.sql("SELECT * FROM (SELECT ord FROM lines GROUP BY ord HAVING COUNT(*) >= (SELECT 2)) t")
      plan.schema.column_names.should eq(["ord"])
    end
  end
end

describe "ORDER BY" do
  it "sorts aggregates by qualified, unselected, and aggregate expressions" do
    with_tables do |session|
      query(session, "SELECT l.ord, COUNT(*) AS n FROM lines l GROUP BY l.ord ORDER BY l.ord").should eq(rows({1, 2}, {2, 1}, {3, 2}, {nil, 1}))
      query(session, "SELECT COUNT(*) AS n FROM lines l GROUP BY l.ord ORDER BY l.ord DESC").should eq(rows({1}, {2}, {1}, {2}))
      query(session, "SELECT ord FROM lines WHERE ord IS NOT NULL GROUP BY ord ORDER BY SUM(amt) DESC, ord").should eq(rows({1}, {2}, {3}))
      query(session, "SELECT ord FROM lines WHERE ord > 0 GROUP BY ord ORDER BY SUM(amt) LIMIT 1").should eq(rows({3}))
      session.sql("SELECT ord FROM lines GROUP BY ord ORDER BY COUNT(*)").schema.column_names.should eq(["ord"])
    end
  end

  it "sorts SELECT DISTINCT by qualified columns and rejects unselected ones" do
    with_tables do |session|
      query(session, "SELECT DISTINCT l.supp AS s FROM lines l ORDER BY l.supp DESC").should eq(rows({102}, {101}, {100}))
      expect_raises(Colonnade::SchemaError, /must appear in the select list/) do
        session.sql("SELECT DISTINCT l.supp FROM lines l ORDER BY l.ord")
      end
    end
  end
end
