require "../spec_helper"

private I64 = Arrow::DataType.int64
private STR = Arrow::DataType.utf8_view

private def int_table(session, pool, name : String, cols : Array(String), rows : Array(Array(Int64?)), batches : Int32 = 1) : Nil
  schema = Arrow::Schema.new(cols.map { |c| Arrow::Field.new(c, I64, nullable: true) })
  slice = Math.max(1, (rows.size / batches).ceil.to_i)
  parts = rows.each_slice(slice).map do |chunk|
    arrays = cols.map_with_index do |_, ci|
      Arrow::Int64Array.from_nullable(chunk.map(&.[ci]), pool: pool).as(Arrow::ColumnArray)
    end
    Arrow::RecordBatch.new(schema, arrays)
  end.to_a
  session.register_batches(name, schema, parts)
end

private def query(session, sql : String) : Array(Array(Int64?))
  out = session.collect(session.sql(sql))
  rows = [] of Array(Int64?)
  begin
    out.each do |raw|
      sel = raw.selection
      raw.row_count.times do |r|
        phys = sel ? sel[r].to_i32 : r
        values = raw.columns.map do |c|
          d = c.as(Arrow::Int64Array)
          (d.valid?(phys) ? d.raw_value(phys) : nil).as(Int64?)
        end
        rows << values
      end
    end
  ensure
    out.each(&.release)
  end
  rows
end

private def sorted(rows) : Array(Array(Int64))
  rows.map { |r| r.map { |v| (v || Int64::MIN).as(Int64) }.to_a }.sort!
end

private def with_session(partitions : Int32, &)
  with_checked_pool do |pool|
    session = Colonnade::Session.new(Colonnade::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: partitions))
    begin
      yield session, pool
    ensure
      %w(t u a b c d big).each { |n| session.deregister_table(n, release_memory: true) }
    end
  end
end

private def rows_of(*cols) : Array(Array(Int64?))
  cols[0].map_with_index { |_, i| cols.to_a.map { |c| c[i].as(Int64?) } }
end

describe "Join planning" do
  describe "filters derived from an OR across tables" do
    {1, 4}.each do |partitions|
      it "filters each table early without changing results on #{partitions} partitions" do
        with_session(partitions) do |session, pool|
          rng = Random.new(7)
          make = -> { Array.new(200) { |i| [i.to_i64.as(Int64?), rng.rand(8) == 0 ? nil : rng.rand(6).to_i64] } }
          a, b = make.call, make.call
          int_table(session, pool, "a", %w(id x), a, 4)
          int_table(session, pool, "b", %w(id x), b, 4)

          matches = ->(l : Int64?, r : Int64?) { (l == 1 && r == 2) || (l == 3 && r == 4) }
          where = "(a.x = 1 AND b.x = 2) OR (a.x = 3 AND b.x = 4)"
          inner = a.select { |row| matches.call(row[1], b[row[0].not_nil!][1]) }.map { |row| [row[0]] }
          [
            "SELECT a.id FROM a, b WHERE a.id = b.id AND (#{where})",
            "SELECT a.id FROM a JOIN b ON a.id = b.id WHERE #{where}",
            "SELECT a.id FROM a LEFT JOIN b ON a.id = b.id WHERE #{where}",
          ].each do |sql|
            sorted(query(session, sql)).should eq(sorted(inner))
            plan = session.optimize(session.sql(sql)).explain
            plan.scan(/ OR /).size.should eq(3), plan
          end

          # A disjunct that says nothing about `a` allows any `a`, and here
          # unmatched rows of `a` satisfy the predicate.
          sql = "SELECT a.id FROM a LEFT JOIN b ON a.id = b.id AND b.x > 3 WHERE (a.x = 1 AND b.x = 4) OR b.x IS NULL"
          expected = a.select { |row| (y = b[row[0].not_nil!][1]).nil? || y <= 3 || (row[1] == 1 && y == 4) }.map { |row| [row[0]] }
          sorted(query(session, sql)).should eq(sorted(expected))
        end
      end
    end
  end

  describe "single-partition operators over multi-partition inputs" do
    ids = (0_i64...4_000_i64).to_a

    it "does not drop partitions feeding CROSS JOIN" do
      with_session(4) do |session, pool|
        int_table(session, pool, "t", ["id"], rows_of(ids), batches: 8)
        int_table(session, pool, "u", ["k"], rows_of([1_i64, 2_i64]))
        query(session, "SELECT COUNT(*) AS n, SUM(id) AS s FROM t CROSS JOIN u WHERE id + k > 0")
          .should eq([[8_000_i64, ids.sum * 2]])
      end
    end

    it "finds scalar subquery rows in any partition and rejects multi-row subqueries across partitions" do
      with_session(4) do |session, pool|
        int_table(session, pool, "t", ["id"], rows_of(ids), batches: 8)
        int_table(session, pool, "u", ["k"], rows_of([1_i64]))
        query(session, "SELECT k FROM u WHERE k + 3998 = (SELECT id FROM t WHERE id = 3999)").should eq([[1_i64]])
        expect_raises(Colonnade::ExecutionError, /more than one row/) do
          query(session, "SELECT k FROM u WHERE k = (SELECT id FROM t WHERE id = 1 OR id = 3999)")
        end
      end
    end

    it "reads every anchor partition of a recursive CTE" do
      with_session(4) do |session, pool|
        int_table(session, pool, "t", ["id"], rows_of(ids), batches: 8)
        query(session, <<-SQL).should eq([[8_000_i64]])
          WITH RECURSIVE r AS (
            SELECT id FROM t
            UNION ALL
            SELECT id + 10000 AS id FROM r WHERE id < 10000
          ) SELECT COUNT(*) AS n FROM r
        SQL
      end
    end
  end

  describe "comma-join ordering" do
    [1, 4].each do |parts|
      it "avoids cross products between unconnected neighbours (partitions=#{parts})" do
        with_session(parts) do |session, pool|
          int_table(session, pool, "a", ["a_id", "a_v"], rows_of((0_i64...50_i64).to_a, (0_i64...50_i64).to_a), batches: 5)
          int_table(session, pool, "b", ["b_id", "b_v"], rows_of((0_i64...20_i64).to_a, (100_i64...120_i64).to_a), batches: 2)
          facts = (0_i64...600_i64).to_a
          int_table(session, pool, "c", ["c_a", "c_b", "c_v"], rows_of(facts.map(&.% 50), facts.map(&.% 20), facts), batches: 6)

          sql = "SELECT * FROM a, b, c WHERE a_id = c_a AND b_id = c_b AND a_v < 10"
          session.create_physical_plan(session.sql(sql)).explain.should_not contain("CrossJoinExec")
          expected = facts.select { |f| f % 50 < 10 }.map { |f| [f % 50, f % 50, f % 20, 100 + f % 20, f % 50, f % 20, f] }
          sorted(query(session, sql)).should eq(expected.sort!)
        end
      end
    end

    it "keeps duplicate column names resolvable when the same table appears twice" do
      with_session(4) do |session, pool|
        int_table(session, pool, "d", ["id", "v"], rows_of((0_i64...10_i64).to_a, (0_i64...10_i64).map(&.* 10).to_a), batches: 2)
        facts = (0_i64...100_i64).to_a
        int_table(session, pool, "c", ["x", "y"], rows_of(facts.map(&.% 10), facts.map { |f| f // 10 }), batches: 4)
        sql = "SELECT d1.v, d2.v, x, y FROM d d1, d d2, c WHERE d1.id = c.x AND d2.id = c.y AND d2.v >= 50"
        session.create_physical_plan(session.sql(sql)).explain.should_not contain("CrossJoinExec")
        expected = facts.select { |f| f // 10 >= 5 }.map { |f| [(f % 10) * 10, (f // 10) * 10, f % 10, f // 10] }
        sorted(query(session, sql)).should eq(expected.sort!)
      end
    end

    it "joins small filtered tables early without changing results" do
      with_session(4) do |session, pool|
        # d has one row per value of a.x, and its filter keeps one in five.
        int_table(session, pool, "a", %w(id x), Array.new(100) { |i| [i.to_i64.as(Int64?), (i % 10).to_i64] }, 2)
        int_table(session, pool, "big", %w(id a_id), Array.new(3_000) { |i| [i.to_i64.as(Int64?), (i % 100).to_i64] }, 4)
        int_table(session, pool, "d", %w(x kind), Array.new(10) { |i| [i.to_i64.as(Int64?), (i % 5).to_i64] })
        sql = "SELECT big.id, a.id, d.kind FROM a, big, d WHERE a.id = big.a_id AND a.x = d.x AND d.kind = 2"
        expected = (0...3_000).select { |i| (i % 100 % 10) % 5 == 2 }.map { |i| [i.to_i64.as(Int64?), (i % 100).to_i64, 2_i64] }
        sorted(query(session, sql)).should eq(sorted(expected))
        plan = session.optimize(session.sql(sql)).explain
        scans = plan.scan(/TableScan: (\w+)/).map(&.[1])
        scans.should eq(%w(a d big)), plan

        # Without a filter on d there is no reason to leave the FROM order.
        plan = session.optimize(session.sql("SELECT big.id FROM a, big, d WHERE a.id = big.a_id AND a.x = d.x")).explain
        plan.scan(/TableScan: (\w+)/).map(&.[1]).should eq(%w(a big d)), plan
      end
    end

    it "still evaluates genuinely unconnected relations as a cross product" do
      with_session(4) do |session, pool|
        int_table(session, pool, "a", ["a_id"], rows_of([1_i64, 2_i64, 3_i64]))
        int_table(session, pool, "b", ["b_id"], rows_of([7_i64, 8_i64]))
        int_table(session, pool, "c", ["c_id"], rows_of([2_i64, 3_i64, 4_i64]))
        sorted(query(session, "SELECT a_id, b_id, c_id FROM a, b, c WHERE a_id = c_id"))
          .should eq([[2, 7, 2], [2, 8, 2], [3, 7, 3], [3, 8, 3]].map(&.map(&.to_i64)))
      end
    end
  end

  it "hash-joins outer joins whose extra ON predicates only touch the nullable side" do
    with_session(4) do |session, pool|
      int_table(session, pool, "a", ["a_id"], rows_of([1_i64, 2_i64, 3_i64, nil]), batches: 2)
      int_table(session, pool, "b", ["b_id", "b_v"], rows_of([1_i64, 1_i64, 2_i64, nil], [5_i64, 50_i64, 5_i64, 50_i64]), batches: 2)

      left = "SELECT a_id, b_v FROM a LEFT JOIN b ON a_id = b_id AND b_v > 10"
      session.create_physical_plan(session.sql(left)).explain.should_not contain("NestedLoopJoinExec")
      sorted(query(session, left)).should eq(sorted([[1_i64, 50_i64], [2_i64, nil], [3_i64, nil], [nil, nil]]))

      right = "SELECT b_v, a_id FROM b RIGHT JOIN a ON b_id = a_id AND b_v > 10"
      session.create_physical_plan(session.sql(right)).explain.should_not contain("NestedLoopJoinExec")
      sorted(query(session, right)).should eq(sorted([[50_i64, 1_i64], [nil, 2_i64], [nil, 3_i64], [nil, nil]]))

      # A predicate on the preserved side must NOT filter preserved rows.
      sorted(query(session, "SELECT a_id, b_v FROM a LEFT JOIN b ON a_id = b_id AND a_id > 1"))
        .should eq(sorted([[1_i64, nil], [2_i64, 5_i64], [3_i64, nil], [nil, nil]]))
      sorted(query(session, "SELECT a_id, b_v FROM a FULL JOIN b ON a_id = b_id AND b_v > 10"))
        .should eq(sorted([[1_i64, 50_i64], [2_i64, nil], [3_i64, nil], [nil, nil], [nil, 5_i64], [nil, 5_i64], [nil, 50_i64]]))
    end
  end

  it "factors predicates common to every OR branch so they can become join keys" do
    with_session(1) do |session, pool|
      int_table(session, pool, "a", ["a_id", "a_v"], rows_of([1_i64, 2_i64, 3_i64, nil], [1_i64, 2_i64, nil, 1_i64]))
      int_table(session, pool, "b", ["b_id", "b_v"], rows_of([1_i64, 2_i64, 3_i64, nil], [10_i64, 20_i64, 30_i64, 40_i64]))
      sql = "SELECT a_id, b_v FROM a, b WHERE (a_id = b_id AND a_v = 1 AND b_v = 10) OR (a_id = b_id AND a_v = 2) OR (a_id = b_id AND b_v = 30)"
      session.create_physical_plan(session.sql(sql)).explain.should_not contain("CrossJoinExec")
      sorted(query(session, sql)).should eq([[1_i64, 10_i64], [2_i64, 20_i64], [3_i64, 30_i64]])
      # One branch being exactly the common factor absorbs the others.
      sorted(query(session, "SELECT a_id FROM a WHERE a_id > 1 OR (a_id > 1 AND a_v = 2)")).should eq([[2_i64], [3_i64]])
    end
  end

  it "prunes columns that intermediate projections carry but nothing reads" do
    with_session(1) do |session, pool|
      int_table(session, pool, "a", ["x", "y", "z"], rows_of([1_i64, 2_i64], [3_i64, 4_i64], [5_i64, 6_i64]))
      sql = "SELECT SUM(x) AS s FROM (SELECT x, y, z + 1 AS z1 FROM a) q"
      plan = session.optimize(session.sql(sql)).explain
      plan.should contain("projection=[x]")
      plan.should_not contain("z1")
      query(session, sql).should eq([[3_i64]])
      query(session, "SELECT COUNT(*) AS n FROM (SELECT x, y FROM a) q").should eq([[2_i64]])

      # Both references to a shared CTE must be pruned, whichever one executes first.
      cte = "WITH r AS (SELECT x, SUM(y) AS total FROM a GROUP BY x) SELECT x FROM r WHERE total = (SELECT MAX(total) FROM r)"
      session.optimize(session.sql(cte)).explain.lines.select(&.includes?("TableScan")).each do |scan|
        scan.should contain("projection=[x, y]")
      end
      query(session, cte).should eq([[2_i64]])
    end
  end

  it "builds on the smaller input when the left side is itself a join" do
    with_session(4) do |session, pool|
      int_table(session, pool, "a", ["a_id"], rows_of((0_i64...10_i64).to_a))
      int_table(session, pool, "b", ["b_id", "b_a"], rows_of((0_i64...100_i64).to_a, (0_i64...100_i64).map(&.% 10).to_a), batches: 2)
      facts = (0_i64...5_000_i64).to_a
      int_table(session, pool, "big", ["f_b", "f_v"], rows_of(facts.map(&.% 100), facts), batches: 5)
      sql = "SELECT SUM(f_v) AS s, COUNT(*) AS n FROM a JOIN b ON a_id = b_a JOIN big ON b_id = f_b"
      top_join = session.create_physical_plan(session.sql(sql)).explain.lines.find!(&.includes?("HashJoinExec"))
      top_join.should contain("build=left")
      query(session, sql).should eq([[facts.sum, 5_000_i64]])
    end
  end

  describe "integer join indexes beyond L1-sized build sides" do
    {
      "dense unique"      => ->(i : Int64) { i * 3 - 500 },
      "dense duplicated"  => ->(i : Int64) { i // 3 },
      "sparse unique"     => ->(i : Int64) { (i &* 0x9E3779B97F4A7C15_u64.to_i64!) },
      "sparse duplicated" => ->(i : Int64) { ((i // 2) &* 0x9E3779B97F4A7C15_u64.to_i64!) },
    }.each do |label, key|
      it "matches a brute-force join for #{label} keys" do
        [1, 4].each do |parts|
          with_session(parts) do |session, pool|
            build = (0_i64...3_000_i64).map { |i| i % 97 == 0 ? nil : key.call(i) }.to_a
            probe = (0_i64...5_000_i64).map { |i| i % 89 == 0 ? nil : key.call(i &* 7 % 4_500) }.to_a
            build_v = (0_i64...3_000_i64).to_a
            probe_v = (0_i64...5_000_i64).to_a
            int_table(session, pool, "a", ["pk", "pv"], rows_of(probe, probe_v), batches: 5)
            int_table(session, pool, "b", ["bk", "bv"], rows_of(build, build_v), batches: 3)

            by_key = Hash(Int64, Array(Int64)).new { |h, k| h[k] = [] of Int64 }
            build.each_with_index { |k, i| by_key[k] << i.to_i64 if k }
            inner = [] of Array(Int64?)
            left = [] of Array(Int64?)
            probe.each_with_index do |k, i|
              if k && (m = by_key[k]?)
                m.each { |bv| inner << [i.to_i64, bv] of Int64?; left << [i.to_i64, bv] of Int64? }
              else
                left << [i.to_i64, nil] of Int64?
              end
            end
            probe_keys = probe.compact.to_set
            full = left + build.each_with_index.reject { |k, _| k && probe_keys.includes?(k) }.map { |_, i| [nil, i.to_i64] of Int64? }.to_a

            sorted(query(session, "SELECT pv, bv FROM a JOIN b ON pk = bk")).should eq(sorted(inner))
            sorted(query(session, "SELECT pv, bv FROM a LEFT JOIN b ON pk = bk")).should eq(sorted(left))
            sorted(query(session, "SELECT pv, bv FROM a FULL JOIN b ON pk = bk")).should eq(sorted(full))
            sorted(query(session, "SELECT pv FROM a WHERE pk IN (SELECT bk FROM b WHERE bk IS NOT NULL)"))
              .should eq(sorted(inner.map { |r| [r[0]] of Int64? }.uniq))
            sorted(query(session, "SELECT pv FROM a WHERE NOT EXISTS (SELECT 1 FROM b WHERE bk = pk)"))
              .should eq(sorted(left.select { |r| r[1].nil? }.map { |r| [r[0]] of Int64? }))
          end
        end
      end
    end
  end
end
