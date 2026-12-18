require "../spec_helper"

private def collect_i64(session : Querious::Session, sql : String, col : Int32 = 0) : Array(Int64?)
  out = [] of Int64?
  batches = session.collect(session.sql(sql))
  begin
    batches.each do |b|
      arr = b[col].as(Querious::Columnar::Int64Array)
      if sel = b.selection
        ptr = sel.indices_ptr
        sel.length.times { |k| out << arr[ptr[k].to_i32] }
      else
        b.physical_row_count.times { |r| out << arr[r] }
      end
    end
  ensure
    batches.each(&.release)
  end
  out
end

private def collect_str(session : Querious::Session, sql : String, col : Int32 = 0) : Array(String?)
  out = [] of String?
  batches = session.collect(session.sql(sql))
  begin
    batches.each do |b|
      arr = b[col].as(Querious::Columnar::Utf8ViewArray)
      if sel = b.selection
        ptr = sel.indices_ptr
        sel.length.times { |k| out << arr[ptr[k].to_i32] }
      else
        b.physical_row_count.times { |r| out << arr[r] }
      end
    end
  ensure
    batches.each(&.release)
  end
  out
end

private def exec_ddl(session : Querious::Session, sql : String) : Nil
  batches = session.collect(session.sql(sql))
  batches.each(&.release)
end

describe "DataFusion SQL, Optimizer, Operators, Extensibility, information_schema & DataFrame Parity" do
  it "executes DDL/DML/Utility statements (CREATE TABLE/VIEW/EXTERNAL, CTAS, INSERT, DROP, VALUES, COPY, SHOW, DESCRIBE, SET)" do
    with_checked_pool do |pool|
      mem_store = Querious::IOStore::MemoryObjectStore.new
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      session.register_object_store("mem", mem_store)

      # Standalone VALUES and FROM (VALUES ...)
      collect_i64(session, "VALUES (10), (20), (30)").should eq([10_i64, 20_i64, 30_i64])
      collect_i64(session, "SELECT a + b FROM (VALUES (1, 2), (3, 4)) AS v(a, b)").should eq([3_i64, 7_i64])

      # CREATE TABLE + INSERT VALUES + INSERT SELECT + CTAS
      exec_ddl(session, "CREATE TABLE items (id BIGINT NOT NULL, name VARCHAR, price DOUBLE)")
      collect_i64(session, "INSERT INTO items VALUES (1, 'apple', 1.5), (2, 'banana', 2.0)").should eq([2_i64])
      collect_i64(session, "INSERT INTO items (id, name) VALUES (3, 'cherry')").should eq([1_i64])
      collect_i64(session, "SELECT id FROM items ORDER BY id").should eq([1_i64, 2_i64, 3_i64])

      exec_ddl(session, "CREATE TABLE items_copy AS SELECT id, name FROM items WHERE id <= 2")
      collect_i64(session, "INSERT INTO items_copy SELECT id, name FROM items WHERE id = 3").should eq([1_i64])
      collect_str(session, "SELECT name FROM items_copy ORDER BY id").should eq(["apple", "banana", "cherry"])

      # CREATE OR REPLACE VIEW
      exec_ddl(session, "CREATE VIEW active_items AS SELECT id, name FROM items WHERE id > 1")
      collect_str(session, "SELECT name FROM active_items ORDER BY id").should eq(["banana", "cherry"])
      exec_ddl(session, "CREATE OR REPLACE VIEW active_items (item_id, item_name) AS SELECT id, name FROM items WHERE id = 1")
      collect_str(session, "SELECT item_name FROM active_items").should eq(["apple"])

      # COPY TO CSV & NDJSON + CREATE EXTERNAL TABLE
      collect_i64(session, "COPY (SELECT id, name FROM items ORDER BY id) TO 'mem:///items.csv' OPTIONS (format 'csv', header 'true')").should eq([3_i64])
      collect_i64(session, "COPY items_copy TO 'mem:///items.ndjson' OPTIONS (format 'ndjson')").should eq([3_i64])
      exec_ddl(session, "CREATE EXTERNAL TABLE ext_csv STORED AS CSV LOCATION 'mem:///items.csv'")
      collect_str(session, "SELECT name FROM ext_csv ORDER BY id").should eq(["apple", "banana", "cherry"])
      exec_ddl(session, "CREATE EXTERNAL TABLE ext_json STORED AS NDJSON LOCATION 'mem:///items.ndjson'")
      collect_str(session, "SELECT name FROM ext_json ORDER BY id").should eq(["apple", "banana", "cherry"])

      # SHOW TABLES, SHOW COLUMNS, DESCRIBE, SHOW FUNCTIONS, SET, SHOW key, SHOW ALL
      tables = collect_str(session, "SHOW TABLES", col: 2)
      tables.includes?("items").should be_true
      tables.includes?("active_items").should be_true

      collect_str(session, "DESCRIBE items", col: 0).should eq(["id", "name", "price"])
      collect_str(session, "SHOW COLUMNS FROM items", col: 0).should eq(["id", "name", "price"])
      collect_str(session, "SHOW FUNCTIONS", col: 0).includes?("bool_and").should be_true

      exec_ddl(session, "SET batch_size = 2048")
      collect_str(session, "SHOW batch_size", col: 1).should eq(["2048"])
      collect_str(session, "SHOW ALL", col: 0).includes?("batch_size").should be_true

      # DROP VIEW / DROP TABLE (releasing MemoryTable buffers!)
      exec_ddl(session, "DROP VIEW active_items")
      exec_ddl(session, "DROP VIEW IF EXISTS active_items")
      exec_ddl(session, "DROP TABLE ext_csv")
      exec_ddl(session, "DROP TABLE ext_json")
      exec_ddl(session, "DROP TABLE items_copy")
      exec_ddl(session, "DROP TABLE items")
      exec_ddl(session, "DROP TABLE IF EXISTS items")
    end
  end

  it "executes WITH RECURSIVE CTEs (counting, cycle safety via UNION, max iterations limit, CTE column aliases)" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

      # Counting 1..6 with UNION ALL and CTE column alias list
      res = collect_i64(session, <<-SQL)
        WITH RECURSIVE cnt(n) AS (
          SELECT 1
          UNION ALL
          SELECT n + 1 FROM cnt WHERE n < 6
        )
        SELECT n FROM cnt ORDER BY n
      SQL
      res.should eq([1_i64, 2_i64, 3_i64, 4_i64, 5_i64, 6_i64])

      # Cycle safety with UNION (deduplication terminates even with cycle 1 -> 2 -> 3 -> 1!)
      exec_ddl(session, "CREATE TABLE edges (src BIGINT, dst BIGINT)")
      collect_i64(session, "INSERT INTO edges VALUES (1, 2), (2, 3), (3, 1)").should eq([3_i64])
      begin
        reached = collect_i64(session, <<-SQL)
          WITH RECURSIVE reach(node) AS (
            SELECT 1
            UNION
            SELECT e.dst FROM edges e JOIN reach r ON e.src = r.node
          )
          SELECT node FROM reach ORDER BY node
        SQL
        reached.should eq([1_i64, 2_i64, 3_i64])

        # Max iteration bound raises ExecutionError on unbounded UNION ALL
        exec_ddl(session, "SET max_recursive_cte_iterations = 5")
        expect_raises(Querious::ExecutionError, /maximum iterations/) do
          batches = session.collect(session.sql(<<-SQL))
            WITH RECURSIVE inf(n) AS (
              SELECT 1
              UNION ALL
              SELECT n + 1 FROM inf
            )
            SELECT n FROM inf
          SQL
          batches.each(&.release)
        end
      ensure
        exec_ddl(session, "DROP TABLE edges")
      end
    end
  end

  it "executes GROUPING SETS, ROLLUP, CUBE, and GROUPING()" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      exec_ddl(session, "CREATE TABLE sales (region VARCHAR, cat VARCHAR, amt BIGINT)")
      collect_i64(session, "INSERT INTO sales VALUES ('E', 'A', 10), ('E', 'B', 20), ('W', 'A', 30)").should eq([3_i64])
      begin
        # ROLLUP(region, cat) -> 3 detail + 2 region subtotals + 1 grand total = 6 rows
        r_batches = session.collect(session.sql("SELECT region, cat, SUM(amt) AS total, GROUPING(region, cat) AS gid FROM sales GROUP BY ROLLUP(region, cat)"))
        begin
          rows = [] of {String?, String?, Int64?, Int64?}
          r_batches.each do |b|
            b.row_count.times do |r|
              rows << {
                b[0].as(Querious::Columnar::Utf8ViewArray)[r],
                b[1].as(Querious::Columnar::Utf8ViewArray)[r],
                b[2].as(Querious::Columnar::Int64Array)[r],
                b[3].as(Querious::Columnar::Int64Array)[r],
              }
            end
          end
          rows.size.should eq(6)
          rows.includes?({nil, nil, 60_i64, 3_i64}).should be_true
          rows.includes?({"E", nil, 30_i64, 1_i64}).should be_true
          rows.includes?({"W", nil, 30_i64, 1_i64}).should be_true
          rows.includes?({"E", "A", 10_i64, 0_i64}).should be_true
        ensure
          r_batches.each(&.release)
        end

        # CUBE(region, cat) -> 3 detail + 2 region + 2 cat + 1 grand total = 8 rows
        c_batches = session.collect(session.sql("SELECT region, cat, SUM(amt) FROM sales GROUP BY CUBE(region, cat)"))
        begin
          c_batches.sum(&.row_count).should eq(8)
        ensure
          c_batches.each(&.release)
        end

        # GROUPING SETS ((region), (cat)) -> 2 + 2 = 4 rows
        g_batches = session.collect(session.sql("SELECT region, cat, SUM(amt) FROM sales GROUP BY GROUPING SETS ((region), (cat))"))
        begin
          g_batches.sum(&.row_count).should eq(4)
        ensure
          g_batches.each(&.release)
        end
      ensure
        exec_ddl(session, "DROP TABLE sales")
      end
    end
  end

  it "executes USING, NATURAL JOIN, non-equi outer joins, correlated IN/NOT IN & scalar subqueries, scalar >1 row error, and ident normalization" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      exec_ddl(session, "CREATE TABLE a (id BIGINT, val BIGINT)")
      exec_ddl(session, "CREATE TABLE b (id BIGINT, score BIGINT)")
      collect_i64(session, "INSERT INTO a VALUES (1, 10), (2, 20), (3, 30)").should eq([3_i64])
      collect_i64(session, "INSERT INTO b VALUES (1, 5), (2, 25), (4, 40)").should eq([3_i64])
      begin
        # USING (id) coalesces id into a single column
        u_batches = session.collect(session.sql("SELECT * FROM a JOIN b USING (id) ORDER BY id"))
        begin
          u_batches[0].column_count.should eq(3)
          u_batches[0].schema.column_names.should eq(["id", "val", "score"])
        ensure
          u_batches.each(&.release)
        end

        # NATURAL JOIN
        collect_i64(session, "SELECT id FROM a NATURAL JOIN b ORDER BY id").should eq([1_i64, 2_i64])

        # Non-equi LEFT JOIN (uses NestedLoopJoinExec!)
        nl_batches = session.collect(session.sql("SELECT a.id, b.score FROM a LEFT JOIN b ON a.id = b.id AND a.val < b.score ORDER BY a.id"))
        begin
          scores = [] of Int64?
          nl_batches.each do |b|
            arr = b[1].as(Querious::Columnar::Int64Array)
            b.row_count.times { |r| scores << arr[r] }
          end
          scores.should eq([nil, 25_i64, nil])
        ensure
          nl_batches.each(&.release)
        end

        # Correlated IN and NOT IN
        collect_i64(session, "SELECT a.id FROM a WHERE a.val IN (SELECT b.score + 5 FROM b WHERE b.id = a.id) ORDER BY a.id").should eq([1_i64])
        collect_i64(session, "SELECT a.id FROM a WHERE a.val NOT IN (SELECT b.score + 5 FROM b WHERE b.id = a.id) ORDER BY a.id").should eq([2_i64, 3_i64])

        # Correlated scalar subquery (including COUNT(*) returning 0 for unmatched outer row id=3)
        collect_i64(session, "SELECT (SELECT COUNT(*) FROM b WHERE b.id = a.id) AS c FROM a ORDER BY a.id").should eq([1_i64, 1_i64, 0_i64])
        collect_i64(session, "SELECT (SELECT SUM(b.score) FROM b WHERE b.id = a.id) AS s FROM a ORDER BY a.id").should eq([5_i64, 25_i64, nil])

        # Uncorrelated scalar subquery returning >1 row MUST raise ExecutionError
        expect_raises(Querious::ExecutionError, /more than one row/) do
          bs = session.collect(session.sql("SELECT (SELECT id FROM b)"))
          bs.each(&.release)
        end

        # Case-insensitive identifier normalization preserving quoted "MixedCase"
        exec_ddl(session, "SET enable_ident_normalization = true")
        exec_ddl(session, %(CREATE TABLE "MixedTbl" ("MixedCol" BIGINT, plain_col BIGINT)))
        collect_i64(session, %(INSERT INTO "MixedTbl" VALUES (99, 7))).should eq([1_i64])
        begin
          collect_i64(session, "SELECT ID, VAL FROM A ORDER BY ID").should eq([1_i64, 2_i64, 3_i64])
          collect_i64(session, %(SELECT "MixedCol", PLAIN_COL FROM "MixedTbl")).should eq([99_i64])
        ensure
          exec_ddl(session, %(DROP TABLE "MixedTbl"))
        end
      ensure
        exec_ddl(session, "DROP TABLE a")
        exec_ddl(session, "DROP TABLE b")
      end
    end
  end

  it "applies all new Logical Optimizer Rules (SimplifyExpressions, CSE, EliminateCrossJoin, EliminateOuterJoin, EliminateDuplicatedExpr, UnwrapCastInComparison)" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      exec_ddl(session, "CREATE TABLE t1 (id INT, x BIGINT)")
      exec_ddl(session, "CREATE TABLE t2 (id INT, y BIGINT)")
      collect_i64(session, "INSERT INTO t1 VALUES (1, 10), (2, 20), (3, 30)").should eq([3_i64])
      collect_i64(session, "INSERT INTO t2 VALUES (1, 100), (2, 200)").should eq([2_i64])
      begin
        # 1. EliminateCrossJoin: Filter(CrossJoin) with equi-predicate -> Inner Join
        cj_plan = session.optimize(session.sql("SELECT t1.x, t2.y FROM t1 CROSS JOIN t2 WHERE t1.id = t2.id"))
        cj_plan.explain.includes?("Join: type=Inner").should be_true
        cj_plan.explain.includes?("CrossJoin").should be_false
        collect_i64(session, "SELECT t1.x + t2.y FROM t1 CROSS JOIN t2 WHERE t1.id = t2.id ORDER BY t1.id").should eq([110_i64, 220_i64])

        # 2. EliminateOuterJoin: LEFT JOIN + right-side filter -> Inner Join
        oj_plan = session.optimize(session.sql("SELECT t1.x, t2.y FROM t1 LEFT JOIN t2 ON t1.id = t2.id WHERE t2.y > 150"))
        oj_plan.explain.includes?("Join: type=Inner").should be_true
        collect_i64(session, "SELECT t2.y FROM t1 LEFT JOIN t2 ON t1.id = t2.id WHERE t2.y > 150").should eq([200_i64])

        # 3. UnwrapCastInComparison: CAST(int32_col AS BIGINT) = 2 -> id = 2_i32
        uc_plan = session.optimize(session.sql("SELECT x FROM t1 WHERE CAST(id AS BIGINT) = 2"))
        uc_plan.explain.includes?("CAST(").should be_false
        collect_i64(session, "SELECT x FROM t1 WHERE CAST(id AS BIGINT) = 2").should eq([20_i64])

        # 4. SimplifyExpressions: NOT(NOT(x > 5)) AND x > 15 AND x IN (20) -> simplified & correct
        collect_i64(session, "SELECT x FROM t1 WHERE NOT (NOT (x > 5)) AND x > 15 AND x IN (20)").should eq([20_i64])
        # Unsatisfiable range x > 20 AND x < 10 -> EmptyRelation
        empty_plan = session.optimize(session.sql("SELECT x FROM t1 WHERE x > 20 AND x < 10"))
        empty_plan.explain.includes?("EmptyRelation").should be_true

        # 5. CommonSubexprEliminate: repeated (x + 1) hoisted into __cse_0
        cse_plan = session.optimize(session.sql("SELECT (x + 1) * 2 AS a, (x + 1) * 3 AS b FROM t1"))
        cse_plan.explain.includes?("__cse_0").should be_true
        collect_i64(session, "SELECT (x + 1) * 2 AS a FROM t1 ORDER BY x").should eq([22_i64, 42_i64, 62_i64])

        # 6. EliminateDuplicatedExpr in ORDER BY
        dup_plan = session.optimize(session.sql("SELECT x FROM t1 ORDER BY x, x"))
        dup_plan.explain.scan("x ASC").size.should eq(1)
      ensure
        exec_ddl(session, "DROP TABLE t1")
        exec_ddl(session, "DROP TABLE t2")
      end
    end
  end

  it "executes SortMergeJoinExec, SortPreservingMergeExec, BoundedWindowAggExec, and physical optimizer rules (AggregateStatistics, CoalesceBatches, EnforceSorting)" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      exec_ddl(session, "CREATE TABLE left_m (k BIGINT, lv BIGINT)")
      exec_ddl(session, "CREATE TABLE right_m (k BIGINT, rv BIGINT)")
      collect_i64(session, "INSERT INTO left_m VALUES (3, 30), (1, 10), (2, 20), (4, 40)").should eq([4_i64])
      collect_i64(session, "INSERT INTO right_m VALUES (2, 200), (1, 100), (2, 201)").should eq([3_i64])
      begin
        # 1. AggregateStatistics shortcuts global COUNT(*) over MemorySourceExec into ValuesExec!
        cnt_phys = session.create_physical_plan(session.sql("SELECT COUNT(*) FROM left_m"))
        cnt_phys.explain.includes?("ValuesExec").should be_true
        collect_i64(session, "SELECT COUNT(*) FROM left_m").should eq([4_i64])

        # Filtered COUNT(*) must NOT be shortcut to 4!
        collect_i64(session, "SELECT COUNT(*) FROM left_m WHERE k > 2").should eq([2_i64])

        # 2. CoalesceBatches physical rule when configured
        exec_ddl(session, "SET coalesce_batches = true")
        cb_phys = session.create_physical_plan(session.sql("SELECT k FROM left_m WHERE k > 1"))
        cb_phys.explain.includes?("CoalesceBatchesExec").should be_true
        exec_ddl(session, "SET coalesce_batches = false")

        # 3. SortMergeJoinExec + EnforceSorting automatically inserting SortExec on unsorted inputs!
        l_exec = session.create_physical_plan(session.table("left_m"))
        r_exec = session.create_physical_plan(session.table("right_m"))
        out_schema = Querious::Columnar::Schema.new(l_exec.schema.fields + [
          Querious::Columnar::Field.new("k_right", Querious::Columnar::DataType.int64, nullable: true),
          Querious::Columnar::Field.new("rv", Querious::Columnar::DataType.int64, nullable: true),
        ])
        smj = Querious::Physical::SortMergeJoinExec.new(l_exec, r_exec, [0], [0], Querious::JoinType::Left, out_schema)
        opt_smj = Querious::PhysicalOptimizer.default.optimize(smj, Querious::PhysicalOptimizerConfig.new)
        opt_smj.explain.scan("SortExec").size.should eq(2)

        ctx = Querious::TaskContext.new(session.runtime_env)
        smj_batches = opt_smj.execute(0, ctx).collect_batches
        begin
          pairs = [] of {Int64?, Int64?}
          smj_batches.each do |b|
            ka = b[0].as(Querious::Columnar::Int64Array)
            ra = b[3].as(Querious::Columnar::Int64Array)
            b.row_count.times { |r| pairs << {ka[r], ra[r]} }
          end
          pairs.should eq([{1_i64, 100_i64}, {2_i64, 200_i64}, {2_i64, 201_i64}, {3_i64, nil}, {4_i64, nil}])
        ensure
          smj_batches.each(&.release)
        end

        # 4. BoundedWindowAggExec + EnforceSorting automatically inserting SortExec!
        bw_schema = Querious::Columnar::Schema.new(l_exec.schema.fields + [
          Querious::Columnar::Field.new("rn", Querious::Columnar::DataType.int64, nullable: false),
        ])
        wspec = Querious::Physical::PhysicalWindowSpec.new(
          Querious::WindowFunc::RowNumber,
          [] of Querious::PhysicalExpr,
          [] of Querious::PhysicalExpr,
          [Querious::Physical::PhysicalSortExpr.new(Querious::PhysicalColumn.new("k", 0, Querious::Columnar::DataType.int64, false))],
          "rn",
          Querious::Columnar::DataType.int64,
        )
        bw = Querious::Physical::BoundedWindowAggExec.new(l_exec, [wspec], bw_schema)
        opt_bw = Querious::PhysicalOptimizer.default.optimize(bw, Querious::PhysicalOptimizerConfig.new)
        opt_bw.explain.includes?("SortExec").should be_true
        bw_batches = opt_bw.execute(0, ctx).collect_batches
        begin
          rns = [] of Int64?
          bw_batches.each do |b|
            arr = b[2].as(Querious::Columnar::Int64Array)
            b.row_count.times { |r| rns << arr[r] }
          end
          rns.should eq([1_i64, 2_i64, 3_i64, 4_i64])
        ensure
          bw_batches.each(&.release)
        end

        # 5. SortPreservingMergeExec across 2 sorted partitions
        s_schema = Querious::Columnar::Schema.new([Querious::Columnar::Field.new("v", Querious::Columnar::DataType.int64, nullable: false)])
        p0 = Querious::Columnar::RecordBatch.new(s_schema, [Querious::Columnar::Int64Array.from_values([1_i64, 4_i64, 7_i64], pool: pool)] of Querious::Columnar::ColumnArray)
        p1 = Querious::Columnar::RecordBatch.new(s_schema, [Querious::Columnar::Int64Array.from_values([2_i64, 3_i64, 9_i64], pool: pool)] of Querious::Columnar::ColumnArray)
        begin
          src = Querious::Physical::MemorySourceExec.new(s_schema, [p0, p1], partitions: 2)
          se = [Querious::Physical::PhysicalSortExpr.new(Querious::PhysicalColumn.new("v", 0, Querious::Columnar::DataType.int64, false))]
          spm = Querious::Physical::SortPreservingMergeExec.new(src, se)
          merged = spm.execute(0, ctx).collect_batches
          begin
            vals = [] of Int64
            merged.each do |b|
              arr = b[0].as(Querious::Columnar::Int64Array)
              b.row_count.times { |r| vals << arr.raw_value(r) }
            end
            vals.should eq([1_i64, 2_i64, 3_i64, 4_i64, 7_i64, 9_i64])
          ensure
            merged.each(&.release)
          end
        ensure
          p0.release
          p1.release
        end
      ensure
        exec_ddl(session, "DROP TABLE left_m")
        exec_ddl(session, "DROP TABLE right_m")
      end
    end
  end

  it "snapshots and restores HashAggregateExec state on CheckpointBarrier via StateStore" do
    with_checked_pool do |pool|
      store = Querious::MemoryStateStore.new
      env = Querious::RuntimeEnv.new(memory_pool: pool, state_store: store)
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("k", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("v", Querious::Columnar::DataType.int64, nullable: false),
      ])
      out_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("k", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("s", Querious::Columnar::DataType.int64, nullable: true),
      ])

      # Phase 1: stream 1 batch + CheckpointBarrier(epoch: 1) then terminate early
      ch1 = Channel(Querious::StreamMessage).new(4)
      b1 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Utf8ViewArray.from_nullable(["a", "b"], pool: pool),
        Querious::Columnar::Int64Array.from_values([10_i64, 20_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      ch1.send(b1)
      ch1.send(Querious::CheckpointBarrier.new(1_u64))
      ch1.send(Querious::EndOfStream.new)

      src1 = Querious::Physical::ChannelSourceExec.new(schema, ch1)
      grp = [Querious::PhysicalColumn.new("k", 0, Querious::Columnar::DataType.utf8_view, false).as(Querious::PhysicalExpr)]
      spec = [Querious::Physical::PhysicalAggregateSpec.new(Querious::AggregateFunc::Sum, Querious::PhysicalColumn.new("v", 1, Querious::Columnar::DataType.int64, false), "s")]
      agg1 = Querious::Physical::HashAggregateExec.new(src1, grp, spec, out_schema, emit_mode: Querious::EmitMode::Final, operator_id: "agg_ckpt")

      ctx1 = Querious::TaskContext.new(env, state_store: store)
      s1 = agg1.execute(0, ctx1)
      begin
        loop do
          m = s1.next_message
          m.release if m.is_a?(Querious::Columnar::RecordBatch)
          break if m.is_a?(Querious::EndOfStream)
        end
      ensure
        s1.close
      end

      # Phase 2: restore from epoch 1 and feed delta batch ("a" += 5)
      ch2 = Channel(Querious::StreamMessage).new(4)
      b2 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Utf8ViewArray.from_nullable(["a"], pool: pool),
        Querious::Columnar::Int64Array.from_values([5_i64], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      ch2.send(b2)
      ch2.send(Querious::EndOfStream.new)

      src2 = Querious::Physical::ChannelSourceExec.new(schema, ch2)
      agg2 = Querious::Physical::HashAggregateExec.new(src2, grp, spec, out_schema, emit_mode: Querious::EmitMode::Final, operator_id: "agg_ckpt")
      ctx2 = Querious::TaskContext.new(env, state_store: store, restore_epoch: 1_u64)
      res = agg2.execute(0, ctx2).collect_batches
      begin
        totals = {} of String => Int64?
        res.each do |b|
          ka = b[0].as(Querious::Columnar::Utf8ViewArray)
          sa = b[1].as(Querious::Columnar::Int64Array)
          b.row_count.times { |r| totals[ka[r].not_nil!] = sa[r] }
        end
        totals["a"].should eq(15_i64)
        totals["b"].should eq(20_i64)
      ensure
        res.each(&.release)
      end
    end
  end

  it "dispatches custom UDAF, UDWF, and UDTF via SQL" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

      # Register UDAF: sum_plus_100
      session.register_udaf("sum_plus_100", Querious::Columnar::DataType.int64) do |_p|
        Querious::SumGroupsAccumulator(Int64, Int64).new
      end

      # Register UDWF: double_val(v) OVER (...)
      session.register_udwf("double_val", Querious::Columnar::DataType.int64) do |args, part_rows, p|
        arr = args[0].as(Querious::Columnar::Int64Array)
        vals = part_rows.map { |r| arr.null?(r) ? nil : arr.raw_value(r) * 2 }
        Querious::Columnar::Int64Array.from_nullable(vals, pool: p)
      end

      # Register UDTF: range_gen(start, stop)
      session.register_udtf("range_gen") do |args, p|
        s = args[0].value.as(Int64)
        e = args[1].value.as(Int64)
        sch = Querious::Columnar::Schema.new([Querious::Columnar::Field.new("n", Querious::Columnar::DataType.int64, nullable: false)])
        vals = (s..e).to_a
        batch = Querious::Columnar::RecordBatch.new(sch, [Querious::Columnar::Int64Array.from_values(vals, pool: p)] of Querious::Columnar::ColumnArray)
        Querious::MemoryTable.new(sch, [batch])
      end

      # Note: UDTF MemoryTable holds batch; test UDAF + UDWF over VALUES first, then UDTF with explicit release
      collect_i64(session, "SELECT sum_plus_100(v) FROM (VALUES (10), (20), (30)) AS t(v)").should eq([60_i64])
      collect_i64(session, "SELECT double_val(v) OVER (ORDER BY v) FROM (VALUES (3), (5)) AS t(v) ORDER BY v").should eq([6_i64, 10_i64])

      # Test UDTF via a stateless TableProvider (no retained MemoryTable leak!)
      session.register_udtf("seq_tvf") do |args, _p|
        s = args[0].value.as(Int64)
        e = args[1].value.as(Int64)
        sch = Querious::Columnar::Schema.new([Querious::Columnar::Field.new("n", Querious::Columnar::DataType.int64, nullable: false)])
        Querious::InlineRangeTable.new(sch, s, e)
      end
      collect_i64(session, "SELECT x FROM seq_tvf(1, 4) AS g(x) ORDER BY x").should eq([1_i64, 2_i64, 3_i64, 4_i64])
    end
  end

  it "exposes built-in information_schema.{tables,columns,schemata} when enabled" do
    with_checked_pool do |pool|
      cfg = Querious::SessionConfig.new(information_schema: true)
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool), config: cfg)
      exec_ddl(session, "CREATE TABLE users (id BIGINT NOT NULL, email VARCHAR)")
      begin
        schs = collect_str(session, "SELECT schema_name FROM information_schema.schemata ORDER BY schema_name")
        schs.includes?("public").should be_true
        schs.includes?("information_schema").should be_true

        tbls = collect_str(session, "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'")
        tbls.should eq(["users"])

        cols = collect_str(session, "SELECT column_name FROM information_schema.columns WHERE table_name = 'users' ORDER BY ordinal_position")
        cols.should eq(["id", "email"])
      ensure
        exec_ddl(session, "DROP TABLE users")
      end
    end
  end

  it "supports full DataFrame API (select_columns, with_column, with_column_renamed, drop_columns, sort, distinct, set ops, cross_join, window, cache, show, count, write_csv, write_ipc)" do
    with_checked_pool do |pool|
      mem_store = Querious::IOStore::MemoryObjectStore.new
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      session.register_object_store("mem", mem_store)

      exec_ddl(session, "CREATE TABLE df_t (id BIGINT, v BIGINT, extra VARCHAR)")
      collect_i64(session, "INSERT INTO df_t VALUES (1, 10, 'x'), (2, 20, 'y'), (2, 20, 'y'), (3, 30, 'z')").should eq([4_i64])
      begin
        df = session.dataframe("df_t")
          .drop_columns(:extra)
          .distinct
          .with_column(:doubled, Querious.col(:v) * Querious.lit(2_i64))
          .with_column_renamed(:v, :val)
          .select_columns(:id, :val, :doubled)
          .sort(Querious.col(:id))

        df.count.should eq(3_i64)
        table_str = df.show
        table_str.includes?("doubled").should be_true
        table_str.includes?("60").should be_true

        # Cache & release_cache
        cached = df.cache
        begin
          cached.count.should eq(3_i64)
          cached.write_csv("mem:///df_out.csv").should eq(3_i64)
          cached.write_ipc("mem:///df_out.ipc").should eq(3_i64)
        ensure
          cached.release_cache
        end

        # Set ops: union, union_distinct, intersect, except
        d1 = session.sql_df("VALUES (1), (2)")
        d2 = session.sql_df("VALUES (2), (3)")
        d1.union(d2).count.should eq(4_i64)
        d1.union_distinct(d2).count.should eq(3_i64)
        d1.intersect(d2).count.should eq(1_i64)
        d1.except(d2).count.should eq(1_i64)

        # cross_join & window
        d1.cross_join(d2).count.should eq(4_i64)
        win_expr = Querious::WindowExpr.new(
          Querious::WindowFunc::RowNumber,
          [] of Querious::LogicalExpr,
          [] of Querious::LogicalExpr,
          [Querious::SortExpr.new(Querious.col(:id))],
        ).alias("rn")
        wdf = session.dataframe("df_t").select_columns(:id).distinct.window(win_expr)
        wdf.count.should eq(3_i64)
      ensure
        exec_ddl(session, "DROP TABLE df_t")
      end
    end
  end
end

# Lightweight stateless TableProvider helper for UDTF testing with zero leaks
module Querious
  class InlineRangeTable
    include TableProvider
    getter schema : Columnar::Schema

    def initialize(@schema : Columnar::Schema, @start : Int64, @stop : Int64)
    end

    def boundedness : Boundedness
      Boundedness::Bounded
    end

    def scan(projection : Array(Int32)?, filters : Array(LogicalExpr), fetch : Int64?) : ExecutionPlan
      Physical::VirtualTableExec.new("inline_range", @schema, projection, fetch) do |pool|
        vals = (@start..@stop).to_a
        Columnar::RecordBatch.new(@schema, [Columnar::Int64Array.from_values(vals, pool: pool)] of Columnar::ColumnArray)
      end
    end
  end
end
