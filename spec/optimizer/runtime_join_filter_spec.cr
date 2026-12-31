require "../spec_helper"

private alias Rules = QueryFlow::PhysicalOptimizerRules

# A session whose plans do not filter inside scans.
private def plain_optimizer : QueryFlow::PhysicalOptimizer
  rules = QueryFlow::PhysicalOptimizer.default.rules
  QueryFlow::PhysicalOptimizer.new(rules.reject { |rule| rule.is_a?(Rules::PushFilterIntoScan | Rules::PushRuntimeJoinFilters) })
end

private def int_table(session, pool, name : String, columns : Array(String), rows : Array(Array(Int64?))) : Nil
  schema = Arrow::Schema.new(columns.map { |c| Arrow::Field.new(c, Arrow::DataType.int64, nullable: true) })
  arrays = columns.map_with_index { |_, ci| Arrow::Int64Array.from_nullable(rows.map(&.[ci]), pool: pool).as(Arrow::ColumnArray) }
  session.register_batches("src_#{name}", schema, [Arrow::RecordBatch.new(schema, arrays)])
  options = QueryFlow::IOFormat::Parquet::WriterOptions.new(row_group_size: 60)
  session.write_parquet(session.sql("SELECT * FROM src_#{name}"), "mem://#{name}.parquet", options)
  session.deregister_table("src_#{name}", release_memory: true)
  session.register_parquet(name, "mem://#{name}.parquet")
end

private def with_sessions(partitions : Int32, seed : Int32, &)
  with_checked_pool do |pool|
    config = QueryFlow::SessionConfig.new(target_partitions: partitions)
    sessions = {QueryFlow::PhysicalOptimizer.default, plain_optimizer}.map do |optimizer|
      session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool), config: config, physical_optimizer: optimizer)
      rng = Random.new(seed)
      key = ->(limit : Int32) { (rng.rand(15) == 0 ? nil : rng.rand(limit).to_i64).as(Int64?) }
      int_table(session, pool, "fact", ["f_id", "f_dim", "f_mid", "f_v"], Array.new(500) { |i| [i.to_i64, key.call(200), key.call(80), rng.rand(100).to_i64] of Int64? })
      int_table(session, pool, "dim", ["d_id", "d_kind", "d_mid"], Array.new(200) { |i| [i.to_i64, rng.rand(12).to_i64, key.call(80)] of Int64? })
      int_table(session, pool, "mid", ["m_id", "m_v"], Array.new(80) { |i| [i.to_i64, rng.rand(12).to_i64] of Int64? })
      session
    end
    yield *sessions
  end
end

private def rows_of(session, sql : String) : Array(String)
  batches = session.collect(session.sql(sql))
  rows = batches.flat_map do |raw|
    batch = Arrow::Kernels.compact(raw)
    raw.release
    read = Array.new(batch.row_count) { |r| batch.columns.join("|") { |c| c.as(Arrow::Int64Array)[r].to_s } }
    batch.release
    read
  end
  rows.sort!
end

# Queries, and whether a join key filter should reach a scan of `fact`.
private QUERIES = {
  "SELECT * FROM fact WHERE f_dim IN (SELECT f_dim FROM fact GROUP BY f_dim HAVING SUM(f_v) > 250)"                                                           => nil,
  "SELECT f_id, d_id FROM fact JOIN dim ON f_dim = d_id WHERE d_id IN (SELECT f_dim FROM fact GROUP BY f_dim HAVING COUNT(*) > 4)"                            => nil,
  "SELECT * FROM fact JOIN dim ON f_dim = d_id WHERE d_kind = 3"                                                                                              => true,
  "SELECT * FROM dim JOIN fact ON f_dim = d_id WHERE d_kind = 3 AND f_v < 50"                                                                                 => true,
  "SELECT * FROM fact JOIN dim ON f_dim = d_id AND f_v > d_kind * 10 WHERE d_kind = 3"                                                                        => true,
  "SELECT * FROM fact JOIN dim ON f_dim = d_id AND f_mid = d_mid WHERE d_kind < 2"                                                                            => true,
  "SELECT * FROM fact LEFT JOIN (SELECT * FROM dim WHERE d_kind = 3) AS d ON f_dim = d_id"                                                                    => false,
  "SELECT * FROM (SELECT * FROM dim WHERE d_kind = 3) AS d LEFT JOIN fact ON f_dim = d_id"                                                                    => true,
  "SELECT * FROM fact RIGHT JOIN (SELECT * FROM dim WHERE d_kind = 3) AS d ON f_dim = d_id"                                                                   => true,
  "SELECT * FROM fact FULL JOIN (SELECT * FROM dim WHERE d_kind = 3) AS d ON f_dim = d_id"                                                                    => false,
  "SELECT * FROM fact WHERE f_dim IN (SELECT d_id FROM dim WHERE d_kind = 3)"                                                                                 => true,
  "SELECT * FROM fact WHERE NOT EXISTS (SELECT 1 FROM dim WHERE d_id = f_dim AND d_kind = 3)"                                                                 => false,
  "SELECT * FROM dim WHERE d_kind = 3 AND NOT EXISTS (SELECT 1 FROM fact WHERE d_id = f_dim)"                                                                 => true,
  "SELECT * FROM dim WHERE d_kind = 3 AND EXISTS (SELECT 1 FROM fact WHERE d_id = f_dim AND f_v > d_mid)"                                                     => true,
  "SELECT f_id, d_id, m_id FROM fact JOIN dim ON f_dim = d_id JOIN mid ON f_mid = m_id WHERE m_v = 3 AND d_kind < 6"                                          => true,
  "SELECT f_id, m_id FROM fact JOIN dim ON f_dim = d_id JOIN mid ON d_mid = m_id WHERE m_v = 3"                                                               => true,
  "SELECT * FROM (SELECT f_dim, SUM(f_v) AS s, COUNT(*) AS c FROM fact GROUP BY f_dim) AS f JOIN dim ON f_dim = d_id WHERE d_kind = 3"                        => true,
  "SELECT * FROM (SELECT f_dim + 1 AS k, f_v FROM fact) AS f JOIN dim ON k = d_id WHERE d_kind = 3"                                                           => false,
  "SELECT * FROM (SELECT f_dim AS k, f_v FROM fact UNION ALL SELECT m_id, m_v FROM mid) AS f JOIN dim ON k = d_id WHERE d_kind = 3"                           => nil,
  "SELECT * FROM (SELECT f_dim AS k, f_v FROM fact ORDER BY f_v, f_id LIMIT 90) AS f JOIN dim ON k = d_id WHERE d_kind = 3"                                   => false,
  "SELECT * FROM (SELECT f_dim AS k, ROW_NUMBER() OVER (PARTITION BY f_mid ORDER BY f_id) AS n FROM fact) AS f JOIN dim ON k = d_id WHERE d_kind = 3"         => false,
  "SELECT * FROM (SELECT f_id, f_dim, m_v FROM fact LEFT JOIN mid ON f_mid = m_id) AS f JOIN dim ON f_dim = d_id WHERE d_kind = 3"                            => true,
  "SELECT * FROM (SELECT f_id, m_id FROM fact LEFT JOIN mid ON f_mid = m_id) AS f JOIN dim ON m_id = d_id WHERE d_kind = 3"                                   => nil,
  "SELECT * FROM fact JOIN dim ON f_dim = d_id WHERE d_kind = 99"                                                                                             => true,
  "WITH f AS (SELECT * FROM fact WHERE f_v < 60) SELECT a.f_id, b.f_id FROM f AS a JOIN dim ON a.f_dim = d_id JOIN f AS b ON a.f_id = b.f_v WHERE d_kind = 3" => nil,
}

describe Rules::PushRuntimeJoinFilters do
  [1, 4].each do |partitions|
    it "never changes results with #{partitions} partitions" do
      2.times do |seed|
        with_sessions(partitions, seed) do |filtering, plain|
          QUERIES.each do |sql, reaches_fact|
            {sql, rows_of(filtering, sql)}.should eq({sql, rows_of(plain, sql)})
            next if reaches_fact.nil?
            plan = filtering.create_physical_plan(filtering.sql(sql).build).explain
            scan = plan.lines.select { |line| line.includes?("fact.parquet") }.join
            {sql, scan.includes?("runtime_filters=")}.should eq({sql, reaches_fact})
          end
        end
      end
    end
  end

  it "does not make scans wait for a build side that holds most keys" do
    with_sessions(4, 1) do |filtering, _|
      filtering.create_physical_plan(filtering.sql("SELECT * FROM fact JOIN dim ON f_dim = d_id").build).explain.should_not contain("runtime_filters")
    end
  end

  it "passes on errors of the build side" do
    with_sessions(4, 1) do |filtering, _|
      context = QueryFlow::TaskContext.new(filtering.runtime_env, scan_bytes_limit: 10_i64)
      plan = filtering.create_physical_plan(filtering.sql("SELECT * FROM fact JOIN dim ON f_dim = d_id WHERE d_kind = 3").build)
      plan.explain.should contain("runtime_filters=[f_dim]")
      expect_raises(QueryFlow::ScanLimitError) { plan.execute(0, context).collect_batches }
      10.times { Fiber.yield }
    end
  end

  it "does not leave scans waiting if the query stops early" do
    with_sessions(4, 1) do |filtering, _|
      5.times do
        stream = filtering.execute_stream(filtering.sql("SELECT * FROM fact JOIN dim ON f_dim = d_id WHERE d_kind = 3"))
        stream.close
      end
      sleep 50.milliseconds
    end
  end
end

describe Rules::PushFilterIntoScan do
  it "keeps filters that stop at a limit or are not above a scan" do
    with_sessions(1, 1) do |filtering, _|
      explain = ->(sql : String) { filtering.create_physical_plan(filtering.sql(sql).build).explain }
      explain.call("SELECT * FROM fact WHERE f_v < 5").should_not contain("FilterExec")
      explain.call("SELECT * FROM fact WHERE f_v < 5 LIMIT 3").should contain("FilterExec")
      explain.call("SELECT f_dim, COUNT(*) AS c FROM fact GROUP BY f_dim HAVING COUNT(*) > 2").should contain("FilterExec")
    end
  end
end
