require "file_utils"
require "../spec_helper"

private I64 = Arrow::DataType.int64

private def with_parallel_session(& : QueryFlow::Session, Arrow::MemoryPool ->) : Nil
  pool = Arrow::MemoryPool.new
  env = QueryFlow::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: 4)
  session = QueryFlow::Session.new(env)
  yield session, pool
end

private def register_range(session, pool, name : String, batches : Int32, rows : Int32) : Nil
  schema = Arrow::Schema.new([Arrow::Field.new("k", I64), Arrow::Field.new("v", I64)])
  data = Array(Arrow::RecordBatch).new(batches) do |b|
    keys = Array(Int64?).new(rows) { |i| (b * rows + i).to_i64 }
    Arrow::RecordBatch.new(schema, [
      Arrow::Int64Array.from_nullable(keys, pool: pool),
      Arrow::Int64Array.from_nullable(Array(Int64?).new(rows) { |i| ((b * rows + i) % 10).to_i64 }, pool: pool),
    ] of Arrow::ColumnArray)
  end
  session.register_batches(name, schema, data)
end

private def scalar(session, sql : String) : Int64
  batches = session.collect(session.sql(sql))
  begin
    batches.reject(&.empty?).first[0].as(Arrow::Int64Array).raw_value(0)
  ensure
    batches.each(&.release)
  end
end

# Runs the block and checks it leaves no buffers behind. Abandoned producers
# release theirs from their own fibers, so give them a moment.
private def expect_no_leaks(pool, &) : Nil
  before = pool.used_bytes
  yield
  deadline = Time.instant + 5.seconds
  while pool.used_bytes != before && Time.instant < deadline
    sleep 1.millisecond
  end
  pool.used_bytes.should eq(before)
end

private JOIN = "SELECT o.k FROM other o JOIN big b2 ON o.k = b2.k"

describe "Query cancellation" do
  it "keeps the rest of the query running when a nested LIMIT stops early" do
    with_parallel_session do |session, pool|
      register_range(session, pool, "big", 64, 500)
      register_range(session, pool, "other", 64, 500)
      {
        "SELECT COUNT(*) FROM (#{JOIN} LIMIT 3) x CROSS JOIN big"                                             => 96_000,
        "SELECT COUNT(*) FROM big b JOIN (#{JOIN} LIMIT 3) x ON b.v < x.k + 100000"                           => 96_000,
        "SELECT COUNT(*) FROM (SELECT * FROM (#{JOIN} LIMIT 3) z UNION ALL SELECT v FROM big) q"              => 32_003,
        "SELECT COUNT(*) FROM (SELECT v FROM big UNION ALL SELECT * FROM (#{JOIN} LIMIT 3) z) q"              => 32_003,
        "SELECT COUNT(*) FROM (SELECT k, COUNT(*) AS n FROM other GROUP BY k LIMIT 3) z CROSS JOIN big"       => 96_000,
        "WITH c AS (#{JOIN}) SELECT COUNT(*) FROM (SELECT k FROM c LIMIT 2) a CROSS JOIN (SELECT k FROM c) b" => 64_000,
      }.each do |sql, expected|
        expect_no_leaks(pool) do
          10.times { scalar(session, sql).should eq(expected) }
        end
      end
    end
  end

  it "keeps the rest of the query running when a file scan stops early" do
    path = File.tempname("queryflow-cancel", ".csv")
    File.write(path, String.build { |io| io << "k\n"; 50_000.times { |i| io << i << '\n' } })
    with_parallel_session do |session, pool|
      register_range(session, pool, "big", 64, 500)
      session.register_csv("lines", path)
      10.times { scalar(session, "SELECT COUNT(*) FROM (SELECT k FROM lines LIMIT 3) z CROSS JOIN big").should eq(96_000) }
    end
  ensure
    FileUtils.rm_rf(path) if path
  end

  it "reports the error that stopped the query, not the cancellation it caused" do
    with_parallel_session do |session, pool|
      register_range(session, pool, "big", 64, 500)
      register_range(session, pool, "other", 64, 500)
      session.register_udf("fail_late", I64) do |args, _pool|
        raise ArgumentError.new("bad row") if args[0].as(Arrow::Int64Array).raw_value(0) >= 16_000
        args[0].retain.as(Arrow::ColumnArray)
      end
      [
        "SELECT COUNT(*) FROM big b JOIN (SELECT fail_late(k) AS k FROM other) o ON b.k = o.k",
        "SELECT COUNT(*) FROM (SELECT fail_late(k) AS k FROM big) b JOIN other o ON b.k = o.k",
        "SELECT v, SUM(fail_late(k)) FROM big GROUP BY v",
        "SELECT fail_late(k) AS k FROM big ORDER BY k",
      ].each do |sql|
        expect_no_leaks(pool) do
          10.times { expect_raises(ArgumentError, "bad row") { session.collect(session.sql(sql)).each(&.release) } }
        end
      end
    end
  end

  it "frees join builds still running in the background when the consumer stops" do
    with_parallel_session do |session, pool|
      register_range(session, pool, "big", 64, 500)
      register_range(session, pool, "other", 64, 500)
      sql = "SELECT b.k FROM big b JOIN other o ON b.k = o.k JOIN other p ON o.k = p.k AND o.v = p.v"
      expect_no_leaks(pool) do
        20.times do |i|
          stream = session.execute_stream(session.sql(sql))
          # Closing before, or at some point during, the first batches.
          (i % 3).times { stream.next_message.as?(Arrow::RecordBatch).try(&.release) }
          stream.close
        end
      end
    end
  end

  it "raises instead of returning partial results when the caller cancels" do
    with_parallel_session do |session, pool|
      register_range(session, pool, "big", 256, 500)
      token = QueryFlow::CancellationToken.new
      stream = session.execute_stream(session.sql("SELECT k + 1 AS k FROM big"), token)
      begin
        stream.next_message.as?(Arrow::RecordBatch).try(&.release)
        token.cancel("user request")
        expect_raises(QueryFlow::QueryCancelledError, "user request") { stream.each_batch(&.release) }
      ensure
        stream.close
      end
    end
  end
end

describe QueryFlow::TaskContext do
  it "shares accounting and identity with scoped contexts but not their cancellation" do
    ctx = QueryFlow::TaskContext.new(scan_bytes_limit: 100_i64)
    scope = ctx.scoped
    nested = scope.scoped
    nested.query_id.should eq(ctx.query_id)
    nested.record_scan_bytes!(60_i64)
    ctx.scanned_bytes.should eq(60)
    scope.scanned_bytes.should eq(60)
    expect_raises(QueryFlow::ScanLimitError) { ctx.record_scan_bytes!(60_i64) }

    scope.cancel("done early")
    nested.cancelled?.should be_true
    ctx.cancelled?.should be_false
    expect_raises(QueryFlow::QueryCancelledError, "done early") { nested.check_cancelled! }
  end

  it "stops scoped contexts when the query times out" do
    scope = QueryFlow::TaskContext.new(query_timeout: 1.millisecond).scoped
    sleep 5.milliseconds
    scope.cancelled?.should be_true
    expect_raises(QueryFlow::QueryTimeoutError) { scope.check_cancelled! }
  end
end
