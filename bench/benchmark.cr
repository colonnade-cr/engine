require "json"
require "../src/querious-engine"

module BenchHarness
  record Result,
    name : String,
    iterations : Int32,
    min_ms : Float64,
    median_ms : Float64,
    p95_ms : Float64,
    ops_per_sec : Float64,
    items_per_sec : Float64,
    unit : String

  def self.run(
    name : String,
    items_per_iter : Int64,
    unit : String,
    warmup : Int32 = 2,
    iterations : Int32 = 10,
    reps : Int32 = 1,
    &block : -> Int64
  ) : Result
    sink = 0_i64
    warmup.times do
      reps.times { sink &+= yield }
    end

    samples = Array(Float64).new(iterations)
    iterations.times do
      t0 = Time.instant
      reps.times { sink &+= yield }
      elapsed_ms = (Time.instant - t0).total_milliseconds / reps.to_f64
      samples << elapsed_ms
    end

    raise "unreachable" if sink == Int64::MIN

    sorted = samples.sort
    n = sorted.size
    min_ms = sorted.first
    median_ms = n.odd? ? sorted[n // 2] : (sorted[n // 2 - 1] + sorted[n // 2]) / 2.0
    p95_idx = Math.min(n - 1, ((0.95 * n).ceil.to_i - 1).clamp(0, n - 1))
    p95_ms = sorted[p95_idx]
    ops_per_sec = median_ms > 0.0 ? 1000.0 / median_ms : 0.0
    items_per_sec = items_per_iter.to_f64 * ops_per_sec

    Result.new(name, iterations, min_ms, median_ms, p95_ms, ops_per_sec, items_per_sec, unit)
  end

  private def self.round_ms(v : Float64) : Float64
    v < 0.1 ? v.round(6) : v.round(4)
  end

  def self.emit(shard : String, results : Array(Result), json_mode : Bool) : Nil
    if json_mode
      JSON.build(STDOUT) do |json|
        json.object do
          json.field "shard", shard
          json.field "benchmarks" do
            json.array do
              results.each do |r|
                json.object do
                  json.field "name", r.name
                  json.field "iterations", r.iterations
                  json.field "min_ms", round_ms(r.min_ms)
                  json.field "median_ms", round_ms(r.median_ms)
                  json.field "p95_ms", round_ms(r.p95_ms)
                  json.field "ops_per_sec", r.ops_per_sec.round(2)
                  json.field "items_per_sec", r.items_per_sec.round(2)
                  json.field "unit", r.unit
                end
              end
            end
          end
        end
      end
      STDOUT.puts
    else
      puts "=== #{shard} ==="
      printf "%-30s %5s %10s %10s %10s %12s %16s\n",
        "Benchmark", "Iters", "Min (ms)", "Med (ms)", "P95 (ms)", "Ops/s", "Throughput"
      puts "-" * 99
      results.each do |r|
        printf "%-30s %5d %10.4f %10.4f %10.4f %12.1f %12.1f %s\n",
          r.name, r.iterations, r.min_ms, r.median_ms, r.p95_ms, r.ops_per_sec, r.items_per_sec, r.unit
      end
    end
  end
end

alias C = Querious::Columnar

json_mode = ARGV.includes?("--json")
results = [] of BenchHarness::Result
pool = C::MemoryPool.new

begin
  session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))

  # ---------------------------------------------------------------------------
  # 1. sql_filter_aggregate_100k
  # ---------------------------------------------------------------------------
  n_agg = 100_000
  spans_schema = C::Schema.new([
    C::Field.new("service", C::DataType.utf8_view, nullable: false),
    C::Field.new("duration_ms", C::DataType.float64, nullable: false),
  ])
  services = Array(String).new(20) { |i| "svc-#{i < 10 ? "0#{i}" : i}-prod" }

  spans_batches = Array(C::RecordBatch).new(10) do |b|
    base = b * 10_000
    svcs = Array(String).new(10_000) { |i| services[(base + i) % services.size] }
    durs = Array(Float64).new(10_000) do |i|
      v = ((base + i).to_u64 &* 2654435761_u64) % 200_u64
      v.to_f64 + 0.5
    end
    C::RecordBatch.new(spans_schema, [
      C::Utf8ViewArray.from_values(svcs, pool: pool).as(C::ColumnArray),
      C::Float64Array.from_values(durs, pool: pool).as(C::ColumnArray),
    ])
  end
  spans_tbl = session.register_batches("spans", spans_schema, spans_batches)

  # ---------------------------------------------------------------------------
  # 2. sql_hash_join_50k_x_10k
  # ---------------------------------------------------------------------------
  n_probe = 50_000
  n_build = 10_000

  probe_schema = C::Schema.new([
    C::Field.new("event_id", C::DataType.int64, nullable: false),
    C::Field.new("service_id", C::DataType.int64, nullable: false),
    C::Field.new("latency_ms", C::DataType.float64, nullable: false),
  ])
  build_schema = C::Schema.new([
    C::Field.new("id", C::DataType.int64, nullable: false),
    C::Field.new("name", C::DataType.utf8_view, nullable: false),
    C::Field.new("tier", C::DataType.int64, nullable: false),
  ])

  probe_batches = Array(C::RecordBatch).new(5) do |b|
    base = b * 10_000
    eids = Array(Int64).new(10_000) { |i| (base + i).to_i64 }
    sids = Array(Int64).new(10_000) { |i| (((base + i).to_u64 &* 11400714819323198485_u64) >> 32).to_i64 % n_build.to_i64 }
    lats = Array(Float64).new(10_000) { |i| ((base + i) % 500).to_f64 * 0.25 }
    C::RecordBatch.new(probe_schema, [
      C::Int64Array.from_values(eids, pool: pool).as(C::ColumnArray),
      C::Int64Array.from_values(sids, pool: pool).as(C::ColumnArray),
      C::Float64Array.from_values(lats, pool: pool).as(C::ColumnArray),
    ])
  end
  build_batch = C::RecordBatch.new(build_schema, [
    C::Int64Array.from_values(Array(Int64).new(n_build) { |i| i.to_i64 }, pool: pool).as(C::ColumnArray),
    C::Utf8ViewArray.from_values(Array(String).new(n_build) { |i| "service-endpoint-#{i}" }, pool: pool).as(C::ColumnArray),
    C::Int64Array.from_values(Array(Int64).new(n_build) { |i| (i % 4).to_i64 }, pool: pool).as(C::ColumnArray),
  ])

  probe_tbl = session.register_batches("events", probe_schema, probe_batches)
  build_tbl = session.register_batches("services", build_schema, [build_batch])

  # ---------------------------------------------------------------------------
  # 3. sql_window_partition_50k
  # ---------------------------------------------------------------------------
  n_win = 50_000
  win_schema = C::Schema.new([
    C::Field.new("service", C::DataType.utf8_view, nullable: false),
    C::Field.new("ts", C::DataType.int64, nullable: false),
    C::Field.new("val", C::DataType.float64, nullable: false),
  ])
  win_services = Array(String).new(50) { |i| "svc-win-#{i}" }
  win_batches = Array(C::RecordBatch).new(5) do |b|
    base = b * 10_000
    svcs = Array(String).new(10_000) { |i| win_services[(base + i) % win_services.size] }
    tss = Array(Int64).new(10_000) { |i| 1_700_000_000_i64 + ((base + i) // win_services.size).to_i64 * 10_i64 }
    vals = Array(Float64).new(10_000) { |i| ((base + i) % 1000).to_f64 * 0.5 }
    C::RecordBatch.new(win_schema, [
      C::Utf8ViewArray.from_values(svcs, pool: pool).as(C::ColumnArray),
      C::Int64Array.from_values(tss, pool: pool).as(C::ColumnArray),
      C::Float64Array.from_values(vals, pool: pool).as(C::ColumnArray),
    ])
  end
  win_tbl = session.register_batches("metrics", win_schema, win_batches)

  begin
    agg_sql = <<-SQL
      SELECT
        service,
        COUNT(*) AS cnt,
        AVG(duration_ms) AS avg_dur,
        APPROX_PERCENTILE(duration_ms, 0.95) AS p95_dur
      FROM spans
      WHERE duration_ms > 50
      GROUP BY service
      ORDER BY cnt DESC
    SQL

    results << BenchHarness.run("sql_filter_aggregate_100k", n_agg.to_i64, "rows/s", warmup: 2, iterations: 10) do
      out = session.collect(session.sql(agg_sql))
      begin
        out.sum(&.row_count).to_i64
      ensure
        out.each(&.release)
      end
    end

    join_sql = <<-SQL
      SELECT e.event_id, s.name, e.latency_ms, s.tier
      FROM events e
      INNER JOIN services s ON e.service_id = s.id
    SQL

    results << BenchHarness.run("sql_hash_join_50k_x_10k", n_probe.to_i64, "rows/s", warmup: 2, iterations: 10) do
      out = session.collect(session.sql(join_sql))
      begin
        out.sum(&.row_count).to_i64
      ensure
        out.each(&.release)
      end
    end

    win_sql = <<-SQL
      SELECT
        service,
        ts,
        ROW_NUMBER() OVER (PARTITION BY service ORDER BY ts DESC) AS rn,
        SUM(val) OVER (PARTITION BY service ORDER BY ts ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS rolling_sum
      FROM metrics
    SQL

    results << BenchHarness.run("sql_window_partition_50k", n_win.to_i64, "rows/s", warmup: 2, iterations: 7) do
      out = session.collect(session.sql(win_sql))
      begin
        out.sum(&.row_count).to_i64
      ensure
        out.each(&.release)
      end
    end
  ensure
    win_tbl.release
    build_tbl.release
    probe_tbl.release
    spans_tbl.release
  end

  if pool.used_bytes != 0_i64 || pool.live_allocations != 0_i64
    raise "Memory leak detected in querious-engine benchmark: used_bytes=#{pool.used_bytes}, live_allocations=#{pool.live_allocations}"
  end
ensure
  pool.trim_cache
end

BenchHarness.emit("querious-engine", results, json_mode)
