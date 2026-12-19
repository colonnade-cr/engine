require "file_utils"
require "json"
require "process"
require "../src/querious-engine"

record QuerySpec,
  id : String,
  category : String,
  sql : String,
  ordered : Bool,
  duckdb_sql : String? = nil

enum CellKind
  Null
  Bool
  Num
  Str
end

struct NormCell
  include Comparable(NormCell)

  getter kind : CellKind
  getter bool_val : Bool
  getter num_val : Float64
  getter str_val : String

  def initialize(
    @kind : CellKind,
    @bool_val : Bool = false,
    @num_val : Float64 = 0.0,
    @str_val : String = "",
  )
  end

  def self.null : NormCell
    new(CellKind::Null)
  end

  def self.from_bool(v : Bool) : NormCell
    new(CellKind::Bool, bool_val: v)
  end

  def self.from_num(v : Float64) : NormCell
    new(CellKind::Num, num_val: v)
  end

  def self.from_str(v : String) : NormCell
    new(CellKind::Str, str_val: v)
  end

  def self.from_json(v : JSON::Any) : NormCell
    raw = v.raw
    case raw
    when Nil     then null
    when Bool    then from_bool(raw)
    when Int64   then from_num(raw.to_f64)
    when Float64 then from_num(raw)
    when String  then from_str(raw)
    else              from_str(v.to_json)
    end
  end

  def approx_eq?(other : NormCell) : Bool
    return false unless @kind == other.kind
    case @kind
    when .null? then true
    when .bool? then @bool_val == other.bool_val
    when .str?  then @str_val == other.str_val
    when .num?
      return true if @num_val.nan? && other.num_val.nan?
      return @num_val == other.num_val if @num_val.infinite? || other.num_val.infinite?
      diff = (@num_val - other.num_val).abs
      scale = Math.max(1.0, Math.max(@num_val.abs, other.num_val.abs))
      diff <= 1e-6 * scale
    else
      false
    end
  end

  def <=>(other : NormCell) : Int32
    k = @kind.value <=> other.kind.value
    return k unless k == 0
    case @kind
    when .null? then 0
    when .bool? then (@bool_val ? 1 : 0) <=> (other.bool_val ? 1 : 0)
    when .num?
      # Quantize slightly so sorting unordered float rows is stable across engines
      a = (@num_val * 1_000_000.0).round
      b = (other.num_val * 1_000_000.0).round
      (a <=> b) || 0
    when .str? then @str_val <=> other.str_val
    else            0
    end
  end

  def to_s(io : IO) : Nil
    case @kind
    when .null? then io << "NULL"
    when .bool? then io << @bool_val
    when .num?  then io << @num_val
    when .str?  then io << @str_val.inspect
    end
  end
end

def csv_escape(v : String?) : String
  return "" if v.nil?
  if v.includes?(',') || v.includes?('"') || v.includes?('\n')
    "\"#{v.gsub("\"", "\"\"")}\""
  else
    v
  end
end

def generate_csv_tables(dir : String) : {String, String, String}
  customers_path = File.join(dir, "customers.csv")
  orders_path = File.join(dir, "orders.csv")
  events_path = File.join(dir, "events.csv")

  # 1. customers.csv (40 rows)
  File.open(customers_path, "w") do |io|
    io.puts "id,name,tier,region,score,active"
    seed_customers = [
      {1_i64, "Alice", "gold", "us-east", 95.5, true},
      {2_i64, "Bob", "silver", "us-west", 50.0, true},
      {3_i64, "Charlie", nil, "eu-central", 0.0, false},
      {4_i64, nil, "bronze", "us-east", -10.25, true},
      {5_i64, "O'Brien", "gold", nil, nil, nil},
      {6_i64, "ALICE", "gold", "us-east", 95.5, true},
      {7_i64, "alice_smith", "bronze", "us-west", -0.5, false},
      {8_i64, "Dave_100", "silver", "eu-central", 42.0, true},
      {9_i64, "Eve", "platinum", "us-east", nil, true},
      {nil, "NullIdOne", "gold", "us-east", 15.0, true},
      {nil, "NullIdTwo", nil, nil, nil, nil},
      {10_i64, "Frank", "all_null_group", "us-west", nil, false},
      {11_i64, "Grace", "all_null_group", "us-west", nil, true},
      {12_i64, "Heidi", "silver", "ap-south", 33.25, true},
      {13_i64, "Ivan", "bronze", "eu-central", -100.0, false},
      {14_i64, "Judy", "gold", "us-east", 88.0, true},
    ] of {Int64?, String?, String?, String?, Float64?, Bool?}

    tiers = ["gold", "silver", "bronze", nil] of String?
    regions = ["us-east", "us-west", "eu-central", "ap-south", nil] of String?
    (15..38).each do |i|
      name = i % 9 == 0 ? nil : sprintf("User_%02d", i)
      tier = tiers[i % tiers.size]
      region = regions[i % regions.size]
      score = i % 7 == 0 ? nil : (((i * 17) % 100) - 25.5).round(2)
      active = i % 8 == 0 ? nil : (i % 2 == 0)
      seed_customers << {i.to_i64, name, tier, region, score, active}
    end

    seed_customers.each do |id, name, tier, region, score, active|
      io.puts [
        id ? id.to_s : "",
        csv_escape(name),
        csv_escape(tier),
        csv_escape(region),
        score ? score.to_s : "",
        active.nil? ? "" : (active ? "true" : "false"),
      ].join(',')
    end
  end

  # 2. orders.csv (60 rows)
  File.open(orders_path, "w") do |io|
    io.puts "order_id,customer_id,amount,quantity,status,region"
    statuses = ["paid", "pending", "cancelled", "refunded", nil] of String?
    regions = ["us-east", "us-west", "eu-central", "ap-south", nil] of String?
    (1..60).each do |i|
      cid : Int64? = if i % 15 == 0
        nil
      elsif i % 14 == 0
        999_i64 # unmatched customer_id for LEFT/FULL/ANTI joins
      else
        ((i * 7) % 28 + 1).to_i64
      end
      amount : Float64? = if i % 11 == 0
        nil
      elsif i % 13 == 0
        -12.5
      else
        ((i * 19) % 250 + 5).to_f64 + (i % 4) * 0.25
      end
      qty : Int64? = i % 10 == 0 ? nil : ((i % 9) + 1).to_i64
      status = statuses[i % statuses.size]
      region = regions[i % regions.size]
      io.puts [
        (100 + i).to_s,
        cid ? cid.to_s : "",
        amount ? amount.to_s : "",
        qty ? qty.to_s : "",
        csv_escape(status),
        csv_escape(region),
      ].join(',')
    end
  end

  # 3. events.csv (50 rows)
  File.open(events_path, "w") do |io|
    io.puts "event_id,customer_id,event_type,latency_ms,is_error"
    etypes = ["click", "view", "purchase", "signup", nil] of String?
    (1..50).each do |i|
      cid : Int64? = if i % 12 == 0
        nil
      elsif i % 17 == 0
        888_i64
      else
        ((i * 5) % 25 + 1).to_i64
      end
      et = etypes[i % etypes.size]
      lat : Float64? = i % 9 == 0 ? nil : ((i * 23) % 400 + 1).to_f64 * 0.5
      err : Bool? = i % 8 == 0 ? nil : (i % 5 == 0)
      io.puts [
        (1000 + i).to_s,
        cid ? cid.to_s : "",
        csv_escape(et),
        lat ? lat.to_s : "",
        err.nil? ? "" : (err ? "true" : "false"),
      ].join(',')
    end
  end

  {customers_path, orders_path, events_path}
end

def duckdb_exec(duckdb_bin : String, db_path : String, sql : String) : Nil
  stdout = IO::Memory.new
  stderr = IO::Memory.new
  status = Process.run(duckdb_bin, [db_path], input: IO::Memory.new(sql), output: stdout, error: stderr)
  unless status.success?
    raise "DuckDB exec failed (exit #{status.exit_code}):\nSTDERR: #{stderr}\nSTDOUT: #{stdout}"
  end
end

def duckdb_query(duckdb_bin : String, db_path : String, sql : String) : Array(Array(NormCell))
  stdout = IO::Memory.new
  stderr = IO::Memory.new
  status = Process.run(duckdb_bin, ["-json", db_path, "-c", sql], output: stdout, error: stderr)
  unless status.success?
    raise "DuckDB query failed (exit #{status.exit_code}): #{stderr}\nSQL: #{sql}"
  end
  raw = stdout.to_s.strip
  return [] of Array(NormCell) if raw.empty? || raw == "[]"
  arr = JSON.parse(raw).as_a
  return [] of Array(NormCell) if arr.empty?

  cols = arr[0].as_h.keys
  arr.map do |row_any|
    h = row_any.as_h
    cols.map { |c| NormCell.from_json(h[c]) }
  end
end

def extract_cell(col : Querious::Columnar::ColumnArray, row : Int32) : NormCell
  return NormCell.null if col.null?(row)
  case col
  when Querious::Columnar::Int8Array    then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::Int16Array   then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::Int32Array   then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::Int64Array   then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::UInt8Array   then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::UInt16Array  then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::UInt32Array  then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::UInt64Array  then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::Float32Array then NormCell.from_num(col.raw_value(row).to_f64)
  when Querious::Columnar::Float64Array then NormCell.from_num(col.raw_value(row))
  when Querious::Columnar::BooleanArray then NormCell.from_bool(col.raw_value(row))
  when Querious::Columnar::Utf8ViewArray
    NormCell.from_str(String.new(col.raw_bytes(row)))
  when Querious::Columnar::DictionaryArray
    NormCell.from_str(col.value_string_at(row))
  when Querious::Columnar::NullColumnArray
    NormCell.null
  when Querious::Columnar::ConstantArray
    extract_cell(col.value, 0)
  else
    raise "Unsupported column type in differential extractor: #{col.class}"
  end
end

def querious_query(session : Querious::Session, sql : String) : Array(Array(NormCell))
  batches = session.collect(session.sql(sql))
  rows = [] of Array(NormCell)
  begin
    batches.each do |batch|
      ncols = batch.column_count
      if sel = batch.selection
        sel_ptr = sel.indices_ptr
        sel.length.times do |k|
          r = sel_ptr[k].to_i32
          rows << Array(NormCell).new(ncols) { |c| extract_cell(batch[c], r) }
        end
      else
        batch.physical_row_count.times do |r|
          rows << Array(NormCell).new(ncols) { |c| extract_cell(batch[c], r) }
        end
      end
    end
  ensure
    batches.each(&.release)
  end
  rows
end

def compare_rows(q_rows : Array(Array(NormCell)), d_rows : Array(Array(NormCell)), ordered : Bool) : String?
  unless q_rows.size == d_rows.size
    return "row count mismatch: querious=#{q_rows.size}, duckdb=#{d_rows.size}"
  end
  return nil if q_rows.empty?

  q_cmp = ordered ? q_rows : q_rows.sort
  d_cmp = ordered ? d_rows : d_rows.sort

  q_cmp.size.times do |r|
    qr = q_cmp[r]
    dr = d_cmp[r]
    unless qr.size == dr.size
      return "column count mismatch at row #{r}: querious=#{qr.size}, duckdb=#{dr.size}"
    end
    qr.size.times do |c|
      unless qr[c].approx_eq?(dr[c])
        return "cell mismatch at row #{r}, col #{c}: querious=#{qr[c]}, duckdb=#{dr[c]}\n  querious row: #{qr}\n  duckdb row:   #{dr}"
      end
    end
  end
  nil
end

def build_queries : Array(QuerySpec)
  q = [] of QuerySpec
  add = ->(id : String, cat : String, sql : String, ordered : Bool, duckdb_sql : String?) do
    q << QuerySpec.new(id, cat, sql.strip, ordered, duckdb_sql.try(&.strip))
  end

  # --- 1. Projections & Arithmetic ---
  add.call("proj_01_basic", "projections", "SELECT id, name, score FROM customers", false, nil)
  add.call("proj_02_arith", "projections", "SELECT order_id, amount * quantity AS total, amount + 10.5 AS bumped, -amount AS neg FROM orders", false, nil)
  add.call("proj_03_div_mod", "projections", "SELECT order_id, amount / 2.0 AS half_amt, quantity * 3 - 1 AS q3 FROM orders WHERE quantity IS NOT NULL", false, nil)
  add.call("proj_04_memtable", "projections", "SELECT id, name, score * 2.0 AS doubled FROM customers_mem WHERE id IS NOT NULL ORDER BY id ASC LIMIT 10", true, "SELECT id, name, score * 2.0 AS doubled FROM customers WHERE id IS NOT NULL ORDER BY id ASC LIMIT 10")

  # --- 2. WHERE Predicates & 3VL NULL Logic ---
  add.call("where_01_eq_neq", "where", "SELECT id, name FROM customers WHERE tier = 'gold' AND region != 'ap-south'", false, nil)
  add.call("where_02_range_cmp", "where", "SELECT order_id, amount, quantity FROM orders WHERE amount >= 50.0 AND amount < 200.0 AND quantity > 2 AND quantity <= 8", false, nil)
  add.call("where_03_between", "where", "SELECT id, score FROM customers WHERE score BETWEEN 0.0 AND 90.0", false, nil)
  add.call("where_04_in_list", "where", "SELECT order_id, status FROM orders WHERE status IN ('paid', 'pending')", false, nil)
  add.call("where_05_not_in_list", "where", "SELECT order_id, status FROM orders WHERE status NOT IN ('cancelled', 'refunded')", false, nil)
  add.call("where_06_not_in_with_null", "where", "SELECT order_id, status FROM orders WHERE status NOT IN ('cancelled', NULL)", false, nil)
  add.call("where_07_like", "where", "SELECT id, name FROM customers WHERE name LIKE 'User_%' OR name LIKE '%lice%'", false, nil)
  add.call("where_08_is_null", "where", "SELECT id, name, score FROM customers WHERE score IS NULL OR id IS NULL", false, nil)
  add.call("where_09_is_not_null", "where", "SELECT event_id, customer_id FROM events WHERE customer_id IS NOT NULL AND latency_ms IS NOT NULL", false, nil)
  add.call("where_10_3vl_null_logic", "where", "SELECT id, active, score FROM customers WHERE (active = TRUE OR score > 80.0) AND NOT (active = FALSE)", false, nil)

  # --- 3. Joins (INNER, LEFT, RIGHT, FULL, SEMI, ANTI) ---
  add.call("join_01_inner", "joins", "SELECT o.order_id, c.name, o.amount FROM orders o INNER JOIN customers c ON o.customer_id = c.id", false, nil)
  add.call("join_02_left", "joins", "SELECT o.order_id, o.customer_id, c.name, c.tier FROM orders o LEFT JOIN customers c ON o.customer_id = c.id", false, nil)
  add.call("join_03_right", "joins", "SELECT o.order_id, c.id, c.name FROM orders o RIGHT JOIN customers c ON o.customer_id = c.id", false, nil)
  add.call("join_04_full", "joins", "SELECT o.order_id, o.customer_id, c.id, c.name FROM orders o FULL OUTER JOIN customers c ON o.customer_id = c.id", false, nil)
  add.call(
    "join_05_semi",
    "joins",
    "SELECT c.id, c.name FROM customers c LEFT SEMI JOIN orders o ON c.id = o.customer_id",
    false,
    "SELECT c.id, c.name FROM customers c SEMI JOIN orders o ON c.id = o.customer_id",
  )
  add.call(
    "join_06_anti",
    "joins",
    "SELECT c.id, c.name FROM customers c LEFT ANTI JOIN orders o ON c.id = o.customer_id",
    false,
    "SELECT c.id, c.name FROM customers c ANTI JOIN orders o ON c.id = o.customer_id",
  )
  add.call("join_07_three_way", "joins", "SELECT c.id, o.order_id, e.event_id, e.event_type FROM customers c INNER JOIN orders o ON c.id = o.customer_id INNER JOIN events e ON c.id = e.customer_id WHERE c.id <= 10", false, nil)
  add.call("join_08_left_unmatched", "joins", "SELECT o.order_id, o.customer_id FROM orders o LEFT JOIN customers c ON o.customer_id = c.id WHERE c.id IS NULL", false, nil)

  # --- 4. GROUP BY, HAVING & Aggregates ---
  add.call("agg_01_global", "aggregates", "SELECT COUNT(*) AS cnt, COUNT(score) AS non_null_cnt, SUM(score) AS s, AVG(score) AS a, MIN(score) AS mn, MAX(score) AS mx, MEDIAN(score) AS med FROM customers", false, nil)
  add.call("agg_02_group_1key", "aggregates", "SELECT tier, COUNT(*) AS cnt, COUNT(score) AS scnt, SUM(score) AS s, AVG(score) AS a, MIN(score) AS mn, MAX(score) AS mx FROM customers GROUP BY tier", false, nil)
  add.call("agg_03_group_2key", "aggregates", "SELECT region, status, COUNT(*) AS cnt, SUM(amount) AS total_amt FROM orders GROUP BY region, status", false, nil)
  add.call("agg_04_group_expr", "aggregates", "SELECT CASE WHEN amount >= 100.0 THEN 'high' WHEN amount IS NULL THEN 'missing' ELSE 'low' END AS bucket, COUNT(*) AS cnt, AVG(amount) AS avg_amt FROM orders GROUP BY CASE WHEN amount >= 100.0 THEN 'high' WHEN amount IS NULL THEN 'missing' ELSE 'low' END", false, nil)
  add.call("agg_05_having", "aggregates", "SELECT customer_id, COUNT(*) AS cnt, SUM(amount) AS total_amt FROM orders WHERE customer_id IS NOT NULL GROUP BY customer_id HAVING COUNT(*) >= 2 AND SUM(amount) > 100.0", false, nil)
  add.call("agg_06_median_by_group", "aggregates", "SELECT region, MEDIAN(amount) AS med_amt FROM orders GROUP BY region", false, nil)
  add.call("agg_07_all_null_group", "aggregates", "SELECT tier, COUNT(*) AS cnt, SUM(score) AS s, AVG(score) AS a, MIN(score) AS mn, MAX(score) AS mx, MEDIAN(score) AS med FROM customers WHERE tier = 'all_null_group' GROUP BY tier", false, nil)
  add.call("agg_08_events_agg", "aggregates", "SELECT event_type, COUNT(*) AS cnt, AVG(latency_ms) AS avg_lat, MAX(latency_ms) AS max_lat FROM events GROUP BY event_type HAVING COUNT(*) >= 5", false, nil)

  # --- 5. ORDER BY, LIMIT, OFFSET ---
  add.call("ord_01_asc_nulls_first", "ordering", "SELECT id, score FROM customers WHERE id IS NOT NULL AND id <= 14 ORDER BY score ASC NULLS FIRST, id ASC", true, nil)
  add.call("ord_02_asc_nulls_last", "ordering", "SELECT id, score FROM customers WHERE id IS NOT NULL AND id <= 14 ORDER BY score ASC NULLS LAST, id ASC", true, nil)
  add.call("ord_03_desc_nulls_first", "ordering", "SELECT id, score FROM customers WHERE id IS NOT NULL AND id <= 14 ORDER BY score DESC NULLS FIRST, id ASC", true, nil)
  add.call("ord_04_desc_nulls_last", "ordering", "SELECT id, score FROM customers WHERE id IS NOT NULL AND id <= 14 ORDER BY score DESC NULLS LAST, id ASC", true, nil)
  add.call("ord_05_limit_offset", "ordering", "SELECT order_id, amount FROM orders ORDER BY amount DESC NULLS LAST, order_id ASC LIMIT 10 OFFSET 5", true, nil)

  # --- 6. CTEs & Subqueries ---
  add.call("cte_01_single", "cte_subquery", "WITH high_orders AS (SELECT customer_id, SUM(amount) AS spend FROM orders WHERE status = 'paid' GROUP BY customer_id) SELECT c.id, c.name, h.spend FROM customers c INNER JOIN high_orders h ON c.id = h.customer_id", false, nil)
  add.call("cte_02_chained", "cte_subquery", "WITH valid_orders AS (SELECT customer_id, amount FROM orders WHERE amount IS NOT NULL AND customer_id IS NOT NULL), totals AS (SELECT customer_id, SUM(amount) AS total_amt, COUNT(*) AS cnt FROM valid_orders GROUP BY customer_id) SELECT customer_id, total_amt, cnt FROM totals WHERE cnt >= 2", false, nil)
  add.call("sub_01_exists", "cte_subquery", "SELECT c.id, c.name FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.id AND o.status = 'paid')", false, nil)
  add.call("sub_02_not_exists", "cte_subquery", "SELECT c.id, c.name FROM customers c WHERE NOT EXISTS (SELECT 1 FROM events e WHERE e.customer_id = c.id AND e.event_type = 'purchase')", false, nil)
  add.call("sub_03_in_subquery", "cte_subquery", "SELECT id, name FROM customers WHERE id IN (SELECT customer_id FROM orders WHERE amount > 150.0)", false, nil)
  add.call("sub_04_scalar", "cte_subquery", "SELECT order_id, amount FROM orders WHERE amount > (SELECT AVG(amount) FROM orders)", false, nil)

  # --- 7. CASE WHEN & COALESCE ---
  add.call("expr_01_case_when", "expressions", "SELECT id, CASE WHEN score IS NULL THEN 'unknown' WHEN score >= 80.0 THEN 'top' WHEN score >= 0.0 THEN 'mid' ELSE 'neg' END AS band FROM customers", false, nil)
  add.call("expr_02_coalesce", "expressions", "SELECT id, COALESCE(tier, region, 'fallback') AS label, COALESCE(score, -1.0) AS safe_score FROM customers", false, nil)

  # --- 8. Set Operations ---
  add.call("set_01_union_all", "set_ops", "SELECT region FROM customers WHERE id <= 10 UNION ALL SELECT region FROM orders WHERE order_id <= 110", false, nil)
  add.call("set_02_union_distinct", "set_ops", "SELECT region FROM customers UNION SELECT region FROM orders", false, nil)

  # --- 9. Window Functions ---
  add.call("win_01_row_number", "windows", "SELECT order_id, customer_id, amount, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY order_id ASC) AS rn FROM orders WHERE customer_id IS NOT NULL AND customer_id <= 10", false, nil)
  add.call("win_02_rank", "windows", "SELECT id, tier, score, RANK() OVER (PARTITION BY tier ORDER BY score DESC NULLS LAST) AS rnk FROM customers WHERE id IS NOT NULL", false, nil)
  add.call("win_03_running_sum", "windows", "SELECT order_id, customer_id, amount, SUM(amount) OVER (PARTITION BY customer_id ORDER BY order_id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total FROM orders WHERE customer_id IS NOT NULL AND customer_id <= 12", false, nil)
  add.call("win_04_lag_lead", "windows", "SELECT order_id, customer_id, amount, LAG(amount, 1, -1.0) OVER (PARTITION BY customer_id ORDER BY order_id ASC) AS prev_amt, LEAD(amount, 1, -2.0) OVER (PARTITION BY customer_id ORDER BY order_id ASC) AS next_amt FROM orders WHERE customer_id IS NOT NULL AND customer_id <= 12", false, nil)
  add.call("win_05_first_last_value", "windows", "SELECT order_id, customer_id, FIRST_VALUE(order_id) OVER (PARTITION BY customer_id ORDER BY order_id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS first_oid, LAST_VALUE(order_id) OVER (PARTITION BY customer_id ORDER BY order_id ASC ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS last_oid FROM orders WHERE customer_id IS NOT NULL AND customer_id <= 12", false, nil)

  q
end

puts "=== querious-engine <-> DuckDB CLI Differential SQL Validation ==="

duckdb_bin = Process.find_executable("duckdb") || raise "duckdb CLI not found in PATH"
work_dir = File.tempname("querious_engine_duckdb_diff")
Dir.mkdir_p(work_dir)
pool = Querious::Columnar::MemoryPool.new

begin
  customers_csv, orders_csv, events_csv = generate_csv_tables(work_dir)
  db_path = File.join(work_dir, "diff.duckdb")

  duckdb_exec(duckdb_bin, db_path, <<-SQL)
    CREATE TABLE customers AS
      SELECT * FROM read_csv_auto(
        '#{customers_csv}',
        header=true,
        nullstr='',
        types={'id': 'BIGINT', 'name': 'VARCHAR', 'tier': 'VARCHAR', 'region': 'VARCHAR', 'score': 'DOUBLE', 'active': 'BOOLEAN'}
      );
    CREATE TABLE orders AS
      SELECT * FROM read_csv_auto(
        '#{orders_csv}',
        header=true,
        nullstr='',
        types={'order_id': 'BIGINT', 'customer_id': 'BIGINT', 'amount': 'DOUBLE', 'quantity': 'BIGINT', 'status': 'VARCHAR', 'region': 'VARCHAR'}
      );
    CREATE TABLE events AS
      SELECT * FROM read_csv_auto(
        '#{events_csv}',
        header=true,
        nullstr='',
        types={'event_id': 'BIGINT', 'customer_id': 'BIGINT', 'event_type': 'VARCHAR', 'latency_ms': 'DOUBLE', 'is_error': 'BOOLEAN'}
      );
  SQL

  session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
  session.register_csv("customers", "file://#{customers_csv}")
  session.register_csv("orders", "file://#{orders_csv}")
  session.register_csv("events", "file://#{events_csv}")

  # Also register a MemTable copy of customers to validate MemTable path alongside CsvTable
  mem_batches = session.collect(session.sql("SELECT * FROM customers"))
  mem_schema = session.table("customers").not_nil!.schema
  customers_mem = session.register_batches("customers_mem", mem_schema, mem_batches)

  begin
    queries = build_queries
    passed = 0
    failures = [] of String

    queries.each do |spec|
      begin
        q_rows = querious_query(session, spec.sql)
        d_rows = duckdb_query(duckdb_bin, db_path, spec.duckdb_sql || spec.sql)
        if err = compare_rows(q_rows, d_rows, spec.ordered)
          failures << "[FAIL] #{spec.id} (#{spec.category}): #{err}\n  SQL: #{spec.sql}"
        else
          passed += 1
        end
      rescue ex
        failures << "[ERROR] #{spec.id} (#{spec.category}): #{ex.class}: #{ex.message}\n  SQL: #{spec.sql}"
      end
    end

    puts "  Queries executed: #{queries.size} | Passed: #{passed} | Failed: #{failures.size}"
    unless failures.empty?
      failures.each { |f| STDERR.puts f }
      raise "Differential validation failed on #{failures.size}/#{queries.size} queries"
    end
  ensure
    customers_mem.release
  end

  unless pool.used_bytes == 0_i64 && pool.live_allocations == 0_i64
    raise "MemoryPool leak detected: used_bytes=#{pool.used_bytes}, live_allocations=#{pool.live_allocations}"
  end
  puts "  [PASS] All #{build_queries.size} differential SQL queries matched DuckDB cell-for-cell!"
  puts "  [PASS] Zero MemoryPool leaks (used_bytes=0, live_allocations=0)"
ensure
  FileUtils.rm_rf(work_dir)
end

puts "PASS: querious-engine DuckDB differential SQL validation succeeded!"
