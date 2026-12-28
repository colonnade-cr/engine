require "../spec_helper"

private I64 = Arrow::DataType.int64
private STR = Arrow::DataType.utf8_view

private alias Row = {Int64?, String?, Int64?}
private alias Pair = {Row?, Row?}

private def random_rows(rng : Random, count : Int32, keys : Int32) : Array(Row)
  Array(Row).new(count) do
    key = rng.rand(12) == 0 ? nil : rng.rand(keys).to_i64
    {key, key.try { |k| "key-#{k % 7}-padding-to-spill-inline" }, rng.rand(10) == 0 ? nil : rng.rand(20).to_i64}
  end
end

private def register(session, pool, name : String, rows : Array(Row)) : Nil
  schema = Arrow::Schema.new([
    Arrow::Field.new("k", I64, nullable: true),
    Arrow::Field.new("s", STR, nullable: true),
    Arrow::Field.new("v", I64, nullable: true),
  ])
  batches = rows.each_slice(97).map do |chunk|
    Arrow::RecordBatch.new(schema, [
      Arrow::Int64Array.from_nullable(chunk.map(&.[0]), pool: pool),
      Arrow::Utf8ViewArray.from_nullable(chunk.map(&.[1]), pool: pool),
      Arrow::Int64Array.from_nullable(chunk.map(&.[2]), pool: pool),
    ] of Arrow::ColumnArray)
  end.to_a
  session.register_batches(name, schema, batches)
end

# Reference nested loop: `l.key = r.key AND l.v < r.v`.
private def expected(left : Array(Row), right : Array(Row), type : String, & : Row, Row -> Bool) : Array(String)
  out = [] of Pair
  right_matched = Set(Int32).new
  left.each do |l|
    matches = (0...right.size).to_a.select { |i|
      r = right[i]
      lv, rv = l[2], r[2]
      (yield l, r) && !lv.nil? && !rv.nil? && lv < rv
    }
    right_matched.concat(matches)
    case type
    when "LEFT SEMI" then out << {l, nil} unless matches.empty?
    when "LEFT ANTI" then out << {l, nil} if matches.empty?
    else
      matches.each { |i| out << {l, right[i]} }
      out << {l, nil} if matches.empty? && type.in?("LEFT", "FULL")
    end
  end
  if type.in?("RIGHT", "FULL")
    right.each_with_index { |r, i| out << {nil, r} unless right_matched.includes?(i) }
  end
  semi = type.starts_with?("LEFT ")
  out.map { |l, r| semi ? {l.try(&.[0]), l.try(&.[2])}.to_s : {l.try(&.[0]), l.try(&.[2]), r.try(&.[0]), r.try(&.[2])}.to_s }.sort!
end

private def actual(session, sql : String) : Array(String)
  batches = session.collect(session.sql(sql))
  rows = [] of String
  begin
    batches.each do |batch|
      sel = batch.selection
      batch.row_count.times do |r|
        phys = sel ? sel[r].to_i32 : r
        cells = batch.columns.map { |c| c.null?(phys) ? "nil" : c.as(Arrow::Int64Array).raw_value(phys).to_s }
        rows << "{#{cells.join(", ")}}"
      end
    end
  ensure
    batches.each(&.release)
  end
  rows.sort!
end

private KEYS = {
  "dense integer" => "l.k = r.k",
  "string"        => "l.s = r.s",
  "multiple keys" => "l.k = r.k AND l.s = r.s",
}

describe "HashJoinExec with a residual filter" do
  {1, 4}.each do |partitions|
    KEYS.each do |label, on|
      it "matches a nested loop for every join type on #{label} with #{partitions} partition(s)" do
        rng = Random.new(42)
        with_checked_pool do |pool|
          session = Colonnade::Session.new(Colonnade::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: partitions))
          { {400, 150}, {300, 0}, {0, 100} }.each do |left_count, right_count|
            left = random_rows(rng, left_count, 40)
            right = random_rows(rng, right_count, 60)
            register(session, pool, "l", left)
            register(session, pool, "r", right)
            begin
              ["LEFT", "RIGHT", "FULL", "LEFT SEMI", "LEFT ANTI"].each do |type|
                want = expected(left, right, type) do |a, b|
                  key_eq = !a[0].nil? && a[0] == b[0]
                  str_eq = !a[1].nil? && a[1] == b[1]
                  label == "string" ? str_eq : key_eq
                end
                sql = case type
                      when "LEFT SEMI" then "SELECT l.k, l.v FROM l WHERE EXISTS (SELECT 1 FROM r WHERE #{on} AND l.v < r.v)"
                      when "LEFT ANTI" then "SELECT l.k, l.v FROM l WHERE NOT EXISTS (SELECT 1 FROM r WHERE #{on} AND l.v < r.v)"
                      else                  "SELECT l.k, l.v, r.k AS rk, r.v AS rv FROM l #{type} JOIN r ON #{on} AND l.v < r.v"
                      end
                got = actual(session, sql)
                got.should eq(want), "#{type} #{left_count}x#{right_count}"
              end
            ensure
              session.deregister_table("l", release_memory: true)
              session.deregister_table("r", release_memory: true)
            end
          end
        end
      end
    end
  end

  it "plans outer joins with ON filters as hash joins" do
    with_checked_pool do |pool|
      session = Colonnade::Session.new(Colonnade::RuntimeEnv.new(memory_pool: pool))
      register(session, pool, "l", random_rows(Random.new(1), 10, 5))
      register(session, pool, "r", random_rows(Random.new(2), 10, 5))
      plan = session.create_physical_plan(session.optimize(session.sql("SELECT l.v FROM l LEFT JOIN r ON l.k = r.k AND l.v < r.v"))).explain
      plan.should contain("HashJoinExec: type=Left")
      plan.should contain("filter=")
      plan.should_not contain("NestedLoopJoinExec")
      session.deregister_table("l", release_memory: true)
      session.deregister_table("r", release_memory: true)
    end
  end
end
