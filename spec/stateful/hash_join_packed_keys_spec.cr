require "../spec_helper"

# Joins on several integer columns pack them into one key when their ranges
# allow it. These check the packed and fallback paths against a nested loop.

private alias Key = {Int128?, Int128?}

private def int_array(type : Arrow::DataType, values : Array(Int128?), pool) : Arrow::ColumnArray
  case type.kind
  when .int32?  then Arrow::Int32Array.from_nullable(values.map(&.try(&.to_i32)), pool: pool)
  when .uint32? then Arrow::UInt32Array.from_nullable(values.map(&.try(&.to_u32)), pool: pool)
  when .uint64? then Arrow::UInt64Array.from_nullable(values.map(&.try(&.to_u64)), pool: pool)
  else               Arrow::Int64Array.from_nullable(values.map(&.try(&.to_i64)), pool: pool)
  end
end

private def register(session, pool, name : String, types : {Arrow::DataType, Arrow::DataType}, keys : Array(Key)) : Nil
  schema = Arrow::Schema.new([
    Arrow::Field.new("a", types[0], nullable: true),
    Arrow::Field.new("b", types[1], nullable: true),
    Arrow::Field.new("id", Arrow::DataType.int64),
  ])
  id = -1_i64
  batches = keys.each_slice(61).map do |chunk|
    Arrow::RecordBatch.new(schema, [
      int_array(types[0], chunk.map(&.[0]), pool),
      int_array(types[1], chunk.map(&.[1]), pool),
      Arrow::Int64Array.from_nullable(chunk.map { (id += 1).as(Int64?) }, pool: pool),
    ] of Arrow::ColumnArray)
  end.to_a
  session.register_batches(name, schema, batches)
end

private def expected(left : Array(Key), right : Array(Key), type : String) : Array(String)
  out = [] of String
  seen = Set(Int32).new
  left.each_with_index do |l, i|
    matches = l.includes?(nil) ? [] of Int32 : (0...right.size).to_a.select { |j| right[j] == l }
    seen.concat(matches)
    case type
    when "LEFT SEMI" then out << "#{i}" unless matches.empty?
    when "LEFT ANTI" then out << "#{i}" if matches.empty?
    else
      matches.each { |j| out << "#{i},#{j}" }
      out << "#{i},nil" if matches.empty? && type.in?("LEFT", "FULL")
    end
  end
  right.each_index { |j| out << "nil,#{j}" unless seen.includes?(j) } if type.in?("RIGHT", "FULL")
  out.sort!
end

private def actual(session, sql : String) : Array(String)
  batches = session.collect(session.sql(sql))
  rows = [] of String
  batches.each do |batch|
    sel = batch.selection
    batch.row_count.times do |r|
      i = sel ? sel[r].to_i32 : r
      rows << batch.columns.join(",") { |c| c.null?(i) ? "nil" : c.as(Arrow::Int64Array).raw_value(i).to_s }
    end
  end
  rows.sort!
ensure
  batches.try(&.each(&.release))
end

private def random_keys(rng : Random, count : Int32, a : Array(Int128), b : Array(Int128)) : Array(Key)
  Array(Key).new(count) { {rng.rand(10) == 0 ? nil : a.sample(rng), rng.rand(10) == 0 ? nil : b.sample(rng)} }
end

private I32 = Arrow::DataType.int32
private I64 = Arrow::DataType.int64
private U32 = Arrow::DataType.uint32
private U64 = Arrow::DataType.uint64

private def range(from, size : Int32) : Array(Int128)
  Array(Int128).new(size) { |i| from.to_i128 + i }
end

private CASES = {
  "small ranges"                    => { {I64, I64}, range(0, 12), range(100, 6) },
  "negative values and mixed types" => { {I64, I32}, range(-7, 14), range(Int32::MIN, 5) },
  "unsigned values above Int64"     => { {U64, U32}, range(UInt64::MAX - 9, 10), range(UInt32::MAX - 4, 5) },
  "a sparse range"                  => { {I64, I64}, range(0, 10).map(&.*(1_000_003)), range(0, 5) },
  "ranges too wide to pack"         => { {I64, I64}, [Int64::MIN.to_i128, 0_i128, 5_i128, Int64::MAX.to_i128], range(0, 5) },
}

describe "Hash joins on several integer columns" do
  CASES.each do |name, (types, a, b)|
    it "matches a nested loop for #{name}" do
      rng = Random.new(42)
      left = random_keys(rng, 300, a, b)
      # The build side covers only part of each range, so some probes fall outside it.
      right = random_keys(rng, 120, a[0, a.size * 2 // 3], b[1..])
      env = Colonnade::RuntimeEnv.default_parallel(target_partitions: 3)
      [Colonnade::Session.new, Colonnade::Session.new(env)].each do |session|
        pool = session.runtime_env.memory_pool
        register(session, pool, "l", types, left)
        register(session, pool, "r", types, right)
        register(session, pool, "nulls", types, Array(Key).new(5) { |i| {nil, i.to_i128 + b[0]} })
        {"INNER", "LEFT", "RIGHT", "FULL", "LEFT SEMI", "LEFT ANTI"}.each do |type|
          cols = type.in?("LEFT SEMI", "LEFT ANTI") ? "l.id" : "l.id, r.id AS rid"
          actual(session, "SELECT #{cols} FROM l #{type} JOIN r ON l.a = r.a AND l.b = r.b")
            .should eq(expected(left, right, type))
        end
        actual(session, "SELECT l.id FROM l JOIN nulls r ON l.a = r.a AND l.b = r.b").should be_empty
        actual(session, "SELECT l.id FROM l LEFT ANTI JOIN nulls r ON l.a = r.a AND l.b = r.b").size.should eq(300)
      end
    end
  end
end
