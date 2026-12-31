require "../spec_helper"

private alias JoinRow = Array(Int64?)

private def int_batches(pool : Arrow::MemoryPool, schema : Arrow::Schema, rows : Array(JoinRow), batch_size : Int32) : Array(Arrow::RecordBatch)
  rows.each_slice(batch_size).map do |slice|
    cols = Array(Arrow::ColumnArray).new(schema.size) do |ci|
      Arrow::Int64Array.from_nullable(slice.map(&.[ci]), pool: pool).as(Arrow::ColumnArray)
    end
    Arrow::RecordBatch.new(schema, cols, slice.size)
  end.to_a
end

private def text_batches(pool : Arrow::MemoryPool, schema : Arrow::Schema, rows : Array(JoinRow), batch_size : Int32) : Array(Arrow::RecordBatch)
  rows.each_slice(batch_size).map do |slice|
    keys = Arrow::Utf8ViewArray.from_nullable(slice.map(&.[0].try { |v| "key-with-a-long-prefix-#{v}" }), pool: pool)
    values = Arrow::Int64Array.from_nullable(slice.map(&.[1]), pool: pool)
    Arrow::RecordBatch.new(schema, [keys, values] of Arrow::ColumnArray, slice.size)
  end.to_a
end

private def output_rows(batches : Array(Arrow::RecordBatch)) : Array(String)
  rows = [] of String
  batches.each do |raw|
    batch = Arrow::Kernels.compact(raw)
    batch.row_count.times do |r|
      rows << batch.columns.map { |col| col.is_a?(Arrow::Utf8ViewArray) ? col[r].to_s : col.as(Arrow::Int64Array)[r].to_s }.join("|")
    end
    batch.release
  end
  rows.sort!
end

private def random_rows(rng : Random, count : Int32, keys : Int32) : Array(JoinRow)
  Array(JoinRow).new(count) do |i|
    [rng.rand(20) == 0 ? nil : rng.rand(keys).to_i64, rng.rand(10).to_i64] of Int64?
  end
end

# Joins by comparing every pair of rows, as the reference result.
private def nested_loop(type : QueryFlow::JoinType, left : Array(JoinRow), right : Array(JoinRow), filtered : Bool, text : Bool) : Array(String)
  fmt = ->(row : JoinRow) { [text ? row[0].try { |v| "key-with-a-long-prefix-#{v}" } : row[0], row[1]].map(&.to_s).join("|") }
  empty = "|"
  rows = [] of String
  right_matched = Array(Bool).new(right.size, false)
  left.each do |l|
    matched = false
    right.each_with_index do |r, ri|
      next if l[0].nil? || l[0] != r[0]
      next if filtered && !(l[1].not_nil! < r[1].not_nil!)
      matched = right_matched[ri] = true
      rows << "#{fmt.call(l)}|#{fmt.call(r)}" unless type.left_semi? || type.left_anti?
    end
    rows << fmt.call(l) if type.left_semi? ? matched : (type.left_anti? && !matched)
    rows << "#{fmt.call(l)}|#{empty}" if !matched && (type.left? || type.full?)
  end
  if type.right? || type.full?
    right.each_with_index { |r, ri| rows << "#{empty}|#{fmt.call(r)}" unless right_matched[ri] }
  end
  rows.sort!
end

private def check_join(type : QueryFlow::JoinType, left : Array(JoinRow), right : Array(JoinRow), *, build_left : Bool, partitions : Int32, filtered : Bool = false, text : Bool = false)
  pool = Arrow::MemoryPool.new
  key_type = text ? Arrow::DataType.utf8_view : Arrow::DataType.int64
  l_schema = Arrow::Schema.new([Arrow::Field.new("lk", key_type), Arrow::Field.new("lv", Arrow::DataType.int64)])
  r_schema = Arrow::Schema.new([Arrow::Field.new("rk", key_type), Arrow::Field.new("rv", Arrow::DataType.int64)])
  l_batches = text ? text_batches(pool, l_schema, left, 7) : int_batches(pool, l_schema, left, 7)
  r_batches = text ? text_batches(pool, r_schema, right, 7) : int_batches(pool, r_schema, right, 7)
  begin
    l_src = QueryFlow::Physical::MemorySourceExec.new(l_schema, l_batches, partitions: build_left ? 1 : partitions)
    r_src = QueryFlow::Physical::MemorySourceExec.new(r_schema, r_batches, partitions: build_left ? partitions : 1)
    semi = type.left_semi? || type.left_anti?
    out_schema = semi ? l_schema : Arrow::Schema.new(l_schema.fields + r_schema.fields)
    filter = if filtered
               pair = Arrow::Schema.new([l_schema[1], r_schema[1]])
               predicate = QueryFlow::PhysicalExprCompiler.compile(QueryFlow.col("lv") < QueryFlow.col("rv"), pair)
               QueryFlow::Physical::JoinFilter.new(predicate, [1], [1], pair)
             end
    join = QueryFlow::Physical::HashJoinExec.new(l_src, r_src, [0], [0], type, out_schema, build_left: build_left, filter: filter)
    plan = join.output_partitions > 1 ? QueryFlow::Physical::CoalescePartitionsExec.new(join) : join
    env = QueryFlow::RuntimeEnv.new(memory_pool: pool)
    batches = plan.execute(0, QueryFlow::TaskContext.new(env)).collect_batches
    begin
      output_rows(batches).should eq(nested_loop(type, left, right, filtered, text))
    ensure
      batches.each(&.release)
    end
  ensure
    (l_batches + r_batches).each(&.release)
  end
  pool.used_bytes.should eq(0)
end

describe "HashJoinExec build side" do
  QueryFlow::JoinType.each do |type|
    [true, false].each do |build_left|
      it "gives the same #{type} rows as a nested loop with build_left=#{build_left}" do
        rng = Random.new(type.value * 2 + (build_left ? 1 : 0))
        [1, 4].each do |partitions|
          [false, true].each do |filtered|
            [false, true].each do |text|
              check_join(type, random_rows(rng, 60, 25), random_rows(rng, 45, 25), build_left: build_left, partitions: partitions, filtered: filtered, text: text)
            end
          end
        end
      end

      it "handles empty inputs for #{type} with build_left=#{build_left}" do
        rows = random_rows(Random.new(5), 20, 10)
        none = [] of JoinRow
        [1, 4].each do |partitions|
          check_join(type, rows, none, build_left: build_left, partitions: partitions)
          check_join(type, none, rows, build_left: build_left, partitions: partitions)
        end
      end
    end
  end
end
