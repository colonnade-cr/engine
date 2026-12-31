require "../spec_helper"

describe "LIKE patterns with several literal segments" do
  it "matches the regex translation for every pattern, value, and negation" do
    values = ["", "a", "ab", "aba", "abab", "special requests", "requests special", "xspecial  requestsx",
              "specialrequests", "line one special\nline two requests", "héllo wörld", "héwörld", "a%b", "100% of a_b", "aXbXc", "abc", "acb"]
    patterns = ["%special%requests%", "a%b", "a%b%c", "ab%ab", "a%a", "%a%b", "a%b%", "h%w%d", "%é%ö%", "%%a%%b%%",
                "100\\%%b", "%\\%%b", "a%b%c%", "%requests%special%"]

    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("s", Arrow::DataType.utf8_view, nullable: true)])
      cells = values.map(&.as(String?)) + [nil.as(String?)]
      col = Arrow::Utf8ViewArray.from_nullable(cells, pool: pool)
      batch = Arrow::RecordBatch.new(schema, [col.as(Arrow::ColumnArray)])
      column = QueryFlow::PhysicalColumn.new("s", 0, Arrow::DataType.utf8_view, true)

      patterns.each do |pattern|
        re = QueryFlow::PhysicalLike.compile_like_regex(pattern, false)
        [false, true].each do |negated|
          like = QueryFlow::PhysicalLike.new(column, QueryFlow::PhysicalLiteral.new(QueryFlow::ScalarValue.from(pattern)), negated: negated)
          expected = values.map { |v| v.matches?(re) != negated }

          mask = like.evaluate(batch, pool).as(Arrow::BooleanArray)
          values.each_index { |i| {pattern, values[i], mask.raw_value(i)}.should eq({pattern, values[i], expected[i]}) }
          mask.valid?(values.size).should be_false
          mask.release

          sel = like.eval_filter_indices(batch, nil, pool).not_nil!
          Array.new(sel.length) { |i| sel[i].to_i32 }.should eq(expected.each_index.select { |i| expected[i] }.to_a)
          sel.release
        end
      end
      batch.release
    end
  end
end
