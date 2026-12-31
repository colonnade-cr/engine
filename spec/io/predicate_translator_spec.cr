require "../spec_helper"

describe "QueryFlow::IOFormat::PredicateTranslator and ArrowBatchStreamAdapter" do
  schema = Arrow::Schema.new([
    Arrow::Field.new("id", Arrow::DataType.int64, nullable: true),
    Arrow::Field.new("u", Arrow::DataType.uint32, nullable: true),
    Arrow::Field.new("price", Arrow::DataType.float64, nullable: true),
    Arrow::Field.new("tag", Arrow::DataType.utf8_view, nullable: true),
    Arrow::Field.new("flag", Arrow::DataType.boolean, nullable: true),
  ])

  it "translates comparisons, reversed operands, IS NULL/IS NOT NULL, AND/OR, and De Morgan NOT" do
    col = ->(name : String) { QueryFlow::ColumnExpr.new(name).as(QueryFlow::LogicalExpr) }
    lit_i64 = ->(v : Int64) { QueryFlow::LiteralExpr.new(QueryFlow::ScalarValue.from(v)).as(QueryFlow::LogicalExpr) }
    lit_str = ->(v : String) { QueryFlow::LiteralExpr.new(QueryFlow::ScalarValue.from(v)).as(QueryFlow::LogicalExpr) }

    # Reversed operand: 100 < id  ==>  id > 100
    rev = QueryFlow::BinaryExpr.new(lit_i64.call(100_i64), QueryFlow::BinaryOp::Lt, col.call("id"))
    preds = QueryFlow::IOFormat::PredicateTranslator.to_predicates([rev] of QueryFlow::LogicalExpr, schema)
    preds.should eq([Arrow::Predicate.gt("id", 100_i64)])

    # IS NULL / IS NOT NULL and NOT pushdown
    is_null = QueryFlow::IsNullExpr.new(col.call("tag"), negated: false)
    not_is_null = QueryFlow::NotExpr.new(is_null)
    QueryFlow::IOFormat::PredicateTranslator.to_predicates([is_null, not_is_null] of QueryFlow::LogicalExpr, schema)
      .should eq([Arrow::Predicate.is_null("tag"), Arrow::Predicate.is_not_null("tag")])

    # De Morgan: NOT (id = 5 AND tag = 'a') ==> (id != 5 OR tag != 'a')
    conj = QueryFlow::BinaryExpr.new(
      QueryFlow::BinaryExpr.new(col.call("id"), QueryFlow::BinaryOp::Eq, lit_i64.call(5_i64)),
      QueryFlow::BinaryOp::And,
      QueryFlow::BinaryExpr.new(col.call("tag"), QueryFlow::BinaryOp::Eq, lit_str.call("a")),
    )
    not_conj = QueryFlow::NotExpr.new(conj)
    QueryFlow::IOFormat::PredicateTranslator.to_predicates([not_conj] of QueryFlow::LogicalExpr, schema)
      .should eq([Arrow::Predicate.or(Arrow::Predicate.neq("id", 5_i64), Arrow::Predicate.neq("tag", "a"))])

    # De Morgan: NOT (id < 10 OR id > 20) ==> (id >= 10 AND id <= 20)
    disj = QueryFlow::BinaryExpr.new(
      QueryFlow::BinaryExpr.new(col.call("id"), QueryFlow::BinaryOp::Lt, lit_i64.call(10_i64)),
      QueryFlow::BinaryOp::Or,
      QueryFlow::BinaryExpr.new(col.call("id"), QueryFlow::BinaryOp::Gt, lit_i64.call(20_i64)),
    )
    not_disj = QueryFlow::NotExpr.new(disj)
    QueryFlow::IOFormat::PredicateTranslator.to_predicates([not_disj] of QueryFlow::LogicalExpr, schema)
      .should eq([Arrow::Predicate.and(Arrow::Predicate.gte("id", 10_i64), Arrow::Predicate.lte("id", 20_i64))])
  end

  it "converts decimal literals only when that is exact" do
    decimals = Arrow::Schema.new([
      Arrow::Field.new("price", Arrow::DataType.decimal128(15, 2), nullable: true),
      Arrow::Field.new("wide", Arrow::DataType.decimal128(30, 2), nullable: true),
    ])
    translate = ->(name : String, value : QueryFlow::ScalarValue) do
      filter = QueryFlow::BinaryExpr.new(QueryFlow::ColumnExpr.new(name), QueryFlow::BinaryOp::Gt, QueryFlow::LiteralExpr.new(value))
      QueryFlow::IOFormat::PredicateTranslator.to_predicates([filter] of QueryFlow::LogicalExpr, decimals)
    end
    decimal = ->(unscaled : Int32, scale : Int32) { QueryFlow::ScalarValue.new(Arrow::DataType.decimal128(18, scale), unscaled.to_i128) }

    translate.call("price", QueryFlow::ScalarValue.from(24_i64)).should eq([Arrow::Predicate.gt("price", 2400_i128)])
    translate.call("price", QueryFlow::ScalarValue.from(0.07)).should eq([Arrow::Predicate.gt("price", 7_i128)])
    translate.call("price", decimal.call(15, 1)).should eq([Arrow::Predicate.gt("price", 150_i128)])
    translate.call("wide", decimal.call(15, 1)).should eq([Arrow::Predicate.gt("wide", 150_i128)])

    # Rounding these could skip row groups holding matching rows.
    translate.call("price", QueryFlow::ScalarValue.from(0.075)).should be_empty
    translate.call("price", QueryFlow::ScalarValue.from(Float64::NAN)).should be_empty
    translate.call("price", decimal.call(75, 3)).should be_empty
    # Neighbouring wide decimals can compare equal as Float64.
    translate.call("wide", QueryFlow::ScalarValue.from(0.07)).should be_empty
  end

  it "preserves SQL IN / NOT IN empty-list and NULL semantics" do
    col = QueryFlow::ColumnExpr.new("id").as(QueryFlow::LogicalExpr)
    lit_1 = QueryFlow::LiteralExpr.new(QueryFlow::ScalarValue.from(1_i64)).as(QueryFlow::LogicalExpr)
    lit_2 = QueryFlow::LiteralExpr.new(QueryFlow::ScalarValue.from(2_i64)).as(QueryFlow::LogicalExpr)
    lit_null = QueryFlow::LiteralExpr.new(QueryFlow::ScalarValue.null).as(QueryFlow::LogicalExpr)

    # Empty IN () => AlwaysFalse; empty NOT IN () => cannot prune (empty)
    in_empty = QueryFlow::InListExpr.new(col, [] of QueryFlow::LogicalExpr, negated: false)
    not_in_empty = QueryFlow::InListExpr.new(col, [] of QueryFlow::LogicalExpr, negated: true)
    QueryFlow::IOFormat::PredicateTranslator.to_predicates([in_empty] of QueryFlow::LogicalExpr, schema)
      .should eq([Arrow::Predicate.always_false])
    QueryFlow::IOFormat::PredicateTranslator.to_predicates([not_in_empty] of QueryFlow::LogicalExpr, schema)
      .should be_empty

    # IN (NULL) => AlwaysFalse; IN (1, NULL, 2) => IN (1, 2)
    in_only_null = QueryFlow::InListExpr.new(col, [lit_null], negated: false)
    in_with_null = QueryFlow::InListExpr.new(col, [lit_1, lit_null, lit_2], negated: false)
    QueryFlow::IOFormat::PredicateTranslator.to_predicates([in_only_null] of QueryFlow::LogicalExpr, schema)
      .should eq([Arrow::Predicate.always_false])
    QueryFlow::IOFormat::PredicateTranslator.to_predicates([in_with_null] of QueryFlow::LogicalExpr, schema)
      .should eq([Arrow::Predicate.in_list("id", [1_i64, 2_i64])])

    # NOT IN (1, NULL) => AlwaysFalse; NOT IN (1, 2) => NOT IN (1, 2)
    not_in_with_null = QueryFlow::InListExpr.new(col, [lit_1, lit_null], negated: true)
    not_in_clean = QueryFlow::InListExpr.new(col, [lit_1, lit_2], negated: true)
    QueryFlow::IOFormat::PredicateTranslator.to_predicates([not_in_with_null] of QueryFlow::LogicalExpr, schema)
      .should eq([Arrow::Predicate.always_false])
    QueryFlow::IOFormat::PredicateTranslator.to_predicates([not_in_clean] of QueryFlow::LogicalExpr, schema)
      .should eq([Arrow::Predicate.not_in_list("id", [1_i64, 2_i64])])
  end

  it "adapts Arrow::BatchStream with scan-byte accounting, Watermark::MAX, cancellation, and deterministic close" do
    with_checked_pool do |pool|
      s = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
      b1 = Arrow::RecordBatch.new(s, [Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool)] of Arrow::ColumnArray)
      inner = Arrow::ArrayBatchStream.new(s, [b1])
      ctx = QueryFlow::TaskContext.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))

      adapter = QueryFlow::IOFormat::ArrowBatchStreamAdapter.new(inner, ctx, bounded: true)
      m1 = adapter.next_message
      m1.should be_a(Arrow::RecordBatch)
      m1.as(Arrow::RecordBatch).release
      ctx.scanned_bytes.should be > 0_i64

      adapter.next_message.should eq(QueryFlow::Watermark::MAX)
      adapter.next_message.should be_a(QueryFlow::EndOfStream)
      # Idempotent close after EOS
      adapter.close
      adapter.next_message.should be_a(QueryFlow::EndOfStream)

      # Cooperative cancellation stops before reading next batch
      b2 = Arrow::RecordBatch.new(s, [Arrow::Int64Array.from_values([3_i64], pool: pool)] of Arrow::ColumnArray)
      inner2 = Arrow::ArrayBatchStream.new(s, [b2])
      ctx2 = QueryFlow::TaskContext.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
      ctx2.cancel
      adapter2 = QueryFlow::IOFormat::ArrowBatchStreamAdapter.new(inner2, ctx2, bounded: true)
      adapter2.next_message.should be_a(QueryFlow::EndOfStream)
      adapter2.close
    end
  end
end
