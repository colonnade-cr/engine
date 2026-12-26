require "../spec_helper"

describe "Querious::IOFormat::PredicateTranslator and ArrowBatchStreamAdapter" do
  schema = Arrow::Schema.new([
    Arrow::Field.new("id", Arrow::DataType.int64, nullable: true),
    Arrow::Field.new("u", Arrow::DataType.uint32, nullable: true),
    Arrow::Field.new("price", Arrow::DataType.float64, nullable: true),
    Arrow::Field.new("tag", Arrow::DataType.utf8_view, nullable: true),
    Arrow::Field.new("flag", Arrow::DataType.boolean, nullable: true),
  ])

  it "translates comparisons, reversed operands, IS NULL/IS NOT NULL, AND/OR, and De Morgan NOT" do
    col = ->(name : String) { Querious::ColumnExpr.new(name).as(Querious::LogicalExpr) }
    lit_i64 = ->(v : Int64) { Querious::LiteralExpr.new(Querious::ScalarValue.from(v)).as(Querious::LogicalExpr) }
    lit_str = ->(v : String) { Querious::LiteralExpr.new(Querious::ScalarValue.from(v)).as(Querious::LogicalExpr) }

    # Reversed operand: 100 < id  ==>  id > 100
    rev = Querious::BinaryExpr.new(lit_i64.call(100_i64), Querious::BinaryOp::Lt, col.call("id"))
    preds = Querious::IOFormat::PredicateTranslator.to_predicates([rev] of Querious::LogicalExpr, schema)
    preds.should eq([Arrow::Predicate.gt("id", 100_i64)])

    # IS NULL / IS NOT NULL and NOT pushdown
    is_null = Querious::IsNullExpr.new(col.call("tag"), negated: false)
    not_is_null = Querious::NotExpr.new(is_null)
    Querious::IOFormat::PredicateTranslator.to_predicates([is_null, not_is_null] of Querious::LogicalExpr, schema)
      .should eq([Arrow::Predicate.is_null("tag"), Arrow::Predicate.is_not_null("tag")])

    # De Morgan: NOT (id = 5 AND tag = 'a') ==> (id != 5 OR tag != 'a')
    conj = Querious::BinaryExpr.new(
      Querious::BinaryExpr.new(col.call("id"), Querious::BinaryOp::Eq, lit_i64.call(5_i64)),
      Querious::BinaryOp::And,
      Querious::BinaryExpr.new(col.call("tag"), Querious::BinaryOp::Eq, lit_str.call("a")),
    )
    not_conj = Querious::NotExpr.new(conj)
    Querious::IOFormat::PredicateTranslator.to_predicates([not_conj] of Querious::LogicalExpr, schema)
      .should eq([Arrow::Predicate.or(Arrow::Predicate.neq("id", 5_i64), Arrow::Predicate.neq("tag", "a"))])

    # De Morgan: NOT (id < 10 OR id > 20) ==> (id >= 10 AND id <= 20)
    disj = Querious::BinaryExpr.new(
      Querious::BinaryExpr.new(col.call("id"), Querious::BinaryOp::Lt, lit_i64.call(10_i64)),
      Querious::BinaryOp::Or,
      Querious::BinaryExpr.new(col.call("id"), Querious::BinaryOp::Gt, lit_i64.call(20_i64)),
    )
    not_disj = Querious::NotExpr.new(disj)
    Querious::IOFormat::PredicateTranslator.to_predicates([not_disj] of Querious::LogicalExpr, schema)
      .should eq([Arrow::Predicate.and(Arrow::Predicate.gte("id", 10_i64), Arrow::Predicate.lte("id", 20_i64))])
  end

  it "converts decimal literals only when that is exact" do
    decimals = Arrow::Schema.new([
      Arrow::Field.new("price", Arrow::DataType.decimal128(15, 2), nullable: true),
      Arrow::Field.new("wide", Arrow::DataType.decimal128(30, 2), nullable: true),
    ])
    translate = ->(name : String, value : Querious::ScalarValue) do
      filter = Querious::BinaryExpr.new(Querious::ColumnExpr.new(name), Querious::BinaryOp::Gt, Querious::LiteralExpr.new(value))
      Querious::IOFormat::PredicateTranslator.to_predicates([filter] of Querious::LogicalExpr, decimals)
    end
    decimal = ->(unscaled : Int32, scale : Int32) { Querious::ScalarValue.new(Arrow::DataType.decimal128(18, scale), unscaled.to_i128) }

    translate.call("price", Querious::ScalarValue.from(24_i64)).should eq([Arrow::Predicate.gt("price", 2400_i128)])
    translate.call("price", Querious::ScalarValue.from(0.07)).should eq([Arrow::Predicate.gt("price", 7_i128)])
    translate.call("price", decimal.call(15, 1)).should eq([Arrow::Predicate.gt("price", 150_i128)])
    translate.call("wide", decimal.call(15, 1)).should eq([Arrow::Predicate.gt("wide", 150_i128)])

    # Rounding these could skip row groups holding matching rows.
    translate.call("price", Querious::ScalarValue.from(0.075)).should be_empty
    translate.call("price", Querious::ScalarValue.from(Float64::NAN)).should be_empty
    translate.call("price", decimal.call(75, 3)).should be_empty
    # Neighbouring wide decimals can compare equal as Float64.
    translate.call("wide", Querious::ScalarValue.from(0.07)).should be_empty
  end

  it "preserves SQL IN / NOT IN empty-list and NULL semantics" do
    col = Querious::ColumnExpr.new("id").as(Querious::LogicalExpr)
    lit_1 = Querious::LiteralExpr.new(Querious::ScalarValue.from(1_i64)).as(Querious::LogicalExpr)
    lit_2 = Querious::LiteralExpr.new(Querious::ScalarValue.from(2_i64)).as(Querious::LogicalExpr)
    lit_null = Querious::LiteralExpr.new(Querious::ScalarValue.null).as(Querious::LogicalExpr)

    # Empty IN () => AlwaysFalse; empty NOT IN () => cannot prune (empty)
    in_empty = Querious::InListExpr.new(col, [] of Querious::LogicalExpr, negated: false)
    not_in_empty = Querious::InListExpr.new(col, [] of Querious::LogicalExpr, negated: true)
    Querious::IOFormat::PredicateTranslator.to_predicates([in_empty] of Querious::LogicalExpr, schema)
      .should eq([Arrow::Predicate.always_false])
    Querious::IOFormat::PredicateTranslator.to_predicates([not_in_empty] of Querious::LogicalExpr, schema)
      .should be_empty

    # IN (NULL) => AlwaysFalse; IN (1, NULL, 2) => IN (1, 2)
    in_only_null = Querious::InListExpr.new(col, [lit_null], negated: false)
    in_with_null = Querious::InListExpr.new(col, [lit_1, lit_null, lit_2], negated: false)
    Querious::IOFormat::PredicateTranslator.to_predicates([in_only_null] of Querious::LogicalExpr, schema)
      .should eq([Arrow::Predicate.always_false])
    Querious::IOFormat::PredicateTranslator.to_predicates([in_with_null] of Querious::LogicalExpr, schema)
      .should eq([Arrow::Predicate.in_list("id", [1_i64, 2_i64])])

    # NOT IN (1, NULL) => AlwaysFalse; NOT IN (1, 2) => NOT IN (1, 2)
    not_in_with_null = Querious::InListExpr.new(col, [lit_1, lit_null], negated: true)
    not_in_clean = Querious::InListExpr.new(col, [lit_1, lit_2], negated: true)
    Querious::IOFormat::PredicateTranslator.to_predicates([not_in_with_null] of Querious::LogicalExpr, schema)
      .should eq([Arrow::Predicate.always_false])
    Querious::IOFormat::PredicateTranslator.to_predicates([not_in_clean] of Querious::LogicalExpr, schema)
      .should eq([Arrow::Predicate.not_in_list("id", [1_i64, 2_i64])])
  end

  it "adapts Arrow::BatchStream with scan-byte accounting, Watermark::MAX, cancellation, and deterministic close" do
    with_checked_pool do |pool|
      s = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
      b1 = Arrow::RecordBatch.new(s, [Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool)] of Arrow::ColumnArray)
      inner = Arrow::ArrayBatchStream.new(s, [b1])
      ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))

      adapter = Querious::IOFormat::ArrowBatchStreamAdapter.new(inner, ctx, bounded: true)
      m1 = adapter.next_message
      m1.should be_a(Arrow::RecordBatch)
      m1.as(Arrow::RecordBatch).release
      ctx.scanned_bytes.should be > 0_i64

      adapter.next_message.should eq(Querious::Watermark::MAX)
      adapter.next_message.should be_a(Querious::EndOfStream)
      # Idempotent close after EOS
      adapter.close
      adapter.next_message.should be_a(Querious::EndOfStream)

      # Cooperative cancellation stops before reading next batch
      b2 = Arrow::RecordBatch.new(s, [Arrow::Int64Array.from_values([3_i64], pool: pool)] of Arrow::ColumnArray)
      inner2 = Arrow::ArrayBatchStream.new(s, [b2])
      ctx2 = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))
      ctx2.cancel
      adapter2 = Querious::IOFormat::ArrowBatchStreamAdapter.new(inner2, ctx2, bounded: true)
      adapter2.next_message.should be_a(Querious::EndOfStream)
      adapter2.close
    end
  end
end
