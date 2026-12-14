require "../spec_helper"

include Querious::DSL

private class PushdownTestTable
  include Querious::TableProvider

  getter schema : Querious::Columnar::Schema
  @mode : Querious::FilterPushdown

  def initialize(@schema : Querious::Columnar::Schema, @mode : Querious::FilterPushdown)
  end

  def supports_filter_pushdown(filters : Array(Querious::LogicalExpr)) : Array(Querious::FilterPushdown)
    Array(Querious::FilterPushdown).new(filters.size, @mode)
  end

  def scan(projection : Array(Int32)?, filters : Array(Querious::LogicalExpr), fetch : Int64?) : Querious::ExecutionPlan
    Querious::Physical::EmptyExec.new(projection ? @schema.project(projection) : @schema)
  end
end

describe Querious::LogicalOptimizer do
  schema = Querious::Columnar::Schema.new([
    Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp, nullable: false),
    Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: false),
    Querious::Columnar::Field.new("price", Querious::Columnar::DataType.float64, nullable: false),
    Querious::Columnar::Field.new("qty", Querious::Columnar::DataType.int64, nullable: false),
    Querious::Columnar::Field.new("unused", Querious::Columnar::DataType.int64, nullable: true),
  ])

  it "folds constant expressions and eliminates always-true / always-false filters" do
    tbl = PushdownTestTable.new(schema, Querious::FilterPushdown::Unsupported)
    opt = Querious::LogicalOptimizer.default

    # Always-true filter disappears
    p1 = Querious::LogicalPlanBuilder.scan("sales", tbl)
      .filter((lit(2_i64) + lit(3_i64)).eq(5_i64))
      .build
    opt1 = opt.optimize(p1)
    opt1.should be_a(Querious::Plan::TableScan)

    # Always-false filter collapses entire plan to EmptyRelation
    p2 = Querious::LogicalPlanBuilder.scan("sales", tbl)
      .filter((col("price") > 10.0).and(false))
      .project("region", "price")
      .build
    opt2 = opt.optimize(p2)
    opt2.should be_a(Querious::Plan::EmptyRelation)
    opt2.schema.column_names.should eq(["region", "price"])
  end

  it "pushes filters past Projection (remapping aliases) and prunes unused columns" do
    tbl = PushdownTestTable.new(schema, Querious::FilterPushdown::Exact)
    opt = Querious::LogicalOptimizer.default

    plan = Querious::LogicalPlanBuilder.scan("sales", tbl)
      .project(col("region").alias("r"), (col("price") * col("qty")).alias("rev"))
      .filter(col("r").eq("east").and(col("rev") > 100.0))
      .build

    optimized = opt.optimize(plan)
    explained = optimized.explain

    # `r = 'east'` pushed past Projection (remapped to `region = 'east'`) and absorbed by Exact scan!
    explained.should contain("filters=[(region = 'east')]")
    # `rev > 100.0` depends on computed expression so it remains above Projection
    explained.should contain("Filter: (rev > 100.0)")
    # `ts` and `unused` are pruned from TableScan projection
    explained.should contain("projection=[region, price, qty]")
  end

  it "keeps residual Filter when TableProvider reports Inexact pushdown" do
    tbl = PushdownTestTable.new(schema, Querious::FilterPushdown::Inexact)
    opt = Querious::LogicalOptimizer.default

    plan = Querious::LogicalPlanBuilder.scan("sales", tbl)
      .filter(col("price") > 50.0)
      .project("price")
      .build

    optimized = opt.optimize(plan)
    explained = optimized.explain

    explained.should contain("Filter: (price > 50.0)")
    explained.should contain("filters=[(price > 50.0)]")
    explained.should contain("projection=[price]")
  end

  it "never pushes Filter below WatermarkAssign and preserves the watermark column" do
    tbl = PushdownTestTable.new(schema, Querious::FilterPushdown::Exact)
    opt = Querious::LogicalOptimizer.default

    plan = Querious::LogicalPlanBuilder.scan("events", tbl)
      .with_watermark("ts", 5.seconds)
      .filter(col("region").eq("west"))
      .project("price")
      .build

    optimized = opt.optimize(plan)
    explained = optimized.explain

    # Filter must remain ABOVE WatermarkAssign so dropped rows still advance watermarks
    filter_pos = explained.index("Filter: (region = 'west')").not_nil!
    wm_pos = explained.index("WatermarkAssign: col=ts").not_nil!
    filter_pos.should be < wm_pos

    # Scan projection must still keep ts (for watermark), region (for filter), and price (for output),
    # while pruning qty and unused!
    explained.should contain("projection=[ts, region, price]")
  end

  it "composes nested Limits and pushes Limit past Projection into TableScan" do
    tbl = PushdownTestTable.new(schema, Querious::FilterPushdown::Unsupported)
    opt = Querious::LogicalOptimizer.default

    plan = Querious::LogicalPlanBuilder.scan("sales", tbl)
      .project("region", "price")
      .limit(fetch: 50, skip: 10)
      .limit(fetch: 20, skip: 5)
      .build

    optimized = opt.optimize(plan)
    explained = optimized.explain

    # Inner (skip=10, fetch=50) then outer (skip=5, fetch=20) => skip=15, fetch=20
    explained.should contain("Limit: skip=15 fetch=20")
    proj_pos = explained.index("Projection:").not_nil!
    limit_pos = explained.index("Limit:").not_nil!
    proj_pos.should be < limit_pos
  end
end
