require "./logical_plan"
require "./stateful_plans"

module Querious
  # Fluent DataFrame / Streaming query builder producing a `LogicalPlan`.
  class LogicalPlanBuilder
    getter plan : LogicalPlan

    def initialize(@plan : LogicalPlan)
    end

    def self.scan(table_name : String, provider : TableProvider) : LogicalPlanBuilder
      new(Plan::TableScan.new(table_name, provider))
    end

    def schema : Columnar::Schema
      @plan.schema
    end

    def filter(predicate : LogicalExpr) : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::Filter.new(@plan, predicate))
    end

    def filter(&) : LogicalPlanBuilder
      filter(yield)
    end

    def project(exprs : Array(LogicalExpr)) : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::Projection.new(@plan, exprs))
    end

    def project(*exprs : LogicalExpr | String | Symbol) : LogicalPlanBuilder
      list = Array(LogicalExpr).new(exprs.size)
      exprs.each do |e|
        case e
        when LogicalExpr then list << e
        else                  list << ColumnExpr.new(e.to_s)
        end
      end
      project(list)
    end

    def aggregate(
      group_by : Enumerable(LogicalExpr | String | Symbol),
      aggs : Enumerable(LogicalExpr),
      window : WindowSpec? = nil,
      emit_mode : EmitMode? = nil,
    ) : LogicalPlanBuilder
      groups = [] of LogicalExpr
      group_by.each do |g|
        groups << (g.is_a?(LogicalExpr) ? g.as(LogicalExpr) : ColumnExpr.new(g.to_s))
      end
      agg_list = [] of LogicalExpr
      aggs.each { |a| agg_list << a.as(LogicalExpr) }
      LogicalPlanBuilder.new(Plan::Aggregate.new(@plan, groups, agg_list, window, emit_mode))
    end

    def aggregate_changes(
      group_by : Enumerable(LogicalExpr | String | Symbol),
      aggs : Enumerable(LogicalExpr),
    ) : LogicalPlanBuilder
      aggregate(group_by, aggs, window: nil, emit_mode: EmitMode::Changes)
    end

    def tumble(
      time_column : String | Symbol,
      size : Time::Span,
      group_by : Enumerable(LogicalExpr | String | Symbol) = [] of String,
      aggs : Enumerable(LogicalExpr) = [] of LogicalExpr,
    ) : LogicalPlanBuilder
      win = TumbleWindow.new(time_column.to_s, size.total_nanoseconds.to_i64)
      aggregate(group_by, aggs, window: win)
    end

    def hop(
      time_column : String | Symbol,
      size : Time::Span,
      slide : Time::Span,
      group_by : Enumerable(LogicalExpr | String | Symbol) = [] of String,
      aggs : Enumerable(LogicalExpr) = [] of LogicalExpr,
    ) : LogicalPlanBuilder
      win = HopWindow.new(time_column.to_s, size.total_nanoseconds.to_i64, slide.total_nanoseconds.to_i64)
      aggregate(group_by, aggs, window: win)
    end

    def join(
      right : LogicalPlanBuilder,
      on : Array({String, String}),
      type : JoinType = JoinType::Inner,
      interval : IntervalBound? = nil,
      right_suffix : String = "_right",
    ) : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::Join.new(@plan, right.plan, on, type, interval, right_suffix))
    end

    def limit(fetch : Int64? = nil, skip : Int64 = 0_i64) : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::Limit.new(@plan, skip, fetch))
    end

    def limit(fetch : Int32, skip : Int32 = 0) : LogicalPlanBuilder
      limit(fetch.to_i64, skip.to_i64)
    end

    def with_watermark(column : String | Symbol, max_out_of_orderness : Time::Span = Time::Span.zero) : LogicalPlanBuilder
      LogicalPlanBuilder.new(
        Plan::WatermarkAssign.new(@plan, column.to_s, max_out_of_orderness.total_nanoseconds.to_i64)
      )
    end

    def build : LogicalPlan
      @plan
    end

    def explain : String
      @plan.explain
    end
  end
end
