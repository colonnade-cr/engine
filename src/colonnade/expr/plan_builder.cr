require "./logical_plan"
require "./stateful_plans"

module Colonnade
  # Fluent DataFrame / Streaming query builder producing a `LogicalPlan`.
  #
  # ```
  # plan = Colonnade::LogicalPlanBuilder.scan("sales", table)
  #   .filter(Colonnade.col("amount") > 0.0)
  #   .aggregate(["region"], [Colonnade.col("amount").sum.alias("total")])
  #   .sort(Colonnade::SortExpr.new(Colonnade.col("total"), asc: false))
  #   .limit(10)
  #   .build
  # ```
  class LogicalPlanBuilder
    # Underlying `LogicalPlan` constructed so far.
    getter plan : LogicalPlan

    # Wraps an existing `LogicalPlan` in a `LogicalPlanBuilder`.
    def initialize(@plan : LogicalPlan)
    end

    # Starts a new builder with a `Plan::TableScan` over `provider`.
    def self.scan(table_name : String, provider : TableProvider) : LogicalPlanBuilder
      new(Plan::TableScan.new(table_name, provider))
    end

    # Returns the current output `Arrow::Schema` of the built plan.
    def schema : Arrow::Schema
      @plan.schema
    end

    # Wraps the plan in a `Plan::Filter` keeping rows matching `predicate`.
    def filter(predicate : LogicalExpr) : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::Filter.new(@plan, predicate))
    end

    # Wraps the plan in a `Plan::Filter` using the predicate yielded by the block.
    def filter(&) : LogicalPlanBuilder
      filter(yield)
    end

    # Wraps the plan in a `Plan::Projection` evaluating `exprs`.
    def project(exprs : Array(LogicalExpr)) : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::Projection.new(@plan, exprs))
    end

    # Wraps the plan in a `Plan::Projection` from variadic expressions or column names.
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

    # Wraps the plan in a `Plan::Aggregate` grouped by `group_by` computing `aggs`.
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

    # Builds a streaming retraction-aware `Plan::Aggregate` with `EmitMode::Changes`.
    def aggregate_changes(
      group_by : Enumerable(LogicalExpr | String | Symbol),
      aggs : Enumerable(LogicalExpr),
    ) : LogicalPlanBuilder
      aggregate(group_by, aggs, window: nil, emit_mode: EmitMode::Changes)
    end

    # Builds a tumbling event-time windowed `Plan::Aggregate` of duration `size`.
    def tumble(
      time_column : String | Symbol,
      size : Time::Span,
      group_by : Enumerable(LogicalExpr | String | Symbol) = [] of String,
      aggs : Enumerable(LogicalExpr) = [] of LogicalExpr,
    ) : LogicalPlanBuilder
      win = TumbleWindow.new(time_column.to_s, size.total_nanoseconds.to_i64)
      aggregate(group_by, aggs, window: win)
    end

    # Builds a hopping/sliding event-time windowed `Plan::Aggregate` of width `size` and step `slide`.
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

    # Joins this plan with `right` on equi-join key pairs `on` using `type` semantics.
    def join(
      right : LogicalPlanBuilder,
      on : Array({String, String}),
      type : JoinType = JoinType::Inner,
      interval : IntervalBound? = nil,
      right_suffix : String = "_right",
      filter : LogicalExpr? = nil,
    ) : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::Join.new(@plan, right.plan, on, type, interval, right_suffix, filter))
    end

    # Computes the Cartesian product with `right` (`CROSS JOIN`).
    def cross_join(right : LogicalPlanBuilder, right_suffix : String = "_right") : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::CrossJoin.new(@plan, right.plan, right_suffix))
    end

    # Projects a subset of columns by variadic `names`.
    def select_columns(*names : String | Symbol) : LogicalPlanBuilder
      exprs = Array(LogicalExpr).new(names.size)
      names.each { |n| exprs << ColumnExpr.new(n.to_s) }
      project(exprs)
    end

    # Projects a subset of columns from `names`.
    def select_columns(names : Enumerable(String | Symbol)) : LogicalPlanBuilder
      exprs = [] of LogicalExpr
      names.each { |n| exprs << ColumnExpr.new(n.to_s) }
      project(exprs)
    end

    # Appends or replaces column `name` with `expr`.
    def with_column(name : String | Symbol, expr : LogicalExpr) : LogicalPlanBuilder
      col_name = name.to_s
      exprs = [] of LogicalExpr
      replaced = false
      @plan.schema.fields.each do |f|
        if f.name == col_name
          exprs << expr.alias(col_name)
          replaced = true
        else
          exprs << ColumnExpr.new(f.name)
        end
      end
      exprs << expr.alias(col_name) unless replaced
      project(exprs)
    end

    # Renames column `old_name` to `new_name` in the output schema.
    def with_column_renamed(old_name : String | Symbol, new_name : String | Symbol) : LogicalPlanBuilder
      old_s = old_name.to_s
      new_s = new_name.to_s
      @plan.schema.index_of(old_s) # validate exists
      exprs = @plan.schema.fields.map do |f|
        if f.name == old_s
          ColumnExpr.new(old_s).alias(new_s).as(LogicalExpr)
        else
          ColumnExpr.new(f.name).as(LogicalExpr)
        end
      end
      project(exprs)
    end

    # Projects all columns except those listed in `names`.
    def drop_columns(*names : String | Symbol) : LogicalPlanBuilder
      drop_set = Set(String).new
      names.each { |n| drop_set.add(n.to_s) }
      exprs = [] of LogicalExpr
      @plan.schema.fields.each do |f|
        exprs << ColumnExpr.new(f.name) unless drop_set.includes?(f.name)
      end
      project(exprs)
    end

    # Sorts rows according to `exprs`.
    def sort(exprs : Array(SortExpr)) : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::Sort.new(@plan, exprs))
    end

    # Sorts rows according to variadic sort expressions or column names.
    def sort(*exprs : SortExpr | LogicalExpr | String | Symbol) : LogicalPlanBuilder
      list = Array(SortExpr).new(exprs.size)
      exprs.each do |e|
        case e
        when SortExpr    then list << e
        when LogicalExpr then list << SortExpr.new(e)
        else                  list << SortExpr.new(ColumnExpr.new(e.to_s))
        end
      end
      sort(list)
    end

    # Deduplicates identical rows (`SELECT DISTINCT`).
    def distinct : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::Distinct.new(@plan))
    end

    # Appends rows from `other` preserving duplicates (`UNION ALL`).
    def union(other : LogicalPlanBuilder) : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::SetOp.new(@plan, other.plan, SqlParser::SetOpKind::Union, all: true))
    end

    # Unions rows with `other` removing duplicates (`UNION DISTINCT`).
    def union_distinct(other : LogicalPlanBuilder) : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::SetOp.new(@plan, other.plan, SqlParser::SetOpKind::Union, all: false))
    end

    # Intersects rows with `other` (`INTERSECT [ALL]`).
    def intersect(other : LogicalPlanBuilder, all : Bool = false) : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::SetOp.new(@plan, other.plan, SqlParser::SetOpKind::Intersect, all: all))
    end

    # Computes set difference against `other` (`EXCEPT [ALL]`).
    def except(other : LogicalPlanBuilder, all : Bool = false) : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::SetOp.new(@plan, other.plan, SqlParser::SetOpKind::Except, all: all))
    end

    # Appends SQL analytical window expressions (`OVER (...)`) to the plan.
    def window(window_exprs : Array(LogicalExpr)) : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::Window.new(@plan, window_exprs))
    end

    # Appends one or more SQL analytical window expressions to the plan.
    def window(*window_exprs : LogicalExpr) : LogicalPlanBuilder
      list = Array(LogicalExpr).new(window_exprs.size)
      window_exprs.each { |w| list << w }
      window(list)
    end

    # Skips `skip` rows and takes at most `fetch` rows (`LIMIT` / `OFFSET`).
    def limit(fetch : Int64? = nil, skip : Int64 = 0_i64) : LogicalPlanBuilder
      LogicalPlanBuilder.new(Plan::Limit.new(@plan, skip, fetch))
    end

    # Convenience overload accepting `Int32` `fetch` and `skip` counts.
    def limit(fetch : Int32, skip : Int32 = 0) : LogicalPlanBuilder
      limit(fetch.to_i64, skip.to_i64)
    end

    # Assigns event-time watermarks on `column` with `max_out_of_orderness` tolerance.
    def with_watermark(column : String | Symbol, max_out_of_orderness : Time::Span = Time::Span.zero) : LogicalPlanBuilder
      LogicalPlanBuilder.new(
        Plan::WatermarkAssign.new(@plan, column.to_s, max_out_of_orderness.total_nanoseconds.to_i64)
      )
    end

    # Finalizes and returns the constructed `LogicalPlan`.
    def build : LogicalPlan
      @plan
    end

    # Returns a human-readable indented explanation of the constructed plan.
    def explain : String
      @plan.explain
    end
  end
end
