require "./logical_expr"
require "../physical_expr/accumulator"

module QueryFlow
  # Logical aggregate expression (e.g., `SUM(price)`, `COUNT(*)`, `AVG(qty)`).
  #
  # ```
  # total = QueryFlow.col("amount").sum.alias("total_amount")
  # rows = QueryFlow.count_all.alias("row_count")
  # ```
  class AggregateExpr < LogicalExpr
    # Aggregate function kind (e.g., `Sum`, `Count`, `Avg`, `Udf`).
    getter func : AggregateFunc

    # Primary input expression, or `nil` for `COUNT(*)`.
    getter expr : LogicalExpr?

    # Optional secondary input expression (e.g., covariance/correlation/percentile weight).
    getter second_expr : LogicalExpr?

    # Target quantile in `[0.0, 1.0]` for percentile aggregates.
    getter quantile : Float64

    # Separator string used by `STRING_AGG`.
    getter delimiter : String

    # Optional `FILTER (WHERE ...)` boolean predicate applied per input row.
    getter filter : LogicalExpr?

    # Optional intra-aggregate `ORDER BY` terms as `{expr, asc, nulls_first}` tuples.
    getter order_by : Array({LogicalExpr, Bool, Bool}) # {expr, asc, nulls_first}

    # Custom `AggregateUDF` when `#func` is `AggregateFunc::Udf`.
    getter udaf : AggregateUDF?

    # Creates an `AggregateExpr` for `func` over `expr` and optional modifiers.
    def initialize(
      @func : AggregateFunc,
      @expr : LogicalExpr? = nil,
      @quantile : Float64 = 0.5,
      @delimiter : String = ",",
      @second_expr : LogicalExpr? = nil,
      @filter : LogicalExpr? = nil,
      @order_by : Array({LogicalExpr, Bool, Bool}) = [] of {LogicalExpr, Bool, Bool},
      @udaf : AggregateUDF? = nil,
    )
      if @func.count_all?
        raise ArgumentError.new("COUNT(*) takes no operand") if @expr
      elsif @func.udf?
        raise ArgumentError.new("AggregateFunc::Udf requires an AggregateUDF") unless @udaf
      else
        raise ArgumentError.new("#{@func.sql_name} requires an operand") unless @expr
      end
    end

    # Yields every column name referenced in the input expressions, `FILTER`, and `ORDER BY` clauses.
    def each_referenced_column(&block : String ->) : Nil
      if e = @expr
        e.each_referenced_column(&block)
      end
      if se = @second_expr
        se.each_referenced_column(&block)
      end
      if f = @filter
        f.each_referenced_column(&block)
      end
      @order_by.each { |oe, _, _| oe.each_referenced_column(&block) }
    end

    # Returns all child `LogicalExpr` nodes (primary input, secondary input, filter, and sort keys).
    def children : Array(LogicalExpr)
      out = [] of LogicalExpr
      out << @expr.not_nil! if @expr
      out << @second_expr.not_nil! if @second_expr
      out << @filter.not_nil! if @filter
      @order_by.each { |oe, _, _| out << oe }
      out
    end

    # Returns a new `AggregateExpr` with its child expressions replaced by `children` in `#children` order.
    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      idx = 0
      new_expr = if @expr
                   v = children[idx]; idx += 1; v
                 else
                   nil
                 end
      new_second = if @second_expr
                     v = children[idx]; idx += 1; v
                   else
                     nil
                   end
      new_filter = if @filter
                     v = children[idx]; idx += 1; v
                   else
                     nil
                   end
      new_order = Array({LogicalExpr, Bool, Bool}).new(@order_by.size) do |i|
        v = children[idx]; idx += 1
        {v, @order_by[i][1], @order_by[i][2]}
      end
      AggregateExpr.new(@func, new_expr, @quantile, @delimiter, new_second, new_filter, new_order, @udaf)
    end

    # Resolves the aggregate's output `Arrow::DataType` given the input `schema`.
    def data_type(schema : Arrow::Schema) : Arrow::DataType
      arg_dt = @expr.try(&.data_type(schema))
      second_dt = @second_expr.try(&.data_type(schema))
      AccumulatorFactory.output_type(@func, arg_dt, @udaf, second_dt)
    end

    # Returns `true` if this aggregate may produce `NULL` (non-count aggregates or nullable UDAFs).
    def nullable?(schema : Arrow::Schema) : Bool
      if u = @udaf
        nulls = [] of Bool
        nulls << @expr.not_nil!.nullable?(schema) if @expr
        nulls << @second_expr.not_nil!.nullable?(schema) if @second_expr
        return u.nullable?(nulls)
      end
      !(@func.count_all? || @func.count? || @func.count_distinct? || @func.approx_count_distinct?)
    end

    # Returns the default SQL-formatted column name for this aggregate expression.
    def output_name : String
      to_s
    end

    # Returns `true` if `other` is an `AggregateExpr` with identical function, operands, modifiers, and UDAF.
    def ==(other : LogicalExpr) : Bool
      other.is_a?(AggregateExpr) && @func == other.func && @expr == other.expr &&
        @second_expr == other.second_expr && @quantile == other.quantile &&
        @delimiter == other.delimiter && @filter == other.filter &&
        @order_by == other.order_by && @udaf.try(&.name) == other.udaf.try(&.name)
    end

    # Formats this aggregate expression in SQL syntax (including `DISTINCT`, `ORDER BY`, and `FILTER`) to `io`.
    def to_s(io : IO) : Nil
      io << (@udaf.try(&.name) || @func.sql_name) << '('
      if @func.count_distinct? || @func.sum_distinct? || @func.avg_distinct?
        io << "DISTINCT "
      end
      if e = @expr
        e.to_s(io)
        if se = @second_expr
          io << ", "
          se.to_s(io)
        end
        io << ", " << @quantile if @func.percentile? || @func.percentile_disc? || @func.approx_percentile?
        io << ", " << @delimiter.inspect if @func.string_agg?
        unless @order_by.empty?
          io << " ORDER BY " << @order_by.map { |oe, asc, _| "#{oe} #{asc ? "ASC" : "DESC"}" }.join(", ")
        end
      else
        io << '*'
      end
      io << ')'
      if f = @filter
        io << " FILTER (WHERE " << f << ')'
      end
    end
  end

  # Fluent aggregate helpers on `LogicalExpr`.
  abstract class LogicalExpr
    # Wraps this expression in a `COUNT(expr)` aggregate.
    def count : AggregateExpr
      AggregateExpr.new(AggregateFunc::Count, self)
    end

    # Wraps this expression in a `SUM(expr)` aggregate.
    def sum : AggregateExpr
      AggregateExpr.new(AggregateFunc::Sum, self)
    end

    # Wraps this expression in a `MIN(expr)` aggregate.
    def min : AggregateExpr
      AggregateExpr.new(AggregateFunc::Min, self)
    end

    # Wraps this expression in a `MAX(expr)` aggregate.
    def max : AggregateExpr
      AggregateExpr.new(AggregateFunc::Max, self)
    end

    # Wraps this expression in an `AVG(expr)` aggregate.
    def avg : AggregateExpr
      AggregateExpr.new(AggregateFunc::Avg, self)
    end

    # Wraps this expression in a `FIRST(expr)` aggregate.
    def first : AggregateExpr
      AggregateExpr.new(AggregateFunc::First, self)
    end

    # Wraps this expression in a `LAST(expr)` aggregate.
    def last : AggregateExpr
      AggregateExpr.new(AggregateFunc::Last, self)
    end
  end

  # Aggregate expression helpers added to `QueryFlow::DSL`.
  module DSL
    # Creates a `COUNT(*)` aggregate expression.
    def count_all : AggregateExpr
      AggregateExpr.new(AggregateFunc::CountAll, nil)
    end
  end

  # Shorthand for `QueryFlow::DSL.count_all` (`COUNT(*)`).
  def self.count_all : AggregateExpr
    DSL.count_all
  end

  # Event-time windowing specification for streaming `HashAggregateExec`.
  abstract struct WindowSpec
    # :nodoc:
    protected def initialize
    end

    # Returns the name of the event-time column used to assign rows to windows.
    abstract def time_column : String

    # Returns a human-readable description of this window specification.
    abstract def describe : String
  end

  # Fixed, non-overlapping tumbling window `[start, start + size_ns)`.
  #
  # ```
  # win = QueryFlow::TumbleWindow.new("ts", 60.seconds.total_nanoseconds.to_i64)
  # win.describe # => "TUMBLE(ts, 60000000000ns)"
  # ```
  struct TumbleWindow < WindowSpec
    # Event-time column name.
    getter time_column : String

    # Window duration in nanoseconds.
    getter size_ns : Int64

    # Creates a tumbling window over `time_column` with duration `size_ns` nanoseconds.
    def initialize(@time_column : String, @size_ns : Int64)
      raise ArgumentError.new("TumbleWindow size must be positive, got #{@size_ns}") if @size_ns <= 0
    end

    # Returns a human-readable description such as `"TUMBLE(ts, 60000000000ns)"`.
    def describe : String
      "TUMBLE(#{@time_column}, #{@size_ns}ns)"
    end
  end

  # Overlapping hopping/sliding window of width `size_ns` advancing every `slide_ns`.
  #
  # ```
  # win = QueryFlow::HopWindow.new("ts", 60.seconds.total_nanoseconds.to_i64, 10.seconds.total_nanoseconds.to_i64)
  # ```
  struct HopWindow < WindowSpec
    # Event-time column name.
    getter time_column : String

    # Window width in nanoseconds.
    getter size_ns : Int64

    # Window advance interval (hop) in nanoseconds.
    getter slide_ns : Int64

    # Creates a hopping window over `time_column` with width `size_ns` and slide `slide_ns`.
    def initialize(@time_column : String, @size_ns : Int64, @slide_ns : Int64)
      raise ArgumentError.new("HopWindow size must be positive, got #{@size_ns}") if @size_ns <= 0
      raise ArgumentError.new("HopWindow slide must be positive, got #{@slide_ns}") if @slide_ns <= 0
      raise ArgumentError.new("HopWindow slide (#{@slide_ns}) cannot exceed size (#{@size_ns})") if @slide_ns > @size_ns
    end

    # Returns a human-readable description such as `"HOP(ts, size=60000000000ns, slide=10000000000ns)"`.
    def describe : String
      "HOP(#{@time_column}, size=#{@size_ns}ns, slide=#{@slide_ns}ns)"
    end
  end
end
