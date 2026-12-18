require "./logical_expr"
require "../physical_expr/accumulator"

module Querious
  # Logical aggregate expression (e.g., `SUM(price)`, `COUNT(*)`, `AVG(qty)`).
  class AggregateExpr < LogicalExpr
    getter func : AggregateFunc
    getter expr : LogicalExpr?
    getter second_expr : LogicalExpr?
    getter quantile : Float64
    getter delimiter : String
    getter filter : LogicalExpr?
    getter order_by : Array({LogicalExpr, Bool, Bool}) # {expr, asc, nulls_first}
    getter udaf : AggregateUDF?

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

    def children : Array(LogicalExpr)
      out = [] of LogicalExpr
      out << @expr.not_nil! if @expr
      out << @second_expr.not_nil! if @second_expr
      out << @filter.not_nil! if @filter
      @order_by.each { |oe, _, _| out << oe }
      out
    end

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

    def data_type(schema : Columnar::Schema) : Columnar::DataType
      arg_dt = @expr.try(&.data_type(schema))
      second_dt = @second_expr.try(&.data_type(schema))
      AccumulatorFactory.output_type(@func, arg_dt, @udaf, second_dt)
    end

    def nullable?(schema : Columnar::Schema) : Bool
      if u = @udaf
        nulls = [] of Bool
        nulls << @expr.not_nil!.nullable?(schema) if @expr
        nulls << @second_expr.not_nil!.nullable?(schema) if @second_expr
        return u.nullable?(nulls)
      end
      !(@func.count_all? || @func.count? || @func.count_distinct? || @func.approx_count_distinct?)
    end

    def output_name : String
      to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(AggregateExpr) && @func == other.func && @expr == other.expr &&
        @second_expr == other.second_expr && @quantile == other.quantile &&
        @delimiter == other.delimiter && @filter == other.filter &&
        @order_by == other.order_by && @udaf.try(&.name) == other.udaf.try(&.name)
    end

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
    def count : AggregateExpr
      AggregateExpr.new(AggregateFunc::Count, self)
    end

    def sum : AggregateExpr
      AggregateExpr.new(AggregateFunc::Sum, self)
    end

    def min : AggregateExpr
      AggregateExpr.new(AggregateFunc::Min, self)
    end

    def max : AggregateExpr
      AggregateExpr.new(AggregateFunc::Max, self)
    end

    def avg : AggregateExpr
      AggregateExpr.new(AggregateFunc::Avg, self)
    end

    def first : AggregateExpr
      AggregateExpr.new(AggregateFunc::First, self)
    end

    def last : AggregateExpr
      AggregateExpr.new(AggregateFunc::Last, self)
    end
  end

  module DSL
    def count_all : AggregateExpr
      AggregateExpr.new(AggregateFunc::CountAll, nil)
    end
  end

  def self.count_all : AggregateExpr
    DSL.count_all
  end

  # Event-time windowing specification for streaming `HashAggregateExec`.
  abstract struct WindowSpec
    abstract def time_column : String
    abstract def describe : String
  end

  # Fixed, non-overlapping tumbling window `[start, start + size_ns)`.
  struct TumbleWindow < WindowSpec
    getter time_column : String
    getter size_ns : Int64

    def initialize(@time_column : String, @size_ns : Int64)
      raise ArgumentError.new("TumbleWindow size must be positive, got #{@size_ns}") if @size_ns <= 0
    end

    def describe : String
      "TUMBLE(#{@time_column}, #{@size_ns}ns)"
    end
  end

  # Overlapping hopping/sliding window of width `size_ns` advancing every `slide_ns`.
  struct HopWindow < WindowSpec
    getter time_column : String
    getter size_ns : Int64
    getter slide_ns : Int64

    def initialize(@time_column : String, @size_ns : Int64, @slide_ns : Int64)
      raise ArgumentError.new("HopWindow size must be positive, got #{@size_ns}") if @size_ns <= 0
      raise ArgumentError.new("HopWindow slide must be positive, got #{@slide_ns}") if @slide_ns <= 0
      raise ArgumentError.new("HopWindow slide (#{@slide_ns}) cannot exceed size (#{@size_ns})") if @slide_ns > @size_ns
    end

    def describe : String
      "HOP(#{@time_column}, size=#{@size_ns}ns, slide=#{@slide_ns}ns)"
    end
  end
end
