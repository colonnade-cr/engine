require "./logical_expr"
require "../physical_expr/accumulator"

module Querious
  # Logical aggregate expression (e.g., `SUM(price)`, `COUNT(*)`, `AVG(qty)`).
  class AggregateExpr < LogicalExpr
    getter func : AggregateFunc
    getter expr : LogicalExpr?
    getter quantile : Float64
    getter delimiter : String

    def initialize(
      @func : AggregateFunc,
      @expr : LogicalExpr? = nil,
      @quantile : Float64 = 0.5,
      @delimiter : String = ",",
    )
      if @func.count_all?
        raise ArgumentError.new("COUNT(*) takes no operand") if @expr
      else
        raise ArgumentError.new("#{@func.sql_name} requires an operand") unless @expr
      end
    end

    def each_referenced_column(&block : String ->) : Nil
      if e = @expr
        e.each_referenced_column(&block)
      end
    end

    def children : Array(LogicalExpr)
      if e = @expr
        [e] of LogicalExpr
      else
        [] of LogicalExpr
      end
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      if @expr
        AggregateExpr.new(@func, children[0], @quantile, @delimiter)
      else
        self
      end
    end

    def data_type(schema : Columnar::Schema) : Columnar::DataType
      arg_dt = @expr.try(&.data_type(schema))
      AccumulatorFactory.output_type(@func, arg_dt)
    end

    def nullable?(schema : Columnar::Schema) : Bool
      !(@func.count_all? || @func.count? || @func.count_distinct? || @func.approx_count_distinct?)
    end

    def output_name : String
      to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(AggregateExpr) && @func == other.func && @expr == other.expr &&
        @quantile == other.quantile && @delimiter == other.delimiter
    end

    def to_s(io : IO) : Nil
      io << @func.sql_name << '('
      if @func.count_distinct?
        io << "DISTINCT "
      end
      if e = @expr
        e.to_s(io)
        io << ", " << @quantile if @func.percentile? || @func.approx_percentile?
        io << ", " << @delimiter.inspect if @func.string_agg?
      else
        io << '*'
      end
      io << ')'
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
