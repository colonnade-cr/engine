require "./logical_expr"
require "./logical_plan"
require "../physical_plan/sort"

module Querious
  enum WindowFunc : UInt8
    RowNumber
    Rank
    DenseRank
    Lag
    Lead
    Sum
    Avg
    Count
    CountAll
    Min
    Max
    FirstValue
    LastValue

    def sql_name : String
      case self
      when .row_number?  then "ROW_NUMBER"
      when .rank?        then "RANK"
      when .dense_rank?  then "DENSE_RANK"
      when .lag?         then "LAG"
      when .lead?        then "LEAD"
      when .sum?         then "SUM"
      when .avg?         then "AVG"
      when .count?       then "COUNT"
      when .count_all?   then "COUNT"
      when .min?         then "MIN"
      when .max?         then "MAX"
      when .first_value? then "FIRST_VALUE"
      when .last_value?  then "LAST_VALUE"
      else                    to_s.upcase
      end
    end
  end

  # Logical SQL window function expression (`fn(...) OVER (PARTITION BY ... ORDER BY ... [ROWS|RANGE ...])`).
  class WindowExpr < LogicalExpr
    getter func : WindowFunc
    getter args : Array(LogicalExpr)
    getter partition_by : Array(LogicalExpr)
    getter order_by : Array(SortExpr)
    getter frame : SQL::SqlWindowFrame?

    def initialize(
      @func : WindowFunc,
      @args : Array(LogicalExpr) = [] of LogicalExpr,
      @partition_by : Array(LogicalExpr) = [] of LogicalExpr,
      @order_by : Array(SortExpr) = [] of SortExpr,
      @frame : SQL::SqlWindowFrame? = nil,
    )
    end

    def each_referenced_column(&block : String ->) : Nil
      @args.each(&.each_referenced_column(&block))
      @partition_by.each(&.each_referenced_column(&block))
      @order_by.each { |o| o.expr.each_referenced_column(&block) }
    end

    def children : Array(LogicalExpr)
      list = [] of LogicalExpr
      @args.each { |a| list << a }
      @partition_by.each { |p| list << p }
      @order_by.each { |o| list << o.expr }
      list
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      idx = 0
      new_args = Array(LogicalExpr).new(@args.size) { v = children[idx]; idx += 1; v }
      new_parts = Array(LogicalExpr).new(@partition_by.size) { v = children[idx]; idx += 1; v }
      new_orders = Array(SortExpr).new(@order_by.size) do |i|
        v = children[idx]
        idx += 1
        SortExpr.new(v, asc: @order_by[i].asc?, nulls_first: @order_by[i].nulls_first?)
      end
      WindowExpr.new(@func, new_args, new_parts, new_orders, @frame)
    end

    def data_type(schema : Columnar::Schema) : Columnar::DataType
      case @func
      when .row_number?, .rank?, .dense_rank?, .count?, .count_all?
        Columnar::DataType.int64
      when .avg?
        Columnar::DataType.float64
      when .sum?
        dt = @args[0].data_type(schema)
        dt.float? ? Columnar::DataType.float64 : Columnar::DataType.int64
      when .lag?, .lead?, .min?, .max?, .first_value?, .last_value?
        @args[0].data_type(schema)
      else
        raise UnsupportedError.new("Unknown WindowFunc #{@func}")
      end
    end

    def nullable?(schema : Columnar::Schema) : Bool
      case @func
      when .row_number?, .rank?, .dense_rank?, .count?, .count_all?
        false
      else
        true
      end
    end

    def output_name : String
      to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(WindowExpr) && @func == other.func && @args == other.args &&
        @partition_by == other.partition_by && @order_by == other.order_by && @frame == other.frame
    end

    def to_s(io : IO) : Nil
      io << @func.sql_name << '('
      if @func.count_all?
        io << '*'
      else
        io << @args.map(&.to_s).join(", ")
      end
      io << ") OVER ("
      parts = [] of String
      parts << "PARTITION BY #{@partition_by.map(&.to_s).join(", ")}" unless @partition_by.empty?
      parts << "ORDER BY #{@order_by.map(&.to_s).join(", ")}" unless @order_by.empty?
      if f = @frame
        parts << f.to_s
      end
      io << parts.join(' ') << ')'
    end
  end

  module Plan
    # Appends one or more computed `WindowExpr` columns to its input schema
    # (DataFusion `LogicalPlan::Window` model).
    class Window < LogicalPlan
      getter input : LogicalPlan
      getter window_exprs : Array(LogicalExpr)
      getter schema : Columnar::Schema

      def initialize(@input : LogicalPlan, @window_exprs : Array(LogicalExpr))
        in_schema = @input.schema
        fields = in_schema.fields.dup
        @window_exprs.each do |we|
          fields << Columnar::Field.new(we.output_name, we.data_type(in_schema), nullable: we.nullable?(in_schema))
        end
        @schema = Columnar::Schema.new(fields)
      end

      protected def initialize(@input : LogicalPlan, @window_exprs : Array(LogicalExpr), @schema : Columnar::Schema)
      end

      def with_input_preserving_schema(new_input : LogicalPlan) : Window
        Window.new(new_input, @window_exprs, @schema)
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Window.new(children[0], @window_exprs)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "Window: #{@window_exprs.map(&.to_s).join(", ")}")
        @input.describe(io, indent + 1)
      end
    end
  end
end
