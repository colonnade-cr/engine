require "../common/tree_node"
require "../common/stream_message"
require "querious-columnar"
require "./logical_expr"
require "../catalog/table_provider"

module Querious
  # Declarative relational & streaming query plan tree.
  abstract class LogicalPlan
    include TreeNode(LogicalPlan)

    abstract def schema : Columnar::Schema
    abstract def boundedness : Boundedness
    abstract def describe(io : IO, indent : Int32 = 0) : Nil

    def explain : String
      String.build { |io| describe(io, 0) }
    end

    protected def write_line(io : IO, indent : Int32, text : String) : Nil
      indent.times { io << "  " }
      io << text << '\n'
    end
  end

  module Plan
    class TableScan < LogicalPlan
      getter table_name : String
      getter provider : TableProvider
      getter projection : Array(Int32)?
      getter filters : Array(LogicalExpr)
      getter fetch : Int64?
      getter projected_schema : Columnar::Schema

      def initialize(
        @table_name : String,
        @provider : TableProvider,
        @projection : Array(Int32)? = nil,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
      )
        base = @provider.schema
        @projected_schema = if proj = @projection
                              base.project(proj)
                            else
                              base
                            end
      end

      def schema : Columnar::Schema
        @projected_schema
      end

      def boundedness : Boundedness
        @provider.boundedness
      end

      def children : Array(LogicalPlan)
        [] of LogicalPlan
      end

      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        self
      end

      def with_projection(projection : Array(Int32)?) : TableScan
        TableScan.new(@table_name, @provider, projection, @filters, @fetch)
      end

      def with_filters(filters : Array(LogicalExpr)) : TableScan
        TableScan.new(@table_name, @provider, @projection, filters, @fetch)
      end

      def with_fetch(fetch : Int64?) : TableScan
        merged = if existing = @fetch
                   fetch ? Math.min(existing, fetch) : existing
                 else
                   fetch
                 end
        TableScan.new(@table_name, @provider, @projection, @filters, merged)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["TableScan: #{@table_name}"]
        if proj = @projection
          names = proj.map { |i| @provider.schema[i].name }
          parts << "projection=[#{names.join(", ")}]"
        end
        unless @filters.empty?
          parts << "filters=[#{@filters.map(&.to_s).join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        parts << "mode=#{boundedness}"
        write_line(io, indent, parts.join(' '))
      end
    end

    class Filter < LogicalPlan
      getter input : LogicalPlan
      getter predicate : LogicalExpr

      def initialize(@input : LogicalPlan, @predicate : LogicalExpr)
        dt = @predicate.data_type(@input.schema)
        unless dt.boolean? || dt.kind.null?
          raise TypeError.new("Filter predicate must be boolean, got #{dt}")
        end
      end

      def schema : Columnar::Schema
        @input.schema
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Filter.new(children[0], @predicate)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "Filter: #{@predicate}")
        @input.describe(io, indent + 1)
      end
    end

    class Projection < LogicalPlan
      getter input : LogicalPlan
      getter exprs : Array(LogicalExpr)
      getter schema : Columnar::Schema

      def initialize(@input : LogicalPlan, @exprs : Array(LogicalExpr))
        in_schema = @input.schema
        fields = @exprs.map do |expr|
          Columnar::Field.new(
            expr.output_name,
            expr.data_type(in_schema),
            nullable: expr.nullable?(in_schema)
          )
        end
        @schema = Columnar::Schema.new(fields)
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Projection.new(children[0], @exprs)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "Projection: #{@exprs.map(&.to_s).join(", ")}")
        @input.describe(io, indent + 1)
      end
    end

    class Limit < LogicalPlan
      getter input : LogicalPlan
      getter skip : Int64
      getter fetch : Int64?

      def initialize(@input : LogicalPlan, @skip : Int64 = 0_i64, @fetch : Int64? = nil)
        raise ArgumentError.new("Limit skip cannot be negative: #{@skip}") if @skip < 0
        if f = @fetch
          raise ArgumentError.new("Limit fetch cannot be negative: #{f}") if f < 0
        end
      end

      def schema : Columnar::Schema
        @input.schema
      end

      def boundedness : Boundedness
        # A finite `fetch` bounds even an unbounded stream!
        @fetch ? Boundedness::Bounded : @input.boundedness
      end

      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Limit.new(children[0], @skip, @fetch)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["Limit:"]
        parts << "skip=#{@skip}" if @skip > 0
        parts << "fetch=#{@fetch}" if @fetch
        write_line(io, indent, parts.join(' '))
        @input.describe(io, indent + 1)
      end
    end

    class WatermarkAssign < LogicalPlan
      getter input : LogicalPlan
      getter column : String
      getter max_out_of_orderness_ns : Int64

      def initialize(
        @input : LogicalPlan,
        @column : String,
        @max_out_of_orderness_ns : Int64 = 0_i64,
      )
        field = @input.schema.field(@column)
        unless field.data_type.kind.timestamp? || field.data_type.kind.int64?
          raise TypeError.new("Watermark column #{@column.inspect} must be Timestamp or Int64, got #{field.data_type}")
        end
      end

      def schema : Columnar::Schema
        @input.schema
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        WatermarkAssign.new(children[0], @column, @max_out_of_orderness_ns)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "WatermarkAssign: col=#{@column} lateness_ns=#{@max_out_of_orderness_ns}")
        @input.describe(io, indent + 1)
      end
    end

    class EmptyRelation < LogicalPlan
      getter schema : Columnar::Schema

      def initialize(@schema : Columnar::Schema)
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def children : Array(LogicalPlan)
        [] of LogicalPlan
      end

      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        self
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "EmptyRelation")
      end
    end
  end
end
