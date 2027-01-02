require "../common/tree_node"
require "../common/stream_message"
require "queryflow-common"
require "./logical_expr"
require "../catalog/table_provider"

module QueryFlow
  # Declarative relational and streaming query plan tree.
  #
  # `LogicalPlan` trees are produced by `Session#sql`, `LogicalPlanBuilder`,
  # or `DataFrame`, rewritten by `LogicalOptimizer`, and lowered into physical
  # `ExecutionPlan` operators by `PhysicalPlanner`.
  #
  # ```
  # session = QueryFlow::Session.new
  # plan = session.sql("SELECT 1 + 2 AS answer").build
  # optimized = session.optimize(plan)
  # puts optimized.explain
  # ```
  abstract class LogicalPlan
    include TreeNode(LogicalPlan)

    # Returns the output `Arrow::Schema` produced by this plan node.
    abstract def schema : Arrow::Schema
    # Reports whether this plan yields a `Bounded` or `Unbounded` stream.
    abstract def boundedness : Boundedness
    # Formats this plan node and its children to `io` with `indent` nesting.
    abstract def describe(io : IO, indent : Int32 = 0) : Nil

    # Returns a human-readable multi-line explanation of this plan tree.
    def explain : String
      String.build { |io| describe(io, 0) }
    end

    # :nodoc:
    protected def write_line(io : IO, indent : Int32, text : String) : Nil
      indent.times { io << "  " }
      io << text << '\n'
    end
  end

  # Concrete `LogicalPlan` operator nodes.
  module Plan
    # Scans a `TableProvider` with optional column projection, pushed-down
    # filter predicates, and row limit (`fetch`).
    class TableScan < LogicalPlan
      # Logical name of the scanned table.
      getter table_name : String

      # Backing `TableProvider` supplying data and statistics.
      getter provider : TableProvider

      # Optional zero-based column indices projected from `#provider`'s schema.
      getter projection : Array(Int32)?

      # Filter predicates pushed down to the table provider.
      getter filters : Array(LogicalExpr)

      # Optional maximum row count hint pushed down to the scan.
      getter fetch : Int64?

      # Output `Arrow::Schema` after applying `#projection`.
      getter projected_schema : Arrow::Schema

      # Creates a `TableScan` plan node for `table_name` backed by `provider`.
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

      # Returns `#projected_schema`, the output schema after column projection.
      def schema : Arrow::Schema
        @projected_schema
      end

      # Reports the boundedness of the backing `#provider`.
      def boundedness : Boundedness
        @provider.boundedness
      end

      # Returns an empty array because `TableScan` is a leaf node.
      def children : Array(LogicalPlan)
        [] of LogicalPlan
      end

      # Returns `self` unchanged because `TableScan` has no children.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        self
      end

      # Returns a copy of this scan with `projection` applied.
      def with_projection(projection : Array(Int32)?) : TableScan
        TableScan.new(@table_name, @provider, projection, @filters, @fetch)
      end

      # Returns a copy of this scan with pushed-down `filters` replaced.
      def with_filters(filters : Array(LogicalExpr)) : TableScan
        TableScan.new(@table_name, @provider, @projection, filters, @fetch)
      end

      # Returns a copy of this scan with `fetch` merged via `Math.min` against any existing limit.
      def with_fetch(fetch : Int64?) : TableScan
        merged = if existing = @fetch
                   fetch ? Math.min(existing, fetch) : existing
                 else
                   fetch
                 end
        TableScan.new(@table_name, @provider, @projection, @filters, merged)
      end

      # Writes a formatted summary of this scan (table name, projection, filters, fetch, and mode) to `io`.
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

    # Filters rows from `#input` satisfying the boolean `#predicate`.
    class Filter < LogicalPlan
      # Child plan supplying rows to filter.
      getter input : LogicalPlan

      # Boolean predicate expression evaluated per row.
      getter predicate : LogicalExpr

      # Creates a `Filter` node, validating that `predicate` evaluates to boolean or null.
      def initialize(@input : LogicalPlan, @predicate : LogicalExpr)
        dt = @predicate.data_type(@input.schema)
        unless dt.boolean? || dt.kind.null?
          raise TypeError.new("Filter predicate must be boolean, got #{dt}")
        end
      end

      # :nodoc:
      protected def initialize(@input : LogicalPlan, @predicate : LogicalExpr, *, validated : Bool)
      end

      # Returns a copy of this filter with `new_input`, skipping redundant predicate type validation.
      def with_input_preserving_schema(new_input : LogicalPlan) : Filter
        Filter.new(new_input, @predicate, validated: true)
      end

      # Returns `#input`'s schema unchanged.
      def schema : Arrow::Schema
        @input.schema
      end

      # Reports the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns `[#input]`.
      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      # Returns a new `Filter` wrapping `children[0]` with the same `#predicate`.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Filter.new(children[0], @predicate)
      end

      # Writes a formatted description of this filter and its input subtree to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "Filter: #{@predicate}")
        @input.describe(io, indent + 1)
      end
    end

    # Evaluates `#exprs` over `#input` to produce a new output schema.
    class Projection < LogicalPlan
      # Child plan supplying input rows.
      getter input : LogicalPlan

      # Projected expressions defining the output columns.
      getter exprs : Array(LogicalExpr)

      # Output `Arrow::Schema` derived from `#exprs`.
      getter schema : Arrow::Schema

      # Creates a `Projection` node computing `exprs` over `input`.
      def initialize(@input : LogicalPlan, @exprs : Array(LogicalExpr))
        in_schema = @input.schema
        fields = @exprs.map do |expr|
          Arrow::Field.new(
            expr.output_name,
            expr.data_type(in_schema),
            nullable: expr.nullable?(in_schema)
          )
        end
        @schema = Arrow::Schema.new(fields)
      end

      # :nodoc:
      protected def initialize(@input : LogicalPlan, @exprs : Array(LogicalExpr), @schema : Arrow::Schema)
      end

      # Returns a copy of this projection with `new_input`, reusing the already-computed `#schema`.
      def with_input_preserving_schema(new_input : LogicalPlan) : Projection
        Projection.new(new_input, @exprs, @schema)
      end

      # Reports the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns `[#input]`.
      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      # Returns a new `Projection` evaluating `#exprs` over `children[0]`.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Projection.new(children[0], @exprs)
      end

      # Writes a formatted description of this projection and its input subtree to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "Projection: #{@exprs.map(&.to_s).join(", ")}")
        @input.describe(io, indent + 1)
      end
    end

    # Skips `#skip` rows and emits at most `#fetch` rows from `#input`.
    class Limit < LogicalPlan
      # Child plan supplying rows.
      getter input : LogicalPlan

      # Number of initial rows to skip (`OFFSET`).
      getter skip : Int64

      # Optional maximum number of rows to emit (`LIMIT`).
      getter fetch : Int64?

      # Creates a `Limit` node skipping `skip` rows and taking at most `fetch` rows.
      def initialize(@input : LogicalPlan, @skip : Int64 = 0_i64, @fetch : Int64? = nil)
        raise ArgumentError.new("Limit skip cannot be negative: #{@skip}") if @skip < 0
        if f = @fetch
          raise ArgumentError.new("Limit fetch cannot be negative: #{f}") if f < 0
        end
      end

      # Returns `#input`'s schema unchanged.
      def schema : Arrow::Schema
        @input.schema
      end

      # Returns `Boundedness::Bounded` when `#fetch` is set, otherwise inherits `#input`'s boundedness.
      def boundedness : Boundedness
        # A finite `fetch` bounds even an unbounded stream!
        @fetch ? Boundedness::Bounded : @input.boundedness
      end

      # Returns `[#input]`.
      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      # Returns a new `Limit` wrapping `children[0]` with the same `#skip` and `#fetch`.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Limit.new(children[0], @skip, @fetch)
      end

      # Writes a formatted description of this limit and its input subtree to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["Limit:"]
        parts << "skip=#{@skip}" if @skip > 0
        parts << "fetch=#{@fetch}" if @fetch
        write_line(io, indent, parts.join(' '))
        @input.describe(io, indent + 1)
      end
    end

    # Assigns event-time watermarks from `#column` with bounded out-of-orderness.
    class WatermarkAssign < LogicalPlan
      # Child streaming plan.
      getter input : LogicalPlan

      # Event-time column name (`Timestamp` or `Int64`).
      getter column : String

      # Maximum allowed out-of-order lateness in nanoseconds.
      getter max_out_of_orderness_ns : Int64

      # Creates a `WatermarkAssign` node tracking event-time watermarks on `column`.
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

      # Returns `#input`'s schema unchanged.
      def schema : Arrow::Schema
        @input.schema
      end

      # Reports the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns `[#input]`.
      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      # Returns a new `WatermarkAssign` wrapping `children[0]` with the same column and lateness bound.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        WatermarkAssign.new(children[0], @column, @max_out_of_orderness_ns)
      end

      # Writes a formatted description of this watermark assignment and its input subtree to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "WatermarkAssign: col=#{@column} lateness_ns=#{@max_out_of_orderness_ns}")
        @input.describe(io, indent + 1)
      end
    end

    # Leaf relation emitting zero rows (or a single empty row when `produce_one_row?` is true).
    class EmptyRelation < LogicalPlan
      # Output `Arrow::Schema` of this empty relation.
      getter schema : Arrow::Schema

      # When `true`, emits one dummy row (e.g., for `SELECT 1 + 2` without a `FROM` clause).
      getter? produce_one_row : Bool

      # Creates an `EmptyRelation` with `schema` and optional single-row mode.
      def initialize(@schema : Arrow::Schema, @produce_one_row : Bool = false)
      end

      # Always returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns an empty array because `EmptyRelation` is a leaf node.
      def children : Array(LogicalPlan)
        [] of LogicalPlan
      end

      # Returns `self` unchanged because `EmptyRelation` has no children.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        self
      end

      # Writes a formatted description of this empty relation to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, @produce_one_row ? "EmptyRelation(produce_one_row=true)" : "EmptyRelation")
      end
    end

    # Deduplicates identical rows (`SELECT DISTINCT ...`).
    class Distinct < LogicalPlan
      # Child plan whose rows are deduplicated.
      getter input : LogicalPlan

      # Creates a `Distinct` node over `input`.
      def initialize(@input : LogicalPlan)
      end

      # Returns `#input`'s schema unchanged.
      def schema : Arrow::Schema
        @input.schema
      end

      # Reports the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns `[#input]`.
      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      # Returns a new `Distinct` wrapping `children[0]`.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Distinct.new(children[0])
      end

      # Writes a formatted description of this `Distinct` node and its input subtree to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "Distinct")
        @input.describe(io, indent + 1)
      end
    end

    # Relational set operation: `UNION [ALL]`, `INTERSECT [ALL]`, `EXCEPT [ALL]`.
    class SetOp < LogicalPlan
      # Left-hand input relation.
      getter left : LogicalPlan

      # Right-hand input relation.
      getter right : LogicalPlan

      # Set operator kind (`Union`, `Intersect`, or `Except`).
      getter kind : SqlParser::SetOpKind

      # When `true`, preserves duplicates (`UNION ALL`, `INTERSECT ALL`, `EXCEPT ALL`).
      getter? all : Bool

      # Unified output `Arrow::Schema` using left column names and coerced common column types.
      getter schema : Arrow::Schema

      # Creates a `SetOp` combining `left` and `right` using `kind` and `all` semantics.
      def initialize(
        @left : LogicalPlan,
        @right : LogicalPlan,
        @kind : SqlParser::SetOpKind,
        @all : Bool = false,
      )
        ls = @left.schema
        rs = @right.schema
        unless ls.size == rs.size
          raise SchemaError.new("SetOp #{@kind} requires equal column counts, got #{ls.size} and #{rs.size}")
        end
        fields = Array(Arrow::Field).new(ls.size) do |i|
          lf = ls[i]
          rf = rs[i]
          common = lf.data_type == rf.data_type ? lf.data_type : TypeCoercion.common_type(lf.data_type, rf.data_type)
          Arrow::Field.new(lf.name, common, nullable: lf.nullable? || rf.nullable?)
        end
        @schema = Arrow::Schema.new(fields)
      end

      # Returns `Boundedness::Unbounded` if either input is unbounded, otherwise `Boundedness::Bounded`.
      def boundedness : Boundedness
        if @left.boundedness.unbounded? || @right.boundedness.unbounded?
          Boundedness::Unbounded
        else
          Boundedness::Bounded
        end
      end

      # Returns `[#left, #right]`.
      def children : Array(LogicalPlan)
        [@left, @right] of LogicalPlan
      end

      # Returns a new `SetOp` combining `children[0]` and `children[1]` with the same `#kind` and `#all?` flag.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        SetOp.new(children[0], children[1], @kind, @all)
      end

      # Writes a formatted description of this set operation and both input subtrees to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        suffix = @all ? " ALL" : ""
        write_line(io, indent, "SetOp: #{@kind.to_s.upcase}#{suffix}")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end
    end

    # Cartesian product join (`CROSS JOIN`).
    class CrossJoin < LogicalPlan
      # Left-hand input relation.
      getter left : LogicalPlan

      # Right-hand input relation.
      getter right : LogicalPlan

      # Suffix appended to right-side column names that collide with left-side columns.
      getter right_suffix : String

      # Output `Arrow::Schema` concatenating left columns and disambiguated right columns.
      getter schema : Arrow::Schema

      # Disambiguated output column names corresponding to `#right`'s columns.
      getter right_output_names : Array(String)

      # Creates a `CrossJoin` between `left` and `right`.
      def initialize(
        @left : LogicalPlan,
        @right : LogicalPlan,
        @right_suffix : String = "_right",
      )
        fields = [] of Arrow::Field
        used = Set(String).new
        @left.schema.fields.each do |f|
          fields << f
          used << f.name
        end
        @right_output_names = [] of String
        @right.schema.fields.each do |f|
          out_name = used.includes?(f.name) ? "#{f.name}#{@right_suffix}" : f.name
          @right_output_names << out_name
          used << out_name
          fields << Arrow::Field.new(out_name, f.data_type, nullable: f.nullable?, qualifier: f.qualifier, metadata: f.metadata)
        end
        @schema = Arrow::Schema.new(fields)
      end

      # :nodoc:
      protected def initialize(
        @left : LogicalPlan,
        @right : LogicalPlan,
        @right_suffix : String,
        @schema : Arrow::Schema,
        @right_output_names : Array(String),
      )
      end

      # Returns a copy of this cross join with `new_left` and `new_right`, reusing `#schema`.
      def with_inputs_preserving_schema(new_left : LogicalPlan, new_right : LogicalPlan) : CrossJoin
        CrossJoin.new(new_left, new_right, @right_suffix, @schema, @right_output_names)
      end

      # Returns `Boundedness::Unbounded` if either input is unbounded, otherwise `Boundedness::Bounded`.
      def boundedness : Boundedness
        if @left.boundedness.unbounded? || @right.boundedness.unbounded?
          Boundedness::Unbounded
        else
          Boundedness::Bounded
        end
      end

      # Returns `[#left, #right]`.
      def children : Array(LogicalPlan)
        [@left, @right] of LogicalPlan
      end

      # Returns a new `CrossJoin` combining `children[0]` and `children[1]` with the same `#right_suffix`.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        CrossJoin.new(children[0], children[1], @right_suffix)
      end

      # Writes a formatted description of this `CrossJoin` and both input subtrees to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "CrossJoin")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end
    end

    # Explodes a `List<T>` column into 0..N rows (`UNNEST(col)`).
    class Unnest < LogicalPlan
      # Child plan containing the list column.
      getter input : LogicalPlan

      # Name of the `List<T>` input column to unnest.
      getter column_name : String

      # Output column name for the unnested element values.
      getter output_name : String

      # Output `Arrow::Schema` with the list column replaced by its nullable element type.
      getter schema : Arrow::Schema

      # Creates an `Unnest` node exploding `column_name` into element rows named `output_name`.
      def initialize(
        @input : LogicalPlan,
        @column_name : String,
        @output_name : String? = nil,
      )
        @output_name = @output_name || @column_name
        in_schema = @input.schema
        idx = in_schema.index_of(@column_name)
        list_field = in_schema[idx]
        unless list_field.data_type.list?
          raise TypeError.new("Unnest column #{@column_name.inspect} must be List, got #{list_field.data_type}")
        end
        elem_type = list_field.data_type.list_element_type
        out_fields = Array(Arrow::Field).new(in_schema.size) do |i|
          if i == idx
            Arrow::Field.new(@output_name, elem_type, nullable: true)
          else
            in_schema[i]
          end
        end
        @schema = Arrow::Schema.new(out_fields)
      end

      # Reports the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns `[#input]`.
      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      # Returns a new `Unnest` over `children[0]` with the same `#column_name` and `#output_name`.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Unnest.new(children[0], @column_name, @output_name)
      end

      # Writes a formatted description of this `Unnest` node and its input subtree to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "Unnest: #{@column_name} AS #{@output_name}")
        @input.describe(io, indent + 1)
      end
    end

    # Materializes and shares a CTE result across multiple references in a query
    # so multi-referenced CTEs are computed only once.
    class SharedCte < LogicalPlan
      # Name of the common table expression.
      getter name : String

      # Logical plan computing the CTE relation.
      getter input : LogicalPlan

      # Unique identifier shared across all references to this CTE within a query.
      getter cte_id : UInt64

      # Number of downstream consumers referencing this CTE.
      getter consumer_count : Int32

      # Creates a `SharedCte` plan node wrapping `input` under `name` and `cte_id`.
      def initialize(@name : String, @input : LogicalPlan, @cte_id : UInt64, @consumer_count : Int32 = 2)
      end

      # Returns `#input`'s schema unchanged.
      def schema : Arrow::Schema
        @input.schema
      end

      # Reports the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns `[#input]`.
      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      # Returns a new `SharedCte` wrapping `children[0]` with the same name, ID, and consumer count.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        SharedCte.new(@name, children[0], @cte_id, @consumer_count)
      end

      # Writes a formatted description of this `SharedCte` node and its input subtree to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "SharedCte: #{@name} (id=#{@cte_id}, refs=#{@consumer_count})")
        @input.describe(io, indent + 1)
      end
    end
  end
end
