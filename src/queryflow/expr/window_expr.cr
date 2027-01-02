require "./logical_expr"
require "./logical_plan"
require "../physical_plan/sort"

module QueryFlow
  # User-Defined Window Function (UDWF) contract.
  #
  # ```
  # session.register_udwf("part_size", Arrow::DataType.int64) do |_args, partition_rows, pool|
  #   Arrow::Int64Array.from_values(Array(Int64).new(partition_rows.size, partition_rows.size.to_i64), pool: pool)
  # end
  # ```
  module WindowUDF
    # Returns the SQL function name used to invoke this UDWF.
    abstract def name : String

    # Returns the output `Arrow::DataType` given the argument types `arg_types`.
    abstract def return_type(arg_types : Array(Arrow::DataType)) : Arrow::DataType

    # Returns `true` if evaluating this window function may produce `NULL` values.
    def nullable?(arg_nullables : Array(Bool)) : Bool
      true
    end

    # Evaluates the window function over one ordered partition.
    # `args` are the dense argument columns for the full batch; `partition_rows`
    # lists the row indices belonging to this partition in sorted order.
    # Must return a `ColumnArray` of length `partition_rows.size`.
    abstract def evaluate_partition(
      args : Array(Arrow::ColumnArray),
      partition_rows : Array(Int32),
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray
  end

  # Ergonomic block-backed `WindowUDF` implementation.
  class BlockWindowUDF
    include WindowUDF

    # SQL function name for this UDWF.
    getter name : String
    @return_type : Arrow::DataType
    @nullable : Bool
    @fn : Proc(Array(Arrow::ColumnArray), Array(Int32), Arrow::MemoryPool, Arrow::ColumnArray)

    # Creates a block-backed `WindowUDF` returning `return_type`.
    def initialize(
      @name : String,
      @return_type : Arrow::DataType,
      @nullable : Bool = true,
      &block : Array(Arrow::ColumnArray), Array(Int32), Arrow::MemoryPool -> Arrow::ColumnArray
    )
      @fn = block
    end

    # Returns the fixed output `Arrow::DataType` configured for this block UDWF.
    def return_type(arg_types : Array(Arrow::DataType)) : Arrow::DataType
      @return_type
    end

    # Returns the configured nullability flag for this block UDWF.
    def nullable?(arg_nullables : Array(Bool)) : Bool
      @nullable
    end

    # Invokes the backing block over `args` and `partition_rows`, allocating output in `pool`.
    def evaluate_partition(
      args : Array(Arrow::ColumnArray),
      partition_rows : Array(Int32),
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray
      @fn.call(args, partition_rows, pool)
    end
  end

  # Built-in and user-defined SQL analytical window functions.
  enum WindowFunc : UInt8
    # Sequential 1-based row number within each partition (`ROW_NUMBER()`).
    RowNumber
    # Rank within each partition with gaps after ties (`RANK()`).
    Rank
    # Rank within each partition without gaps after ties (`DENSE_RANK()`).
    DenseRank
    # Distributes ordered partition rows into `n` roughly equal buckets (`NTILE(n)`).
    Ntile
    # Relative rank in `[0.0, 1.0]` computed as `(rank - 1) / (partition_size - 1)` (`PERCENT_RANK()`).
    PercentRank
    # Cumulative distribution fraction in `(0.0, 1.0]` (`CUME_DIST()`).
    CumeDist
    # Value from a preceding row at a given offset (`LAG(expr [, offset [, default]])`).
    Lag
    # Value from a following row at a given offset (`LEAD(expr [, offset [, default]])`).
    Lead
    # Running or framed sum (`SUM(expr)`).
    Sum
    # Running or framed arithmetic mean (`AVG(expr)`).
    Avg
    # Running or framed count of non-null values (`COUNT(expr)`).
    Count
    # Running or framed count of all rows (`COUNT(*)`).
    CountAll
    # Running or framed minimum value (`MIN(expr)`).
    Min
    # Running or framed maximum value (`MAX(expr)`).
    Max
    # First value in the current window frame (`FIRST_VALUE(expr)`).
    FirstValue
    # Last value in the current window frame (`LAST_VALUE(expr)`).
    LastValue
    # Nth value (1-based) in the current window frame (`NTH_VALUE(expr, n)`).
    NthValue
    # User-defined window function dispatched via `WindowUDF`.
    Udf

    # Returns the canonical uppercase SQL function name (e.g. `"ROW_NUMBER"`, `"LAG"`).
    def sql_name : String
      case self
      when .row_number?   then "ROW_NUMBER"
      when .rank?         then "RANK"
      when .dense_rank?   then "DENSE_RANK"
      when .ntile?        then "NTILE"
      when .percent_rank? then "PERCENT_RANK"
      when .cume_dist?    then "CUME_DIST"
      when .lag?          then "LAG"
      when .lead?         then "LEAD"
      when .sum?          then "SUM"
      when .avg?          then "AVG"
      when .count?        then "COUNT"
      when .count_all?    then "COUNT"
      when .min?          then "MIN"
      when .max?          then "MAX"
      when .first_value?  then "FIRST_VALUE"
      when .last_value?   then "LAST_VALUE"
      when .nth_value?    then "NTH_VALUE"
      when .udf?          then "UDWF"
      else                     to_s.upcase
      end
    end
  end

  # Logical SQL window function expression (`fn(...) OVER (PARTITION BY ... ORDER BY ... [ROWS|RANGE ...])`).
  #
  # ```
  # rn = QueryFlow::WindowExpr.new(
  #   QueryFlow::WindowFunc::RowNumber,
  #   partition_by: [QueryFlow.col("dept").as(QueryFlow::LogicalExpr)],
  #   order_by: [QueryFlow::SortExpr.new(QueryFlow.col("salary"), asc: false)],
  # ).alias("rn")
  # ```
  class WindowExpr < LogicalExpr
    # Window function kind (`RowNumber`, `Rank`, `Lag`, `Sum`, `Udf`, etc.).
    getter func : WindowFunc

    # Positional argument expressions passed to the window function.
    getter args : Array(LogicalExpr)

    # `PARTITION BY` grouping expressions.
    getter partition_by : Array(LogicalExpr)

    # `ORDER BY` sort expressions defining partition ordering.
    getter order_by : Array(SortExpr)

    # Optional `ROWS` / `RANGE` window frame bounds.
    getter frame : SqlParser::SqlWindowFrame?

    # Custom `WindowUDF` when `#func` is `WindowFunc::Udf`.
    getter udwf : WindowUDF?

    # Creates a `WindowExpr` for `func` with optional arguments, partitioning, ordering, and frame.
    def initialize(
      @func : WindowFunc,
      @args : Array(LogicalExpr) = [] of LogicalExpr,
      @partition_by : Array(LogicalExpr) = [] of LogicalExpr,
      @order_by : Array(SortExpr) = [] of SortExpr,
      @frame : SqlParser::SqlWindowFrame? = nil,
      @udwf : WindowUDF? = nil,
    )
    end

    # Yields every column name referenced across `#args`, `#partition_by`, and `#order_by`.
    def each_referenced_column(&block : String ->) : Nil
      @args.each(&.each_referenced_column(&block))
      @partition_by.each(&.each_referenced_column(&block))
      @order_by.each { |o| o.expr.each_referenced_column(&block) }
    end

    # Returns all child `LogicalExpr` nodes (`args`, `partition_by`, and `order_by` expressions).
    def children : Array(LogicalExpr)
      list = [] of LogicalExpr
      @args.each { |a| list << a }
      @partition_by.each { |p| list << p }
      @order_by.each { |o| list << o.expr }
      list
    end

    # Returns a new `WindowExpr` with its child expressions replaced by `children` in `#children` order.
    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      idx = 0
      new_args = Array(LogicalExpr).new(@args.size) { v = children[idx]; idx += 1; v }
      new_parts = Array(LogicalExpr).new(@partition_by.size) { v = children[idx]; idx += 1; v }
      new_orders = Array(SortExpr).new(@order_by.size) do |i|
        v = children[idx]
        idx += 1
        SortExpr.new(v, asc: @order_by[i].asc?, nulls_first: @order_by[i].nulls_first?)
      end
      WindowExpr.new(@func, new_args, new_parts, new_orders, @frame, @udwf)
    end

    # Resolves the output `Arrow::DataType` of this window function against `schema`.
    def data_type(schema : Arrow::Schema) : Arrow::DataType
      case @func
      when .row_number?, .rank?, .dense_rank?, .ntile?, .count?, .count_all?
        Arrow::DataType.int64
      when .avg?, .percent_rank?, .cume_dist?
        Arrow::DataType.float64
      when .sum?
        dt = @args[0].data_type(schema)
        return Arrow::DataType.decimal128(38, dt.decimal_scale) if dt.decimal128?
        dt.float? ? Arrow::DataType.float64 : Arrow::DataType.int64
      when .lag?, .lead?, .min?, .max?, .first_value?, .last_value?, .nth_value?
        @args[0].data_type(schema)
      when .udf?
        u = @udwf || raise UnsupportedError.new("WindowFunc::Udf missing WindowUDF implementation")
        u.return_type(@args.map(&.data_type(schema)))
      else
        raise UnsupportedError.new("Unknown WindowFunc #{@func}")
      end
    end

    # Returns `true` if this window function may produce `NULL` values.
    def nullable?(schema : Arrow::Schema) : Bool
      case @func
      when .row_number?, .rank?, .dense_rank?, .ntile?, .percent_rank?, .cume_dist?, .count?, .count_all?
        false
      when .udf?
        u = @udwf
        u ? u.nullable?(@args.map(&.nullable?(schema))) : true
      else
        true
      end
    end

    # Returns the default SQL-formatted output column name for this window expression.
    def output_name : String
      to_s
    end

    # Returns `true` if `other` is a `WindowExpr` with identical function, arguments, partitioning, ordering, frame, and UDWF.
    def ==(other : LogicalExpr) : Bool
      other.is_a?(WindowExpr) && @func == other.func && @args == other.args &&
        @partition_by == other.partition_by && @order_by == other.order_by &&
        @frame == other.frame && @udwf.try(&.name) == other.udwf.try(&.name)
    end

    # Formats this window expression in SQL `fn(...) OVER (...)` syntax to `io`.
    def to_s(io : IO) : Nil
      io << (@udwf.try(&.name) || @func.sql_name) << '('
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

  # Window logical plan operator (`Window`).
  module Plan
    # Appends one or more computed `WindowExpr` columns to its input schema
    # (DataFusion `LogicalPlan::Window` model).
    class Window < LogicalPlan
      # Child plan supplying input rows.
      getter input : LogicalPlan

      # Window expressions (each a `WindowExpr`, optionally aliased) appended to `#input`'s schema.
      getter window_exprs : Array(LogicalExpr)

      # Output `Arrow::Schema` combining `#input`'s fields with each computed window column.
      getter schema : Arrow::Schema

      # Creates a `Window` plan node appending `window_exprs` to `input`.
      def initialize(@input : LogicalPlan, @window_exprs : Array(LogicalExpr))
        in_schema = @input.schema
        fields = in_schema.fields.dup
        @window_exprs.each do |we|
          fields << Arrow::Field.new(we.output_name, we.data_type(in_schema), nullable: we.nullable?(in_schema))
        end
        @schema = Arrow::Schema.new(fields)
      end

      # :nodoc:
      protected def initialize(@input : LogicalPlan, @window_exprs : Array(LogicalExpr), @schema : Arrow::Schema)
      end

      # Returns a copy of this window node with `new_input`, reusing `#schema`.
      def with_input_preserving_schema(new_input : LogicalPlan) : Window
        Window.new(new_input, @window_exprs, @schema)
      end

      # Reports the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns `[#input]`.
      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      # Returns a new `Window` node wrapping `children[0]` with the same `#window_exprs`.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Window.new(children[0], @window_exprs)
      end

      # Writes a formatted description of this window operator and its input subtree to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "Window: #{@window_exprs.map(&.to_s).join(", ")}")
        @input.describe(io, indent + 1)
      end
    end
  end
end
