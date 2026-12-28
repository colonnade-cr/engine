require "./logical_expr"
require "colonnade-common"

module Colonnade
  # Vectorized Scalar User-Defined Function contract.
  # Operates directly on whole off-GC `ColumnArray`s for full columnar speed.
  #
  # ```
  # session.register_udf("double_i64", Arrow::DataType.int64) do |args, pool|
  #   src = args[0].as(Arrow::Int64Array)
  #   vals = Array(Int64?).new(src.length) { |i| src.null?(i) ? nil : src.raw_value(i) * 2 }
  #   Arrow::Int64Array.from_nullable(vals, pool: pool)
  # end
  # ```
  module ScalarUDF
    # Returns the SQL function name used to invoke this UDF.
    abstract def name : String

    # Returns the output `Arrow::DataType` given the argument types `arg_types`.
    abstract def return_type(arg_types : Array(Arrow::DataType)) : Arrow::DataType

    # Optional hook for UDFs whose output DataType depends on literal argument
    # values (e.g. `struct_extract(s, 'field')`, `named_struct('k', v, ...)`).
    def return_type_for_args(args : Array(LogicalExpr), schema : Arrow::Schema) : Arrow::DataType
      return_type(args.map(&.data_type(schema)))
    end

    # Returns `true` if invoking this UDF may produce `NULL` values.
    def nullable?(arg_nullables : Array(Bool)) : Bool
      true
    end

    # Returns `true` if this UDF is non-deterministic (e.g., `RANDOM()`, `NOW()`),
    # preventing constant folding and parameterized plan reuse.
    def volatile? : Bool
      false
    end

    # Returns `true` if `#invoke` can accept `Arrow::ConstantArray` arguments directly
    # without materializing them to dense arrays first.
    def accepts_constants? : Bool
      false
    end

    # Evaluates the UDF over columnar `args` and returns a newly allocated result column from `pool`.
    abstract def invoke(
      args : Array(Arrow::ColumnArray),
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray
  end

  # Ergonomic block-based vectorized `ScalarUDF`.
  class BlockScalarUDF
    include ScalarUDF

    # SQL function name for this UDF.
    getter name : String

    @return_type : Arrow::DataType
    @nullable : Bool
    @volatile : Bool
    @accepts_constants : Bool
    @fn : Proc(Array(Arrow::ColumnArray), Arrow::MemoryPool, Arrow::ColumnArray)

    # Creates a block-backed `ScalarUDF` returning `return_type`.
    def initialize(
      @name : String,
      @return_type : Arrow::DataType,
      @nullable : Bool = true,
      @volatile : Bool = false,
      @accepts_constants : Bool = false,
      &block : Array(Arrow::ColumnArray), Arrow::MemoryPool -> Arrow::ColumnArray
    )
      @fn = block
    end

    def return_type(arg_types : Array(Arrow::DataType)) : Arrow::DataType
      @return_type
    end

    def nullable?(arg_nullables : Array(Bool)) : Bool
      @nullable
    end

    def volatile? : Bool
      @volatile
    end

    def accepts_constants? : Bool
      @accepts_constants
    end

    def invoke(
      args : Array(Arrow::ColumnArray),
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray
      @fn.call(args, pool)
    end
  end

  # Logical expression invoking a registered `ScalarUDF`.
  class ScalarUdfExpr < LogicalExpr
    # Target `ScalarUDF` implementation.
    getter udf : ScalarUDF

    # Positional argument expressions passed to `#udf`.
    getter args : Array(LogicalExpr)

    # Creates a `ScalarUdfExpr` invoking `udf` with `args`.
    def initialize(@udf : ScalarUDF, @args : Array(LogicalExpr))
    end

    def children : Array(LogicalExpr)
      @args
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      ScalarUdfExpr.new(@udf, children)
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      @udf.return_type_for_args(@args, schema)
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @udf.nullable?(@args.map(&.nullable?(schema)))
    end

    def output_name : String
      to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(ScalarUdfExpr) && @udf.name == other.udf.name && @args == other.args
    end

    def to_s(io : IO) : Nil
      io << @udf.name << '(' << @args.map(&.to_s).join(", ") << ')'
    end
  end

  # Logical `IS NULL` / `IS NOT NULL` predicate (always non-null boolean).
  class IsNullExpr < LogicalExpr
    # Expression tested for nullness.
    getter expr : LogicalExpr

    # When `true`, tests `IS NOT NULL`; otherwise tests `IS NULL`.
    getter? negated : Bool

    # Creates an `IsNullExpr` testing whether `expr` is null (or not null when `negated`).
    def initialize(@expr : LogicalExpr, @negated : Bool = false)
    end

    def children : Array(LogicalExpr)
      [@expr] of LogicalExpr
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      IsNullExpr.new(children[0], @negated)
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      @expr.data_type(schema)
      Arrow::DataType.boolean
    end

    def nullable?(schema : Arrow::Schema) : Bool
      false
    end

    def output_name : String
      to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(IsNullExpr) && @expr == other.expr && @negated == other.negated?
    end

    def to_s(io : IO) : Nil
      io << '(' << @expr << (@negated ? " IS NOT NULL)" : " IS NULL)")
    end
  end

  # Logical `CASE WHEN cond THEN val ... [ELSE default] END` expression.
  class CaseExpr < LogicalExpr
    # Ordered list of `{condition, result}` pairs evaluated sequentially.
    getter branches : Array({LogicalExpr, LogicalExpr})

    # Optional `ELSE` fallback expression when no branch matches (defaults to `NULL`).
    getter else_expr : LogicalExpr?

    # Creates a `CaseExpr` with one or more `{condition, result}` `branches` and optional `else_expr`.
    def initialize(@branches : Array({LogicalExpr, LogicalExpr}), @else_expr : LogicalExpr? = nil)
      raise ArgumentError.new("CaseExpr requires at least one branch") if @branches.empty?
    end

    def children : Array(LogicalExpr)
      list = [] of LogicalExpr
      @branches.each do |c, v|
        list << c
        list << v
      end
      if e = @else_expr
        list << e
      end
      list
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      new_branches = [] of {LogicalExpr, LogicalExpr}
      idx = 0
      @branches.size.times do
        new_branches << {children[idx], children[idx + 1]}
        idx += 2
      end
      new_else = @else_expr ? children[idx] : nil
      CaseExpr.new(new_branches, new_else)
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      dt = Arrow::DataType.null
      @branches.each do |cond, val|
        cdt = cond.data_type(schema)
        unless cdt.boolean? || cdt.kind.null?
          raise TypeError.new("CASE WHEN condition must be boolean, got #{cdt}")
        end
        dt = TypeCoercion.common_type(dt, val.data_type(schema))
      end
      if e = @else_expr
        dt = TypeCoercion.common_type(dt, e.data_type(schema))
      end
      dt
    end

    def nullable?(schema : Arrow::Schema) : Bool
      return true if @else_expr.nil?
      @branches.any? { |_, v| v.nullable?(schema) } || @else_expr.not_nil!.nullable?(schema)
    end

    def output_name : String
      to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(CaseExpr) && @branches == other.branches && @else_expr == other.else_expr
    end

    def to_s(io : IO) : Nil
      io << "CASE"
      @branches.each do |c, v|
        io << " WHEN " << c << " THEN " << v
      end
      if e = @else_expr
        io << " ELSE " << e
      end
      io << " END"
    end
  end

  # Logical `LIKE` / `ILIKE` / `NOT LIKE` / `NOT ILIKE` predicate.
  class LikeExpr < LogicalExpr
    # Input string expression matched against `#pattern`.
    getter expr : LogicalExpr

    # SQL pattern expression (`%` and `_` wildcards).
    getter pattern : LogicalExpr

    # When `true`, performs ASCII case-insensitive matching (`ILIKE`).
    getter? case_insensitive : Bool

    # When `true`, negates the match result (`NOT LIKE` / `NOT ILIKE`).
    getter? negated : Bool

    # Optional escape character for matching literal `%` or `_`.
    getter escape : Char?

    # Creates a `LikeExpr` matching `expr` against `pattern`.
    def initialize(
      @expr : LogicalExpr,
      @pattern : LogicalExpr,
      @case_insensitive : Bool = false,
      @negated : Bool = false,
      @escape : Char? = '\\',
    )
    end

    def children : Array(LogicalExpr)
      [@expr, @pattern] of LogicalExpr
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      LikeExpr.new(children[0], children[1], @case_insensitive, @negated, @escape)
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      @expr.data_type(schema)
      @pattern.data_type(schema)
      Arrow::DataType.boolean
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @expr.nullable?(schema) || @pattern.nullable?(schema)
    end

    def output_name : String
      to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(LikeExpr) && @expr == other.expr && @pattern == other.pattern &&
        @case_insensitive == other.case_insensitive? && @negated == other.negated? && @escape == other.escape
    end

    def to_s(io : IO) : Nil
      op = @case_insensitive ? "ILIKE" : "LIKE"
      io << '(' << @expr << (@negated ? " NOT " : " ") << op << ' ' << @pattern << ')'
    end
  end

  # Logical `expr [NOT] IN (e1, e2, ...)` predicate with SQL three-valued NULL semantics.
  class InListExpr < LogicalExpr
    # Left-hand candidate expression tested for list membership.
    getter expr : LogicalExpr

    # Candidate value expressions in the `IN (...)` list.
    getter list : Array(LogicalExpr)

    # When `true`, evaluates `NOT IN (...)`.
    getter? negated : Bool

    # Creates an `InListExpr` testing whether `expr` matches any element of `list`.
    def initialize(@expr : LogicalExpr, @list : Array(LogicalExpr), @negated : Bool = false)
    end

    def children : Array(LogicalExpr)
      out = Array(LogicalExpr).new(1 + @list.size)
      out << @expr
      @list.each { |e| out << e }
      out
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      InListExpr.new(children[0], children[1..], @negated)
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      @expr.data_type(schema)
      @list.each(&.data_type(schema))
      Arrow::DataType.boolean
    end

    def nullable?(schema : Arrow::Schema) : Bool
      return false if @list.empty?
      @expr.nullable?(schema) || @list.any?(&.nullable?(schema))
    end

    def output_name : String
      to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(InListExpr) && @expr == other.expr && @list == other.list && @negated == other.negated?
    end

    def to_s(io : IO) : Nil
      io << '(' << @expr << (@negated ? " NOT IN (" : " IN (") << @list.map(&.to_s).join(", ") << "))"
    end
  end

  abstract class LogicalExpr
    # Builds an `IS NULL` predicate over this expression.
    def is_null : IsNullExpr
      IsNullExpr.new(self, negated: false)
    end

    # Builds an `IS NOT NULL` predicate over this expression.
    def is_not_null : IsNullExpr
      IsNullExpr.new(self, negated: true)
    end
  end
end
