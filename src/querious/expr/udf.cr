require "./logical_expr"
require "querious-columnar"

module Querious
  # Vectorized Scalar User-Defined Function contract.
  # Operates directly on whole off-GC `ColumnArray`s for full columnar speed.
  module ScalarUDF
    abstract def name : String
    abstract def return_type(arg_types : Array(Columnar::DataType)) : Columnar::DataType

    # Optional hook for UDFs whose output DataType depends on literal argument
    # values (e.g. `struct_extract(s, 'field')`, `named_struct('k', v, ...)`).
    def return_type_for_args(args : Array(LogicalExpr), schema : Columnar::Schema) : Columnar::DataType
      return_type(args.map(&.data_type(schema)))
    end

    def nullable?(arg_nullables : Array(Bool)) : Bool
      true
    end

    def volatile? : Bool
      false
    end

    def accepts_constants? : Bool
      false
    end

    abstract def invoke(
      args : Array(Columnar::ColumnArray),
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
  end

  # Ergonomic block-based vectorized `ScalarUDF`.
  class BlockScalarUDF
    include ScalarUDF

    getter name : String

    @return_type : Columnar::DataType
    @nullable : Bool
    @volatile : Bool
    @accepts_constants : Bool
    @fn : Proc(Array(Columnar::ColumnArray), Columnar::MemoryPool, Columnar::ColumnArray)

    def initialize(
      @name : String,
      @return_type : Columnar::DataType,
      @nullable : Bool = true,
      @volatile : Bool = false,
      @accepts_constants : Bool = false,
      &block : Array(Columnar::ColumnArray), Columnar::MemoryPool -> Columnar::ColumnArray
    )
      @fn = block
    end

    def return_type(arg_types : Array(Columnar::DataType)) : Columnar::DataType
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
      args : Array(Columnar::ColumnArray),
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
      @fn.call(args, pool)
    end
  end

  # Logical expression invoking a registered `ScalarUDF`.
  class ScalarUdfExpr < LogicalExpr
    getter udf : ScalarUDF
    getter args : Array(LogicalExpr)

    def initialize(@udf : ScalarUDF, @args : Array(LogicalExpr))
    end

    def children : Array(LogicalExpr)
      @args
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      ScalarUdfExpr.new(@udf, children)
    end

    def data_type(schema : Columnar::Schema) : Columnar::DataType
      @udf.return_type_for_args(@args, schema)
    end

    def nullable?(schema : Columnar::Schema) : Bool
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
    getter expr : LogicalExpr
    getter? negated : Bool

    def initialize(@expr : LogicalExpr, @negated : Bool = false)
    end

    def children : Array(LogicalExpr)
      [@expr] of LogicalExpr
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      IsNullExpr.new(children[0], @negated)
    end

    def data_type(schema : Columnar::Schema) : Columnar::DataType
      @expr.data_type(schema)
      Columnar::DataType.boolean
    end

    def nullable?(schema : Columnar::Schema) : Bool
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
    getter branches : Array({LogicalExpr, LogicalExpr})
    getter else_expr : LogicalExpr?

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

    def data_type(schema : Columnar::Schema) : Columnar::DataType
      dt = Columnar::DataType.null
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

    def nullable?(schema : Columnar::Schema) : Bool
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
    getter expr : LogicalExpr
    getter pattern : LogicalExpr
    getter? case_insensitive : Bool
    getter? negated : Bool
    getter escape : Char?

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

    def data_type(schema : Columnar::Schema) : Columnar::DataType
      @expr.data_type(schema)
      @pattern.data_type(schema)
      Columnar::DataType.boolean
    end

    def nullable?(schema : Columnar::Schema) : Bool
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
    getter expr : LogicalExpr
    getter list : Array(LogicalExpr)
    getter? negated : Bool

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

    def data_type(schema : Columnar::Schema) : Columnar::DataType
      @expr.data_type(schema)
      @list.each(&.data_type(schema))
      Columnar::DataType.boolean
    end

    def nullable?(schema : Columnar::Schema) : Bool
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
    def is_null : IsNullExpr
      IsNullExpr.new(self, negated: false)
    end

    def is_not_null : IsNullExpr
      IsNullExpr.new(self, negated: true)
    end
  end
end
