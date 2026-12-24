require "set"
require "../common/tree_node"
require "querious-common"

module Querious
  # Type unification rules shared by logical analysis and physical compilation.
  module TypeCoercion
    extend self

    def common_type(a : Arrow::DataType, b : Arrow::DataType) : Arrow::DataType
      return a if a == b
      return b if a.kind.null?
      return a if b.kind.null?

      if a.numeric? && b.numeric?
        # Float wins over integer and decimal; Float64 wins over Float32
        return Arrow::DataType.float64 if a.kind.float64? || b.kind.float64?
        if a.kind.float32? || b.kind.float32?
          # Int64/UInt64/Decimal + Float32 widens to Float64 to avoid precision loss
          return Arrow::DataType.float64 if a.kind.int64? || b.kind.int64? || a.kind.uint64? || b.kind.uint64? || a.decimal128? || b.decimal128?
          return Arrow::DataType.float32
        end
        if a.decimal128? || b.decimal128?
          p1, s1 = a.decimal128? ? {a.decimal_precision.to_i32, a.decimal_scale.to_i32} : {20, 0}
          p2, s2 = b.decimal128? ? {b.decimal_precision.to_i32, b.decimal_scale.to_i32} : {20, 0}
          scale = Math.max(s1, s2)
          int_digits = Math.max(p1 - s1, p2 - s2)
          prec = Math.min(38, Math.max(1, int_digits + scale))
          return Arrow::DataType.decimal128(prec, scale)
        end
        # Both integers: widen to Int64 (or UInt64 if both unsigned)
        if a.unsigned_int? && b.unsigned_int?
          return Arrow::DataType.uint64 if a.kind.uint64? || b.kind.uint64?
          return Arrow::DataType.uint32
        end
        return Arrow::DataType.int64
      end

      if a.kind.timestamp? && b.kind.timestamp?
        u = finer_time_unit(a.time_unit || Arrow::TimeUnit::Nanosecond, b.time_unit || Arrow::TimeUnit::Nanosecond)
        return Arrow::DataType.timestamp(u, a.timezone || b.timezone)
      elsif (a.kind.date32? && b.kind.timestamp?) || (b.kind.date32? && a.kind.timestamp?)
        return a.kind.timestamp? ? a : b
      elsif a.kind.interval? && b.kind.interval?
        return Arrow::DataType.interval(Arrow::IntervalUnit::MonthDayNano)
      end

      if a.kind.timestamp? && b.kind.int64?
        return a
      elsif b.kind.timestamp? && a.kind.int64?
        return b
      end

      raise TypeError.new("Cannot coerce incompatible types #{a} and #{b}")
    end

    private def finer_time_unit(a : Arrow::TimeUnit, b : Arrow::TimeUnit) : Arrow::TimeUnit
      rank = ->(u : Arrow::TimeUnit) do
        case u
        when .second?      then 0
        when .millisecond? then 1
        when .microsecond? then 2
        else                    3
        end
      end
      rank.call(a) >= rank.call(b) ? a : b
    end
  end

  # Base AST node for declarative logical expressions used in projections,
  # filter predicates, joins, aggregations, and optimizer rewrites.
  #
  # Expressions support a fluent DSL via `Querious.col`, `Querious.lit`,
  # arithmetic (`+`, `-`, `*`, `/`), comparisons (`eq`, `neq`, `<`, `<=`, `>`, `>=`),
  # boolean combinators (`and`, `or`, `not`), `cast`, and `alias`.
  #
  # ```
  # expr = (Querious.col("price") * Querious.col("qty")).alias("subtotal")
  # pred = (Querious.col("region").eq("east")).and(Querious.col("qty") >= 10)
  # pred.referenced_columns # => Set{"region", "qty"}
  # ```
  abstract class LogicalExpr
    include TreeNode(LogicalExpr)

    # Resolves the output `Arrow::DataType` of this expression against `schema`.
    abstract def data_type(schema : Arrow::Schema) : Arrow::DataType
    # Returns `true` if evaluating this expression against `schema` may produce `NULL`.
    abstract def nullable?(schema : Arrow::Schema) : Bool
    # Returns the default output column name for this expression.
    abstract def output_name : String
    abstract def ==(other : LogicalExpr) : Bool
    abstract def to_s(io : IO) : Nil

    # Yields the name of every column referenced anywhere inside this expression tree.
    def each_referenced_column(&block : String ->) : Nil
      case self
      when ColumnExpr
        yield self.name
      when LiteralExpr
        return
      when BinaryExpr
        self.left.each_referenced_column(&block)
        self.right.each_referenced_column(&block)
      when NotExpr
        self.expr.each_referenced_column(&block)
      when CastExpr
        self.expr.each_referenced_column(&block)
      when AliasExpr
        self.expr.each_referenced_column(&block)
      else
        children.each(&.each_referenced_column(&block))
      end
    end

    # Returns the set of all column names referenced by this expression.
    def referenced_columns : Set(String)
      cols = Set(String).new
      each_referenced_column { |name| cols << name }
      cols
    end

    # Splits `a AND b AND c` into flat conjuncts for filter pushdown.
    def split_conjuncts : Array(LogicalExpr)
      acc = [] of LogicalExpr
      collect_conjuncts(acc)
      acc
    end

    protected def collect_conjuncts(acc : Array(LogicalExpr)) : Nil
      if self.is_a?(BinaryExpr) && self.op.and?
        self.left.collect_conjuncts(acc)
        self.right.collect_conjuncts(acc)
      else
        acc << self
      end
    end

    # Combines `exprs` into a single left-associated `AND` expression, or `nil` if empty.
    def self.combine_conjuncts(exprs : Array(LogicalExpr)) : LogicalExpr?
      return nil if exprs.empty?
      acc = exprs[0]
      (1...exprs.size).each do |i|
        acc = acc.and(exprs[i])
      end
      acc
    end

    # --- Fluent Expression DSL ---

    def +(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Add, wrap_operand(other))
    end

    def -(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Sub, wrap_operand(other))
    end

    def *(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Mul, wrap_operand(other))
    end

    def /(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Div, wrap_operand(other))
    end

    def eq(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Eq, wrap_operand(other))
    end

    def neq(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Neq, wrap_operand(other))
    end

    def lt(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Lt, wrap_operand(other))
    end

    def lte(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Lte, wrap_operand(other))
    end

    def gt(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Gt, wrap_operand(other))
    end

    def gte(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Gte, wrap_operand(other))
    end

    def <(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      lt(other)
    end

    def <=(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      lte(other)
    end

    def >(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      gt(other)
    end

    def >=(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      gte(other)
    end

    def and(other : LogicalExpr | Bool) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::And, wrap_operand(other))
    end

    def or(other : LogicalExpr | Bool) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Or, wrap_operand(other))
    end

    def not : LogicalExpr
      NotExpr.new(self)
    end

    def cast(target_type : Arrow::DataType, strict : Bool = true) : LogicalExpr
      CastExpr.new(self, target_type, strict)
    end

    def alias(name : String) : LogicalExpr
      AliasExpr.new(self, name)
    end

    private def wrap_operand(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      other.is_a?(LogicalExpr) ? other : LiteralExpr.new(ScalarValue.from(other))
    end
  end

  # Reference to an input column by `name` (with optional table/alias `qualifier`).
  class ColumnExpr < LogicalExpr
    getter name : String
    getter qualifier : String?

    def initialize(@name : String, @qualifier : String? = nil)
    end

    def children : Array(LogicalExpr)
      [] of LogicalExpr
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      self
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      schema.field(@name).data_type
    end

    def nullable?(schema : Arrow::Schema) : Bool
      schema.field(@name).nullable?
    end

    def output_name : String
      @name
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(ColumnExpr) && @name == other.name && @qualifier == other.qualifier
    end

    def to_s(io : IO) : Nil
      if q = @qualifier
        io << q << '.'
      end
      io << @name
    end
  end

  class LiteralExpr < LogicalExpr
    getter value : ScalarValue

    def initialize(@value : ScalarValue)
    end

    def children : Array(LogicalExpr)
      [] of LogicalExpr
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      self
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      @value.data_type
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @value.null?
    end

    def output_name : String
      @value.to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(LiteralExpr) && @value == other.value
    end

    def to_s(io : IO) : Nil
      @value.to_s(io)
    end
  end

  class BinaryExpr < LogicalExpr
    getter left : LogicalExpr
    getter op : BinaryOp
    getter right : LogicalExpr

    def initialize(@left : LogicalExpr, @op : BinaryOp, @right : LogicalExpr)
    end

    def children : Array(LogicalExpr)
      [@left, @right] of LogicalExpr
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      BinaryExpr.new(children[0], @op, children[1])
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      lt = @left.data_type(schema)
      rt = @right.data_type(schema)

      if @op.logical?
        unless (lt.boolean? || lt.kind.null?) && (rt.boolean? || rt.kind.null?)
          raise TypeError.new("Logical operator #{@op.symbol} requires boolean operands, got #{lt} and #{rt}")
        end
        Arrow::DataType.boolean
      elsif @op.comparison?
        TypeCoercion.common_type(lt, rt)
        Arrow::DataType.boolean
      else
        if @op.add? || @op.sub?
          if (lt.kind.timestamp? || lt.kind.date32?) && rt.kind.interval?
            return lt
          elsif @op.add? && lt.kind.interval? && (rt.kind.timestamp? || rt.kind.date32?)
            return rt
          elsif lt.kind.interval? && rt.kind.interval?
            return Arrow::DataType.interval(Arrow::IntervalUnit::MonthDayNano)
          end
        end
        common = TypeCoercion.common_type(lt, rt)
        if common.kind.null?
          return Arrow::DataType.null
        end
        unless common.numeric? || common.kind.timestamp?
          raise TypeError.new("Arithmetic operator #{@op.symbol} requires numeric operands, got #{lt} and #{rt}")
        end
        if common.decimal128? && @op.mul?
          p1 = lt.decimal128? ? lt.decimal_precision.to_i32 : common.decimal_precision.to_i32
          s1 = lt.decimal128? ? lt.decimal_scale.to_i32 : common.decimal_scale.to_i32
          p2 = rt.decimal128? ? rt.decimal_precision.to_i32 : common.decimal_precision.to_i32
          s2 = rt.decimal128? ? rt.decimal_scale.to_i32 : common.decimal_scale.to_i32
          out_scale = s1 + s2
          out_prec = Math.min(38, Math.max(p1 + p2, Math.max(1, out_scale)))
          return Arrow::DataType.decimal128(out_prec, out_scale)
        end
        common
      end
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @left.nullable?(schema) || @right.nullable?(schema)
    end

    def output_name : String
      to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(BinaryExpr) && @op == other.op && @left == other.left && @right == other.right
    end

    def to_s(io : IO) : Nil
      io << '(' << @left << ' ' << @op.symbol << ' ' << @right << ')'
    end
  end

  class NotExpr < LogicalExpr
    getter expr : LogicalExpr

    def initialize(@expr : LogicalExpr)
    end

    def children : Array(LogicalExpr)
      [@expr] of LogicalExpr
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      NotExpr.new(children[0])
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      dt = @expr.data_type(schema)
      unless dt.boolean? || dt.kind.null?
        raise TypeError.new("NOT requires a boolean operand, got #{dt}")
      end
      Arrow::DataType.boolean
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @expr.nullable?(schema)
    end

    def output_name : String
      to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(NotExpr) && @expr == other.expr
    end

    def to_s(io : IO) : Nil
      io << "(NOT " << @expr << ')'
    end
  end

  class CastExpr < LogicalExpr
    getter expr : LogicalExpr
    getter target_type : Arrow::DataType
    getter? strict : Bool

    def initialize(@expr : LogicalExpr, @target_type : Arrow::DataType, @strict : Bool = true)
    end

    def children : Array(LogicalExpr)
      [@expr] of LogicalExpr
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      CastExpr.new(children[0], @target_type, @strict)
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      @target_type
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @strict ? @expr.nullable?(schema) : true
    end

    def output_name : String
      to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(CastExpr) && @expr == other.expr && @target_type == other.target_type && @strict == other.strict?
    end

    def to_s(io : IO) : Nil
      io << "CAST(" << @expr << " AS " << @target_type << ')'
    end
  end

  class AliasExpr < LogicalExpr
    getter expr : LogicalExpr
    getter name : String

    def initialize(@expr : LogicalExpr, @name : String)
    end

    def children : Array(LogicalExpr)
      [@expr] of LogicalExpr
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      AliasExpr.new(children[0], @name)
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      @expr.data_type(schema)
    end

    def nullable?(schema : Arrow::Schema) : Bool
      @expr.nullable?(schema)
    end

    def output_name : String
      @name
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(AliasExpr) && @name == other.name && @expr == other.expr
    end

    def to_s(io : IO) : Nil
      io << @expr << " AS " << @name
    end
  end

  enum ExtendedBinaryOp : UInt8
    Mod
    Concat
    BitAnd
    BitOr
    BitXor
    ShiftLeft
    ShiftRight
    IsDistinctFrom
    IsNotDistinctFrom

    def symbol : String
      case self
      when .mod?                  then "%"
      when .concat?               then "||"
      when .bit_and?              then "&"
      when .bit_or?               then "|"
      when .bit_xor?              then "^"
      when .shift_left?           then "<<"
      when .shift_right?          then ">>"
      when .is_distinct_from?     then "IS DISTINCT FROM"
      when .is_not_distinct_from? then "IS NOT DISTINCT FROM"
      else                             to_s
      end
    end

    def bitwise? : Bool
      bit_and? || bit_or? || bit_xor? || shift_left? || shift_right?
    end

    def distinct? : Bool
      is_distinct_from? || is_not_distinct_from?
    end
  end

  class ExtendedBinaryExpr < LogicalExpr
    getter left : LogicalExpr
    getter op : ExtendedBinaryOp
    getter right : LogicalExpr

    def initialize(@left : LogicalExpr, @op : ExtendedBinaryOp, @right : LogicalExpr)
    end

    def children : Array(LogicalExpr)
      [@left, @right] of LogicalExpr
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      ExtendedBinaryExpr.new(children[0], @op, children[1])
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      lt = @left.data_type(schema)
      rt = @right.data_type(schema)
      case @op
      when .is_distinct_from?, .is_not_distinct_from?
        TypeCoercion.common_type(lt, rt) unless lt.kind.null? || rt.kind.null?
        Arrow::DataType.boolean
      when .concat?
        if lt.list? && rt.list?
          elem = TypeCoercion.common_type(lt.list_element_type, rt.list_element_type)
          Arrow::DataType.list(elem)
        else
          Arrow::DataType.utf8_view
        end
      when .mod?
        common = TypeCoercion.common_type(lt, rt)
        return Arrow::DataType.null if common.kind.null?
        unless common.numeric?
          raise TypeError.new("Modulo operator % requires numeric operands, got #{lt} and #{rt}")
        end
        common
      else
        # Bitwise operators require integer operands
        common = TypeCoercion.common_type(lt, rt)
        return Arrow::DataType.null if common.kind.null?
        unless common.integer?
          raise TypeError.new("Bitwise operator #{@op.symbol} requires integer operands, got #{lt} and #{rt}")
        end
        common
      end
    end

    def nullable?(schema : Arrow::Schema) : Bool
      return false if @op.distinct?
      @left.nullable?(schema) || @right.nullable?(schema)
    end

    def output_name : String
      to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(ExtendedBinaryExpr) && @op == other.op && @left == other.left && @right == other.right
    end

    def to_s(io : IO) : Nil
      io << '(' << @left << ' ' << @op.symbol << ' ' << @right << ')'
    end
  end

  # Logical `IS [NOT] TRUE` / `IS [NOT] FALSE` predicate (always non-null boolean).
  class IsBoolExpr < LogicalExpr
    getter expr : LogicalExpr
    getter? expected : Bool
    getter? negated : Bool

    def initialize(@expr : LogicalExpr, @expected : Bool, @negated : Bool = false)
    end

    def children : Array(LogicalExpr)
      [@expr] of LogicalExpr
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      IsBoolExpr.new(children[0], @expected, @negated)
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      dt = @expr.data_type(schema)
      unless dt.boolean? || dt.kind.null?
        raise TypeError.new("IS #{@expected ? "TRUE" : "FALSE"} requires a boolean operand, got #{dt}")
      end
      Arrow::DataType.boolean
    end

    def nullable?(schema : Arrow::Schema) : Bool
      false
    end

    def output_name : String
      to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(IsBoolExpr) && @expr == other.expr && @expected == other.expected? && @negated == other.negated?
    end

    def to_s(io : IO) : Nil
      io << '(' << @expr << (@negated ? " IS NOT " : " IS ") << (@expected ? "TRUE" : "FALSE") << ')'
    end
  end

  # Logical `ARRAY[e1, e2, ...]` constructor producing a `List<T>` column.
  class ArrayLiteralExpr < LogicalExpr
    getter elements : Array(LogicalExpr)

    def initialize(@elements : Array(LogicalExpr))
    end

    def children : Array(LogicalExpr)
      @elements
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      ArrayLiteralExpr.new(children)
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      return Arrow::DataType.list(Arrow::DataType.null) if @elements.empty?
      dt = Arrow::DataType.null
      @elements.each do |e|
        dt = TypeCoercion.common_type(dt, e.data_type(schema))
      end
      Arrow::DataType.list(dt)
    end

    def nullable?(schema : Arrow::Schema) : Bool
      false
    end

    def output_name : String
      to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(ArrayLiteralExpr) && @elements == other.elements
    end

    def to_s(io : IO) : Nil
      io << "ARRAY[" << @elements.map(&.to_s).join(", ") << ']'
    end
  end

  # Logical 1-based subscript `expr[index]` on `List` or `Map` columns.
  class SubscriptExpr < LogicalExpr
    getter expr : LogicalExpr
    getter index : LogicalExpr

    def initialize(@expr : LogicalExpr, @index : LogicalExpr)
    end

    def children : Array(LogicalExpr)
      [@expr, @index] of LogicalExpr
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      SubscriptExpr.new(children[0], children[1])
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      dt = @expr.data_type(schema)
      if dt.list?
        dt.list_element_type
      elsif dt.map?
        dt.map_value_type
      else
        raise TypeError.new("Subscript [] requires List or Map operand, got #{dt}")
      end
    end

    def nullable?(schema : Arrow::Schema) : Bool
      true
    end

    def output_name : String
      to_s
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(SubscriptExpr) && @expr == other.expr && @index == other.index
    end

    def to_s(io : IO) : Nil
      io << @expr << '[' << @index << ']'
    end
  end

  # Logical struct field extraction `s.field` on `Struct` columns.
  class GetFieldExpr < LogicalExpr
    getter expr : LogicalExpr
    getter field_name : String

    def initialize(@expr : LogicalExpr, @field_name : String)
    end

    def children : Array(LogicalExpr)
      [@expr] of LogicalExpr
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      GetFieldExpr.new(children[0], @field_name)
    end

    def data_type(schema : Arrow::Schema) : Arrow::DataType
      dt = @expr.data_type(schema)
      unless dt.struct?
        raise TypeError.new("Field extraction .#{@field_name} requires Struct operand, got #{dt}")
      end
      dt.struct_fields.each do |name, fdt|
        return fdt if name == @field_name
      end
      raise SchemaError.new("Struct field #{@field_name.inspect} not found in #{dt}")
    end

    def nullable?(schema : Arrow::Schema) : Bool
      true
    end

    def output_name : String
      "#{@expr.output_name}.#{@field_name}"
    end

    def ==(other : LogicalExpr) : Bool
      other.is_a?(GetFieldExpr) && @expr == other.expr && @field_name == other.field_name
    end

    def to_s(io : IO) : Nil
      io << @expr << '.' << @field_name
    end
  end

  # Convenient expression constructors (`include Querious::DSL`).
  #
  # ```
  # include Querious::DSL
  #
  # predicate = (col("amount") > lit(100.0)).and(col("active").eq(true))
  # ```
  module DSL
    extend self

    # Creates a `ColumnExpr` referencing column `name` with optional table `qualifier`.
    def col(name : String | Symbol, qualifier : String? = nil) : ColumnExpr
      ColumnExpr.new(name.to_s, qualifier)
    end

    # Creates a `LiteralExpr` wrapping a typed `ScalarValue`.
    def lit(value : ScalarValue::RawValue | ScalarValue) : LiteralExpr
      LiteralExpr.new(ScalarValue.from(value))
    end
  end

  # Shorthand for `Querious::DSL.col`.
  def self.col(name : String | Symbol, qualifier : String? = nil) : ColumnExpr
    DSL.col(name, qualifier)
  end

  # Shorthand for `Querious::DSL.lit`.
  def self.lit(value : ScalarValue::RawValue | ScalarValue) : LiteralExpr
    DSL.lit(value)
  end
end
