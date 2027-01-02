require "set"
require "../common/tree_node"
require "queryflow-common"

module QueryFlow
  # Type unification rules shared by logical analysis and physical compilation.
  #
  # ```
  # dt = QueryFlow::TypeCoercion.common_type(Arrow::DataType.int32, Arrow::DataType.float64)
  # dt == Arrow::DataType.float64 # => true
  # ```
  module TypeCoercion
    extend self

    # Returns the result type of dividing `left` by `right` when at least one of
    # them is a decimal and neither is a float.
    #
    # The quotient keeps 4 more fractional digits than `left`, the same rule
    # DataFusion uses, so ratios of money columns are not cut to 2 digits.
    #
    # ```
    # money = Arrow::DataType.decimal128(15, 2)
    # QueryFlow::TypeCoercion.decimal_division_type(money, money) # => Decimal128(21, 6)
    # ```
    def decimal_division_type(left : Arrow::DataType, right : Arrow::DataType) : Arrow::DataType
      left_precision, left_scale = decimal_digits(left)
      right_precision, right_scale = decimal_digits(right)
      scale = Math.min(38, left_scale + 4)
      precision = left_precision - left_scale + Math.max(right_scale, 0) + scale
      Arrow::DataType.decimal128(precision.clamp({right_precision, scale, 1}.max, 38), scale)
    end

    # Returns the `{precision, scale}` of `type`, treating integers as `Decimal128(20, 0)`.
    #
    # ```
    # QueryFlow::TypeCoercion.decimal_digits(Arrow::DataType.int64) # => {20, 0}
    # ```
    def decimal_digits(type : Arrow::DataType) : {Int32, Int32}
      type.decimal128? ? {type.decimal_precision.to_i32, type.decimal_scale.to_i32} : {20, 0}
    end

    # Computes the widest common `Arrow::DataType` that can losslessly represent
    # values of both `a` and `b`, raising `TypeError` when incompatible.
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
          p1, s1 = decimal_digits(a)
          p2, s2 = decimal_digits(b)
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

    # Returns the higher-precision `Arrow::TimeUnit` between `a` and `b`.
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
  # Expressions support a fluent DSL via `QueryFlow.col`, `QueryFlow.lit`,
  # arithmetic (`+`, `-`, `*`, `/`), comparisons (`eq`, `neq`, `<`, `<=`, `>`, `>=`),
  # boolean combinators (`and`, `or`, `not`), `cast`, and `alias`.
  #
  # ```
  # expr = (QueryFlow.col("price") * QueryFlow.col("qty")).alias("subtotal")
  # pred = (QueryFlow.col("region").eq("east")).and(QueryFlow.col("qty") >= 10)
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
    # Returns `true` if `other` is structurally identical to this expression.
    abstract def ==(other : LogicalExpr) : Bool
    # Formats a SQL-like human-readable representation of this expression to `io`.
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

    # :nodoc:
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

    # Builds an addition expression (`self + other`).
    def +(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Add, wrap_operand(other))
    end

    # Builds a subtraction expression (`self - other`).
    def -(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Sub, wrap_operand(other))
    end

    # Builds a multiplication expression (`self * other`).
    def *(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Mul, wrap_operand(other))
    end

    # Builds a division expression (`self / other`).
    def /(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Div, wrap_operand(other))
    end

    # Builds an equality predicate (`self = other`).
    def eq(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Eq, wrap_operand(other))
    end

    # Builds an inequality predicate (`self != other`).
    def neq(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Neq, wrap_operand(other))
    end

    # Builds a less-than predicate (`self < other`).
    def lt(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Lt, wrap_operand(other))
    end

    # Builds a less-than-or-equal predicate (`self <= other`).
    def lte(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Lte, wrap_operand(other))
    end

    # Builds a greater-than predicate (`self > other`).
    def gt(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Gt, wrap_operand(other))
    end

    # Builds a greater-than-or-equal predicate (`self >= other`).
    def gte(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Gte, wrap_operand(other))
    end

    # Operator alias for `#lt` (`self < other`).
    def <(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      lt(other)
    end

    # Operator alias for `#lte` (`self <= other`).
    def <=(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      lte(other)
    end

    # Operator alias for `#gt` (`self > other`).
    def >(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      gt(other)
    end

    # Operator alias for `#gte` (`self >= other`).
    def >=(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      gte(other)
    end

    # Builds a boolean conjunction (`self AND other`).
    def and(other : LogicalExpr | Bool) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::And, wrap_operand(other))
    end

    # Builds a boolean disjunction (`self OR other`).
    def or(other : LogicalExpr | Bool) : LogicalExpr
      BinaryExpr.new(self, BinaryOp::Or, wrap_operand(other))
    end

    # Builds a boolean negation (`NOT self`).
    def not : LogicalExpr
      NotExpr.new(self)
    end

    # Builds a `CAST(self AS target_type)` (or `TRY_CAST` when `strict` is `false`).
    def cast(target_type : Arrow::DataType, strict : Bool = true) : LogicalExpr
      CastExpr.new(self, target_type, strict)
    end

    # Assigns an output column alias (`self AS name`).
    def alias(name : String) : LogicalExpr
      AliasExpr.new(self, name)
    end

    # Wraps a raw Crystal scalar value in a `LiteralExpr`, or returns `other` unchanged if already a `LogicalExpr`.
    private def wrap_operand(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      other.is_a?(LogicalExpr) ? other : LiteralExpr.new(ScalarValue.from(other))
    end
  end

  # Reference to an input column by `name` (with optional table/alias `qualifier`).
  class ColumnExpr < LogicalExpr
    # Unqualified column name.
    getter name : String

    # Optional table or subquery alias qualifier.
    getter qualifier : String?

    # Creates a column reference for `name` with optional `qualifier`.
    def initialize(@name : String, @qualifier : String? = nil)
    end

    # Returns an empty array because `ColumnExpr` is a leaf expression.
    def children : Array(LogicalExpr)
      [] of LogicalExpr
    end

    # Returns `self` unchanged because `ColumnExpr` has no child expressions.
    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      self
    end

    # Looks up `#name` in `schema` and returns its `Arrow::DataType`.
    def data_type(schema : Arrow::Schema) : Arrow::DataType
      schema.field(@name).data_type
    end

    # Returns `true` if the referenced column in `schema` is nullable.
    def nullable?(schema : Arrow::Schema) : Bool
      schema.field(@name).nullable?
    end

    # Returns the unqualified column `#name`.
    def output_name : String
      @name
    end

    # Returns `true` if `other` is a `ColumnExpr` with identical `#name` and `#qualifier`.
    def ==(other : LogicalExpr) : Bool
      other.is_a?(ColumnExpr) && @name == other.name && @qualifier == other.qualifier
    end

    # Formats this column reference as `[qualifier.]name` to `io`.
    def to_s(io : IO) : Nil
      if q = @qualifier
        io << q << '.'
      end
      io << @name
    end
  end

  # Constant scalar literal expression wrapping a typed `ScalarValue`.
  class LiteralExpr < LogicalExpr
    # Wrapped typed scalar constant value.
    getter value : ScalarValue

    # Creates a `LiteralExpr` holding `value`.
    def initialize(@value : ScalarValue)
    end

    # Returns an empty array because `LiteralExpr` is a leaf expression.
    def children : Array(LogicalExpr)
      [] of LogicalExpr
    end

    # Returns `self` unchanged because `LiteralExpr` has no child expressions.
    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      self
    end

    # Returns `#value`'s `Arrow::DataType`.
    def data_type(schema : Arrow::Schema) : Arrow::DataType
      @value.data_type
    end

    # Returns `true` if `#value` is `NULL`.
    def nullable?(schema : Arrow::Schema) : Bool
      @value.null?
    end

    # Returns the stringified literal value as its default output column name.
    def output_name : String
      @value.to_s
    end

    # Returns `true` if `other` is a `LiteralExpr` wrapping an equal `#value`.
    def ==(other : LogicalExpr) : Bool
      other.is_a?(LiteralExpr) && @value == other.value
    end

    # Formats `#value` to `io`.
    def to_s(io : IO) : Nil
      @value.to_s(io)
    end
  end

  # Binary arithmetic, comparison, or boolean expression (`left op right`).
  class BinaryExpr < LogicalExpr
    # Left-hand operand expression.
    getter left : LogicalExpr

    # Binary operator (`Add`, `Eq`, `And`, etc.).
    getter op : BinaryOp

    # Right-hand operand expression.
    getter right : LogicalExpr

    # Creates a `BinaryExpr` combining `left` and `right` with `op`.
    def initialize(@left : LogicalExpr, @op : BinaryOp, @right : LogicalExpr)
    end

    # Returns `[#left, #right]`.
    def children : Array(LogicalExpr)
      [@left, @right] of LogicalExpr
    end

    # Returns a new `BinaryExpr` combining `children[0]` and `children[1]` with `#op`.
    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      BinaryExpr.new(children[0], @op, children[1])
    end

    # Resolves the result `Arrow::DataType` according to `#op` and `TypeCoercion` rules.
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
        elsif common.decimal128? && @op.div?
          return TypeCoercion.decimal_division_type(lt, rt)
        elsif common.decimal128?
          # Addition and subtraction can carry into one extra digit.
          return Arrow::DataType.decimal128(Math.min(38, common.decimal_precision.to_i32 + 1), common.decimal_scale)
        end
        common
      end
    end

    # Returns `true` if either `#left` or `#right` is nullable.
    def nullable?(schema : Arrow::Schema) : Bool
      @left.nullable?(schema) || @right.nullable?(schema)
    end

    # Returns the default SQL-formatted column name for this binary expression.
    def output_name : String
      to_s
    end

    # Returns `true` if `other` is a `BinaryExpr` with equal operator and operands.
    def ==(other : LogicalExpr) : Bool
      other.is_a?(BinaryExpr) && @op == other.op && @left == other.left && @right == other.right
    end

    # Formats this expression as `(left op right)` to `io`.
    def to_s(io : IO) : Nil
      io << '(' << @left << ' ' << @op.symbol << ' ' << @right << ')'
    end
  end

  # Logical boolean negation expression (`NOT expr`).
  class NotExpr < LogicalExpr
    # Inner boolean expression being negated.
    getter expr : LogicalExpr

    # Creates a `NotExpr` negating `expr`.
    def initialize(@expr : LogicalExpr)
    end

    # Returns `[#expr]`.
    def children : Array(LogicalExpr)
      [@expr] of LogicalExpr
    end

    # Returns a new `NotExpr` negating `children[0]`.
    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      NotExpr.new(children[0])
    end

    # Validates that `#expr` is boolean or null and returns `Arrow::DataType.boolean`.
    def data_type(schema : Arrow::Schema) : Arrow::DataType
      dt = @expr.data_type(schema)
      unless dt.boolean? || dt.kind.null?
        raise TypeError.new("NOT requires a boolean operand, got #{dt}")
      end
      Arrow::DataType.boolean
    end

    # Returns `true` if `#expr` is nullable.
    def nullable?(schema : Arrow::Schema) : Bool
      @expr.nullable?(schema)
    end

    # Returns the default SQL-formatted column name for this negation.
    def output_name : String
      to_s
    end

    # Returns `true` if `other` is a `NotExpr` with an equal inner `#expr`.
    def ==(other : LogicalExpr) : Bool
      other.is_a?(NotExpr) && @expr == other.expr
    end

    # Formats this expression as `(NOT expr)` to `io`.
    def to_s(io : IO) : Nil
      io << "(NOT " << @expr << ')'
    end
  end

  # Type conversion expression (`CAST(expr AS target_type)` or `TRY_CAST`).
  class CastExpr < LogicalExpr
    # Input expression to cast.
    getter expr : LogicalExpr

    # Target `Arrow::DataType` to cast into.
    getter target_type : Arrow::DataType

    # When `true`, conversion failures raise an error; when `false` (`TRY_CAST`), they yield `NULL`.
    getter? strict : Bool

    # Creates a `CastExpr` casting `expr` to `target_type`.
    def initialize(@expr : LogicalExpr, @target_type : Arrow::DataType, @strict : Bool = true)
    end

    # Returns `[#expr]`.
    def children : Array(LogicalExpr)
      [@expr] of LogicalExpr
    end

    # Returns a new `CastExpr` casting `children[0]` to `#target_type` with the same `#strict?` flag.
    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      CastExpr.new(children[0], @target_type, @strict)
    end

    # Returns `#target_type`.
    def data_type(schema : Arrow::Schema) : Arrow::DataType
      @target_type
    end

    # Returns `#expr`'s nullability for strict `CAST`, or `true` for `TRY_CAST`.
    def nullable?(schema : Arrow::Schema) : Bool
      @strict ? @expr.nullable?(schema) : true
    end

    # Returns the default SQL-formatted column name for this cast expression.
    def output_name : String
      to_s
    end

    # Returns `true` if `other` is a `CastExpr` with equal operand, target type, and `#strict?` flag.
    def ==(other : LogicalExpr) : Bool
      other.is_a?(CastExpr) && @expr == other.expr && @target_type == other.target_type && @strict == other.strict?
    end

    # Formats this expression as `CAST(expr AS target_type)` to `io`.
    def to_s(io : IO) : Nil
      io << "CAST(" << @expr << " AS " << @target_type << ')'
    end
  end

  # Output column naming expression (`expr AS name`).
  class AliasExpr < LogicalExpr
    # Inner expression being aliased.
    getter expr : LogicalExpr

    # Output alias name assigned to the column.
    getter name : String

    # Creates an `AliasExpr` naming `expr` as `name`.
    def initialize(@expr : LogicalExpr, @name : String)
    end

    # Returns `[#expr]`.
    def children : Array(LogicalExpr)
      [@expr] of LogicalExpr
    end

    # Returns a new `AliasExpr` wrapping `children[0]` under `#name`.
    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      AliasExpr.new(children[0], @name)
    end

    # Delegates type resolution to the wrapped `#expr`.
    def data_type(schema : Arrow::Schema) : Arrow::DataType
      @expr.data_type(schema)
    end

    # Delegates nullability resolution to the wrapped `#expr`.
    def nullable?(schema : Arrow::Schema) : Bool
      @expr.nullable?(schema)
    end

    # Returns the alias `#name`.
    def output_name : String
      @name
    end

    # Returns `true` if `other` is an `AliasExpr` with identical `#name` and `#expr`.
    def ==(other : LogicalExpr) : Bool
      other.is_a?(AliasExpr) && @name == other.name && @expr == other.expr
    end

    # Formats this expression as `expr AS name` to `io`.
    def to_s(io : IO) : Nil
      io << @expr << " AS " << @name
    end
  end

  # Extended SQL binary operators (modulo, concatenation, bitwise, null-safe distinct).
  enum ExtendedBinaryOp : UInt8
    # Remainder / modulo operator (`%`).
    Mod
    # String or list concatenation operator (`||`).
    Concat
    # Bitwise AND operator (`&`).
    BitAnd
    # Bitwise OR operator (`|`).
    BitOr
    # Bitwise XOR operator (`^`).
    BitXor
    # Bitwise left-shift operator (`<<`).
    ShiftLeft
    # Bitwise right-shift operator (`>>`).
    ShiftRight
    # Null-safe inequality predicate (`IS DISTINCT FROM`).
    IsDistinctFrom
    # Null-safe equality predicate (`IS NOT DISTINCT FROM`).
    IsNotDistinctFrom

    # Returns the SQL operator symbol string (e.g. `"%"`, `"||"`, `"IS DISTINCT FROM"`).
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

    # Returns `true` if this operator is a bitwise integer operation (`&`, `|`, `^`, `<<`, `>>`).
    def bitwise? : Bool
      bit_and? || bit_or? || bit_xor? || shift_left? || shift_right?
    end

    # Returns `true` if this operator is `IS DISTINCT FROM` or `IS NOT DISTINCT FROM`.
    def distinct? : Bool
      is_distinct_from? || is_not_distinct_from?
    end
  end

  # Logical expression for `ExtendedBinaryOp` operations (`%`, `||`, bitwise, `IS [NOT] DISTINCT FROM`).
  class ExtendedBinaryExpr < LogicalExpr
    # Left-hand operand expression.
    getter left : LogicalExpr

    # Extended binary operator.
    getter op : ExtendedBinaryOp

    # Right-hand operand expression.
    getter right : LogicalExpr

    # Creates an `ExtendedBinaryExpr` combining `left` and `right` with `op`.
    def initialize(@left : LogicalExpr, @op : ExtendedBinaryOp, @right : LogicalExpr)
    end

    # Returns `[#left, #right]`.
    def children : Array(LogicalExpr)
      [@left, @right] of LogicalExpr
    end

    # Returns a new `ExtendedBinaryExpr` combining `children[0]` and `children[1]` with `#op`.
    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      ExtendedBinaryExpr.new(children[0], @op, children[1])
    end

    # Resolves the result `Arrow::DataType` for `#op` against `schema`.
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

    # Returns `false` for `IS [NOT] DISTINCT FROM`, otherwise `true` if either operand is nullable.
    def nullable?(schema : Arrow::Schema) : Bool
      return false if @op.distinct?
      @left.nullable?(schema) || @right.nullable?(schema)
    end

    # Returns the default SQL-formatted column name for this expression.
    def output_name : String
      to_s
    end

    # Returns `true` if `other` is an `ExtendedBinaryExpr` with equal operator and operands.
    def ==(other : LogicalExpr) : Bool
      other.is_a?(ExtendedBinaryExpr) && @op == other.op && @left == other.left && @right == other.right
    end

    # Formats this expression as `(left op right)` to `io`.
    def to_s(io : IO) : Nil
      io << '(' << @left << ' ' << @op.symbol << ' ' << @right << ')'
    end
  end

  # Logical `IS [NOT] TRUE` / `IS [NOT] FALSE` predicate (always non-null boolean).
  class IsBoolExpr < LogicalExpr
    # Inner boolean expression tested against `#expected?`.
    getter expr : LogicalExpr

    # Target boolean value (`true` for `IS TRUE`, `false` for `IS FALSE`).
    getter? expected : Bool

    # Whether the predicate is negated (`IS NOT TRUE` / `IS NOT FALSE`).
    getter? negated : Bool

    # Creates an `IsBoolExpr` testing whether `expr` equals `expected` (or does not when `negated`).
    def initialize(@expr : LogicalExpr, @expected : Bool, @negated : Bool = false)
    end

    # Returns `[#expr]`.
    def children : Array(LogicalExpr)
      [@expr] of LogicalExpr
    end

    # Returns a new `IsBoolExpr` wrapping `children[0]` with the same `#expected?` and `#negated?` flags.
    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      IsBoolExpr.new(children[0], @expected, @negated)
    end

    # Validates that `#expr` is boolean or null and returns `Arrow::DataType.boolean`.
    def data_type(schema : Arrow::Schema) : Arrow::DataType
      dt = @expr.data_type(schema)
      unless dt.boolean? || dt.kind.null?
        raise TypeError.new("IS #{@expected ? "TRUE" : "FALSE"} requires a boolean operand, got #{dt}")
      end
      Arrow::DataType.boolean
    end

    # Always returns `false` because `IS [NOT] TRUE/FALSE` never produces `NULL`.
    def nullable?(schema : Arrow::Schema) : Bool
      false
    end

    # Returns the default SQL-formatted column name for this predicate.
    def output_name : String
      to_s
    end

    # Returns `true` if `other` is an `IsBoolExpr` with equal operand, `#expected?`, and `#negated?`.
    def ==(other : LogicalExpr) : Bool
      other.is_a?(IsBoolExpr) && @expr == other.expr && @expected == other.expected? && @negated == other.negated?
    end

    # Formats this expression as `(expr IS [NOT] TRUE|FALSE)` to `io`.
    def to_s(io : IO) : Nil
      io << '(' << @expr << (@negated ? " IS NOT " : " IS ") << (@expected ? "TRUE" : "FALSE") << ')'
    end
  end

  # Logical `ARRAY[e1, e2, ...]` constructor producing a `List<T>` column.
  class ArrayLiteralExpr < LogicalExpr
    # Element expressions forming the list literal.
    getter elements : Array(LogicalExpr)

    # Creates an `ArrayLiteralExpr` containing `elements`.
    def initialize(@elements : Array(LogicalExpr))
    end

    # Returns `#elements` as the child expressions of this array literal.
    def children : Array(LogicalExpr)
      @elements
    end

    # Returns a new `ArrayLiteralExpr` holding `children` as its elements.
    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      ArrayLiteralExpr.new(children)
    end

    # Resolves the `Arrow::DataType.list(...)` type by unifying all element types against `schema`.
    def data_type(schema : Arrow::Schema) : Arrow::DataType
      return Arrow::DataType.list(Arrow::DataType.null) if @elements.empty?
      dt = Arrow::DataType.null
      @elements.each do |e|
        dt = TypeCoercion.common_type(dt, e.data_type(schema))
      end
      Arrow::DataType.list(dt)
    end

    # Always returns `false` because an `ARRAY[...]` literal itself is non-null.
    def nullable?(schema : Arrow::Schema) : Bool
      false
    end

    # Returns the default SQL-formatted column name for this array literal.
    def output_name : String
      to_s
    end

    # Returns `true` if `other` is an `ArrayLiteralExpr` with equal `#elements`.
    def ==(other : LogicalExpr) : Bool
      other.is_a?(ArrayLiteralExpr) && @elements == other.elements
    end

    # Formats this expression as `ARRAY[e1, e2, ...]` to `io`.
    def to_s(io : IO) : Nil
      io << "ARRAY[" << @elements.map(&.to_s).join(", ") << ']'
    end
  end

  # Logical 1-based subscript `expr[index]` on `List` or `Map` columns.
  class SubscriptExpr < LogicalExpr
    # Target `List` or `Map` expression.
    getter expr : LogicalExpr

    # Subscript index (1-based for `List`) or key expression (for `Map`).
    getter index : LogicalExpr

    # Creates a `SubscriptExpr` indexing `expr` by `index`.
    def initialize(@expr : LogicalExpr, @index : LogicalExpr)
    end

    # Returns `[#expr, #index]`.
    def children : Array(LogicalExpr)
      [@expr, @index] of LogicalExpr
    end

    # Returns a new `SubscriptExpr` indexing `children[0]` by `children[1]`.
    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      SubscriptExpr.new(children[0], children[1])
    end

    # Returns the list element type or map value type of `#expr` against `schema`.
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

    # Always returns `true` because out-of-bounds indices or missing keys yield `NULL`.
    def nullable?(schema : Arrow::Schema) : Bool
      true
    end

    # Returns the default SQL-formatted column name for this subscript expression.
    def output_name : String
      to_s
    end

    # Returns `true` if `other` is a `SubscriptExpr` with equal `#expr` and `#index`.
    def ==(other : LogicalExpr) : Bool
      other.is_a?(SubscriptExpr) && @expr == other.expr && @index == other.index
    end

    # Formats this expression as `expr[index]` to `io`.
    def to_s(io : IO) : Nil
      io << @expr << '[' << @index << ']'
    end
  end

  # Logical struct field extraction `s.field` on `Struct` columns.
  class GetFieldExpr < LogicalExpr
    # Target `Struct` expression.
    getter expr : LogicalExpr

    # Name of the struct field to extract.
    getter field_name : String

    # Creates a `GetFieldExpr` extracting `field_name` from `expr`.
    def initialize(@expr : LogicalExpr, @field_name : String)
    end

    # Returns `[#expr]`.
    def children : Array(LogicalExpr)
      [@expr] of LogicalExpr
    end

    # Returns a new `GetFieldExpr` extracting `#field_name` from `children[0]`.
    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      GetFieldExpr.new(children[0], @field_name)
    end

    # Looks up `#field_name` in `#expr`'s `Struct` type and returns its `Arrow::DataType`.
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

    # Always returns `true` because a null struct or nullable field yields `NULL`.
    def nullable?(schema : Arrow::Schema) : Bool
      true
    end

    # Returns `"<expr>.<field_name>"` as the default output column name.
    def output_name : String
      "#{@expr.output_name}.#{@field_name}"
    end

    # Returns `true` if `other` is a `GetFieldExpr` with equal `#expr` and `#field_name`.
    def ==(other : LogicalExpr) : Bool
      other.is_a?(GetFieldExpr) && @expr == other.expr && @field_name == other.field_name
    end

    # Formats this expression as `expr.field_name` to `io`.
    def to_s(io : IO) : Nil
      io << @expr << '.' << @field_name
    end
  end

  # Convenient expression constructors (`include QueryFlow::DSL`).
  #
  # ```
  # include QueryFlow::DSL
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

  # Shorthand for `QueryFlow::DSL.col`.
  def self.col(name : String | Symbol, qualifier : String? = nil) : ColumnExpr
    DSL.col(name, qualifier)
  end

  # Shorthand for `QueryFlow::DSL.lit`.
  def self.lit(value : ScalarValue::RawValue | ScalarValue) : LiteralExpr
    DSL.lit(value)
  end
end
