require "set"
require "../common/tree_node"
require "querious-columnar"

module Querious
  # Type unification rules shared by logical analysis and physical compilation.
  module TypeCoercion
    extend self

    def common_type(a : Columnar::DataType, b : Columnar::DataType) : Columnar::DataType
      return a if a == b
      return b if a.kind.null?
      return a if b.kind.null?

      if a.numeric? && b.numeric?
        # Float wins over integer; Float64 wins over Float32
        return Columnar::DataType.float64 if a.kind.float64? || b.kind.float64?
        if a.kind.float32? || b.kind.float32?
          # Int64/UInt64 + Float32 widens to Float64 to avoid precision loss
          return Columnar::DataType.float64 if a.kind.int64? || b.kind.int64? || a.kind.uint64? || b.kind.uint64?
          return Columnar::DataType.float32
        end
        # Both integers: widen to Int64 (or UInt64 if both unsigned)
        if a.unsigned_int? && b.unsigned_int?
          return Columnar::DataType.uint64 if a.kind.uint64? || b.kind.uint64?
          return Columnar::DataType.uint32
        end
        return Columnar::DataType.int64
      end

      if a.kind.timestamp? && b.kind.int64?
        return a
      elsif b.kind.timestamp? && a.kind.int64?
        return b
      end

      raise TypeError.new("Cannot coerce incompatible types #{a} and #{b}")
    end
  end

  # Base AST node for declarative logical expressions.
  abstract class LogicalExpr
    include TreeNode(LogicalExpr)

    abstract def data_type(schema : Columnar::Schema) : Columnar::DataType
    abstract def nullable?(schema : Columnar::Schema) : Bool
    abstract def output_name : String
    abstract def ==(other : LogicalExpr) : Bool
    abstract def to_s(io : IO) : Nil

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

    def cast(target_type : Columnar::DataType, strict : Bool = true) : LogicalExpr
      CastExpr.new(self, target_type, strict)
    end

    def alias(name : String) : LogicalExpr
      AliasExpr.new(self, name)
    end

    private def wrap_operand(other : LogicalExpr | ScalarValue::RawValue) : LogicalExpr
      other.is_a?(LogicalExpr) ? other : LiteralExpr.new(ScalarValue.from(other))
    end
  end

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

    def data_type(schema : Columnar::Schema) : Columnar::DataType
      schema.field(@name).data_type
    end

    def nullable?(schema : Columnar::Schema) : Bool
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

    def data_type(schema : Columnar::Schema) : Columnar::DataType
      @value.data_type
    end

    def nullable?(schema : Columnar::Schema) : Bool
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

    def data_type(schema : Columnar::Schema) : Columnar::DataType
      lt = @left.data_type(schema)
      rt = @right.data_type(schema)

      if @op.logical?
        unless (lt.boolean? || lt.kind.null?) && (rt.boolean? || rt.kind.null?)
          raise TypeError.new("Logical operator #{@op.symbol} requires boolean operands, got #{lt} and #{rt}")
        end
        Columnar::DataType.boolean
      elsif @op.comparison?
        TypeCoercion.common_type(lt, rt)
        Columnar::DataType.boolean
      else
        common = TypeCoercion.common_type(lt, rt)
        unless common.numeric?
          raise TypeError.new("Arithmetic operator #{@op.symbol} requires numeric operands, got #{lt} and #{rt}")
        end
        common
      end
    end

    def nullable?(schema : Columnar::Schema) : Bool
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

    def data_type(schema : Columnar::Schema) : Columnar::DataType
      dt = @expr.data_type(schema)
      unless dt.boolean? || dt.kind.null?
        raise TypeError.new("NOT requires a boolean operand, got #{dt}")
      end
      Columnar::DataType.boolean
    end

    def nullable?(schema : Columnar::Schema) : Bool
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
    getter target_type : Columnar::DataType
    getter? strict : Bool

    def initialize(@expr : LogicalExpr, @target_type : Columnar::DataType, @strict : Bool = true)
    end

    def children : Array(LogicalExpr)
      [@expr] of LogicalExpr
    end

    def with_new_children(children : Array(LogicalExpr)) : LogicalExpr
      CastExpr.new(children[0], @target_type, @strict)
    end

    def data_type(schema : Columnar::Schema) : Columnar::DataType
      @target_type
    end

    def nullable?(schema : Columnar::Schema) : Bool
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

    def data_type(schema : Columnar::Schema) : Columnar::DataType
      @expr.data_type(schema)
    end

    def nullable?(schema : Columnar::Schema) : Bool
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

  # Convenient expression constructors (`include Querious::DSL`).
  module DSL
    extend self

    def col(name : String | Symbol, qualifier : String? = nil) : ColumnExpr
      ColumnExpr.new(name.to_s, qualifier)
    end

    def lit(value : ScalarValue::RawValue | ScalarValue) : LiteralExpr
      LiteralExpr.new(ScalarValue.from(value))
    end
  end

  def self.col(name : String | Symbol, qualifier : String? = nil) : ColumnExpr
    DSL.col(name, qualifier)
  end

  def self.lit(value : ScalarValue::RawValue | ScalarValue) : LiteralExpr
    DSL.lit(value)
  end
end
