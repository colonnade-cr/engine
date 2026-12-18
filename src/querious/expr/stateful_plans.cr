require "./logical_plan"
require "./aggregate_expr"
require "querious-columnar"

module Querious
  # Event-time interval constraint for streaming `SymmetricHashJoinExec`:
  #   `right[right_time_col] + lower_ns <= left[left_time_col] <= right[right_time_col] + upper_ns`
  #
  # Drives safe watermark-based state expiration on both sides of the join.
  struct IntervalBound
    getter left_time_col : String
    getter right_time_col : String
    getter lower_ns : Int64
    getter upper_ns : Int64

    def initialize(
      @left_time_col : String,
      @right_time_col : String,
      @lower_ns : Int64,
      @upper_ns : Int64,
    )
      raise ArgumentError.new("IntervalBound lower_ns (#{@lower_ns}) must be <= upper_ns (#{@upper_ns})") if @lower_ns > @upper_ns
    end

    def self.between(
      left_time_col : String,
      right_time_col : String,
      lower : Time::Span,
      upper : Time::Span,
    ) : IntervalBound
      new(left_time_col, right_time_col, lower.total_nanoseconds.to_i64, upper.total_nanoseconds.to_i64)
    end

    def to_s(io : IO) : Nil
      io << "INTERVAL(" << @left_time_col << " - " << @right_time_col << " IN [" << @lower_ns << "ns, " << @upper_ns << "ns])"
    end
  end

  module Plan
    # Bounded, event-time windowed, or incremental changelog grouped aggregation.
    class Aggregate < LogicalPlan
      getter input : LogicalPlan
      getter group_exprs : Array(LogicalExpr)
      getter aggr_exprs : Array(LogicalExpr)
      getter window : WindowSpec?
      getter emit_mode : EmitMode
      getter schema : Columnar::Schema

      def initialize(
        @input : LogicalPlan,
        @group_exprs : Array(LogicalExpr),
        @aggr_exprs : Array(LogicalExpr),
        @window : WindowSpec? = nil,
        emit_mode : EmitMode? = nil,
      )
        @emit_mode = emit_mode || (@window ? EmitMode::OnWatermark : EmitMode::Final)
        in_schema = @input.schema
        fields = [] of Columnar::Field

        if w = @window
          ts_field = in_schema.field(w.time_column)
          unless ts_field.data_type.kind.timestamp? || ts_field.data_type.kind.int64?
            raise TypeError.new("Window time column #{w.time_column.inspect} must be Timestamp or Int64, got #{ts_field.data_type}")
          end
          fields << Columnar::Field.new("window_start", ts_field.data_type, nullable: false)
          fields << Columnar::Field.new("window_end", ts_field.data_type, nullable: false)
        end

        @group_exprs.each do |g|
          fields << Columnar::Field.new(g.output_name, g.data_type(in_schema), nullable: g.nullable?(in_schema))
        end

        @aggr_exprs.each do |a|
          unwrapped = a.is_a?(AliasExpr) ? a.expr : a
          unless unwrapped.is_a?(AggregateExpr)
            raise TypeError.new("Aggregate expression must be an AggregateExpr (optionally aliased), got #{a}")
          end
          fields << Columnar::Field.new(a.output_name, a.data_type(in_schema), nullable: a.nullable?(in_schema))
        end

        @schema = Columnar::Schema.new(fields)
      end

      protected def initialize(
        @input : LogicalPlan,
        @group_exprs : Array(LogicalExpr),
        @aggr_exprs : Array(LogicalExpr),
        @window : WindowSpec?,
        @emit_mode : EmitMode,
        @schema : Columnar::Schema,
      )
      end

      def with_input_preserving_schema(new_input : LogicalPlan) : Aggregate
        Aggregate.new(new_input, @group_exprs, @aggr_exprs, @window, @emit_mode, @schema)
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Aggregate.new(children[0], @group_exprs, @aggr_exprs, @window, @emit_mode)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["Aggregate:"]
        if w = @window
          parts << "window=#{w.describe}"
        end
        parts << "emit=#{@emit_mode}" unless @emit_mode.final?
        parts << "groupBy=[#{@group_exprs.map(&.to_s).join(", ")}]"
        parts << "aggr=[#{@aggr_exprs.map(&.to_s).join(", ")}]"
        write_line(io, indent, parts.join(' '))
        @input.describe(io, indent + 1)
      end
    end

    # Equi-join or non-equi join (bounded, stream-dimension lookup, or stream-stream interval join).
    class Join < LogicalPlan
      getter left : LogicalPlan
      getter right : LogicalPlan
      getter on : Array({String, String})
      getter join_type : JoinType
      getter interval : IntervalBound?
      getter right_suffix : String
      getter filter : LogicalExpr?
      getter schema : Columnar::Schema
      # Maps each right output column index to its source column index in `right.schema`.
      getter right_output_names : Array(String)

      def initialize(
        @left : LogicalPlan,
        @right : LogicalPlan,
        @on : Array({String, String}),
        @join_type : JoinType = JoinType::Inner,
        @interval : IntervalBound? = nil,
        @right_suffix : String = "_right",
        @filter : LogicalExpr? = nil,
      )
        if @on.empty? && @filter.nil?
          raise ArgumentError.new("Join requires at least one equi-join key pair or join filter")
        end

        ls = @left.schema
        rs = @right.schema

        @on.each do |lk, rk|
          lf = ls.field(lk)
          rf = rs.field(rk)
          unless lf.data_type == rf.data_type
            raise TypeError.new("Join key type mismatch: #{lk} (#{lf.data_type}) vs #{rk} (#{rf.data_type})")
          end
        end

        if iv = @interval
          lt = ls.field(iv.left_time_col).data_type
          rt = rs.field(iv.right_time_col).data_type
          unless (lt.kind.timestamp? || lt.kind.int64?) && (rt.kind.timestamp? || rt.kind.int64?)
            raise TypeError.new("IntervalBound time columns must be Timestamp or Int64")
          end
        end

        left_nullable = @join_type.right? || @join_type.full?
        right_nullable = @join_type.left? || @join_type.full?

        fields = [] of Columnar::Field
        used_names = Set(String).new
        ls.fields.each do |f|
          fields << (left_nullable ? f.with_nullable(true) : f)
          used_names << f.name
        end

        @right_output_names = [] of String
        unless @join_type.left_semi? || @join_type.left_anti?
          rs.fields.each do |f|
            out_name = used_names.includes?(f.name) ? "#{f.name}#{@right_suffix}" : f.name
            @right_output_names << out_name
            used_names << out_name
            fields << Columnar::Field.new(
              out_name,
              f.data_type,
              nullable: right_nullable || f.nullable?,
              qualifier: f.qualifier,
              metadata: f.metadata
            )
          end
        end

        @schema = Columnar::Schema.new(fields)
      end

      protected def initialize(
        @left : LogicalPlan,
        @right : LogicalPlan,
        @on : Array({String, String}),
        @join_type : JoinType,
        @interval : IntervalBound?,
        @right_suffix : String,
        @schema : Columnar::Schema,
        @right_output_names : Array(String),
        @filter : LogicalExpr? = nil,
      )
      end

      def with_inputs_preserving_schema(new_left : LogicalPlan, new_right : LogicalPlan) : Join
        Join.new(new_left, new_right, @on, @join_type, @interval, @right_suffix, @schema, @right_output_names, @filter)
      end

      def boundedness : Boundedness
        if @left.boundedness.unbounded? || @right.boundedness.unbounded?
          Boundedness::Unbounded
        else
          Boundedness::Bounded
        end
      end

      def children : Array(LogicalPlan)
        [@left, @right] of LogicalPlan
      end

      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Join.new(children[0], children[1], @on, @join_type, @interval, @right_suffix, @filter)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        keys = @on.map { |l, r| "#{l} = #{r}" }.join(" AND ")
        parts = ["Join: type=#{@join_type} on=[#{keys}]"]
        if f = @filter
          parts << "filter=#{f}"
        end
        if iv = @interval
          parts << iv.to_s
        end
        write_line(io, indent, parts.join(' '))
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end
    end
  end
end
