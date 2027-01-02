require "./logical_plan"
require "./aggregate_expr"
require "queryflow-common"

module QueryFlow
  # Event-time interval constraint for streaming `SymmetricHashJoinExec`:
  #   `right[right_time_col] + lower_ns <= left[left_time_col] <= right[right_time_col] + upper_ns`
  #
  # Drives safe watermark-based state expiration on both sides of the join.
  #
  # ```
  # bound = QueryFlow::IntervalBound.between("order_ts", "pay_ts", -5.minutes, 5.minutes)
  # ```
  struct IntervalBound
    # Event-time column name on the left join input.
    getter left_time_col : String

    # Event-time column name on the right join input.
    getter right_time_col : String

    # Inclusive lower offset in nanoseconds (`left_ts >= right_ts + lower_ns`).
    getter lower_ns : Int64

    # Inclusive upper offset in nanoseconds (`left_ts <= right_ts + upper_ns`).
    getter upper_ns : Int64

    # Creates an `IntervalBound` with nanosecond offsets `[lower_ns, upper_ns]`.
    def initialize(
      @left_time_col : String,
      @right_time_col : String,
      @lower_ns : Int64,
      @upper_ns : Int64,
    )
      raise ArgumentError.new("IntervalBound lower_ns (#{@lower_ns}) must be <= upper_ns (#{@upper_ns})") if @lower_ns > @upper_ns
    end

    # Creates an `IntervalBound` from `Time::Span` `lower` and `upper` offsets.
    def self.between(
      left_time_col : String,
      right_time_col : String,
      lower : Time::Span,
      upper : Time::Span,
    ) : IntervalBound
      new(left_time_col, right_time_col, lower.total_nanoseconds.to_i64, upper.total_nanoseconds.to_i64)
    end

    # Formats a human-readable description of the interval bound to `io`.
    def to_s(io : IO) : Nil
      io << "INTERVAL(" << @left_time_col << " - " << @right_time_col << " IN [" << @lower_ns << "ns, " << @upper_ns << "ns])"
    end
  end

  # Stateful logical plan operators (`Aggregate`, `Join`).
  module Plan
    # Bounded, event-time windowed, or incremental changelog grouped aggregation.
    #
    # ```
    # agg = QueryFlow::Plan::Aggregate.new(
    #   scan,
    #   [QueryFlow.col("region").as(QueryFlow::LogicalExpr)],
    #   [QueryFlow.col("amount").sum.alias("total")],
    # )
    # ```
    class Aggregate < LogicalPlan
      # Child plan supplying rows to aggregate.
      getter input : LogicalPlan

      # Grouping key expressions (`GROUP BY`).
      getter group_exprs : Array(LogicalExpr)

      # Aggregate expressions (each an `AggregateExpr`, optionally wrapped in `AliasExpr`).
      getter aggr_exprs : Array(LogicalExpr)

      # Optional streaming event-time window (`TumbleWindow` or `HopWindow`).
      getter window : WindowSpec?

      # Streaming emission policy (`Final`, `OnWatermark`, or `Changes`).
      getter emit_mode : EmitMode

      # Output `Arrow::Schema` containing optional window bounds, grouping keys, and aggregate columns.
      getter schema : Arrow::Schema

      # Creates an `Aggregate` plan node over `input` with `group_exprs` and `aggr_exprs`.
      def initialize(
        @input : LogicalPlan,
        @group_exprs : Array(LogicalExpr),
        @aggr_exprs : Array(LogicalExpr),
        @window : WindowSpec? = nil,
        emit_mode : EmitMode? = nil,
      )
        @emit_mode = emit_mode || (@window ? EmitMode::OnWatermark : EmitMode::Final)
        in_schema = @input.schema
        fields = [] of Arrow::Field

        if w = @window
          ts_field = in_schema.field(w.time_column)
          unless ts_field.data_type.kind.timestamp? || ts_field.data_type.kind.int64?
            raise TypeError.new("Window time column #{w.time_column.inspect} must be Timestamp or Int64, got #{ts_field.data_type}")
          end
          fields << Arrow::Field.new("window_start", ts_field.data_type, nullable: false)
          fields << Arrow::Field.new("window_end", ts_field.data_type, nullable: false)
        end

        @group_exprs.each do |g|
          fields << Arrow::Field.new(g.output_name, g.data_type(in_schema), nullable: g.nullable?(in_schema))
        end

        @aggr_exprs.each do |a|
          unwrapped = a.is_a?(AliasExpr) ? a.expr : a
          unless unwrapped.is_a?(AggregateExpr)
            raise TypeError.new("Aggregate expression must be an AggregateExpr (optionally aliased), got #{a}")
          end
          fields << Arrow::Field.new(a.output_name, a.data_type(in_schema), nullable: a.nullable?(in_schema))
        end

        @schema = Arrow::Schema.new(fields)
      end

      # :nodoc:
      protected def initialize(
        @input : LogicalPlan,
        @group_exprs : Array(LogicalExpr),
        @aggr_exprs : Array(LogicalExpr),
        @window : WindowSpec?,
        @emit_mode : EmitMode,
        @schema : Arrow::Schema,
      )
      end

      # Returns a copy of this aggregate with `new_input`, reusing the already-computed `#schema`.
      def with_input_preserving_schema(new_input : LogicalPlan) : Aggregate
        Aggregate.new(new_input, @group_exprs, @aggr_exprs, @window, @emit_mode, @schema)
      end

      # Reports the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns `[#input]`.
      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      # Returns a new `Aggregate` node wrapping `children[0]` with the same keys, aggregates, window, and emit mode.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Aggregate.new(children[0], @group_exprs, @aggr_exprs, @window, @emit_mode)
      end

      # Writes a formatted description of this aggregate and its input subtree to `io`.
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
    #
    # ```
    # join = QueryFlow::Plan::Join.new(
    #   orders_scan,
    #   customers_scan,
    #   [{"customer_id", "id"}],
    #   QueryFlow::JoinType::Inner,
    # )
    # ```
    class Join < LogicalPlan
      # Left-hand input relation.
      getter left : LogicalPlan

      # Right-hand input relation.
      getter right : LogicalPlan

      # Equi-join key pairs `{left_column, right_column}`.
      getter on : Array({String, String})

      # Join semantics (`Inner`, `Left`, `Right`, `Full`, `LeftSemi`, `LeftAnti`).
      getter join_type : JoinType

      # Optional streaming event-time interval constraint for `SymmetricHashJoinExec`.
      getter interval : IntervalBound?

      # Suffix appended to right-side column names that collide with left-side columns.
      getter right_suffix : String

      # Optional non-equi residual join predicate evaluated against combined rows.
      getter filter : LogicalExpr?

      # Output `Arrow::Schema` combining left columns and (for non-semi/anti joins) disambiguated right columns.
      getter schema : Arrow::Schema

      # Maps each right output column index to its disambiguated output name.
      getter right_output_names : Array(String)

      # Creates a `Join` plan node combining `left` and `right` on `on` and/or `filter`.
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

        fields = [] of Arrow::Field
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
            fields << Arrow::Field.new(
              out_name,
              f.data_type,
              nullable: right_nullable || f.nullable?,
              qualifier: f.qualifier,
              metadata: f.metadata
            )
          end
        end

        @schema = Arrow::Schema.new(fields)
      end

      # :nodoc:
      protected def initialize(
        @left : LogicalPlan,
        @right : LogicalPlan,
        @on : Array({String, String}),
        @join_type : JoinType,
        @interval : IntervalBound?,
        @right_suffix : String,
        @schema : Arrow::Schema,
        @right_output_names : Array(String),
        @filter : LogicalExpr? = nil,
      )
      end

      # Returns the names right-side columns go by inside `#filter`.
      #
      # These equal `#right_output_names` except for semi and anti joins, whose
      # filter can reference right columns that are absent from the output.
      def right_filter_names : Array(String)
        return @right_output_names unless @join_type.left_semi? || @join_type.left_anti?
        used_names = @left.schema.column_names.to_set
        @right.schema.column_names.map do |name|
          filter_name = used_names.includes?(name) ? "#{name}#{@right_suffix}" : name
          used_names << filter_name
          filter_name
        end
      end

      # Returns the schema of the combined `[left..., right...]` rows `#filter` is evaluated on.
      def filter_schema : Arrow::Schema
        names = right_filter_names
        right_fields = @right.schema.fields.map_with_index do |field, i|
          Arrow::Field.new(names[i], field.data_type, nullable: true)
        end
        Arrow::Schema.new(@left.schema.fields + right_fields)
      end

      # Returns a copy of this join with `new_left` and `new_right`, reusing `#schema`.
      def with_inputs_preserving_schema(new_left : LogicalPlan, new_right : LogicalPlan) : Join
        Join.new(new_left, new_right, @on, @join_type, @interval, @right_suffix, @schema, @right_output_names, @filter)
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

      # Returns a new `Join` node combining `children[0]` and `children[1]` with the same join configuration.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Join.new(children[0], children[1], @on, @join_type, @interval, @right_suffix, @filter)
      end

      # Writes a formatted description of this join and both input subtrees to `io`.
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
