require "./execution_plan"
require "./channel_stream"
require "../physical_expr/physical_expr"
require "queryflow-common"

module QueryFlow
  # Returns true iff `expr` is guaranteed to only reference non-string,
  # non-binary, non-dictionary columns so upstream `DictionaryArray` columns
  # cannot be passed into kernels that expect flat `Utf8ViewArray`/`BinaryViewArray`.
  def self.expr_safe_for_dictionary?(expr : PhysicalExpr) : Bool
    case expr
    when PhysicalColumn
      dt = expr.data_type.kind
      !dt.utf8_view? && !dt.binary_view? && !dt.dictionary?
    when PhysicalLiteral
      true
    when PhysicalBinary
      expr_safe_for_dictionary?(expr.left) && expr_safe_for_dictionary?(expr.right)
    when PhysicalNot
      expr_safe_for_dictionary?(expr.expr)
    when PhysicalIsNull
      expr_safe_for_dictionary?(expr.expr)
    when PhysicalIsBool
      expr_safe_for_dictionary?(expr.expr)
    when PhysicalInList
      expr_safe_for_dictionary?(expr.expr) && expr.list.all? { |e| expr_safe_for_dictionary?(e) }
    when PhysicalCast
      expr_safe_for_dictionary?(expr.expr)
    when PhysicalCase
      expr.branches.all? { |w, t| expr_safe_for_dictionary?(w) && expr_safe_for_dictionary?(t) } &&
        (expr.else_expr.nil? || expr_safe_for_dictionary?(expr.else_expr.not_nil!))
    else
      false
    end
  end

  module Physical
    # Pipelined streaming filter using late materialization (`SelectionVector`).
    # Forwards `Watermark` and `CheckpointBarrier` messages untouched.
    #
    # ```
    # pred = QueryFlow::PhysicalExprCompiler.compile(
    #   QueryFlow.col("amount") > 100_i64,
    #   source.schema,
    # )
    # filter = QueryFlow::Physical::FilterExec.new(source, pred, fetch: 50_i64)
    # batches = filter.execute(0, ctx).collect_batches
    # ```
    class FilterExec < ExecutionPlan
      # Returns the upstream execution plan being filtered.
      getter input : ExecutionPlan

      # Returns the boolean predicate expression evaluated per batch.
      getter predicate : PhysicalExpr

      # Returns the selectivity threshold below which filtered batches are physically compacted.
      getter compact_threshold : Float64

      # Returns the optional fused row limit (`LIMIT`), stopping early once reached.
      getter fetch : Int64?

      # Creates a new `FilterExec` operator filtering rows from `input` using `predicate`.
      #
      # Batches with selectivity below `compact_threshold` are compacted to reclaim
      # memory; when `fetch` is provided, evaluation stops as soon as `fetch` matching
      # rows have been emitted.
      def initialize(
        @input : ExecutionPlan,
        @predicate : PhysicalExpr,
        @compact_threshold : Float64 = 0.25,
        @fetch : Int64? = nil,
      )
      end

      # Returns the output Arrow schema, identical to `#input`'s schema.
      def schema : Arrow::Schema
        @input.schema
      end

      # Returns the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns the output partitioning preserved from `#input`.
      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      # Returns the domain of the same column of `#input`.
      def column_domain(index : Int32) : ColumnDomain?
        @input.column_domain(index)
      end

      # Estimates post-filter table statistics by scaling `#input`'s row count and
      # byte size by the estimated predicate selectivity.
      def statistics : TableStatistics?
        in_stats = @input.statistics
        return nil unless in_stats
        rc = in_stats.row_count
        return in_stats unless rc
        sel = estimate_selectivity(@predicate, in_stats)
        est_rows = rc == 0_i64 ? 0_i64 : Math.max(1_i64, (rc.to_f64 * sel).round.to_i64)
        est_bytes = in_stats.total_byte_size.try { |b| (b.to_f64 * sel).round.to_i64 }
        TableStatistics.new(est_rows, est_bytes, in_stats.column_statistics)
      end

      # Returns the estimated output row count using `#statistics`, falling back to
      # half of `#input`'s estimated row count.
      def estimated_row_count : Int64?
        if st = statistics
          return st.row_count if st.row_count
        end
        @input.estimated_row_count.try { |n| n > 0 ? Math.max(1_i64, n // 2) : 0_i64 }
      end

      # Estimates the fraction of rows (`0.0..1.0`) matching `expr` using column
      # statistics (distinct counts, null counts, and min/max bounds) when available.
      private def estimate_selectivity(expr : PhysicalExpr, stats : TableStatistics) : Float64
        case expr
        when PhysicalBinary
          if expr.op.and?
            ranges = {} of String => {Float64, Float64}
            return conjunct_selectivity(expr, stats, ranges) * ranges.each_value.product { |(from, to)| (to - from).clamp(0.001, 1.0) }
          elsif expr.op.or?
            p1 = estimate_selectivity(expr.left, stats)
            p2 = estimate_selectivity(expr.right, stats)
            return p1 + p2 - p1 * p2
          elsif expr.op.eq? || expr.op.neq?
            col, lit = extract_col_lit(expr)
            if col && lit && (cs = stats.column(col.name))
              if ndv = cs.distinct_count
                if ndv > 0
                  eq_sel = 1.0 / ndv.to_f64
                  return expr.op.eq? ? eq_sel : Math.max(0.0, 1.0 - eq_sel)
                end
              end
            end
            return expr.op.eq? ? 0.1 : 0.9
          elsif expr.op.lt? || expr.op.lte? || expr.op.gt? || expr.op.gte?
            col, lit = extract_col_lit(expr)
            if col && lit && (cs = stats.column(col.name))
              if bound = range_bound(expr, lit.value, cs)
                frac, is_less = bound
                return (is_less ? frac : (1.0 - frac)).clamp(0.01, 1.0)
              end
            end
            return 0.33
          end
        when PhysicalIsNull
          if col = expr.expr.as?(PhysicalColumn)
            if (cs = stats.column(col.name)) && (nc = cs.null_count) && (rc = stats.row_count) && rc > 0
              null_frac = (nc.to_f64 / rc.to_f64).clamp(0.0, 1.0)
              return expr.negated? ? (1.0 - null_frac) : null_frac
            end
          end
          return expr.negated? ? 0.9 : 0.1
        when PhysicalInList
          if col = expr.expr.as?(PhysicalColumn)
            if (cs = stats.column(col.name)) && (ndv = cs.distinct_count) && ndv > 0
              in_sel = (expr.list.size.to_f64 / ndv.to_f64).clamp(0.0, 1.0)
              return expr.negated? ? (1.0 - in_sel) : in_sel
            end
          end
        when PhysicalLike
          return expr.negated? ? 0.9 : 0.1
        end
        0.5
      end

      # Multiplies the selectivities of the conjuncts of `expr`, except for the
      # bounds they put on a column of known range. Those are narrowed down in
      # `ranges` instead, as the two ends of one range are not independent.
      private def conjunct_selectivity(expr : PhysicalExpr, stats : TableStatistics, ranges : Hash(String, {Float64, Float64})) : Float64
        return estimate_selectivity(expr, stats) unless expr.is_a?(PhysicalBinary)
        if expr.op.and?
          return conjunct_selectivity(expr.left, stats, ranges) * conjunct_selectivity(expr.right, stats, ranges)
        end
        if expr.op.lt? || expr.op.lte? || expr.op.gt? || expr.op.gte?
          col, lit = extract_col_lit(expr)
          if col && lit && (cs = stats.column(col.name)) && (bound = range_bound(expr, lit.value, cs))
            frac, is_less = bound
            from, to = ranges[col.name]? || {0.0, 1.0}
            ranges[col.name] = is_less ? {from, Math.min(to, frac)} : {Math.max(from, frac), to}
            return 1.0
          end
        end
        estimate_selectivity(expr, stats)
      end

      # Returns how far into its column's range the bound `value` of comparison
      # `expr` lies, and whether the column must be below it.
      private def range_bound(expr : PhysicalBinary, value : ScalarValue, column : ColumnStatistics) : {Float64, Bool}?
        lo = column.min_value.try { |min| scalar_to_f64?(min) }
        hi = column.max_value.try { |max| scalar_to_f64?(max) }
        v = scalar_to_f64?(value)
        return nil unless lo && hi && v
        flipped = !expr.left.is_a?(PhysicalColumn)
        is_less = flipped ? (expr.op.gt? || expr.op.gte?) : (expr.op.lt? || expr.op.lte?)
        return {0.5, is_less} if hi == lo
        {((v - lo) / (hi - lo)).clamp(0.0, 1.0), is_less}
      end

      # Extracts a `{PhysicalColumn, PhysicalLiteral}` pair from a binary comparison
      # regardless of operand order, or `{nil, nil}` if not a column-literal comparison.
      private def extract_col_lit(expr : PhysicalBinary) : {PhysicalColumn?, PhysicalLiteral?}
        if expr.left.is_a?(PhysicalColumn) && expr.right.is_a?(PhysicalLiteral)
          {expr.left.as(PhysicalColumn), expr.right.as(PhysicalLiteral)}
        elsif expr.right.is_a?(PhysicalColumn) && expr.left.is_a?(PhysicalLiteral)
          {expr.right.as(PhysicalColumn), expr.left.as(PhysicalLiteral)}
        else
          {nil, nil}
        end
      end

      # Converts a numeric `ScalarValue` to `Float64`, or returns `nil` for non-numeric values.
      private def scalar_to_f64?(sv : ScalarValue) : Float64?
        case v = sv.value
        when Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float32, Float64
          v.to_f64
        else
          nil
        end
      end

      # Returns a copy of this filter operator with its child plan replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        FilterExec.new(children[0], @predicate, @compact_threshold, @fetch)
      end

      # Propagates dictionary preservation to `#input` when `#predicate` is safe
      # to evaluate on dictionary-encoded inputs.
      def with_preserve_dictionary(enabled : Bool = true) : ExecutionPlan
        return self unless QueryFlow.expr_safe_for_dictionary?(@predicate)
        new_input = @input.with_preserve_dictionary(enabled)
        new_input.same?(@input) ? self : FilterExec.new(new_input, @predicate, @compact_threshold, @fetch)
      end

      # Returns the single child plan (`[input]`).
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Executes the filter stream on `partition`, attaching selection vectors
      # or compacting batches below `#compact_threshold`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        FilterStream.new(
          @input.execute(partition, context),
          @predicate,
          context.memory_pool,
          @compact_threshold,
          @fetch
        )
      end

      # Writes a human-readable representation of this operator and its input to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        suffix = @fetch ? " fetch=#{@fetch}" : ""
        write_line(io, indent, "FilterExec: #{@predicate}#{suffix}")
        @input.describe(io, indent + 1)
      end

      # Pull-based stream evaluating `#predicate` against upstream batches using
      # late materialization (`SelectionVector`) and optional fused `fetch` limit.
      private class FilterStream < RecordBatchStream
        @input : RecordBatchStream
        @predicate : PhysicalExpr
        @pool : Arrow::MemoryPool
        @compact_threshold : Float64
        @fetch : Int64?
        @emitted = 0_i64
        @done = false

        # Creates a `FilterStream` filtering `input` with `predicate`.
        def initialize(@input, @predicate, @pool, @compact_threshold, @fetch = nil)
        end

        # Returns the output `Arrow::Schema` inherited from the upstream stream.
        def schema : Arrow::Schema
          @input.schema
        end

        # Pulls and filters the next non-empty `RecordBatch`, forwarding control
        # messages and stopping early once `fetch` rows have been emitted.
        def next_message : StreamMessage
          return EndOfStream.new if @done
          if (f = @fetch) && @emitted >= f
            @done = true
            @input.close
            return EndOfStream.new
          end

          loop do
            msg = @input.next_message
            unless msg.is_a?(Arrow::RecordBatch)
              @done = true if msg.is_a?(EndOfStream)
              return msg
            end

            batch = msg
            remaining = @fetch.try { |f| f - @emitted }
            filtered : Arrow::RecordBatch? = nil

            max_matches = remaining.try do |r|
              r >= batch.row_count.to_i64 ? nil : Math.max(0_i64, r).to_i32
            end

            if sel = @predicate.eval_filter_indices(batch, max_matches, @pool)
              begin
                if sel.empty?
                  next
                end
                if sel.length == batch.row_count
                  filtered = batch.retain
                else
                  attached = batch.with_selection(sel, @pool)
                  filtered = if attached.selection.try(&.selectivity(attached.physical_row_count)).try { |s| s < @compact_threshold }
                               begin
                                 Arrow::Kernels.compact(attached, @pool)
                               ensure
                                 attached.release
                               end
                             else
                               attached
                             end
                end
              ensure
                sel.release
                batch.release
              end
            end

            unless filtered
              begin
                mask_arr = @predicate.evaluate(batch, @pool)
                begin
                  dense_mask = QueryFlow.materialize_if_constant(mask_arr, @pool)
                  begin
                    filtered = Arrow::Kernels.filter_batch(
                      batch,
                      dense_mask.as(Arrow::BooleanArray),
                      @pool,
                      compact_threshold: @compact_threshold
                    )
                  ensure
                    dense_mask.release unless dense_mask.same?(mask_arr)
                  end
                ensure
                  mask_arr.release
                end
              ensure
                batch.release
              end
            end

            out_batch = filtered.not_nil!
            if out_batch.empty?
              out_batch.release
              next
            end

            if rem = remaining
              if out_batch.row_count.to_i64 > rem
                sliced = out_batch.slice(0, rem.to_i32)
                out_batch.release
                out_batch = sliced
              end
              @emitted += out_batch.row_count.to_i64
              if @emitted >= @fetch.not_nil!
                @done = true
                @input.close
              end
            end

            return out_batch
          end
        end

        # Marks the filter stream complete and closes the upstream stream.
        def close : Nil
          @done = true
          @input.close
        end
      end
    end

    # Pipelined streaming projection.
    # Pure-column projections take a zero-copy fast path (`batch.project`) that
    # preserves any active `SelectionVector`.
    #
    # ```
    # exprs = [
    #   QueryFlow::PhysicalColumn.new("id", 0, Arrow::DataType.int64).as(QueryFlow::PhysicalExpr),
    # ]
    # out_schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])
    # proj = QueryFlow::Physical::ProjectionExec.new(source, exprs, out_schema)
    # batches = proj.execute(0, ctx).collect_batches
    # ```
    class ProjectionExec < ExecutionPlan
      # Returns the upstream execution plan.
      getter input : ExecutionPlan

      # Returns the list of projection expressions evaluated to form output columns.
      getter exprs : Array(PhysicalExpr)

      # Returns the projected output Arrow schema.
      getter schema : Arrow::Schema

      # Returns the source column indices when every expression in `#exprs` is a
      # `PhysicalColumn` (enabling zero-copy projection), or `nil` otherwise.
      getter pure_column_indices : Array(Int32)?

      # Creates a new `ProjectionExec` evaluating `exprs` against `input` to
      # produce batches matching `schema`.
      def initialize(
        @input : ExecutionPlan,
        @exprs : Array(PhysicalExpr),
        @schema : Arrow::Schema,
      )
        if @exprs.all?(&.is_a?(PhysicalColumn))
          @pure_column_indices = @exprs.map(&.as(PhysicalColumn).index)
        else
          @pure_column_indices = nil
        end
      end

      # Returns the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns the output partitioning preserved from `#input`.
      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      # Returns the domain of the `#input` column behind output column `index`, if
      # it is a plain column reference.
      def column_domain(index : Int32) : ColumnDomain?
        (expr = @exprs[index].as?(PhysicalColumn)) ? @input.column_domain(expr.index) : nil
      end

      # Returns the table statistics propagated from `#input`.
      def statistics : TableStatistics?
        @input.statistics
      end

      # Returns the estimated row count propagated from `#input`.
      def estimated_row_count : Int64?
        @input.estimated_row_count
      end

      # Returns a copy of this projection operator with its child plan replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        ProjectionExec.new(children[0], @exprs, @schema)
      end

      # Propagates dictionary preservation to `#input` when this projection is a
      # pure-column projection.
      def with_preserve_dictionary(enabled : Bool = true) : ExecutionPlan
        return self unless @pure_column_indices
        new_input = @input.with_preserve_dictionary(enabled)
        new_input.same?(@input) ? self : ProjectionExec.new(new_input, @exprs, @schema)
      end

      # Returns the single child plan (`[input]`).
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Executes the projection stream on `partition`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        ProjectionStream.new(
          @input.execute(partition, context),
          @exprs,
          @schema,
          @pure_column_indices,
          context.memory_pool
        )
      end

      # Writes a human-readable representation of this operator and its input to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        pairs = @exprs.zip(@schema.fields).map { |e, f| "#{e} AS #{f.name}" }
        write_line(io, indent, "ProjectionExec: #{pairs.join(", ")}")
        @input.describe(io, indent + 1)
      end

      # Pull-based stream evaluating projection expressions per batch, with a
      # zero-copy fast path for pure column projections.
      private class ProjectionStream < RecordBatchStream
        @input : RecordBatchStream
        @exprs : Array(PhysicalExpr)

        # Returns the projected output `Arrow::Schema`.
        getter schema : Arrow::Schema
        @pure_indices : Array(Int32)?
        @pool : Arrow::MemoryPool

        # Creates a `ProjectionStream` evaluating `exprs` against batches from `input`.
        def initialize(@input, @exprs, @schema, @pure_indices, @pool)
        end

        # Pulls the next message from upstream and projects any `RecordBatch`.
        def next_message : StreamMessage
          msg = @input.next_message
          return msg unless msg.is_a?(Arrow::RecordBatch)

          batch = msg
          if indices = @pure_indices
            begin
              out_schema = ExecutionPlan.schema_for_projected_columns(@schema, batch, indices)
              return batch.project_with_schema(indices, out_schema)
            ensure
              batch.release
            end
          end

          cols = Array(Arrow::ColumnArray).new(@exprs.size)
          out_ops : Arrow::Int8Array? = nil
          begin
            @exprs.each do |expr|
              raw = expr.evaluate(batch, @pool)
              if raw.is_a?(Arrow::ConstantArray)
                begin
                  cols << QueryFlow.materialize_if_constant(raw, @pool)
                ensure
                  raw.release
                end
              else
                cols << raw
              end
            end
            if o = batch.ops
              out_ops = if sel = batch.selection
                          Arrow::Kernels.take_primitive(o, sel, @pool)
                        else
                          o.retain
                        end
            end
            Arrow::RecordBatch.new(@schema, cols, batch.row_count, nil, out_ops)
          rescue ex
            cols.each(&.release)
            out_ops.try(&.release)
            raise ex
          ensure
            batch.release
          end
        end

        # Closes the upstream stream.
        def close : Nil
          @input.close
        end
      end
    end

    # Streaming `LIMIT` / `OFFSET` operator.
    # Uses zero-copy `RecordBatch#slice` and immediately closes its upstream
    # stream as soon as `fetch` rows have been emitted (bounding unbounded streams!).
    #
    # ```
    # limit = QueryFlow::Physical::LimitExec.new(source, skip: 10_i64, fetch: 25_i64)
    # batches = limit.execute(0, ctx).collect_batches
    # ```
    class LimitExec < ExecutionPlan
      # Returns the upstream execution plan.
      getter input : ExecutionPlan

      # Returns the number of initial rows to skip (`OFFSET`).
      getter skip : Int64

      # Returns the maximum number of rows to emit (`LIMIT`), or `nil` if unbounded.
      getter fetch : Int64?

      # Creates a new `LimitExec` skipping `skip` rows and emitting at most `fetch` rows.
      def initialize(@input : ExecutionPlan, @skip : Int64 = 0_i64, @fetch : Int64? = nil)
      end

      # Returns the output Arrow schema, identical to `#input`'s schema.
      def schema : Arrow::Schema
        @input.schema
      end

      # Returns `Boundedness::Bounded` when `#fetch` is set; otherwise inherits
      # boundedness from `#input`.
      def boundedness : Boundedness
        @fetch ? Boundedness::Bounded : @input.boundedness
      end

      # Returns the estimated output row count accounting for `#skip` and `#fetch`.
      def estimated_row_count : Int64?
        in_est = @input.estimated_row_count
        if f = @fetch
          in_est ? Math.min(Math.max(0_i64, in_est - @skip), f) : f
        elsif in_est
          Math.max(0_i64, in_est - @skip)
        else
          nil
        end
      end

      # Requires a single input partition to enforce a global offset and limit.
      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new] of Distribution
      end

      # Returns a copy of this limit operator with its child plan replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        LimitExec.new(children[0], @skip, @fetch)
      end

      # Returns the single child plan (`[input]`).
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Executes the streaming limit/offset on `partition`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        LimitStream.new(@input.execute(partition, context), @skip, @fetch)
      end

      # Writes a human-readable representation of this operator and its input to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["LimitExec:"]
        parts << "skip=#{@skip}" if @skip > 0
        parts << "fetch=#{@fetch}" if @fetch
        write_line(io, indent, parts.join(' '))
        @input.describe(io, indent + 1)
      end

      # Pull-based stream enforcing `skip` (`OFFSET`) and `fetch` (`LIMIT`)
      # via zero-copy `RecordBatch#slice` and immediate upstream closure.
      private class LimitStream < RecordBatchStream
        @input : RecordBatchStream
        @skip : Int64
        @fetch : Int64?
        @skipped = 0_i64
        @emitted = 0_i64
        @done = false

        # Creates a `LimitStream` skipping `skip` rows and emitting at most `fetch` rows.
        def initialize(@input, @skip, @fetch)
        end

        # Returns the output `Arrow::Schema` inherited from the upstream stream.
        def schema : Arrow::Schema
          @input.schema
        end

        # Pulls the next sliced `RecordBatch` within the offset/limit window,
        # forwarding control messages and closing upstream once `fetch` is met.
        def next_message : StreamMessage
          return EndOfStream.new if @done
          if (f = @fetch) && @emitted >= f
            @done = true
            @input.close
            return EndOfStream.new
          end

          loop do
            msg = @input.next_message
            case msg
            when EndOfStream
              @done = true
              return msg
            when Arrow::RecordBatch
              batch = msg
              rows = batch.row_count.to_i64

              if @skipped < @skip
                to_skip = @skip - @skipped
                if rows <= to_skip
                  @skipped += rows
                  batch.release
                  next
                else
                  sliced = batch.slice(to_skip.to_i32, (rows - to_skip).to_i32)
                  batch.release
                  batch = sliced
                  @skipped = @skip
                  rows = batch.row_count.to_i64
                end
              end

              if f = @fetch
                remaining = f - @emitted
                if rows > remaining
                  sliced = batch.slice(0, remaining.to_i32)
                  batch.release
                  batch = sliced
                  rows = remaining
                end
                @emitted += rows
                if @emitted >= f
                  @done = true
                  @input.close
                end
              else
                @emitted += rows
              end

              return batch
            else
              # Forward Watermark / CheckpointBarrier
              return msg
            end
          end
        end

        # Marks the limit stream complete and closes the upstream stream.
        def close : Nil
          @done = true
          @input.close
        end
      end
    end

    # Event-time watermark generator.
    # Inspects `column_index` (`Int64` or `Timestamp`) on each incoming batch,
    # tracks the monotonic maximum timestamp observed, and emits
    # `Watermark(max_ts - max_out_of_orderness_ns)` whenever the frontier advances.
    #
    # ```
    # wm = QueryFlow::Physical::WatermarkExec.new(
    #   stream_source,
    #   "event_ts",
    #   0,
    #   max_out_of_orderness_ns: 5_000_000_000_i64, # 5 seconds
    # )
    # stream = wm.execute(0, ctx)
    # ```
    class WatermarkExec < ExecutionPlan
      # Returns the upstream execution plan.
      getter input : ExecutionPlan

      # Returns the name of the event-time column used to compute watermarks.
      getter column_name : String

      # Returns the zero-based index of the event-time column in `#schema`.
      getter column_index : Int32

      # Returns the allowed out-of-orderness lag in nanoseconds subtracted from observed timestamps.
      getter max_out_of_orderness_ns : Int64

      # Creates a new `WatermarkExec` tracking event time on `column_name` at
      # `column_index` with an allowed lateness of `max_out_of_orderness_ns` nanoseconds.
      def initialize(
        @input : ExecutionPlan,
        @column_name : String,
        @column_index : Int32,
        @max_out_of_orderness_ns : Int64 = 0_i64,
      )
      end

      # Returns the output Arrow schema, identical to `#input`'s schema.
      def schema : Arrow::Schema
        @input.schema
      end

      # Returns the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns the output partitioning preserved from `#input`.
      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      # Returns a copy of this watermark operator with its child plan replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        WatermarkExec.new(children[0], @column_name, @column_index, @max_out_of_orderness_ns)
      end

      # Returns the single child plan (`[input]`).
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Executes the watermark generator stream on `partition`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        WatermarkStream.new(@input.execute(partition, context), @column_index, @max_out_of_orderness_ns)
      end

      # Writes a human-readable representation of this operator and its input to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "WatermarkExec: col=#{@column_name}@#{@column_index} lateness_ns=#{@max_out_of_orderness_ns}")
        @input.describe(io, indent + 1)
      end

      # Pull-based stream tracking the monotonic maximum event-time timestamp
      # and emitting `Watermark` messages after advancing the frontier.
      private class WatermarkStream < RecordBatchStream
        @input : RecordBatchStream
        @column_index : Int32
        @lateness_ns : Int64
        @current_watermark : Int64 = Int64::MIN
        @pending_watermark : Watermark? = nil

        # Creates a `WatermarkStream` inspecting `column_index` with `lateness_ns` slack.
        def initialize(@input, @column_index, @lateness_ns)
        end

        # Returns the output `Arrow::Schema` inherited from the upstream stream.
        def schema : Arrow::Schema
          @input.schema
        end

        # Pulls the next message, emitting any pending `Watermark` generated by
        # the previous batch and suppressing non-advancing upstream watermarks.
        def next_message : StreamMessage
          if pending = @pending_watermark
            @pending_watermark = nil
            return pending
          end

          loop do
            msg = @input.next_message
            case msg
            when Arrow::RecordBatch
              ts_col = msg[@column_index].as(Arrow::Int64Array)
              if max_ts = Arrow::Kernels.max(ts_col, msg.selection)
                candidate = max_ts &- @lateness_ns
                if candidate > @current_watermark
                  @current_watermark = candidate
                  @pending_watermark = Watermark.new(candidate)
                end
              end
              return msg
            when Watermark
              if msg.timestamp > @current_watermark
                @current_watermark = msg.timestamp
                return msg
              end
              # Suppress non-advancing duplicate/regressive watermarks
              next
            else
              return msg
            end
          end
        end

        # Clears any pending watermark and closes the upstream stream.
        def close : Nil
          @pending_watermark = nil
          @input.close
        end
      end
    end

    # Streaming micro-batch coalescer.
    # Accumulates small batches up to `target_batch_size` rows (and optionally
    # flushes partial buffers when `max_latency` elapses on an idle stream).
    # Always flushes buffered data BEFORE emitting any `Watermark`,
    # `CheckpointBarrier`, or `EndOfStream` so control markers never overtake data.
    #
    # ```
    # coalesce = QueryFlow::Physical::CoalesceBatchesExec.new(
    #   source,
    #   target_batch_size: 4_096,
    #   max_latency: 15.milliseconds,
    # )
    # batches = coalesce.execute(0, ctx).collect_batches
    # ```
    class CoalesceBatchesExec < ExecutionPlan
      # Returns the upstream execution plan.
      getter input : ExecutionPlan

      # Returns the target row count threshold before emitting a coalesced batch.
      getter target_batch_size : Int32

      # Returns the optional wall-clock flush interval for partial batches, or `nil` for synchronous coalescing.
      getter max_latency : Time::Span?

      # Creates a new `CoalesceBatchesExec` combining small upstream batches from
      # `input` up to `target_batch_size` rows or `max_latency`.
      def initialize(
        @input : ExecutionPlan,
        @target_batch_size : Int32 = 8_192,
        @max_latency : Time::Span? = nil,
      )
      end

      # Returns the output Arrow schema, identical to `#input`'s schema.
      def schema : Arrow::Schema
        @input.schema
      end

      # Returns the boundedness inherited from `#input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns the output partitioning preserved from `#input`.
      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      # Returns a copy of this coalescer with its child plan replaced.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        CoalesceBatchesExec.new(children[0], @target_batch_size, @max_latency)
      end

      # Returns the single child plan (`[input]`).
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Executes the batch coalescer on `partition`, using an asynchronous timer-driven
      # stream when `#max_latency` is configured or a synchronous pull stream otherwise.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        upstream = @input.execute(partition, context)
        if latency = @max_latency
          spawn_timed_coalescer(upstream, context, latency)
        else
          SyncCoalesceStream.new(upstream, @target_batch_size, context.memory_pool)
        end
      end

      # Writes a human-readable representation of this operator and its input to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["CoalesceBatchesExec: target=#{@target_batch_size}"]
        if lat = @max_latency
          parts << "max_latency_ms=#{lat.total_milliseconds.round(2)}"
        end
        write_line(io, indent, parts.join(' '))
        @input.describe(io, indent + 1)
      end

      # Asynchronous coalescer with a latency flush timer running on `ExecutionContext`.
      private def spawn_timed_coalescer(
        upstream : RecordBatchStream,
        context : TaskContext,
        latency : Time::Span,
      ) : RecordBatchStream
        pool = context.memory_pool
        target = @target_batch_size
        out_schema = @input.schema

        # Pump upstream into an internal channel so we can `select` with a timeout
        raw_ch = Channel(StreamMessage).new(context.channel_capacity)
        context.execution_context.spawn do
          begin
            loop do
              msg = upstream.next_message
              raw_ch.send(msg)
              break if msg.is_a?(EndOfStream)
            end
          rescue ex
            begin
              raw_ch.send(StreamError.new(ex))
            rescue Channel::ClosedError
            end
          ensure
            upstream.close
            raw_ch.close
          end
        end

        ChannelBatchStream.spawn(out_schema, context) do |sender|
          buffered = [] of Arrow::RecordBatch
          buffered_rows = 0

          begin
            loop do
              if buffered.empty?
                msg = raw_ch.receive?
                break if msg.nil?
              else
                msg = select
                when m = raw_ch.receive?
                  m
                when timeout(latency)
                  flushed = Arrow::Kernels.concat_batches(buffered, out_schema, pool)
                  buffered.each(&.release)
                  buffered.clear
                  buffered_rows = 0
                  break unless sender.send(flushed)
                  next
                end
                break if msg.nil?
              end

              case msg
              when StreamError
                raise msg.exception
              when Arrow::RecordBatch
                if msg.empty?
                  msg.release
                  next
                end
                buffered << msg
                buffered_rows += msg.row_count
                if buffered_rows >= target
                  flushed = Arrow::Kernels.concat_batches(buffered, out_schema, pool)
                  buffered.each(&.release)
                  buffered.clear
                  buffered_rows = 0
                  break unless sender.send(flushed)
                end
              when EndOfStream
                unless buffered.empty?
                  flushed = Arrow::Kernels.concat_batches(buffered, out_schema, pool)
                  buffered.each(&.release)
                  buffered.clear
                  buffered_rows = 0
                  break unless sender.send(flushed)
                end
                break
              else
                # Watermark or CheckpointBarrier: flush buffered rows first!
                unless buffered.empty?
                  flushed = Arrow::Kernels.concat_batches(buffered, out_schema, pool)
                  buffered.each(&.release)
                  buffered.clear
                  buffered_rows = 0
                  break unless sender.send(flushed)
                end
                break unless sender.send(msg)
              end
            end
          ensure
            buffered.each(&.release)
            buffered.clear
            raw_ch.close
            while (rem = raw_ch.receive?)
              rem.release if rem.is_a?(Arrow::RecordBatch)
            end
            upstream.close
          end
        end
      end

      # Zero-overhead synchronous pull coalescer (when no wall-clock timeout is set).
      private class SyncCoalesceStream < RecordBatchStream
        @input : RecordBatchStream
        @target : Int32
        @pool : Arrow::MemoryPool
        @buffered = [] of Arrow::RecordBatch
        @buffered_rows = 0
        @pending_control : StreamMessage? = nil
        @done = false

        # Creates a `SyncCoalesceStream` buffering batches from `input` up to `target` rows.
        def initialize(@input, @target, @pool)
        end

        # Returns the output `Arrow::Schema` inherited from the upstream stream.
        def schema : Arrow::Schema
          @input.schema
        end

        # Pulls upstream batches until reaching `target` rows or a control message,
        # always flushing buffered rows before emitting control markers.
        def next_message : StreamMessage
          if ctrl = @pending_control
            @pending_control = nil
            @done = true if ctrl.is_a?(EndOfStream)
            return ctrl
          end
          return EndOfStream.new if @done

          loop do
            msg = @input.next_message
            case msg
            when Arrow::RecordBatch
              if msg.empty?
                msg.release
                next
              end
              @buffered << msg
              @buffered_rows += msg.row_count
              if @buffered_rows >= @target
                return flush_buffered
              end
            when EndOfStream
              if @buffered.empty?
                @done = true
                return msg
              else
                @pending_control = msg
                return flush_buffered
              end
            else
              # Watermark or CheckpointBarrier: flush buffered batches first
              if @buffered.empty?
                return msg
              else
                @pending_control = msg
                return flush_buffered
              end
            end
          end
        end

        # Releases all buffered batches and closes the upstream stream.
        def close : Nil
          @done = true
          @pending_control = nil
          @buffered.each(&.release)
          @buffered.clear
          @buffered_rows = 0
          @input.close
        end

        # Concatenates and clears all buffered batches into a single dense `RecordBatch`.
        private def flush_buffered : Arrow::RecordBatch
          batch = Arrow::Kernels.concat_batches(@buffered, @input.schema, @pool)
          @buffered.each(&.release)
          @buffered.clear
          @buffered_rows = 0
          batch
        end
      end
    end
  end
end
