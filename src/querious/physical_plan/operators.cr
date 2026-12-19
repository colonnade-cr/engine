require "./execution_plan"
require "./channel_stream"
require "../physical_expr/physical_expr"
require "querious-columnar"

module Querious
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
    class FilterExec < ExecutionPlan
      getter input : ExecutionPlan
      getter predicate : PhysicalExpr
      getter compact_threshold : Float64
      getter fetch : Int64?

      def initialize(
        @input : ExecutionPlan,
        @predicate : PhysicalExpr,
        @compact_threshold : Float64 = 0.25,
        @fetch : Int64? = nil,
      )
      end

      def schema : Columnar::Schema
        @input.schema
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def output_partitioning : Partitioning
        @input.output_partitioning
      end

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

      def estimated_row_count : Int64?
        if st = statistics
          return st.row_count if st.row_count
        end
        @input.estimated_row_count.try { |n| n > 0 ? Math.max(1_i64, n // 2) : 0_i64 }
      end

      private def estimate_selectivity(expr : PhysicalExpr, stats : TableStatistics) : Float64
        case expr
        when PhysicalBinary
          if expr.op.and?
            return estimate_selectivity(expr.left, stats) * estimate_selectivity(expr.right, stats)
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
              if (min_v = cs.min_value) && (max_v = cs.max_value)
                lo = scalar_to_f64?(min_v)
                hi = scalar_to_f64?(max_v)
                v = scalar_to_f64?(lit.value)
                if lo && hi && v
                  if hi == lo
                    return 0.5
                  end
                  frac = ((v - lo) / (hi - lo)).clamp(0.0, 1.0)
                  flipped = !expr.left.is_a?(PhysicalColumn)
                  is_less = flipped ? (expr.op.gt? || expr.op.gte?) : (expr.op.lt? || expr.op.lte?)
                  return (is_less ? frac : (1.0 - frac)).clamp(0.01, 1.0)
                end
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
        end
        0.5
      end

      private def extract_col_lit(expr : PhysicalBinary) : {PhysicalColumn?, PhysicalLiteral?}
        if expr.left.is_a?(PhysicalColumn) && expr.right.is_a?(PhysicalLiteral)
          {expr.left.as(PhysicalColumn), expr.right.as(PhysicalLiteral)}
        elsif expr.right.is_a?(PhysicalColumn) && expr.left.is_a?(PhysicalLiteral)
          {expr.right.as(PhysicalColumn), expr.left.as(PhysicalLiteral)}
        else
          {nil, nil}
        end
      end

      private def scalar_to_f64?(sv : ScalarValue) : Float64?
        case v = sv.value
        when Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float32, Float64
          v.to_f64
        else
          nil
        end
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        FilterExec.new(children[0], @predicate, @compact_threshold, @fetch)
      end

      def with_preserve_dictionary(enabled : Bool = true) : ExecutionPlan
        return self unless Querious.expr_safe_for_dictionary?(@predicate)
        new_input = @input.with_preserve_dictionary(enabled)
        new_input.same?(@input) ? self : FilterExec.new(new_input, @predicate, @compact_threshold, @fetch)
      end

      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        FilterStream.new(
          @input.execute(partition, context),
          @predicate,
          context.memory_pool,
          @compact_threshold,
          @fetch
        )
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        suffix = @fetch ? " fetch=#{@fetch}" : ""
        write_line(io, indent, "FilterExec: #{@predicate}#{suffix}")
        @input.describe(io, indent + 1)
      end

      private class FilterStream < RecordBatchStream
        @input : RecordBatchStream
        @predicate : PhysicalExpr
        @pool : Columnar::MemoryPool
        @compact_threshold : Float64
        @fetch : Int64?
        @emitted = 0_i64
        @done = false

        def initialize(@input, @predicate, @pool, @compact_threshold, @fetch = nil)
        end

        def schema : Columnar::Schema
          @input.schema
        end

        def next_message : StreamMessage
          return EndOfStream.new if @done
          if (f = @fetch) && @emitted >= f
            @done = true
            @input.close
            return EndOfStream.new
          end

          loop do
            msg = @input.next_message
            unless msg.is_a?(Columnar::RecordBatch)
              @done = true if msg.is_a?(EndOfStream)
              return msg
            end

            batch = msg
            remaining = @fetch.try { |f| f - @emitted }
            filtered : Columnar::RecordBatch? = nil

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
                                 Columnar::Kernels.compact(attached, @pool)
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
                  dense_mask = Querious.materialize_if_constant(mask_arr, @pool)
                  begin
                    filtered = Columnar::Kernels.filter_batch(
                      batch,
                      dense_mask.as(Columnar::BooleanArray),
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

        def close : Nil
          @done = true
          @input.close
        end
      end
    end

    # Pipelined streaming projection.
    # Pure-column projections take a zero-copy fast path (`batch.project`) that
    # preserves any active `SelectionVector`.
    class ProjectionExec < ExecutionPlan
      getter input : ExecutionPlan
      getter exprs : Array(PhysicalExpr)
      getter schema : Columnar::Schema
      getter pure_column_indices : Array(Int32)?

      def initialize(
        @input : ExecutionPlan,
        @exprs : Array(PhysicalExpr),
        @schema : Columnar::Schema,
      )
        if @exprs.all?(&.is_a?(PhysicalColumn))
          @pure_column_indices = @exprs.map(&.as(PhysicalColumn).index)
        else
          @pure_column_indices = nil
        end
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      def statistics : TableStatistics?
        @input.statistics
      end

      def estimated_row_count : Int64?
        @input.estimated_row_count
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        ProjectionExec.new(children[0], @exprs, @schema)
      end

      def with_preserve_dictionary(enabled : Bool = true) : ExecutionPlan
        return self unless @pure_column_indices
        new_input = @input.with_preserve_dictionary(enabled)
        new_input.same?(@input) ? self : ProjectionExec.new(new_input, @exprs, @schema)
      end

      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        ProjectionStream.new(
          @input.execute(partition, context),
          @exprs,
          @schema,
          @pure_column_indices,
          context.memory_pool
        )
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        pairs = @exprs.zip(@schema.fields).map { |e, f| "#{e} AS #{f.name}" }
        write_line(io, indent, "ProjectionExec: #{pairs.join(", ")}")
        @input.describe(io, indent + 1)
      end

      private class ProjectionStream < RecordBatchStream
        @input : RecordBatchStream
        @exprs : Array(PhysicalExpr)
        getter schema : Columnar::Schema
        @pure_indices : Array(Int32)?
        @pool : Columnar::MemoryPool

        def initialize(@input, @exprs, @schema, @pure_indices, @pool)
        end

        def next_message : StreamMessage
          msg = @input.next_message
          return msg unless msg.is_a?(Columnar::RecordBatch)

          batch = msg
          if indices = @pure_indices
            begin
              out_schema = ExecutionPlan.schema_for_projected_columns(@schema, batch, indices)
              return batch.project_with_schema(indices, out_schema)
            ensure
              batch.release
            end
          end

          cols = Array(Columnar::ColumnArray).new(@exprs.size)
          out_ops : Columnar::Int8Array? = nil
          begin
            @exprs.each do |expr|
              raw = expr.evaluate(batch, @pool)
              if raw.is_a?(Columnar::ConstantArray)
                begin
                  cols << Querious.materialize_if_constant(raw, @pool)
                ensure
                  raw.release
                end
              else
                cols << raw
              end
            end
            if o = batch.ops
              out_ops = if sel = batch.selection
                          Columnar::Kernels.take_primitive(o, sel, @pool)
                        else
                          o.retain
                        end
            end
            Columnar::RecordBatch.new(@schema, cols, batch.row_count, nil, out_ops)
          rescue ex
            cols.each(&.release)
            out_ops.try(&.release)
            raise ex
          ensure
            batch.release
          end
        end

        def close : Nil
          @input.close
        end
      end
    end

    # Streaming `LIMIT` / `OFFSET` operator.
    # Uses zero-copy `RecordBatch#slice` and immediately closes its upstream
    # stream as soon as `fetch` rows have been emitted (bounding unbounded streams!).
    class LimitExec < ExecutionPlan
      getter input : ExecutionPlan
      getter skip : Int64
      getter fetch : Int64?

      def initialize(@input : ExecutionPlan, @skip : Int64 = 0_i64, @fetch : Int64? = nil)
      end

      def schema : Columnar::Schema
        @input.schema
      end

      def boundedness : Boundedness
        @fetch ? Boundedness::Bounded : @input.boundedness
      end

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

      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new] of Distribution
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        LimitExec.new(children[0], @skip, @fetch)
      end

      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        LimitStream.new(@input.execute(partition, context), @skip, @fetch)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["LimitExec:"]
        parts << "skip=#{@skip}" if @skip > 0
        parts << "fetch=#{@fetch}" if @fetch
        write_line(io, indent, parts.join(' '))
        @input.describe(io, indent + 1)
      end

      private class LimitStream < RecordBatchStream
        @input : RecordBatchStream
        @skip : Int64
        @fetch : Int64?
        @skipped = 0_i64
        @emitted = 0_i64
        @done = false

        def initialize(@input, @skip, @fetch)
        end

        def schema : Columnar::Schema
          @input.schema
        end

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
            when Columnar::RecordBatch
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
    class WatermarkExec < ExecutionPlan
      getter input : ExecutionPlan
      getter column_name : String
      getter column_index : Int32
      getter max_out_of_orderness_ns : Int64

      def initialize(
        @input : ExecutionPlan,
        @column_name : String,
        @column_index : Int32,
        @max_out_of_orderness_ns : Int64 = 0_i64,
      )
      end

      def schema : Columnar::Schema
        @input.schema
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        WatermarkExec.new(children[0], @column_name, @column_index, @max_out_of_orderness_ns)
      end

      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        WatermarkStream.new(@input.execute(partition, context), @column_index, @max_out_of_orderness_ns)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "WatermarkExec: col=#{@column_name}@#{@column_index} lateness_ns=#{@max_out_of_orderness_ns}")
        @input.describe(io, indent + 1)
      end

      private class WatermarkStream < RecordBatchStream
        @input : RecordBatchStream
        @column_index : Int32
        @lateness_ns : Int64
        @current_watermark : Int64 = Int64::MIN
        @pending_watermark : Watermark? = nil

        def initialize(@input, @column_index, @lateness_ns)
        end

        def schema : Columnar::Schema
          @input.schema
        end

        def next_message : StreamMessage
          if pending = @pending_watermark
            @pending_watermark = nil
            return pending
          end

          loop do
            msg = @input.next_message
            case msg
            when Columnar::RecordBatch
              ts_col = msg[@column_index].as(Columnar::Int64Array)
              if max_ts = Columnar::Kernels.max(ts_col, msg.selection)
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
    class CoalesceBatchesExec < ExecutionPlan
      getter input : ExecutionPlan
      getter target_batch_size : Int32
      getter max_latency : Time::Span?

      def initialize(
        @input : ExecutionPlan,
        @target_batch_size : Int32 = 8_192,
        @max_latency : Time::Span? = nil,
      )
      end

      def schema : Columnar::Schema
        @input.schema
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        CoalesceBatchesExec.new(children[0], @target_batch_size, @max_latency)
      end

      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        upstream = @input.execute(partition, context)
        if latency = @max_latency
          spawn_timed_coalescer(upstream, context, latency)
        else
          SyncCoalesceStream.new(upstream, @target_batch_size, context.memory_pool)
        end
      end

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
          buffered = [] of Columnar::RecordBatch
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
                  flushed = Columnar::Kernels.concat_batches(buffered, out_schema, pool)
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
              when Columnar::RecordBatch
                if msg.empty?
                  msg.release
                  next
                end
                buffered << msg
                buffered_rows += msg.row_count
                if buffered_rows >= target
                  flushed = Columnar::Kernels.concat_batches(buffered, out_schema, pool)
                  buffered.each(&.release)
                  buffered.clear
                  buffered_rows = 0
                  break unless sender.send(flushed)
                end
              when EndOfStream
                unless buffered.empty?
                  flushed = Columnar::Kernels.concat_batches(buffered, out_schema, pool)
                  buffered.each(&.release)
                  buffered.clear
                  buffered_rows = 0
                  break unless sender.send(flushed)
                end
                break
              else
                # Watermark or CheckpointBarrier: flush buffered rows first!
                unless buffered.empty?
                  flushed = Columnar::Kernels.concat_batches(buffered, out_schema, pool)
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
              rem.release if rem.is_a?(Columnar::RecordBatch)
            end
            upstream.close
          end
        end
      end

      # Zero-overhead synchronous pull coalescer (when no wall-clock timeout is set).
      private class SyncCoalesceStream < RecordBatchStream
        @input : RecordBatchStream
        @target : Int32
        @pool : Columnar::MemoryPool
        @buffered = [] of Columnar::RecordBatch
        @buffered_rows = 0
        @pending_control : StreamMessage? = nil
        @done = false

        def initialize(@input, @target, @pool)
        end

        def schema : Columnar::Schema
          @input.schema
        end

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
            when Columnar::RecordBatch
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

        def close : Nil
          @done = true
          @pending_control = nil
          @buffered.each(&.release)
          @buffered.clear
          @buffered_rows = 0
          @input.close
        end

        private def flush_buffered : Columnar::RecordBatch
          batch = Columnar::Kernels.concat_batches(@buffered, @input.schema, @pool)
          @buffered.each(&.release)
          @buffered.clear
          @buffered_rows = 0
          batch
        end
      end
    end
  end
end
