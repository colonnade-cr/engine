require "./execution_plan"
require "queryflow-common"
require "../physical_expr/physical_expr"
require "../physical_expr/accumulator"
require "../physical_expr/retractable_accumulator"
require "../expr/aggregate_expr"

module QueryFlow
  module Physical
    # Execution phase for `HashAggregateExec`.
    #
    # ```
    # mode = QueryFlow::Physical::AggregateMode::Partial
    # mode.partial? # => true
    # ```
    enum AggregateMode : UInt8
      # Single-stage aggregation consuming raw rows and emitting final values.
      Single

      # First stage of two-phase aggregation emitting intermediate accumulator states.
      Partial

      # Second stage of two-phase aggregation merging partial states into final values.
      Final
    end

    # Compiled aggregate specification inside `HashAggregateExec`.
    #
    # Encapsulates the aggregate function kind, argument expression(s), optional
    # `FILTER (WHERE ...)` predicate, intra-aggregate `ORDER BY` clauses, and
    # partial-merge state column indices.
    #
    # ```
    # amount = QueryFlow::PhysicalColumn.new("amount", 1, Arrow::DataType.float64, false)
    # spec = QueryFlow::Physical::PhysicalAggregateSpec.new(
    #   QueryFlow::AggregateFunc::Sum,
    #   amount,
    #   "total_amount",
    # )
    # spec.output_type # => Arrow::DataType.float64
    # ```
    struct PhysicalAggregateSpec
      # Aggregate function to evaluate (built-in or `AggregateFunc::Udf`).
      getter func : AggregateFunc

      # Primary input argument expression, or `nil` for `COUNT(*)`.
      getter arg_expr : PhysicalExpr?

      # Optional secondary argument expression (for bivariate aggregates like `CORR` or `COVAR_POP`).
      getter second_arg_expr : PhysicalExpr?

      # Data type of `arg_expr`, if any.
      getter arg_type : Arrow::DataType?

      # Data type of `second_arg_expr`, if any.
      getter second_arg_type : Arrow::DataType?

      # Output column name in the aggregate result schema.
      getter output_name : String

      # Resolved Arrow output data type produced by this aggregate.
      getter output_type : Arrow::DataType

      # Column indices holding intermediate state arrays in `AggregateMode::Final`.
      getter state_indices : Array(Int32)

      # Target quantile in `[0.0, 1.0]` for percentile aggregates.
      getter quantile : Float64

      # Separator string used by `STRING_AGG`.
      getter delimiter : String

      # Optional boolean `FILTER (WHERE ...)` predicate evaluated per input row.
      getter filter_expr : PhysicalExpr?

      # Optional intra-aggregate ordering clauses as `{expr, asc, nulls_first}` tuples.
      getter order_by : Array({PhysicalExpr, Bool, Bool})

      # User-defined aggregate function implementation when `func` is `AggregateFunc::Udf`.
      getter udaf : AggregateUDF?

      # Creates a compiled aggregate specification and resolves `output_type` via
      # `AccumulatorFactory.output_type`.
      def initialize(
        @func : AggregateFunc,
        @arg_expr : PhysicalExpr?,
        @output_name : String,
        @arg_type : Arrow::DataType? = nil,
        @state_indices : Array(Int32) = [] of Int32,
        @quantile : Float64 = 0.5,
        @delimiter : String = ",",
        @second_arg_expr : PhysicalExpr? = nil,
        @second_arg_type : Arrow::DataType? = nil,
        @filter_expr : PhysicalExpr? = nil,
        @order_by : Array({PhysicalExpr, Bool, Bool}) = [] of {PhysicalExpr, Bool, Bool},
        @udaf : AggregateUDF? = nil,
      )
        if AccumulatorFactory.float_input?(@func)
          @arg_expr = decimal_to_float(@arg_expr)
          @second_arg_expr = decimal_to_float(@second_arg_expr)
          @arg_type = Arrow::DataType.float64 if @arg_type.try(&.decimal128?)
          @second_arg_type = Arrow::DataType.float64 if @second_arg_type.try(&.decimal128?)
        end
        @arg_type ||= @arg_expr.try(&.data_type)
        @second_arg_type ||= @second_arg_expr.try(&.data_type)
        @output_type = AccumulatorFactory.output_type(@func, @arg_type, @udaf, @second_arg_type)
      end

      # Wraps `arg` in a `PhysicalCast` to `Float64` when its data type is `Decimal128`.
      private def decimal_to_float(arg : PhysicalExpr?) : PhysicalExpr?
        arg && arg.data_type.decimal128? ? PhysicalCast.new(arg, Arrow::DataType.float64) : arg
      end

      # Returns the intermediate state column data types emitted in `AggregateMode::Partial`
      # and consumed in `AggregateMode::Final`.
      def state_types : Array(Arrow::DataType)
        AccumulatorFactory.state_types(@func, @arg_type, @udaf, @second_arg_type)
      end

      # Returns `true` if this aggregate can run in two-phase `Partial` / `Final` mode.
      #
      # Aggregates with an intra-aggregate `ORDER BY` clause require full input
      # ordering and therefore cannot be partially merged.
      def supports_partial_merge? : Bool
        return false unless @order_by.empty?
        AccumulatorFactory.supports_partial_merge?(@func, @udaf)
      end

      # Instantiates a fresh vectorized `GroupsAccumulator` backed by `pool`.
      #
      # ```
      # acc = spec.create_accumulator(Arrow::MemoryPool.default)
      # ```
      def create_accumulator(pool : Arrow::MemoryPool) : GroupsAccumulator
        AccumulatorFactory.create(@func, @arg_type, pool, @quantile, @delimiter, @udaf, @second_arg_type)
      end
    end

    # Streaming and bounded Hash Aggregate operator powered by off-GC
    # `FlatGroupTable` and vectorized `GroupsAccumulator`s.
    #
    # Modes:
    # - **Single / Bounded (`window == nil`):** streams input batches and emits
    #   final aggregated results on `EndOfStream`.
    # - **Two-Phase (`Partial` -> `Repartition(Hash)` -> `Final`):** reduces rows
    #   locally on each input partition before shuffling only compact group states.
    # - **Event-time Windowed (`TumbleWindow` / `HopWindow`):** maintains
    #   per-window off-GC state; when a `Watermark` passes `window_end`, emits
    #   the window's batch and immediately evicts & releases its memory.
    #
    # ```
    # region = QueryFlow::PhysicalColumn.new("region", 0, Arrow::DataType.utf8_view, false)
    # amount = QueryFlow::PhysicalColumn.new("amount", 1, Arrow::DataType.float64, false)
    # spec = QueryFlow::Physical::PhysicalAggregateSpec.new(
    #   QueryFlow::AggregateFunc::Sum,
    #   amount,
    #   "total_amount",
    # )
    # out_schema = Arrow::Schema.new([
    #   Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
    #   Arrow::Field.new("total_amount", Arrow::DataType.float64, nullable: true),
    # ])
    # agg = QueryFlow::Physical::HashAggregateExec.new(
    #   input_plan,
    #   [region] of QueryFlow::PhysicalExpr,
    #   [spec],
    #   out_schema,
    # )
    # stream = agg.execute(0, QueryFlow::TaskContext.new)
    # ```
    class HashAggregateExec < ExecutionPlan
      # Upstream physical plan producing input batches.
      getter input : ExecutionPlan

      # Compiled `GROUP BY` key expressions.
      getter group_exprs : Array(PhysicalExpr)

      # Compiled aggregate specifications to compute per group.
      getter aggr_specs : Array(PhysicalAggregateSpec)

      # Output Arrow schema containing group keys, optional window bounds, and aggregate outputs.
      getter schema : Arrow::Schema

      # Optional event-time window specification (`TumbleWindow` or `HopWindow`).
      getter window : WindowSpec?

      # Execution phase (`Single`, `Partial`, or `Final`).
      getter mode : AggregateMode

      # Output emission policy (`Final`, `OnWatermark`, or `Changes`).
      getter emit_mode : EmitMode

      # Column index of the event-time timestamp column in `input.schema` when `window` is set.
      getter time_col_index : Int32?

      # Unique operator identifier used to namespace checkpoint state keys.
      getter operator_id : String

      # Creates a hash aggregate physical operator over `input`.
      #
      # When `window` is provided, resolves `time_col_index` from `input.schema`
      # and defaults `emit_mode` to `EmitMode::OnWatermark`; otherwise defaults
      # `emit_mode` to `EmitMode::Final`.
      def initialize(
        @input : ExecutionPlan,
        @group_exprs : Array(PhysicalExpr),
        @aggr_specs : Array(PhysicalAggregateSpec),
        @schema : Arrow::Schema,
        @window : WindowSpec? = nil,
        @mode : AggregateMode = AggregateMode::Single,
        @emit_mode : EmitMode = @window ? EmitMode::OnWatermark : EmitMode::Final,
        @operator_id : String = "hash_agg",
      )
        @time_col_index = if w = @window
                            @input.schema.index_of(w.time_column)
                          else
                            nil
                          end
      end

      # Returns the stream boundedness inherited from `input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns the output partitioning preserved from `input`.
      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      # Estimates the output row count: `1` for global unwindowed aggregates, and
      # otherwise the number of possible groups if known, or a tenth of the input.
      def estimated_row_count : Int64?
        return 1_i64 if @group_exprs.empty? && @window.nil?
        @input.estimated_row_count.try do |rows|
          groups = @window ? nil : possible_groups(rows)
          groups || (rows > 0 ? Math.max(1_i64, rows // 10) : 0_i64)
        end
      end

      # Returns the number of combinations of group key values, up to `limit`.
      private def possible_groups(limit : Int64) : Int64?
        groups = 1_i64
        @group_exprs.each do |expr|
          domain = expr.is_a?(PhysicalColumn) ? @input.column_domain(expr.index) : nil
          return nil unless domain
          return limit if domain.distinct > 0 && groups > limit // domain.distinct
          groups *= domain.distinct
        end
        Math.min(groups, limit)
      end

      # Returns the domain of group column `index`, which is unique after
      # aggregating if it is the only one.
      def column_domain(index : Int32) : ColumnDomain?
        expr = @group_exprs[index]?.as?(PhysicalColumn)
        return nil unless expr && @window.nil?
        domain = @input.column_domain(expr.index)
        return domain unless domain && @group_exprs.size == 1
        ColumnDomain.new(domain.distinct, domain.distinct)
      end

      # Returns the required input distribution for this aggregation phase:
      # `Unspecified` for `Partial`, `SinglePartition` for global aggregation,
      # or `HashPartitioned` on `group_exprs` for grouped `Single`/`Final` phases.
      def required_input_distribution : Array(Distribution)
        if @mode.partial?
          [Distribution::Unspecified.new] of Distribution
        elsif @group_exprs.empty?
          [Distribution::SinglePartition.new] of Distribution
        else
          [Distribution::HashPartitioned.new(@group_exprs)] of Distribution
        end
      end

      # Rebuilds this operator with a replacement input child while preserving
      # grouping keys, aggregate specs, schema, window, mode, and checkpoint ID.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        HashAggregateExec.new(children[0], @group_exprs, @aggr_specs, @schema, @window, @mode, @emit_mode, @operator_id)
      end

      # Returns the single-element child array containing `input`.
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Executes this hash aggregate for `partition` under `context`, selecting
      # changelog, event-time windowed, or bounded/spillable execution according
      # to `emit_mode` and `window`.
      #
      # ```
      # stream = agg_exec.execute(0, context)
      # batches = stream.collect_batches
      # batches.each(&.release)
      # ```
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        upstream = @input.execute(partition, context)
        begin
          if @emit_mode.changes?
            ChangelogHashAggStream.new(
              upstream,
              @group_exprs,
              @aggr_specs,
              @schema,
              context.memory_pool,
              context.cancellation,
              context.max_groups
            )
          elsif w = @window
            WindowedHashAggStream.new(
              upstream,
              @group_exprs,
              @aggr_specs,
              @schema,
              w,
              @time_col_index.not_nil!,
              context.memory_pool,
              context.cancellation,
              context.max_groups,
              context.state_store,
              @operator_id,
              partition,
              context.restore_epoch,
            )
          else
            BoundedHashAggStream.new(
              upstream,
              @group_exprs,
              @aggr_specs,
              @schema,
              @mode,
              context.memory_pool,
              context.cancellation,
              context.max_groups,
              context.disk_manager,
              context.spill_memory_budget,
              context.state_store,
              @operator_id,
              partition,
              context.restore_epoch,
            )
          end
        rescue ex
          upstream.close
          raise ex
        end
      end

      # Writes a human-readable plan description to `io` at the given `indent` depth.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["HashAggregateExec: mode=#{@mode} emit=#{@emit_mode}"]
        if w = @window
          parts << "window=#{w.describe}"
        end
        parts << "groupBy=[#{@group_exprs.map(&.to_s).join(", ")}]"
        parts << "aggr=[#{@aggr_specs.map { |a| "#{a.func.sql_name}(#{a.arg_expr || "*"}) AS #{a.output_name}" }.join(", ")}]"
        write_line(io, indent, parts.join(' '))
        @input.describe(io, indent + 1)
      end

      # Shared floor-division rounding toward -infinity (safe for pre-epoch timestamps).
      @[AlwaysInline]
      protected def self.floor_div(a : Int64, b : Int64) : Int64
        q = a.tdiv(b)
        r = a.remainder(b)
        (r != 0 && (r < 0) != (b < 0)) ? q - 1 : q
      end

      # Decodes grouped keys from `FlatGroupTable`, preserving `DictionaryArray`
      # output types when any group key column has a dictionary schema type.
      protected def self.decode_group_keys(
        tbl : QueryFlow::FlatGroupTable,
        group_types : Array(Arrow::DataType),
        pool : Arrow::MemoryPool,
      ) : Array(Arrow::ColumnArray)
        has_dict = group_types.any?(&.kind.dictionary?)
        return tbl.decode_keys(group_types, pool) unless has_dict

        raw_types = group_types.map { |dt| dt.kind.dictionary? ? dt.dict_value_type : dt }
        decoded = tbl.decode_keys(raw_types, pool)
        begin
          group_types.each_with_index do |dt, i|
            next unless dt.kind.dictionary?
            val_col = decoded[i]
            n = val_col.length
            keys_buf = Arrow::AlignedBuffer.allocate(n.to_i64 * sizeof(Int32), pool: pool, zero: false)
            keys_ptr = keys_buf.as_ptr(Int32)
            n.times { |k| keys_ptr[k] = k }
            keys_arr = Arrow::Int32Array.new(keys_buf, n, nil)
            validity = begin
              val_col.validity.try(&.retain)
            rescue ex
              keys_arr.release
              raise ex
            end
            decoded[i] = Arrow::DictionaryArray.new(keys_arr, val_col, validity, dt)
          end
          decoded
        rescue ex
          decoded.each(&.release)
          raise ex
        end
      end

      # ------------------------------------------------------------------
      # Bounded Hash Aggregation Stream
      # ------------------------------------------------------------------
      private class BoundedHashAggStream < RecordBatchStream
        # Returns the output `Arrow::Schema` produced by this aggregation stream.
        getter schema : Arrow::Schema

        # Number of hash-partitioned spill buckets used when flushing partial state to disk.
        SPILL_PARTITIONS = 16

        @input : RecordBatchStream
        @group_exprs : Array(PhysicalExpr)
        @aggr_specs : Array(PhysicalAggregateSpec)
        @mode : AggregateMode
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @max_groups : Int64?
        @disk : DiskManager?
        @spill_budget : Int64?
        @state_store : StateStore?
        @operator_id : String
        @partition : Int32
        @restore_epoch : UInt64?
        @table : QueryFlow::FlatGroupTable?
        @accumulators : Array(GroupsAccumulator)
        @group_types : Array(Arrow::DataType)
        @spill_buckets = Array(Array(SpillFile)).new(SPILL_PARTITIONS) { [] of SpillFile }
        @has_spilled = false
        @merging_spills = false
        @merge_bucket_idx = 0
        @merged_total_groups : Int64 = 0_i64
        @spill_schema : Arrow::Schema? = nil
        @spill_state_ranges = [] of {Int32, Int32}
        @approx_state_bytes : Int64 = 0_i64
        @ready = Deque(StreamMessage).new
        @group_ids_buf : Arrow::AlignedBuffer? = nil
        @group_ids_cap : Int32 = 0
        @group_cols_scratch = [] of Arrow::ColumnArray
        @group_cols_owned = [] of Bool
        @cached_dict_values : Arrow::ColumnArray? = nil
        @dict_code_to_gid = [] of Int32
        @dict_null_gid : Int32 = -1
        @cached_pair_dict0 : Arrow::ColumnArray? = nil
        @cached_pair_dict1 : Arrow::ColumnArray? = nil
        @pair_dict_keys = [] of UInt64
        @pair_dict_gids = [] of Int32
        @pair_dict_count : Int32 = 0
        @pair_dict_shift : Int32 = 56
        @pair_dict_mask : Int32 = 255
        @pair_key_heap : Bytes? = nil
        # Direct off-GC unboxed Int64 group table fast path (avoids RowEncoder + FlatGroupTable arena)
        @use_i64_table : Bool = false
        @i64_keys : Arrow::AlignedBuffer? = nil    # Int64[@i64_cap]
        @i64_gids : Arrow::AlignedBuffer? = nil    # Int32[@i64_cap], -1 = empty
        @i64_ordered : Arrow::AlignedBuffer? = nil # Int64[@i64_ord_cap]
        @i64_cap : Int32 = 0
        @i64_ord_cap : Int32 = 0
        @i64_shift : Int32 = 56
        @i64_mask : Int32 = 0
        @i64_grow_at : Int32 = 0
        @i64_count : Int32 = 0
        @i64_null_gid : Int32 = -1
        @finished = false
        @closed = false

        # Rows after which a partial aggregation is checked for being useful.
        PROBE_ROWS = 65_536
        # Share of rows in groups of their own above which it is not.
        USELESS_RATIO = 0.8

        # Rows seen while it may still turn out that partial aggregation is useless.
        @probed_rows = 0
        @may_pass_rows = false
        # Whether every row is passed on as a group, for the final aggregation to combine.
        @passing_rows = false

        # Creates a `BoundedHashAggStream` aggregating `input` by `group_exprs`
        # with optional spilling and checkpoint restoration.
        def initialize(
          @input,
          @group_exprs,
          @aggr_specs,
          @schema,
          @mode,
          @pool,
          @cancellation = CancellationToken.new,
          @max_groups = nil,
          @disk = nil,
          @spill_budget = nil,
          @state_store = nil,
          @operator_id = "hash_agg",
          @partition = 0,
          @restore_epoch = nil,
        )
          @group_types = @group_exprs.map(&.data_type)
          @use_i64_table = @group_exprs.size == 1 &&
                           (@group_types[0].kind.int64? || @group_types[0].kind.timestamp? || @group_types[0].kind.duration?) &&
                           @disk.nil? && @spill_budget.nil? && @state_store.nil?
          tbl : QueryFlow::FlatGroupTable? = nil
          accs = Array(GroupsAccumulator).new(@aggr_specs.size)
          begin
            tbl = (@group_exprs.empty? || @use_i64_table) ? nil : QueryFlow::FlatGroupTable.new(pool: @pool, max_groups: @max_groups)
            @aggr_specs.each { |s| accs << s.create_accumulator(@pool) }
          rescue ex
            tbl.try(&.release)
            accs.each(&.release)
            raise ex
          end
          @table = tbl
          @accumulators = accs
          @may_pass_rows = @mode.partial? && !@group_exprs.empty? && @max_groups.nil? &&
                           @disk.nil? && @spill_budget.nil? && @state_store.nil? &&
                           @aggr_specs.all? { |spec| cheap_state?(spec) }
          restore_checkpoint_state! if @state_store && @restore_epoch
        end

        # Pulls the next aggregated `RecordBatch` or control message, draining
        # upstream inputs, merging spill buckets, or passing rows through as needed.
        def next_message : StreamMessage
          return @ready.shift unless @ready.empty?
          return EndOfStream.new if @closed || @finished
          @cancellation.check!

          if @merging_spills
            return next_merged_spill_message
          end

          return next_passed_message if @passing_rows

          consume_all
          if @merging_spills
            return next_merged_spill_message
          end
          return next_passed_message if @passing_rows && @ready.empty?
          @ready.empty? ? EndOfStream.new : @ready.shift
        end

        # Releases all in-memory group tables, accumulators, spill files, and
        # queued batches, then closes the upstream stream.
        def close : Nil
          return if @closed
          @closed = true
          @merging_spills = false
          release_state
          cleanup_spills
          until @ready.empty?
            msg = @ready.shift
            msg.release if msg.is_a?(Arrow::RecordBatch)
          end
          @input.close
        end

        # Consumes upstream batches until `EndOfStream`, a `CheckpointBarrier`,
        # or switching to pass-through mode on high-cardinality partial inputs.
        private def consume_all : Nil
          loop do
            @cancellation.check!
            msg = @input.next_message
            case msg
            when EndOfStream
              if @has_spilled
                if (tbl = @table) && tbl.group_count > 0
                  spill_current_state!(recreate_state: false)
                else
                  release_state
                end
                @merging_spills = true
                @merge_bucket_idx = 0
                @merged_total_groups = 0_i64
                return
              else
                emit_final
                @finished = true
                return
              end
            when Arrow::RecordBatch
              begin
                accumulate_batch(msg) unless msg.empty?
                maybe_spill_partial
                stop_grouping if @may_pass_rows && useless_grouping?(msg.row_count)
              ensure
                msg.release
              end
              return if @passing_rows
            when CheckpointBarrier
              snapshot_checkpoint_state!(msg.epoch)
              @ready << msg
              return
            else
              # Bounded aggregate ignores intermediate watermarks; emits Watermark::MAX at end.
            end
          end
        end

        # Serializes the current group keys and partial accumulator states into
        # `@state_store` under `epoch`.
        private def snapshot_checkpoint_state!(epoch : UInt64) : Nil
          store = @state_store
          return unless store
          return unless @aggr_specs.all?(&.supports_partial_merge?)

          total_groups = if tbl = @table
                           tbl.group_count
                         else
                           1
                         end
          s_schema = ensure_spill_schema
          io = IO::Memory.new
          if total_groups > 0
            cols = [] of Arrow::ColumnArray
            begin
              if tbl = @table
                cols.concat(HashAggregateExec.decode_group_keys(tbl, @group_types, @pool))
              end
              @accumulators.each { |acc| cols.concat(acc.state(total_groups, @pool)) }
              batch = Arrow::RecordBatch.new(s_schema, cols, total_groups, nil)
            rescue ex
              cols.each(&.release)
              raise ex
            end
            begin
              ColumnarSpillCodec.write_batch(io, batch, @pool)
            ensure
              batch.release
            end
          end
          store.put(epoch, @operator_id, @partition, io.to_slice)
        end

        # Loads and merges previously checkpointed group state for `@restore_epoch`.
        private def restore_checkpoint_state! : Nil
          store = @state_store
          ep = @restore_epoch
          return unless store && ep
          payload = store.get(ep, @operator_id, @partition)
          return unless payload && !payload.empty?

          s_schema = ensure_spill_schema
          io = IO::Memory.new(payload, writable: false)
          batch = ColumnarSpillCodec.read_batch(io, s_schema, @pool)
          return unless batch
          begin
            return if batch.empty?
            if tbl = @table
              merge_partial_spill_batch(batch, tbl, @accumulators)
            else
              gids = Array(Int32).new(batch.row_count, 0)
              @aggr_specs.each_with_index do |_, idx|
                start_col, cnt = @spill_state_ranges[idx]
                state_cols = Array(Arrow::ColumnArray).new(cnt) { |k| batch[start_col + k] }
                @accumulators[idx].merge_batch(state_cols, gids.to_unsafe, batch.row_count, 1)
              end
            end
          ensure
            batch.release
          end
        end

        # Raises `CardinalityLimitError` if `total_groups` exceeds `@max_groups`.
        private def check_max_groups!(total_groups : Int64) : Nil
          if limit = @max_groups
            if total_groups > limit
              raise CardinalityLimitError.new(total_groups, limit)
            end
          end
        end

        # Raises `CardinalityLimitError` if `total_groups` exceeds `@max_groups`.
        private def check_max_groups!(total_groups : Int32) : Nil
          check_max_groups!(total_groups.to_i64)
        end

        # Returns `true` if spilling to disk is enabled and supported for all specs.
        private def can_spill? : Bool
          !@disk.nil? && !@spill_budget.nil? &&
            !@group_exprs.empty? && @aggr_specs.all?(&.supports_partial_merge?)
        end

        # Lazily builds and caches the Arrow schema and column ranges used for
        # spill files and checkpoint snapshots.
        private def ensure_spill_schema : Arrow::Schema
          if s = @spill_schema
            return s
          end
          fields = [] of Arrow::Field
          @group_exprs.each_with_index do |_, idx|
            fields << @schema[idx]
          end
          @spill_state_ranges.clear
          @aggr_specs.each_with_index do |spec, a_idx|
            start_idx = fields.size
            spec.state_types.each_with_index do |st_dt, s_idx|
              fields << Arrow::Field.new("__spill_#{a_idx}_#{s_idx}", st_dt, nullable: true)
            end
            @spill_state_ranges << {start_idx, fields.size - start_idx}
          end
          @spill_schema = Arrow::Schema.new(fields)
        end

        # Spills the current in-memory aggregation state to disk if estimated
        # memory usage reaches `@spill_budget`.
        private def maybe_spill_partial : Nil
          return unless can_spill?
          budget = @spill_budget.not_nil!
          tbl = @table
          return if tbl.nil? || tbl.group_count == 0
          # Estimate in-memory group table + accumulator state footprint
          est_bytes = tbl.group_count.to_i64 * (64_i64 + @group_exprs.size.to_i64 * 24_i64 + @aggr_specs.size.to_i64 * 24_i64)
          return if est_bytes < budget && @approx_state_bytes < budget

          spill_current_state!(recreate_state: true)
        end

        # Hash-partitions the current group table and partial accumulator states
        # into `SPILL_PARTITIONS` disk buckets and reclaims in-memory buffers.
        private def spill_current_state!(recreate_state : Bool = true) : Nil
          disk = @disk.not_nil!
          tbl = @table.not_nil!
          total_groups = tbl.group_count
          return if total_groups == 0

          s_schema = ensure_spill_schema
          cols = [] of Arrow::ColumnArray
          begin
            group_cols = HashAggregateExec.decode_group_keys(tbl, @group_types, @pool)
            cols.concat(group_cols)
            @accumulators.each do |acc|
              cols.concat(acc.state(total_groups, @pool))
            end
            batch = Arrow::RecordBatch.new(s_schema, cols, total_groups, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          end

          begin
            # Hash-partition spilled group states across SPILL_PARTITIONS buckets
            # so merge only holds 1/SPILL_PARTITIONS of distinct groups in RAM at a time.
            key_cols = Array(Arrow::ColumnArray).new(@group_exprs.size) { |i| batch[i] }
            encoded = Arrow::RowEncoder.encode(key_cols, total_groups, @pool)
            buckets = Array(Array(UInt32)).new(SPILL_PARTITIONS) { [] of UInt32 }
            begin
              total_groups.times do |r|
                h = Arrow::RowEncoder.hash_bytes(encoded.row_ptr(r), encoded.row_len(r))
                buckets[(h % SPILL_PARTITIONS.to_u64).to_i32] << r.to_u32
              end
            ensure
              encoded.release
            end

            SPILL_PARTITIONS.times do |p|
              rows = buckets[p]
              next if rows.empty?
              sel = Arrow::SelectionVector.from_indices(rows, pool: @pool)
              begin
                part_cols = Array(Arrow::ColumnArray).new(batch.columns.size)
                begin
                  batch.columns.each { |c| part_cols << Arrow::Kernels.take(c, sel, @pool) }
                  part_batch = Arrow::RecordBatch.new(s_schema, part_cols, rows.size, nil)
                rescue ex
                  part_cols.each(&.release)
                  raise ex
                end
                begin
                  @spill_buckets[p] << disk.spill_batches([part_batch], @pool)
                ensure
                  part_batch.release
                end
              ensure
                sel.release
              end
            end
            @has_spilled = true
          ensure
            batch.release
          end

          # Reset in-memory state immediately so pool memory is reclaimed
          release_state
          @approx_state_bytes = 0_i64
          if recreate_state
            new_tbl : QueryFlow::FlatGroupTable? = nil
            new_accs = Array(GroupsAccumulator).new(@aggr_specs.size)
            begin
              new_tbl = QueryFlow::FlatGroupTable.new(pool: @pool, max_groups: @max_groups)
              @aggr_specs.each { |s| new_accs << s.create_accumulator(@pool) }
            rescue ex
              new_tbl.try(&.release)
              new_accs.each(&.release)
              raise ex
            end
            @table = new_tbl
            @accumulators = new_accs
          end
        end

        # Reads and merges the next non-empty spill bucket, emitting its aggregated
        # `RecordBatch` or terminal markers once all buckets are drained.
        private def next_merged_spill_message : StreamMessage
          disk = @disk.not_nil!
          s_schema = ensure_spill_schema

          while @merge_bucket_idx < SPILL_PARTITIONS
            @cancellation.check!
            p = @merge_bucket_idx
            @merge_bucket_idx += 1

            files = @spill_buckets[p]
            next if files.empty?

            tbl = QueryFlow::FlatGroupTable.new(pool: @pool, max_groups: @max_groups)
            accs = Array(GroupsAccumulator).new(@aggr_specs.size)
            begin
              @aggr_specs.each { |s| accs << s.create_accumulator(@pool) }
              files.each do |sf|
                @cancellation.check!
                reader = disk.open_spill_reader(sf, s_schema, @pool)
                begin
                  while (batch = reader.next_batch)
                    @cancellation.check!
                    begin
                      next if batch.empty?
                      merge_partial_spill_batch(batch, tbl, accs)
                    ensure
                      batch.release
                    end
                  end
                ensure
                  reader.close
                end
              end

              # Reclaim disk space for this bucket immediately after reading it
              files.each { |sf| disk.delete_spill(sf) }
              files.clear

              total_groups = tbl.group_count
              if total_groups > 0
                @merged_total_groups += total_groups.to_i64
                check_max_groups!(@merged_total_groups)

                cols = [] of Arrow::ColumnArray
                begin
                  cols.concat(HashAggregateExec.decode_group_keys(tbl, @group_types, @pool))
                  accs.each do |acc|
                    if @mode.partial?
                      cols.concat(acc.state(total_groups, @pool))
                    else
                      cols << acc.evaluate(total_groups, @pool)
                    end
                  end
                  return Arrow::RecordBatch.new(@schema, cols, total_groups, nil)
                rescue ex
                  cols.each(&.release)
                  raise ex
                end
              end
            ensure
              tbl.release
              accs.each(&.release)
            end
          end

          cleanup_spills
          @merging_spills = false
          @finished = true
          @ready << Watermark::MAX
          @ready << EndOfStream.new
          @ready.shift
        end

        # Merges a single spilled partial-state `batch` into `tbl` and `accs`.
        private def merge_partial_spill_batch(
          batch : Arrow::RecordBatch,
          tbl : QueryFlow::FlatGroupTable,
          accs : Array(GroupsAccumulator),
        ) : Nil
          row_count = batch.row_count
          gids_buf = Arrow::AlignedBuffer.allocate(row_count * sizeof(Int32), pool: @pool, zero: false)
          gids_ptr = gids_buf.as_ptr(Int32)
          begin
            group_cols = Array(Arrow::ColumnArray).new(@group_exprs.size) { |i| batch[i] }
            encoded = Arrow::RowEncoder.encode(group_cols, row_count, @pool)
            begin
              row_count.times do |r|
                ptr = encoded.row_ptr(r)
                len = encoded.row_len(r)
                h = Arrow::RowEncoder.hash_bytes(ptr, len)
                gid, _ = tbl.find_or_insert(ptr, len, h)
                gids_ptr[r] = gid
              end
            ensure
              encoded.release
            end

            total_groups = tbl.group_count
            check_max_groups!(@merged_total_groups + total_groups.to_i64)

            @aggr_specs.each_with_index do |_, idx|
              start_col, cnt = @spill_state_ranges[idx]
              state_cols = Array(Arrow::ColumnArray).new(cnt) { |k| batch[start_col + k] }
              accs[idx].merge_batch(state_cols, gids_ptr, row_count, total_groups)
            end
          ensure
            gids_buf.release
          end
        end

        # Deletes all temporary spill files across all buckets and resets spill state.
        private def cleanup_spills : Nil
          if disk = @disk
            @spill_buckets.each do |list|
              list.each { |sf| disk.delete_spill(sf) }
              list.clear
            end
          else
            @spill_buckets.each(&.clear)
          end
          @has_spilled = false
        end

        # Ensures the reusable per-row group-ID scratch buffer holds at least `row_count` entries.
        private def ensure_group_ids_buf(row_count : Int32) : Pointer(Int32)
          if (buf = @group_ids_buf) && @group_ids_cap >= row_count
            return buf.as_ptr(Int32)
          end
          @group_ids_buf.try(&.release)
          @group_ids_buf = nil
          @group_ids_cap = 0
          cap = Math.max(row_count, 1024)
          nb = Arrow::AlignedBuffer.allocate(cap.to_i64 * sizeof(Int32), pool: @pool, zero: false)
          @group_ids_buf = nb
          @group_ids_cap = cap
          nb.as_ptr(Int32)
        end

        # Whether creating the state of a group for every row costs little.
        private def cheap_state?(spec : PhysicalAggregateSpec) : Bool
          func = spec.func
          return true if func.count_all? || func.count? || func.sum? || func.avg?
          # Those of strings copy the string.
          (func.min? || func.max?) && !spec.arg_type.try(&.kind.utf8_view?)
        end

        # Returns `true` once `PROBE_ROWS` rows have been seen and distinct groups
        # exceed `USELESS_RATIO`, indicating partial aggregation is ineffective.
        private def useless_grouping?(rows : Int32) : Bool
          @probed_rows += rows
          return false if @probed_rows < PROBE_ROWS
          @may_pass_rows = false
          groups = @use_i64_table ? @i64_count : @table.not_nil!.group_count
          groups > @probed_rows * USELESS_RATIO
        end

        # Emits the groups found so far and passes on all other rows as they are.
        private def stop_grouping : Nil
          emit_groups
          release_state
          @passing_rows = true
        end

        # Pulls the next message in pass-through mode, emitting each input batch
        # directly as single-row partial states.
        private def next_passed_message : StreamMessage
          loop do
            @cancellation.check!
            message = @input.next_message
            case message
            when EndOfStream
              release_state
              @finished = true
              @ready << message
              return Watermark::MAX
            when Arrow::RecordBatch
              begin
                return pass_rows(message) unless message.empty?
              ensure
                message.release
              end
            when CheckpointBarrier
              return message
            end
          end
        end

        # Returns the state of a group for every row of `batch`.
        private def pass_rows(batch : Arrow::RecordBatch) : Arrow::RecordBatch
          rows = batch.row_count
          group_ids = ensure_group_ids_buf(rows)
          rows.times { |row| group_ids[row] = row }
          columns = [] of Arrow::ColumnArray
          begin
            @group_exprs.each { |expr| columns << plain_column(expr, batch) }
            @aggr_specs.each { |spec| @accumulators << spec.create_accumulator(@pool) }
            update_accumulators(batch, rows, group_ids, rows)
            @accumulators.each { |accumulator| columns.concat(accumulator.state(rows, @pool)) }
            Arrow::RecordBatch.new(@schema, columns, rows, nil)
          rescue ex
            columns.each(&.release)
            raise ex
          ensure
            @accumulators.each(&.release)
            @accumulators.clear
          end
        end

        # Evaluates `expr` to an array that is neither constant nor a dictionary.
        private def plain_column(expr : PhysicalExpr, batch : Arrow::RecordBatch) : Arrow::ColumnArray
          raw = expr.evaluate(batch, @pool)
          begin
            dense = QueryFlow.materialize_if_constant(raw, @pool)
            return dense.same?(raw) ? raw.retain : dense unless dense.is_a?(Arrow::DictionaryArray)
            keys = Array(Int32).new(dense.length) { |row| dense.null?(row) ? -1 : dense.key_at(row) }
            begin
              Arrow::Kernels.take_nullable(dense.values, keys, @pool)
            ensure
              dense.release unless dense.same?(raw)
            end
          ensure
            raw.release
          end
        end

        # Assigns group IDs for every row in `batch` and updates all accumulators.
        private def accumulate_batch(batch : Arrow::RecordBatch) : Nil
          row_count = batch.row_count
          gids_ptr = ensure_group_ids_buf(row_count)
          no_sel = batch.selection.nil?

          total_groups = 1
          if @use_i64_table
            ge0 = @group_exprs[0]
            if no_sel && ge0.is_a?(PhysicalColumn)
              raw = batch[ge0.index]
              if raw.is_a?(Arrow::Int64Array)
                assign_direct_i64_groups(raw, row_count, gids_ptr)
              elsif raw.is_a?(Arrow::NullColumnArray)
                assign_direct_i64_all_null(row_count, gids_ptr)
              else
                mat = QueryFlow.materialize_if_constant(raw, @pool)
                begin
                  assign_direct_i64_groups(mat.as(Arrow::Int64Array), row_count, gids_ptr)
                ensure
                  mat.release unless mat.same?(raw)
                end
              end
            else
              raw = ge0.evaluate(batch, @pool)
              begin
                if raw.is_a?(Arrow::NullColumnArray)
                  assign_direct_i64_all_null(row_count, gids_ptr)
                else
                  mat = QueryFlow.materialize_if_constant(raw, @pool)
                  begin
                    assign_direct_i64_groups(mat.as(Arrow::Int64Array), row_count, gids_ptr)
                  ensure
                    mat.release unless mat.same?(raw)
                  end
                end
              ensure
                raw.release
              end
            end
            total_groups = @i64_count
            check_max_groups!(total_groups)
          elsif tbl = @table
            if @group_exprs.size == 1 &&
               (ge0 = @group_exprs[0]).is_a?(PhysicalColumn) &&
               (raw_dict = batch[ge0.index]).is_a?(Arrow::DictionaryArray) &&
               assign_single_dict_groups(raw_dict, row_count, tbl, gids_ptr, batch.selection)
              # Handled via dictionary-preserving direct code -> group_id fast path
            elsif @group_exprs.size == 2 &&
                  (ge0 = @group_exprs[0]).is_a?(PhysicalColumn) &&
                  (ge1 = @group_exprs[1]).is_a?(PhysicalColumn) &&
                  (batch[ge0.index].is_a?(Arrow::DictionaryArray) || batch[ge1.index].is_a?(Arrow::DictionaryArray)) &&
                  assign_pair_dict_groups(batch[ge0.index], batch[ge1.index], row_count, tbl, gids_ptr, batch.selection)
              # Handled via dictionary-preserving 2-key fast path
            else
              group_cols = @group_cols_scratch
              group_owned = @group_cols_owned
              group_cols.clear
              group_owned.clear
              begin
                @group_exprs.each do |ge|
                  if no_sel && ge.is_a?(PhysicalColumn)
                    raw = batch[ge.index]
                    if raw.is_a?(Arrow::ConstantArray)
                      group_cols << QueryFlow.materialize_if_constant(raw, @pool)
                      group_owned << true
                    else
                      group_cols << raw
                      group_owned << false
                    end
                  else
                    raw = ge.evaluate(batch, @pool)
                    if raw.is_a?(Arrow::ConstantArray)
                      begin
                        group_cols << QueryFlow.materialize_if_constant(raw, @pool)
                      ensure
                        raw.release
                      end
                    else
                      group_cols << raw
                    end
                    group_owned << true
                  end
                end

                if group_cols.size == 1 && assign_single_group_ids(group_cols[0], row_count, tbl, gids_ptr)
                  # Handled via zero-allocation single-key fast path
                elsif group_cols.size == 2 && assign_pair_group_ids(group_cols[0], group_cols[1], row_count, tbl, gids_ptr)
                  # Handled via zero-allocation two-key fast path
                else
                  encoded = Arrow::RowEncoder.encode(group_cols, row_count, @pool)
                  begin
                    row_count.times do |r|
                      ptr = encoded.row_ptr(r)
                      len = encoded.row_len(r)
                      h = Arrow::RowEncoder.hash_bytes(ptr, len)
                      gid, _ = tbl.find_or_insert(ptr, len, h)
                      gids_ptr[r] = gid
                    end
                  ensure
                    encoded.release
                  end
                end
              ensure
                group_cols.each_with_index do |c, ci|
                  c.release if group_owned[ci]
                end
                group_cols.clear
                group_owned.clear
              end
            end
            total_groups = tbl.group_count
            check_max_groups!(total_groups)
            @approx_state_bytes += ColumnarSpillCodec.estimate_batch_bytes(batch) if @spill_budget
          else
            # Global 0-key aggregation: all rows map to group 0
            row_count.times { |r| gids_ptr[r] = 0 }
            total_groups = 1
          end

          update_accumulators(batch, row_count, gids_ptr, total_groups)
        end

        # Evaluates aggregate arguments (honoring `FILTER`, `ORDER BY`, and `Final`
        # state columns) and feeds them into `@accumulators`.
        private def update_accumulators(batch : Arrow::RecordBatch, row_count : Int32, gids_ptr : Pointer(Int32), total_groups : Int32) : Nil
          no_sel = batch.selection.nil?
          @aggr_specs.each_with_index do |spec, idx|
            acc = @accumulators[idx]
            if @mode.final?
              state_cols = Array(Arrow::ColumnArray).new(spec.state_indices.size)
              owned_state = !no_sel
              begin
                spec.state_indices.each do |si|
                  if sel = batch.selection
                    state_cols << Arrow::Kernels.take(batch[si], sel, @pool)
                  else
                    state_cols << batch[si]
                  end
                end
                acc.merge_batch(state_cols, gids_ptr, row_count, total_groups)
              ensure
                state_cols.each(&.release) if owned_state
              end
            else
              # Optional aggregate FILTER (WHERE pred)
              filtered_rows : Array(Int32)? = nil
              filtered_gids : Array(Int32)? = nil
              if fexpr = spec.filter_expr
                f_raw = fexpr.evaluate(batch, @pool)
                begin
                  f_dense = QueryFlow.materialize_if_constant(f_raw, @pool)
                  begin
                    f_bool = f_dense.as(Arrow::BooleanArray)
                    rows_kept = [] of Int32
                    gids_kept = [] of Int32
                    row_count.times do |r|
                      if f_bool.valid?(r) && f_bool.raw_value(r)
                        rows_kept << r
                        gids_kept << gids_ptr[r]
                      end
                    end
                    filtered_rows = rows_kept
                    filtered_gids = gids_kept
                  ensure
                    f_dense.release unless f_dense.same?(f_raw)
                  end
                ensure
                  f_raw.release
                end
                next if filtered_rows.not_nil!.empty?
              end

              if !spec.order_by.empty? && (arg_expr = spec.arg_expr)
                raw_arg = arg_expr.evaluate(batch, @pool)
                arg_arr = QueryFlow.materialize_if_constant(raw_arg, @pool)
                raw_arg.release unless arg_arr.same?(raw_arg)
                order_cols = Array(Arrow::ColumnArray).new(spec.order_by.size)
                order_dirs = Array({Bool, Bool}).new(spec.order_by.size)
                begin
                  spec.order_by.each do |oe, asc, nf|
                    oraw = oe.evaluate(batch, @pool)
                    odense = QueryFlow.materialize_if_constant(oraw, @pool)
                    oraw.release unless odense.same?(oraw)
                    order_cols << odense
                    order_dirs << {asc, nf}
                  end
                  eff_gids = filtered_gids ? filtered_gids.not_nil!.to_unsafe : gids_ptr
                  eff_cnt = filtered_rows ? filtered_rows.not_nil!.size : row_count
                  case acc
                  when StringAggGroupsAccumulator
                    acc.update_batch_ordered(arg_arr, order_cols, order_dirs, filtered_rows, eff_gids, eff_cnt, total_groups)
                  when ArrayAggGroupsAccumulator
                    acc.update_batch_ordered(arg_arr, order_cols, order_dirs, filtered_rows, eff_gids, eff_cnt, total_groups)
                  else
                    if fr = filtered_rows
                      acc.update_batch_indexed(arg_arr, fr.to_unsafe, filtered_gids.not_nil!.to_unsafe, fr.size, total_groups)
                    else
                      acc.update_batch(arg_arr, gids_ptr, row_count, total_groups)
                    end
                  end
                ensure
                  order_cols.each(&.release)
                  arg_arr.release
                end
              elsif (arg_expr = spec.arg_expr) && (sec_expr = spec.second_arg_expr)
                raw_a = arg_expr.evaluate(batch, @pool)
                arr_a = QueryFlow.materialize_if_constant(raw_a, @pool)
                raw_a.release unless arr_a.same?(raw_a)
                begin
                  raw_b = sec_expr.evaluate(batch, @pool)
                  arr_b = QueryFlow.materialize_if_constant(raw_b, @pool)
                  raw_b.release unless arr_b.same?(raw_b)
                  begin
                    if fr = filtered_rows
                      acc.update_batch_pair_indexed(arr_a, arr_b, fr.to_unsafe, filtered_gids.not_nil!.to_unsafe, fr.size, total_groups)
                    else
                      acc.update_batch_pair(arr_a, arr_b, gids_ptr, row_count, total_groups)
                    end
                  ensure
                    arr_b.release
                  end
                ensure
                  arr_a.release
                end
              elsif arg_expr = spec.arg_expr
                if no_sel && arg_expr.is_a?(PhysicalColumn)
                  raw_arg = batch[arg_expr.index]
                  if raw_arg.is_a?(Arrow::ConstantArray)
                    arg_arr = QueryFlow.materialize_if_constant(raw_arg, @pool)
                    begin
                      if fr = filtered_rows
                        acc.update_batch_indexed(arg_arr, fr.to_unsafe, filtered_gids.not_nil!.to_unsafe, fr.size, total_groups)
                      else
                        acc.update_batch(arg_arr, gids_ptr, row_count, total_groups)
                      end
                    ensure
                      arg_arr.release
                    end
                  else
                    if fr = filtered_rows
                      acc.update_batch_indexed(raw_arg, fr.to_unsafe, filtered_gids.not_nil!.to_unsafe, fr.size, total_groups)
                    else
                      acc.update_batch(raw_arg, gids_ptr, row_count, total_groups)
                    end
                  end
                else
                  raw_arg = arg_expr.evaluate(batch, @pool)
                  begin
                    arg_arr = QueryFlow.materialize_if_constant(raw_arg, @pool)
                    begin
                      if fr = filtered_rows
                        acc.update_batch_indexed(arg_arr, fr.to_unsafe, filtered_gids.not_nil!.to_unsafe, fr.size, total_groups)
                      else
                        acc.update_batch(arg_arr, gids_ptr, row_count, total_groups)
                      end
                    ensure
                      arg_arr.release unless arg_arr.same?(raw_arg)
                    end
                  ensure
                    raw_arg.release
                  end
                end
              else
                if fr = filtered_rows
                  acc.update_batch_indexed(nil, fr.to_unsafe, filtered_gids.not_nil!.to_unsafe, fr.size, total_groups)
                else
                  acc.update_batch(nil, gids_ptr, row_count, total_groups)
                end
              end
            end
          end
        end

        # Dispatches single-column group assignment to a specialized zero-allocation
        # fast path when supported, returning `false` to fall back to `RowEncoder`.
        private def assign_single_group_ids(
          col : Arrow::ColumnArray,
          row_count : Int32,
          tbl : QueryFlow::FlatGroupTable,
          gids_ptr : Pointer(Int32),
        ) : Bool
          case col
          when Arrow::DictionaryArray
            assign_single_dict_groups(col, row_count, tbl, gids_ptr, nil)
          when Arrow::Utf8ViewArray
            assign_single_utf8_groups(col, row_count, tbl, gids_ptr)
            true
          when Arrow::Int64Array
            assign_single_prim_groups(col, row_count, tbl, gids_ptr)
            true
          when Arrow::UInt64Array
            assign_single_prim_groups(col, row_count, tbl, gids_ptr)
            true
          when Arrow::Int32Array
            assign_single_prim_groups(col, row_count, tbl, gids_ptr)
            true
          when Arrow::UInt32Array
            assign_single_prim_groups(col, row_count, tbl, gids_ptr)
            true
          else
            false
          end
        end

        # Returns `true` if `incoming` shares the same underlying dictionary values
        # buffer as `cached`.
        private def same_dictionary?(cached : Arrow::ColumnArray?, incoming : Arrow::ColumnArray) : Bool
          return false unless cached
          return true if cached.same?(incoming)
          return false unless cached.length == incoming.length && cached.null_count == incoming.null_count
          case cached
          when Arrow::Utf8ViewArray
            incoming.is_a?(Arrow::Utf8ViewArray) && cached.views_ptr == incoming.views_ptr
          when Arrow::BinaryViewArray
            incoming.is_a?(Arrow::BinaryViewArray) && cached.views_ptr == incoming.views_ptr
          when Arrow::Int64Array
            incoming.is_a?(Arrow::Int64Array) && cached.values_ptr == incoming.values_ptr
          when Arrow::UInt64Array
            incoming.is_a?(Arrow::UInt64Array) && cached.values_ptr == incoming.values_ptr
          when Arrow::Int32Array
            incoming.is_a?(Arrow::Int32Array) && cached.values_ptr == incoming.values_ptr
          when Arrow::UInt32Array
            incoming.is_a?(Arrow::UInt32Array) && cached.values_ptr == incoming.values_ptr
          when Arrow::Int16Array
            incoming.is_a?(Arrow::Int16Array) && cached.values_ptr == incoming.values_ptr
          when Arrow::UInt16Array
            incoming.is_a?(Arrow::UInt16Array) && cached.values_ptr == incoming.values_ptr
          when Arrow::Int8Array
            incoming.is_a?(Arrow::Int8Array) && cached.values_ptr == incoming.values_ptr
          when Arrow::UInt8Array
            incoming.is_a?(Arrow::UInt8Array) && cached.values_ptr == incoming.values_ptr
          when Arrow::Float64Array
            incoming.is_a?(Arrow::Float64Array) && cached.values_ptr == incoming.values_ptr
          when Arrow::Float32Array
            incoming.is_a?(Arrow::Float32Array) && cached.values_ptr == incoming.values_ptr
          when Arrow::BooleanArray
            incoming.is_a?(Arrow::BooleanArray) && cached.values.buffer.data_ptr == incoming.values.buffer.data_ptr
          else
            false
          end
        end

        # Dictionary-preserving single-key aggregation: maps each `Int32` dictionary code
        # directly to a `FlatGroupTable` group_id via an L1-resident `Array(Int32)` lookup
        # table, inserting into `tbl` at most once per unique dictionary entry.
        private def assign_single_dict_groups(
          dict : Arrow::DictionaryArray,
          row_count : Int32,
          tbl : QueryFlow::FlatGroupTable,
          gids_ptr : Pointer(Int32),
          sel : Arrow::SelectionVector? = nil,
        ) : Bool
          vals = dict.values
          unless vals.is_a?(Arrow::Utf8ViewArray) ||
                 vals.is_a?(Arrow::Int64Array) ||
                 vals.is_a?(Arrow::UInt64Array) ||
                 vals.is_a?(Arrow::Int32Array) ||
                 vals.is_a?(Arrow::UInt32Array)
            return false
          end

          dict_size = dict.dictionary_size
          return false if dict_size > 65_536 && dict_size > row_count * 4

          unless same_dictionary?(@cached_dict_values, vals)
            @cached_dict_values.try(&.release)
            @cached_dict_values = dict_size <= 65_536 ? vals.retain : nil
            if @dict_code_to_gid.size < dict_size
              @dict_code_to_gid = Array(Int32).new(dict_size, -1)
            elsif dict_size > 0
              Intrinsics.memset(@dict_code_to_gid.to_unsafe.as(Void*), 0xFF_u8, (dict_size.to_i64 * sizeof(Int32)).to_u64, false)
            end
          end

          c2g = @dict_code_to_gid.to_unsafe
          keys_ptr = dict.keys.values_ptr
          has_nulls = dict.null_count > 0
          dict_size_u = dict_size.to_u32

          if sel
            sel_ptr = sel.indices_ptr
            if has_nulls
              r = 0
              while r < row_count
                phys = sel_ptr[r].to_i32
                if dict.null?(phys)
                  gid = @dict_null_gid
                  gid = resolve_dict_null(tbl) if gid < 0
                  gids_ptr[r] = gid
                else
                  code = keys_ptr[phys]
                  raise IndexOutOfBoundsError.new("Dictionary code #{code} out of range 0...#{dict_size}") if code.to_u32! >= dict_size_u
                  gid = c2g[code]
                  gid = resolve_dict_code(vals, code, tbl, c2g) if gid < 0
                  gids_ptr[r] = gid
                end
                r += 1
              end
            else
              r = 0
              while r < row_count
                phys = sel_ptr[r].to_i32
                code = keys_ptr[phys]
                raise IndexOutOfBoundsError.new("Dictionary code #{code} out of range 0...#{dict_size}") if code.to_u32! >= dict_size_u
                gid = c2g[code]
                gid = resolve_dict_code(vals, code, tbl, c2g) if gid < 0
                gids_ptr[r] = gid
                r += 1
              end
            end
          elsif has_nulls
            r = 0
            while r < row_count
              if dict.null?(r)
                gid = @dict_null_gid
                gid = resolve_dict_null(tbl) if gid < 0
                gids_ptr[r] = gid
              else
                code = keys_ptr[r]
                raise IndexOutOfBoundsError.new("Dictionary code #{code} out of range 0...#{dict_size}") if code.to_u32! >= dict_size_u
                gid = c2g[code]
                gid = resolve_dict_code(vals, code, tbl, c2g) if gid < 0
                gids_ptr[r] = gid
              end
              r += 1
            end
          else
            r = 0
            while r < row_count
              code = keys_ptr[r]
              raise IndexOutOfBoundsError.new("Dictionary code #{code} out of range 0...#{dict_size}") if code.to_u32! >= dict_size_u
              gid = c2g[code]
              gid = resolve_dict_code(vals, code, tbl, c2g) if gid < 0
              gids_ptr[r] = gid
              r += 1
            end
          end

          true
        end

        # Inserts or looks up the null key sentinel in `tbl` and caches its group ID.
        @[NoInline]
        private def resolve_dict_null(tbl : QueryFlow::FlatGroupTable) : Int32
          null_byte = 0_u8
          null_hash = Arrow::RowEncoder.hash_bytes(pointerof(null_byte), 1)
          gid, _ = tbl.find_or_insert(pointerof(null_byte), 1, null_hash)
          @dict_null_gid = gid
          gid
        end

        # Resolves an uncached dictionary `code` against `tbl` and stores its group ID in `c2g`.
        @[NoInline]
        private def resolve_dict_code(
          vals : Arrow::ColumnArray,
          code : Int32,
          tbl : QueryFlow::FlatGroupTable,
          c2g : Pointer(Int32),
        ) : Int32
          if vals.null?(code)
            gid = @dict_null_gid
            gid = resolve_dict_null(tbl) if gid < 0
            c2g[code] = gid
            return gid
          end

          gid = case vals
                when Arrow::Utf8ViewArray
                  raw = vals.raw_bytes(code)
                  h = Arrow::RowEncoder.hash_utf8_key(raw.to_unsafe, raw.size)
                  g, _ = tbl.find_or_insert_utf8(raw.to_unsafe, raw.size, h)
                  g
                when Arrow::Int64Array
                  insert_dict_prim_key(vals.raw_value(code), tbl)
                when Arrow::UInt64Array
                  insert_dict_prim_key(vals.raw_value(code), tbl)
                when Arrow::Int32Array
                  insert_dict_prim_key(vals.raw_value(code), tbl)
                when Arrow::UInt32Array
                  insert_dict_prim_key(vals.raw_value(code), tbl)
                else
                  raise UnsupportedError.new("Unsupported dictionary value type #{vals.class}")
                end
          c2g[code] = gid
          gid
        end

        # Encodes primitive value `val` on the stack and inserts or finds it in `tbl`.
        private def insert_dict_prim_key(val : T, tbl : QueryFlow::FlatGroupTable) : Int32 forall T
          stack = uninitialized StaticArray(UInt8, 16)
          sptr = stack.to_unsafe
          key_len = 1 + sizeof(T)
          sptr[0] = 1_u8
          (sptr + 1).as(Pointer(T)).value = val
          h = Arrow::RowEncoder.hash_bytes(sptr, key_len)
          gid, _ = tbl.find_or_insert(sptr, key_len, h)
          gid
        end

        # Assigns group IDs for a single fixed-width primitive column using stack-encoded keys.
        private def assign_single_prim_groups(
          col : Arrow::PrimitiveArray(T),
          row_count : Int32,
          tbl : QueryFlow::FlatGroupTable,
          gids_ptr : Pointer(Int32),
        ) : Nil forall T
          stack = uninitialized StaticArray(UInt8, 16)
          sptr = stack.to_unsafe
          null_byte = 0_u8
          null_hash = Arrow::RowEncoder.hash_bytes(pointerof(null_byte), 1)
          has_nulls = col.null_count > 0
          vptr = col.values_ptr
          key_len = 1 + sizeof(T)

          row_count.times do |r|
            if has_nulls && col.null?(r)
              gid, _ = tbl.find_or_insert(pointerof(null_byte), 1, null_hash)
              gids_ptr[r] = gid
            else
              sptr[0] = 1_u8
              (sptr + 1).as(Pointer(T)).value = vptr[r]
              h = Arrow::RowEncoder.hash_bytes(sptr, key_len)
              gid, _ = tbl.find_or_insert(sptr, key_len, h)
              gids_ptr[r] = gid
            end
          end
        end

        # Dispatches 2-column group assignment to dictionary or UTF-8 pair fast paths,
        # returning `false` to fall back to `RowEncoder`.
        private def assign_pair_group_ids(
          col0 : Arrow::ColumnArray,
          col1 : Arrow::ColumnArray,
          row_count : Int32,
          tbl : QueryFlow::FlatGroupTable,
          gids_ptr : Pointer(Int32),
        ) : Bool
          if col0.is_a?(Arrow::DictionaryArray) || col1.is_a?(Arrow::DictionaryArray)
            return assign_pair_dict_groups(col0, col1, row_count, tbl, gids_ptr, nil)
          end
          if col0.is_a?(Arrow::Utf8ViewArray) && col1.is_a?(Arrow::Utf8ViewArray) &&
             col0.null_count == 0 && col1.null_count == 0
            assign_pair_utf8_groups(col0, col1, row_count, tbl, gids_ptr)
            return true
          end
          false
        end

        # Sentinel dictionary code representing a SQL `NULL` key in 2-key caches.
        DICT_NULL_CODE = 0xFFFF_FFFF_u32

        # 64-bit Fibonacci hashing multiplier used for open-addressed integer key caches.
        PAIR_DICT_FIB_MULT = 11400714819323198485_u64

        # Returns `true` if `col` can be encoded directly by `#write_encoded_cell`.
        private def dict_cell_supported?(col : Arrow::ColumnArray) : Bool
          case col
          when Arrow::Utf8ViewArray,
               Arrow::BinaryViewArray,
               Arrow::Int8Array,
               Arrow::Int16Array,
               Arrow::Int32Array,
               Arrow::Int64Array,
               Arrow::UInt8Array,
               Arrow::UInt16Array,
               Arrow::UInt32Array,
               Arrow::UInt64Array,
               Arrow::Float32Array,
               Arrow::Float64Array,
               Arrow::BooleanArray
            true
          else
            false
          end
        end

        # Dictionary-preserving 2-key aggregation:
        # - When BOTH columns are `DictionaryArray` with small dictionaries (`<= 4096`),
        #   maps packed `(code0 << 32) | code1` directly to `group_id` via an L1 flat
        #   open-addressed hash table cached across batches sharing dictionary identity.
        # - When ONE column is `DictionaryArray` and the other is `Utf8ViewArray` or
        #   a 32/64-bit integer primitive, uses a 64-slot 2-way stack cache keyed by
        #   `(dict_code, other_key)` to bypass RowEncoder and FlatGroupTable probing.
        private def assign_pair_dict_groups(
          col0 : Arrow::ColumnArray,
          col1 : Arrow::ColumnArray,
          row_count : Int32,
          tbl : QueryFlow::FlatGroupTable,
          gids_ptr : Pointer(Int32),
          sel : Arrow::SelectionVector? = nil,
        ) : Bool
          if col0.is_a?(Arrow::DictionaryArray) && col1.is_a?(Arrow::DictionaryArray)
            d0 = col0.dictionary_size
            d1 = col1.dictionary_size
            if d0 <= 4096 && d1 <= 4096 && dict_cell_supported?(col0.values) && dict_cell_supported?(col1.values)
              assign_pair_both_dict_groups(col0, col1, row_count, tbl, gids_ptr, sel)
              return true
            end
            return false
          end

          if col0.is_a?(Arrow::DictionaryArray) && dict_cell_supported?(col0.values)
            case col1
            when Arrow::Utf8ViewArray
              assign_pair_dict_utf8_groups(col0, col1, dict_first: true, row_count: row_count, tbl: tbl, gids_ptr: gids_ptr, sel: sel)
              return true
            when Arrow::Int64Array
              assign_pair_dict_prim_groups(col0, col1, dict_first: true, row_count: row_count, tbl: tbl, gids_ptr: gids_ptr, sel: sel)
              return true
            when Arrow::UInt64Array
              assign_pair_dict_prim_groups(col0, col1, dict_first: true, row_count: row_count, tbl: tbl, gids_ptr: gids_ptr, sel: sel)
              return true
            when Arrow::Int32Array
              assign_pair_dict_prim_groups(col0, col1, dict_first: true, row_count: row_count, tbl: tbl, gids_ptr: gids_ptr, sel: sel)
              return true
            when Arrow::UInt32Array
              assign_pair_dict_prim_groups(col0, col1, dict_first: true, row_count: row_count, tbl: tbl, gids_ptr: gids_ptr, sel: sel)
              return true
            end
          elsif col1.is_a?(Arrow::DictionaryArray) && dict_cell_supported?(col1.values)
            case col0
            when Arrow::Utf8ViewArray
              assign_pair_dict_utf8_groups(col1, col0, dict_first: false, row_count: row_count, tbl: tbl, gids_ptr: gids_ptr, sel: sel)
              return true
            when Arrow::Int64Array
              assign_pair_dict_prim_groups(col1, col0, dict_first: false, row_count: row_count, tbl: tbl, gids_ptr: gids_ptr, sel: sel)
              return true
            when Arrow::UInt64Array
              assign_pair_dict_prim_groups(col1, col0, dict_first: false, row_count: row_count, tbl: tbl, gids_ptr: gids_ptr, sel: sel)
              return true
            when Arrow::Int32Array
              assign_pair_dict_prim_groups(col1, col0, dict_first: false, row_count: row_count, tbl: tbl, gids_ptr: gids_ptr, sel: sel)
              return true
            when Arrow::UInt32Array
              assign_pair_dict_prim_groups(col1, col0, dict_first: false, row_count: row_count, tbl: tbl, gids_ptr: gids_ptr, sel: sel)
              return true
            end
          end

          false
        end

        # Ensures the 2-key dictionary pair cache is initialized and matches `(vals0, vals1)`.
        private def ensure_pair_dict_cache!(vals0 : Arrow::ColumnArray, vals1 : Arrow::ColumnArray) : Nil
          if same_dictionary?(@cached_pair_dict0, vals0) && same_dictionary?(@cached_pair_dict1, vals1) && !@pair_dict_gids.empty?
            return
          end

          @cached_pair_dict0.try(&.release)
          @cached_pair_dict1.try(&.release)
          @cached_pair_dict0 = vals0.retain
          @cached_pair_dict1 = vals1.retain

          if @pair_dict_gids.empty?
            cap = 256
            @pair_dict_keys = Array(UInt64).new(cap, 0_u64)
            @pair_dict_gids = Array(Int32).new(cap, -1)
            @pair_dict_shift = 56 # 64 - 8
            @pair_dict_mask = cap - 1
          else
            Intrinsics.memset(@pair_dict_gids.to_unsafe.as(Void*), 0xFF_u8, (@pair_dict_gids.size.to_i64 * sizeof(Int32)).to_u64, false)
          end
          @pair_dict_count = 0
        end

        # Doubles the capacity of the 2-key dictionary pair cache and rehashes all entries.
        @[NoInline]
        private def grow_pair_dict_cache! : Nil
          old_cap = @pair_dict_gids.size
          new_cap = old_cap << 1
          new_shift = @pair_dict_shift - 1
          new_mask = new_cap - 1
          new_keys = Array(UInt64).new(new_cap, 0_u64)
          new_gids = Array(Int32).new(new_cap, -1)
          nk = new_keys.to_unsafe
          ng = new_gids.to_unsafe
          ok = @pair_dict_keys.to_unsafe
          og = @pair_dict_gids.to_unsafe

          i = 0
          while i < old_cap
            g = og[i]
            if g >= 0
              k = ok[i]
              slot = ((k &* PAIR_DICT_FIB_MULT) >> new_shift).to_i32
              while ng[slot] >= 0
                slot = (slot + 1) & new_mask
              end
              nk[slot] = k
              ng[slot] = g
            end
            i += 1
          end

          @pair_dict_keys = new_keys
          @pair_dict_gids = new_gids
          @pair_dict_shift = new_shift
          @pair_dict_mask = new_mask
        end

        # Assigns group IDs when both key columns are small `DictionaryArray`s
        # using the packed-code open-addressed cache.
        private def assign_pair_both_dict_groups(
          dict0 : Arrow::DictionaryArray,
          dict1 : Arrow::DictionaryArray,
          row_count : Int32,
          tbl : QueryFlow::FlatGroupTable,
          gids_ptr : Pointer(Int32),
          sel : Arrow::SelectionVector?,
        ) : Nil
          vals0 = dict0.values
          vals1 = dict1.values
          ensure_pair_dict_cache!(vals0, vals1)

          keys0_ptr = dict0.keys.values_ptr
          keys1_ptr = dict1.keys.values_ptr
          d0_u = dict0.dictionary_size.to_u32
          d1_u = dict1.dictionary_size.to_u32
          has_nulls = dict0.null_count > 0 || dict1.null_count > 0

          ktbl = @pair_dict_keys.to_unsafe
          gtbl = @pair_dict_gids.to_unsafe
          shift = @pair_dict_shift
          mask = @pair_dict_mask
          cap = @pair_dict_gids.size

          if sel
            sel_ptr = sel.indices_ptr
            r = 0
            while r < row_count
              phys = sel_ptr[r].to_i32
              c0 = if has_nulls && dict0.null?(phys)
                     DICT_NULL_CODE
                   else
                     code = keys0_ptr[phys].to_u32!
                     raise IndexOutOfBoundsError.new("Dictionary code #{code} out of range 0...#{d0_u}") if code >= d0_u
                     code
                   end
              c1 = if has_nulls && dict1.null?(phys)
                     DICT_NULL_CODE
                   else
                     code = keys1_ptr[phys].to_u32!
                     raise IndexOutOfBoundsError.new("Dictionary code #{code} out of range 0...#{d1_u}") if code >= d1_u
                     code
                   end
              packed = (c0.to_u64 << 32) | c1.to_u64
              slot = ((packed &* PAIR_DICT_FIB_MULT) >> shift).to_i32
              loop do
                g = gtbl[slot]
                if g >= 0
                  if ktbl[slot] == packed
                    gids_ptr[r] = g
                    break
                  end
                  slot = (slot + 1) & mask
                else
                  gid = resolve_pair_dict_entry(vals0, c0, vals1, c1, tbl)
                  ktbl[slot] = packed
                  gtbl[slot] = gid
                  @pair_dict_count += 1
                  gids_ptr[r] = gid
                  if @pair_dict_count * 2 >= cap
                    grow_pair_dict_cache!
                    ktbl = @pair_dict_keys.to_unsafe
                    gtbl = @pair_dict_gids.to_unsafe
                    shift = @pair_dict_shift
                    mask = @pair_dict_mask
                    cap = @pair_dict_gids.size
                  end
                  break
                end
              end
              r += 1
            end
          elsif has_nulls
            r = 0
            while r < row_count
              c0 = if dict0.null?(r)
                     DICT_NULL_CODE
                   else
                     code = keys0_ptr[r].to_u32!
                     raise IndexOutOfBoundsError.new("Dictionary code #{code} out of range 0...#{d0_u}") if code >= d0_u
                     code
                   end
              c1 = if dict1.null?(r)
                     DICT_NULL_CODE
                   else
                     code = keys1_ptr[r].to_u32!
                     raise IndexOutOfBoundsError.new("Dictionary code #{code} out of range 0...#{d1_u}") if code >= d1_u
                     code
                   end
              packed = (c0.to_u64 << 32) | c1.to_u64
              slot = ((packed &* PAIR_DICT_FIB_MULT) >> shift).to_i32
              loop do
                g = gtbl[slot]
                if g >= 0
                  if ktbl[slot] == packed
                    gids_ptr[r] = g
                    break
                  end
                  slot = (slot + 1) & mask
                else
                  gid = resolve_pair_dict_entry(vals0, c0, vals1, c1, tbl)
                  ktbl[slot] = packed
                  gtbl[slot] = gid
                  @pair_dict_count += 1
                  gids_ptr[r] = gid
                  if @pair_dict_count * 2 >= cap
                    grow_pair_dict_cache!
                    ktbl = @pair_dict_keys.to_unsafe
                    gtbl = @pair_dict_gids.to_unsafe
                    shift = @pair_dict_shift
                    mask = @pair_dict_mask
                    cap = @pair_dict_gids.size
                  end
                  break
                end
              end
              r += 1
            end
          else
            r = 0
            while r < row_count
              c0 = keys0_ptr[r].to_u32!
              c1 = keys1_ptr[r].to_u32!
              raise IndexOutOfBoundsError.new("Dictionary code #{c0} out of range 0...#{d0_u}") if c0 >= d0_u
              raise IndexOutOfBoundsError.new("Dictionary code #{c1} out of range 0...#{d1_u}") if c1 >= d1_u
              packed = (c0.to_u64 << 32) | c1.to_u64
              slot = ((packed &* PAIR_DICT_FIB_MULT) >> shift).to_i32
              loop do
                g = gtbl[slot]
                if g >= 0
                  if ktbl[slot] == packed
                    gids_ptr[r] = g
                    break
                  end
                  slot = (slot + 1) & mask
                else
                  gid = resolve_pair_dict_entry(vals0, c0, vals1, c1, tbl)
                  ktbl[slot] = packed
                  gtbl[slot] = gid
                  @pair_dict_count += 1
                  gids_ptr[r] = gid
                  if @pair_dict_count * 2 >= cap
                    grow_pair_dict_cache!
                    ktbl = @pair_dict_keys.to_unsafe
                    gtbl = @pair_dict_gids.to_unsafe
                    shift = @pair_dict_shift
                    mask = @pair_dict_mask
                    cap = @pair_dict_gids.size
                  end
                  break
                end
              end
              r += 1
            end
          end
        end

        # Mixed 2-key fast path: one `DictionaryArray` + one `Utf8ViewArray`.
        private def assign_pair_dict_utf8_groups(
          dict : Arrow::DictionaryArray,
          utf8 : Arrow::Utf8ViewArray,
          dict_first : Bool,
          row_count : Int32,
          tbl : QueryFlow::FlatGroupTable,
          gids_ptr : Pointer(Int32),
          sel : Arrow::SelectionVector?,
        ) : Nil
          vals = dict.values
          keys_ptr = dict.keys.values_ptr
          vptr = utf8.views_ptr
          d_u = dict.dictionary_size.to_u32
          dict_has_nulls = dict.null_count > 0
          utf8_has_nulls = utf8.null_count > 0
          sel_ptr = sel.try(&.indices_ptr)

          c_code = StaticArray(UInt32, 64).new(0_u32)
          c_sv = StaticArray(Arrow::StringView, 64).new(Arrow::StringView.new)
          c_ptr = StaticArray(Pointer(UInt8), 64).new(Pointer(UInt8).null)
          c_unull = StaticArray(UInt8, 64).new(0_u8)
          c_gid = StaticArray(Int32, 64).new(-1)
          c_rr = StaticArray(UInt8, 32).new(0_u8)

          cc = c_code.to_unsafe
          csv = c_sv.to_unsafe
          cp = c_ptr.to_unsafe
          cun = c_unull.to_unsafe
          cg = c_gid.to_unsafe
          crr = c_rr.to_unsafe

          r = 0
          while r < row_count
            phys = sel_ptr ? sel_ptr[r].to_i32 : r
            dcode = if dict_has_nulls && dict.null?(phys)
                      DICT_NULL_CODE
                    else
                      code = keys_ptr[phys].to_u32!
                      raise IndexOutOfBoundsError.new("Dictionary code #{code} out of range 0...#{d_u}") if code >= d_u
                      code
                    end
            unull = (utf8_has_nulls && utf8.null?(phys)) ? 1_u8 : 0_u8
            sv = unull == 1_u8 ? Arrow::StringView.new : vptr[phys]
            sv_h = if unull == 1_u8
                     0_u32
                   elsif sv.length <= Arrow::StringView::INLINE_MAX_LEN
                     sv.prefix ^ sv.word_a.to_u32! ^ sv.word_b.to_u32! ^ sv.length.to_u32
                   else
                     sv.prefix ^ sv.length.to_u32
                   end
            hkey = (dcode &* 0x9e3779b1_u32) ^ ((sv_h ^ unull.to_u32) &* 0x85ebca6b_u32)
            set_idx = (hkey >> 27).to_i32
            base = set_idx << 1

            matched_gid = -1
            2.times do |w|
              slot = base + w
              g = cg[slot]
              break if g < 0
              if cc[slot] == dcode && cun[slot] == unull
                if unull == 1_u8
                  matched_gid = g
                  break
                end
                ev = csv[slot]
                if sv.length == ev.length && sv.prefix == ev.prefix
                  if sv.word_a == ev.word_a && sv.word_b == ev.word_b
                    matched_gid = g
                    break
                  elsif sv.length > Arrow::StringView::INLINE_MAX_LEN
                    raw = utf8.raw_bytes(phys)
                    if Arrow::AlignedLibC.memcmp((raw.to_unsafe + 4).as(Void*), (cp[slot] + 4).as(Void*), (sv.length - 4).to_u64) == 0
                      matched_gid = g
                      break
                    end
                  end
                end
              end
            end

            if matched_gid >= 0
              gids_ptr[r] = matched_gid
              r += 1
              next
            end

            u_idx = unull == 1_u8 ? DICT_NULL_CODE : phys.to_u32
            gid = if dict_first
                    resolve_pair_dict_entry(vals, dcode, utf8, u_idx, tbl)
                  else
                    resolve_pair_dict_entry(utf8, u_idx, vals, dcode, tbl)
                  end
            gids_ptr[r] = gid

            victim = if cg[base] < 0
                       base
                     elsif cg[base + 1] < 0
                       base + 1
                     else
                       rr = crr[set_idx]
                       crr[set_idx] = rr ^ 1_u8
                       base + rr.to_i32
                     end
            cc[victim] = dcode
            csv[victim] = sv
            cp[victim] = unull == 1_u8 ? Pointer(UInt8).null : utf8.raw_bytes(phys).to_unsafe
            cun[victim] = unull
            cg[victim] = gid
            r += 1
          end
        end

        # Mixed 2-key fast path: one `DictionaryArray` + one 32/64-bit integer primitive.
        private def assign_pair_dict_prim_groups(
          dict : Arrow::DictionaryArray,
          prim : Arrow::PrimitiveArray(T),
          dict_first : Bool,
          row_count : Int32,
          tbl : QueryFlow::FlatGroupTable,
          gids_ptr : Pointer(Int32),
          sel : Arrow::SelectionVector?,
        ) : Nil forall T
          vals = dict.values
          keys_ptr = dict.keys.values_ptr
          pptr = prim.values_ptr
          d_u = dict.dictionary_size.to_u32
          dict_has_nulls = dict.null_count > 0
          prim_has_nulls = prim.null_count > 0
          sel_ptr = sel.try(&.indices_ptr)

          c_code = StaticArray(UInt32, 64).new(0_u32)
          c_pval = StaticArray(UInt64, 64).new(0_u64)
          c_pnull = StaticArray(UInt8, 64).new(0_u8)
          c_gid = StaticArray(Int32, 64).new(-1)
          c_rr = StaticArray(UInt8, 32).new(0_u8)

          cc = c_code.to_unsafe
          cpv = c_pval.to_unsafe
          cpn = c_pnull.to_unsafe
          cg = c_gid.to_unsafe
          crr = c_rr.to_unsafe

          r = 0
          while r < row_count
            phys = sel_ptr ? sel_ptr[r].to_i32 : r
            dcode = if dict_has_nulls && dict.null?(phys)
                      DICT_NULL_CODE
                    else
                      code = keys_ptr[phys].to_u32!
                      raise IndexOutOfBoundsError.new("Dictionary code #{code} out of range 0...#{d_u}") if code >= d_u
                      code
                    end
            pnull = (prim_has_nulls && prim.null?(phys)) ? 1_u8 : 0_u8
            pval = pnull == 1_u8 ? 0_u64 : pptr[phys].to_u64!
            hkey = ((dcode.to_u64 ^ pval ^ (pnull.to_u64 << 63)) &* PAIR_DICT_FIB_MULT)
            set_idx = (hkey >> 59).to_i32
            base = set_idx << 1

            matched_gid = -1
            2.times do |w|
              slot = base + w
              g = cg[slot]
              break if g < 0
              if cc[slot] == dcode && cpv[slot] == pval && cpn[slot] == pnull
                matched_gid = g
                break
              end
            end

            if matched_gid >= 0
              gids_ptr[r] = matched_gid
              r += 1
              next
            end

            p_idx = pnull == 1_u8 ? DICT_NULL_CODE : phys.to_u32
            gid = if dict_first
                    resolve_pair_dict_entry(vals, dcode, prim, p_idx, tbl)
                  else
                    resolve_pair_dict_entry(prim, p_idx, vals, dcode, tbl)
                  end
            gids_ptr[r] = gid

            victim = if cg[base] < 0
                       base
                     elsif cg[base + 1] < 0
                       base + 1
                     else
                       rr = crr[set_idx]
                       crr[set_idx] = rr ^ 1_u8
                       base + rr.to_i32
                     end
            cc[victim] = dcode
            cpv[victim] = pval
            cpn[victim] = pnull
            cg[victim] = gid
            r += 1
          end
        end

        # Encodes a 2-key pair `(col0[idx0], col1[idx1])` in `RowEncoder` format
        # and looks up or inserts it in `tbl`.
        @[NoInline]
        private def resolve_pair_dict_entry(
          col0 : Arrow::ColumnArray,
          idx0 : UInt32,
          col1 : Arrow::ColumnArray,
          idx1 : UInt32,
          tbl : QueryFlow::FlatGroupTable,
        ) : Int32
          null0 = idx0 == DICT_NULL_CODE || col0.null?(idx0.to_i32)
          null1 = idx1 == DICT_NULL_CODE || col1.null?(idx1.to_i32)
          len0 = null0 ? 1 : encoded_cell_size(col0, idx0.to_i32)
          len1 = null1 ? 1 : encoded_cell_size(col1, idx1.to_i32)
          key_len = len0 + len1

          stack_key = uninitialized StaticArray(UInt8, 256)
          kptr = if key_len <= 256
                   stack_key.to_unsafe
                 else
                   hk = @pair_key_heap
                   if hk.nil? || hk.size < key_len
                     hk = Bytes.new(Math.max(key_len, 512))
                     @pair_key_heap = hk
                   end
                   hk.to_unsafe
                 end

          if null0
            kptr[0] = 0_u8
          else
            write_encoded_cell(kptr, col0, idx0.to_i32)
          end

          if null1
            kptr[len0] = 0_u8
          else
            write_encoded_cell(kptr + len0, col1, idx1.to_i32)
          end

          h = Arrow::RowEncoder.hash_bytes(kptr, key_len)
          gid, _ = tbl.find_or_insert(kptr, key_len, h)
          gid
        end

        # Returns the encoded byte length of non-null cell `col[row]` in `RowEncoder` format.
        @[AlwaysInline]
        private def encoded_cell_size(col : Arrow::ColumnArray, row : Int32) : Int32
          case col
          when Arrow::Utf8ViewArray   then 5 + col.raw_bytes(row).size
          when Arrow::BinaryViewArray then 5 + col.raw_bytes(row).size
          when Arrow::Int8Array       then 2
          when Arrow::UInt8Array      then 2
          when Arrow::BooleanArray    then 2
          when Arrow::Int16Array      then 3
          when Arrow::UInt16Array     then 3
          when Arrow::Int32Array      then 5
          when Arrow::UInt32Array     then 5
          when Arrow::Float32Array    then 5
          when Arrow::Int64Array      then 9
          when Arrow::UInt64Array     then 9
          when Arrow::Float64Array    then 9
          else                             raise UnsupportedError.new("Unsupported 2-key dictionary cell type #{col.class}")
          end
        end

        # Writes non-null cell `col[row]` into `dst` in `RowEncoder` wire format.
        @[AlwaysInline]
        private def write_encoded_cell(dst : Pointer(UInt8), col : Arrow::ColumnArray, row : Int32) : Nil
          dst[0] = 1_u8
          case col
          when Arrow::Utf8ViewArray
            raw = col.raw_bytes(row)
            len_u32 = raw.size.to_u32
            Intrinsics.memcpy((dst + 1).as(Void*), pointerof(len_u32).as(Void*), 4_u64, false)
            Arrow::AlignedLibC.memcpy((dst + 5).as(Void*), raw.to_unsafe.as(Void*), raw.size.to_u64) if raw.size > 0
          when Arrow::BinaryViewArray
            raw = col.raw_bytes(row)
            len_u32 = raw.size.to_u32
            Intrinsics.memcpy((dst + 1).as(Void*), pointerof(len_u32).as(Void*), 4_u64, false)
            Arrow::AlignedLibC.memcpy((dst + 5).as(Void*), raw.to_unsafe.as(Void*), raw.size.to_u64) if raw.size > 0
          when Arrow::Int8Array
            v = col.raw_value(row)
            Intrinsics.memcpy((dst + 1).as(Void*), pointerof(v).as(Void*), 1_u64, false)
          when Arrow::UInt8Array
            dst[1] = col.raw_value(row)
          when Arrow::BooleanArray
            dst[1] = col.raw_value(row) ? 1_u8 : 0_u8
          when Arrow::Int16Array
            v = col.raw_value(row)
            Intrinsics.memcpy((dst + 1).as(Void*), pointerof(v).as(Void*), 2_u64, false)
          when Arrow::UInt16Array
            v = col.raw_value(row)
            Intrinsics.memcpy((dst + 1).as(Void*), pointerof(v).as(Void*), 2_u64, false)
          when Arrow::Int32Array
            v = col.raw_value(row)
            Intrinsics.memcpy((dst + 1).as(Void*), pointerof(v).as(Void*), 4_u64, false)
          when Arrow::UInt32Array
            v = col.raw_value(row)
            Intrinsics.memcpy((dst + 1).as(Void*), pointerof(v).as(Void*), 4_u64, false)
          when Arrow::Float32Array
            bits = Arrow::RowEncoder.canonical_f32_bits(col.raw_value(row))
            Intrinsics.memcpy((dst + 1).as(Void*), pointerof(bits).as(Void*), 4_u64, false)
          when Arrow::Int64Array
            v = col.raw_value(row)
            Intrinsics.memcpy((dst + 1).as(Void*), pointerof(v).as(Void*), 8_u64, false)
          when Arrow::UInt64Array
            v = col.raw_value(row)
            Intrinsics.memcpy((dst + 1).as(Void*), pointerof(v).as(Void*), 8_u64, false)
          when Arrow::Float64Array
            bits = Arrow::RowEncoder.canonical_f64_bits(col.raw_value(row))
            Intrinsics.memcpy((dst + 1).as(Void*), pointerof(bits).as(Void*), 8_u64, false)
          else
            raise UnsupportedError.new("Unsupported 2-key dictionary cell type #{col.class}")
          end
        end

        # Fast 2-way set-associative stack cache for `GROUP BY (utf8_col0, utf8_col1)`
        # (e.g. `GROUP BY service, region`). Mixes inline `word_a`/`word_b` into the
        # set index so shared-prefix strings (like "svc-alpha"/"svc-gamma"/"svc-delta")
        # distribute cleanly across all 64 sets with ~100% cache hit rate!
        private def assign_pair_utf8_groups(
          col0 : Arrow::Utf8ViewArray,
          col1 : Arrow::Utf8ViewArray,
          row_count : Int32,
          tbl : QueryFlow::FlatGroupTable,
          gids_ptr : Pointer(Int32),
        ) : Nil
          vptr0 = col0.views_ptr
          vptr1 = col1.views_ptr
          # 64 sets x 2 ways = 128 stack slots
          c_v0 = StaticArray(Arrow::StringView, 128).new(Arrow::StringView.new)
          c_v1 = StaticArray(Arrow::StringView, 128).new(Arrow::StringView.new)
          c_p0 = StaticArray(Pointer(UInt8), 128).new(Pointer(UInt8).null)
          c_p1 = StaticArray(Pointer(UInt8), 128).new(Pointer(UInt8).null)
          c_gid = StaticArray(Int32, 128).new(-1)
          c_rr = StaticArray(UInt8, 64).new(0_u8)

          cv0 = c_v0.to_unsafe
          cv1 = c_v1.to_unsafe
          cp0 = c_p0.to_unsafe
          cp1 = c_p1.to_unsafe
          cg = c_gid.to_unsafe
          crr = c_rr.to_unsafe

          stack_key = uninitialized StaticArray(UInt8, 256)
          heap_key : Bytes? = nil

          r = 0
          while r < row_count
            sv0 = vptr0[r]
            sv1 = vptr1[r]
            h0 = sv0.length <= Arrow::StringView::INLINE_MAX_LEN ? (sv0.prefix ^ sv0.word_a.to_u32! ^ sv0.word_b.to_u32! ^ sv0.length.to_u32) : (sv0.prefix ^ sv0.length.to_u32)
            h1 = sv1.length <= Arrow::StringView::INLINE_MAX_LEN ? (sv1.prefix ^ sv1.word_a.to_u32! ^ sv1.word_b.to_u32! ^ sv1.length.to_u32) : (sv1.prefix ^ sv1.length.to_u32)
            hkey = (h0 &* 0x9e3779b1_u32) ^ (h1 &* 0x85ebca6b_u32)
            set_idx = (hkey >> 26).to_i32
            base = set_idx << 1

            matched_gid = -1
            # Check way 0 then way 1
            2.times do |w|
              slot = base + w
              g = cg[slot]
              break if g < 0
              ev0 = cv0[slot]
              ev1 = cv1[slot]
              if sv0.length == ev0.length && sv0.prefix == ev0.prefix &&
                 sv1.length == ev1.length && sv1.prefix == ev1.prefix
                ok0 = if sv0.word_a == ev0.word_a && sv0.word_b == ev0.word_b
                        true
                      elsif sv0.length > Arrow::StringView::INLINE_MAX_LEN
                        raw0 = col0.raw_bytes(r)
                        Arrow::AlignedLibC.memcmp((raw0.to_unsafe + 4).as(Void*), (cp0[slot] + 4).as(Void*), (sv0.length - 4).to_u64) == 0
                      else
                        false
                      end
                if ok0
                  ok1 = if sv1.word_a == ev1.word_a && sv1.word_b == ev1.word_b
                          true
                        elsif sv1.length > Arrow::StringView::INLINE_MAX_LEN
                          raw1 = col1.raw_bytes(r)
                          Arrow::AlignedLibC.memcmp((raw1.to_unsafe + 4).as(Void*), (cp1[slot] + 4).as(Void*), (sv1.length - 4).to_u64) == 0
                        else
                          false
                        end
                  if ok1
                    matched_gid = g
                    break
                  end
                end
              end
            end

            if matched_gid >= 0
              gids_ptr[r] = matched_gid
              r += 1
              next
            end

            raw0 = col0.raw_bytes(r)
            raw1 = col1.raw_bytes(r)
            len0 = raw0.size
            len1 = raw1.size
            key_len = 5 + len0 + 5 + len1
            kptr = if key_len <= 256
                     stack_key.to_unsafe
                   else
                     hk = heap_key
                     if hk.nil? || hk.size < key_len
                       hk = Bytes.new(Math.max(key_len, 512))
                       heap_key = hk
                     end
                     hk.to_unsafe
                   end

            # Exact RowEncoder format: [1_u8, u32_le len0, bytes0, 1_u8, u32_le len1, bytes1]
            kptr[0] = 1_u8
            (kptr + 1).as(Pointer(UInt32)).value = len0.to_u32
            Arrow::AlignedLibC.memcpy((kptr + 5).as(Void*), raw0.to_unsafe.as(Void*), len0.to_u64) if len0 > 0
            off1 = 5 + len0
            kptr[off1] = 1_u8
            (kptr + off1 + 1).as(Pointer(UInt32)).value = len1.to_u32
            Arrow::AlignedLibC.memcpy((kptr + off1 + 5).as(Void*), raw1.to_unsafe.as(Void*), len1.to_u64) if len1 > 0

            h = Arrow::RowEncoder.hash_bytes(kptr, key_len)
            gid, _ = tbl.find_or_insert(kptr, key_len, h)
            gids_ptr[r] = gid

            victim = if cg[base] < 0
                       base
                     elsif cg[base + 1] < 0
                       base + 1
                     else
                       rr = crr[set_idx]
                       crr[set_idx] = rr ^ 1_u8
                       base + rr.to_i32
                     end
            cv0[victim] = sv0
            cv1[victim] = sv1
            cp0[victim] = raw0.to_unsafe
            cp1[victim] = raw1.to_unsafe
            cg[victim] = gid
            r += 1
          end
        end

        # Assigns group IDs for a single `Utf8ViewArray` column using a 2-way
        # set-associative stack cache over `StringView` prefixes and lengths.
        private def assign_single_utf8_groups(
          col : Arrow::Utf8ViewArray,
          row_count : Int32,
          tbl : QueryFlow::FlatGroupTable,
          gids_ptr : Pointer(Int32),
        ) : Nil
          null_byte = 0_u8
          null_hash = Arrow::RowEncoder.hash_bytes(pointerof(null_byte), 1)
          has_nulls = col.null_count > 0

          # 16-set x 2-way (32-slot) stack set-associative prefix+length cache:
          # Handles strings sharing the exact same (4-byte prefix, length) such as
          # "GET /v1/orders" and "GET /v1/search" with zero cache thrashing across BOTH:
          # - Cold Vortex dictionary-gathered columns & inline <= 12B strings (exact StringView
          #   identity: 0 buffer reads, 3 instructions!)
          # - Hot un-interned outline strings > 12B (1 short memcmp after the already-matched
          #   4-byte prefix, completely bypassing hash_utf8_key and FlatGroupTable probing!).
          vptr = col.views_ptr
          cache_v = StaticArray(Arrow::StringView, 64).new(Arrow::StringView.new)
          cache_ptr = StaticArray(Pointer(UInt8), 64).new(Pointer(UInt8).null)
          cache_gid = StaticArray(Int32, 64).new(-1)
          cache_rr = StaticArray(UInt8, 32).new(0_u8)
          cv_ptr = cache_v.to_unsafe
          cp_ptr = cache_ptr.to_unsafe
          cg_ptr = cache_gid.to_unsafe
          crr_ptr = cache_rr.to_unsafe

          r = 0
          while r < row_count
            if has_nulls && col.null?(r)
              gid, _ = tbl.find_or_insert(pointerof(null_byte), 1, null_hash)
              gids_ptr[r] = gid
              r += 1
              next
            end

            sv = vptr[r]
            h_sv = sv.length <= Arrow::StringView::INLINE_MAX_LEN ? (sv.prefix ^ sv.word_a.to_u32! ^ sv.word_b.to_u32! ^ sv.length.to_u32) : (sv.prefix ^ sv.length.to_u32)
            set_idx = ((h_sv &* 0x9e3779b1_u32) >> 27).to_i32
            base = set_idx << 1

            # Check way 0
            cg0 = cg_ptr[base]
            if cg0 >= 0
              cv0 = cv_ptr[base]
              if sv.length == cv0.length && sv.prefix == cv0.prefix
                if sv.word_a == cv0.word_a && sv.word_b == cv0.word_b
                  gids_ptr[r] = cg0
                  r += 1
                  next
                elsif sv.length > Arrow::StringView::INLINE_MAX_LEN
                  raw = col.raw_bytes(r)
                  rptr = raw.to_unsafe
                  if Arrow::AlignedLibC.memcmp((rptr + 4).as(Void*), (cp_ptr[base] + 4).as(Void*), (sv.length - 4).to_u64) == 0
                    gids_ptr[r] = cg0
                    r += 1
                    next
                  end
                end
              end

              # Check way 1
              cg1 = cg_ptr[base + 1]
              if cg1 >= 0
                cv1 = cv_ptr[base + 1]
                if sv.length == cv1.length && sv.prefix == cv1.prefix
                  if sv.word_a == cv1.word_a && sv.word_b == cv1.word_b
                    gids_ptr[r] = cg1
                    r += 1
                    next
                  elsif sv.length > Arrow::StringView::INLINE_MAX_LEN
                    raw = col.raw_bytes(r)
                    rptr = raw.to_unsafe
                    if Arrow::AlignedLibC.memcmp((rptr + 4).as(Void*), (cp_ptr[base + 1] + 4).as(Void*), (sv.length - 4).to_u64) == 0
                      gids_ptr[r] = cg1
                      r += 1
                      next
                    end
                  end
                end
              end
            end

            raw = col.raw_bytes(r)
            slen = raw.size
            rptr = raw.to_unsafe
            h = Arrow::RowEncoder.hash_utf8_key(rptr, slen)
            gid, _ = tbl.find_or_insert_utf8(rptr, slen, h)
            gids_ptr[r] = gid

            victim = if cg0 < 0
                       base
                     elsif cg_ptr[base + 1] < 0
                       base + 1
                     else
                       rr = crr_ptr[set_idx]
                       crr_ptr[set_idx] = rr ^ 1_u8
                       base + rr.to_i32
                     end
            cv_ptr[victim] = sv
            cp_ptr[victim] = rptr
            cg_ptr[victim] = gid
            r += 1
          end
        end

        # Lazily allocates off-GC buffers for the direct unboxed `Int64` group table.
        private def ensure_i64_table_init : Nil
          return if @i64_cap > 0
          init_cap = 256
          kb : Arrow::AlignedBuffer? = nil
          gb : Arrow::AlignedBuffer? = nil
          ob : Arrow::AlignedBuffer? = nil
          begin
            kb = Arrow::AlignedBuffer.allocate(init_cap.to_i64 * sizeof(Int64), pool: @pool, zero: false)
            gb = Arrow::AlignedBuffer.allocate(init_cap.to_i64 * sizeof(Int32), pool: @pool, zero: false)
            Arrow::AlignedLibC.memset(gb.data_ptr.as(Void*), 0xFF, (init_cap.to_i64 * sizeof(Int32)).to_u64)
            ob = Arrow::AlignedBuffer.allocate(init_cap.to_i64 * sizeof(Int64), pool: @pool, zero: false)
          rescue ex
            kb.try(&.release)
            gb.try(&.release)
            ob.try(&.release)
            raise ex
          end
          @i64_keys = kb
          @i64_gids = gb
          @i64_ordered = ob
          @i64_cap = init_cap
          @i64_ord_cap = init_cap
          @i64_shift = 56
          @i64_mask = init_cap - 1
          @i64_grow_at = (init_cap * 13) // 20
        end

        # Doubles the capacity of the direct `Int64` open-addressed hash table and rehashes entries.
        @[NoInline]
        private def grow_i64_table! : Nil
          old_cap = @i64_cap
          new_cap = old_cap << 1
          new_shift = @i64_shift - 1
          new_mask = new_cap - 1

          nk_buf : Arrow::AlignedBuffer? = nil
          ng_buf : Arrow::AlignedBuffer? = nil
          begin
            nk_buf = Arrow::AlignedBuffer.allocate(new_cap.to_i64 * sizeof(Int64), pool: @pool, zero: false)
            ng_buf = Arrow::AlignedBuffer.allocate(new_cap.to_i64 * sizeof(Int32), pool: @pool, zero: false)
            Arrow::AlignedLibC.memset(ng_buf.data_ptr.as(Void*), 0xFF, (new_cap.to_i64 * sizeof(Int32)).to_u64)
          rescue ex
            nk_buf.try(&.release)
            ng_buf.try(&.release)
            raise ex
          end

          nk = nk_buf.not_nil!.as_ptr(Int64)
          ng = ng_buf.not_nil!.as_ptr(Int32)
          ok = @i64_keys.not_nil!.as_ptr(Int64)
          og = @i64_gids.not_nil!.as_ptr(Int32)

          i = 0
          while i < old_cap
            g = og[i]
            if g >= 0
              k = ok[i]
              slot = ((k.to_u64! &* PAIR_DICT_FIB_MULT) >> new_shift).to_i32
              while ng[slot] >= 0
                slot = (slot + 1) & new_mask
              end
              nk[slot] = k
              ng[slot] = g
            end
            i += 1
          end

          @i64_keys.not_nil!.release
          @i64_gids.not_nil!.release
          @i64_keys = nk_buf
          @i64_gids = ng_buf
          @i64_cap = new_cap
          @i64_shift = new_shift
          @i64_mask = new_mask
          @i64_grow_at = (new_cap * 13) // 20
        end

        # Doubles the capacity of the dense insertion-ordered `Int64` key array.
        @[NoInline]
        private def grow_i64_ordered! : Nil
          new_cap = @i64_ord_cap << 1
          nb = Arrow::AlignedBuffer.allocate(new_cap.to_i64 * sizeof(Int64), pool: @pool, zero: false)
          if old = @i64_ordered
            Arrow::AlignedLibC.memcpy(nb.data_ptr.as(Void*), old.data_ptr.as(Void*), (@i64_count.to_i64 * sizeof(Int64)).to_u64) if @i64_count > 0
            old.release
          end
          @i64_ordered = nb
          @i64_ord_cap = new_cap
        end

        # Allocates or returns the dedicated group ID for SQL `NULL` in the direct `Int64` table.
        private def resolve_i64_null_gid : Int32
          if @i64_null_gid >= 0
            return @i64_null_gid
          end
          ensure_i64_table_init
          if (limit = @max_groups) && (@i64_count.to_i64 + 1) > limit
            raise CardinalityLimitError.new(@i64_count.to_i64 + 1, limit)
          end
          grow_i64_ordered! if @i64_count >= @i64_ord_cap
          gid = @i64_count
          @i64_ordered.not_nil!.as_ptr(Int64)[gid] = 0_i64
          @i64_count = gid + 1
          @i64_null_gid = gid
          gid
        end

        # Assigns every row in an all-null batch to the `Int64` table's null group ID.
        private def assign_direct_i64_all_null(row_count : Int32, gids_ptr : Pointer(Int32)) : Nil
          gid = resolve_i64_null_gid
          r = 0
          while r < row_count
            gids_ptr[r] = gid
            r += 1
          end
        end

        # Probes and inserts rows from an `Int64Array` directly into the unboxed
        # off-GC `Int64` hash table, writing group IDs into `gids_ptr`.
        private def assign_direct_i64_groups(
          col : Arrow::Int64Array,
          row_count : Int32,
          gids_ptr : Pointer(Int32),
        ) : Nil
          ensure_i64_table_init
          vptr = col.values_ptr
          valid = col.validity
          has_nulls = !valid.nil? && col.null_count > 0

          ktbl = @i64_keys.not_nil!.as_ptr(Int64)
          gtbl = @i64_gids.not_nil!.as_ptr(Int32)
          ord = @i64_ordered.not_nil!.as_ptr(Int64)
          shift = @i64_shift
          mask = @i64_mask
          grow_at = @i64_grow_at
          ord_cap = @i64_ord_cap
          max_g = @max_groups

          if has_nulls
            vbm = valid.not_nil!
            r = 0
            while r < row_count
              if vbm.null?(r)
                gids_ptr[r] = resolve_i64_null_gid
                ord = @i64_ordered.not_nil!.as_ptr(Int64)
                ord_cap = @i64_ord_cap
              else
                k = vptr[r]
                slot = ((k.to_u64! &* PAIR_DICT_FIB_MULT) >> shift).to_i32
                loop do
                  g = gtbl[slot]
                  if g >= 0
                    if ktbl[slot] == k
                      gids_ptr[r] = g
                      break
                    end
                    slot = (slot + 1) & mask
                  else
                    gid = @i64_count
                    if max_g && (gid.to_i64 + 1) > max_g
                      raise CardinalityLimitError.new(gid.to_i64 + 1, max_g)
                    end
                    if gid >= ord_cap
                      grow_i64_ordered!
                      ord = @i64_ordered.not_nil!.as_ptr(Int64)
                      ord_cap = @i64_ord_cap
                    end
                    ktbl[slot] = k
                    gtbl[slot] = gid
                    ord[gid] = k
                    @i64_count = gid + 1
                    gids_ptr[r] = gid
                    if @i64_count >= grow_at
                      grow_i64_table!
                      ktbl = @i64_keys.not_nil!.as_ptr(Int64)
                      gtbl = @i64_gids.not_nil!.as_ptr(Int32)
                      shift = @i64_shift
                      mask = @i64_mask
                      grow_at = @i64_grow_at
                    end
                    break
                  end
                end
              end
              r += 1
            end
          else
            r = 0
            while r < row_count
              k = vptr[r]
              slot = ((k.to_u64! &* PAIR_DICT_FIB_MULT) >> shift).to_i32
              loop do
                g = gtbl[slot]
                if g >= 0
                  if ktbl[slot] == k
                    gids_ptr[r] = g
                    break
                  end
                  slot = (slot + 1) & mask
                else
                  gid = @i64_count
                  if max_g && (gid.to_i64 + 1) > max_g
                    raise CardinalityLimitError.new(gid.to_i64 + 1, max_g)
                  end
                  if gid >= ord_cap
                    grow_i64_ordered!
                    ord = @i64_ordered.not_nil!.as_ptr(Int64)
                    ord_cap = @i64_ord_cap
                  end
                  ktbl[slot] = k
                  gtbl[slot] = gid
                  ord[gid] = k
                  @i64_count = gid + 1
                  gids_ptr[r] = gid
                  if @i64_count >= grow_at
                    grow_i64_table!
                    ktbl = @i64_keys.not_nil!.as_ptr(Int64)
                    gtbl = @i64_gids.not_nil!.as_ptr(Int32)
                    shift = @i64_shift
                    mask = @i64_mask
                    grow_at = @i64_grow_at
                  end
                  break
                end
              end
              r += 1
            end
          end
        end

        # Emits all accumulated groups, releases state, and enqueues `Watermark::MAX` and `EndOfStream`.
        private def emit_final : Nil
          emit_groups
          release_state
          @ready << Watermark::MAX
          @ready << EndOfStream.new
        end

        # Materializes accumulated group keys and accumulator states/values into
        # a `RecordBatch` and enqueues it onto `@ready`.
        private def emit_groups : Nil
          total_groups = if @use_i64_table
                           @i64_count
                         elsif tbl = @table
                           tbl.group_count
                         else
                           1 # Global aggregate always emits 1 row even on empty input
                         end

          if total_groups > 0
            cols = [] of Arrow::ColumnArray
            begin
              if @use_i64_table
                out_buf = Arrow::AlignedBuffer.allocate(total_groups.to_i64 * sizeof(Int64), pool: @pool, zero: false)
                begin
                  Arrow::AlignedLibC.memcpy(out_buf.data_ptr.as(Void*), @i64_ordered.not_nil!.data_ptr.as(Void*), (total_groups.to_i64 * sizeof(Int64)).to_u64)
                  validity = if @i64_null_gid >= 0
                               vb = Arrow::ValidityBitmapBuilder.new(total_groups, pool: @pool)
                               begin
                                 total_groups.times { |g| vb.append(g != @i64_null_gid) }
                                 vb.finish
                               rescue ex
                                 vb.release
                                 raise ex
                               end
                             else
                               nil
                             end
                  cols << Arrow::Int64Array.new(out_buf, total_groups, validity, @group_types[0])
                rescue ex
                  out_buf.release
                  raise ex
                end
              elsif tbl = @table
                cols.concat(HashAggregateExec.decode_group_keys(tbl, @group_types, @pool))
              end
              @accumulators.each do |acc|
                if @mode.partial?
                  cols.concat(acc.state(total_groups, @pool))
                else
                  cols << acc.evaluate(total_groups, @pool)
                end
              end
              @ready << Arrow::RecordBatch.new(@schema, cols, total_groups, nil)
            rescue ex
              cols.each(&.release)
              raise ex
            end
          end
        end

        # Releases all off-GC group tables, accumulator buffers, and cached dictionary mappings.
        private def release_state : Nil
          @table.try(&.release)
          @table = nil
          @i64_keys.try(&.release)
          @i64_keys = nil
          @i64_gids.try(&.release)
          @i64_gids = nil
          @i64_ordered.try(&.release)
          @i64_ordered = nil
          @i64_cap = 0
          @i64_ord_cap = 0
          @i64_count = 0
          @i64_null_gid = -1
          @accumulators.each(&.release)
          @accumulators.clear
          @group_ids_buf.try(&.release)
          @group_ids_buf = nil
          @group_ids_cap = 0
          @cached_dict_values.try(&.release)
          @cached_dict_values = nil
          @dict_code_to_gid.clear
          @dict_null_gid = -1
          @cached_pair_dict0.try(&.release)
          @cached_pair_dict0 = nil
          @cached_pair_dict1.try(&.release)
          @cached_pair_dict1 = nil
          @pair_dict_keys.clear
          @pair_dict_gids.clear
          @pair_dict_count = 0
          @pair_key_heap = nil
        end
      end

      # ------------------------------------------------------------------
      # Event-Time Windowed Streaming Hash Aggregation (`TUMBLE` / `HOP`)
      # ------------------------------------------------------------------
      private class WindowState
        # Inclusive event-time start timestamp of this window.
        getter window_start : Int64

        # Exclusive event-time end timestamp of this window.
        getter window_end : Int64

        # Per-window group key table, or `nil` for ungrouped window aggregation.
        getter table : QueryFlow::FlatGroupTable?

        # Vectorized accumulators tracking aggregate states for groups in this window.
        getter accumulators : Array(GroupsAccumulator)

        # Returns `true` if at least one row has been ingested into this window.
        property? has_rows : Bool = false

        # Creates a `WindowState` for `[window_start, window_end)` backed by `pool`.
        def initialize(
          @window_start : Int64,
          @window_end : Int64,
          has_group_keys : Bool,
          aggr_specs : Array(PhysicalAggregateSpec),
          pool : Arrow::MemoryPool,
          max_groups : Int64? = nil,
        )
          tbl : QueryFlow::FlatGroupTable? = nil
          accs = Array(GroupsAccumulator).new(aggr_specs.size)
          begin
            tbl = has_group_keys ? QueryFlow::FlatGroupTable.new(16, pool: pool, max_groups: max_groups) : nil
            aggr_specs.each { |s| accs << s.create_accumulator(pool) }
          rescue ex
            tbl.try(&.release)
            accs.each(&.release)
            raise ex
          end
          @table = tbl
          @accumulators = accs
        end

        # Returns the number of active groups in this window (`0` or `1` when ungrouped).
        def group_count : Int32
          if tbl = @table
            tbl.group_count
          else
            @has_rows ? 1 : 0
          end
        end

        # Releases this window's off-GC group table and all accumulator buffers.
        def release : Nil
          @table.try(&.release)
          @table = nil
          @accumulators.each(&.release)
          @accumulators.clear
        end
      end

      # Pull-based streaming hash aggregate maintaining per-window state for
      # `TUMBLE` and `HOP` windows and evicting windows as watermarks advance.
      private class WindowedHashAggStream < RecordBatchStream
        # Returns the output `Arrow::Schema` (`window_start`, `window_end`, keys, aggregates).
        getter schema : Arrow::Schema

        # Cumulative count of late rows dropped because their window already closed.
        getter dropped_late_rows : Int64 = 0_i64

        @input : RecordBatchStream
        @group_exprs : Array(PhysicalExpr)
        @aggr_specs : Array(PhysicalAggregateSpec)
        @window : WindowSpec
        @time_col_index : Int32
        @ts_data_type : Arrow::DataType
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @max_groups : Int64?
        @state_store : StateStore?
        @operator_id : String
        @partition : Int32
        @restore_epoch : UInt64?
        @group_types : Array(Arrow::DataType)
        @windows = {} of Int64 => WindowState # keyed by window_end
        @current_watermark : Int64 = Int64::MIN
        @ready = Deque(StreamMessage).new
        @closed = false

        # Creates a `WindowedHashAggStream` aggregating `input` into `window` buckets.
        def initialize(
          @input,
          @group_exprs,
          @aggr_specs,
          @schema,
          @window,
          @time_col_index,
          @pool,
          @cancellation = CancellationToken.new,
          @max_groups = nil,
          @state_store = nil,
          @operator_id = "hash_agg",
          @partition = 0,
          @restore_epoch = nil,
        )
          @group_types = @group_exprs.map(&.data_type)
          @ts_data_type = @schema[0].data_type
          restore_windowed_checkpoint! if @state_store && @restore_epoch
        end

        # Pulls upstream messages, updating open windows and emitting closed
        # window batches when `Watermark` advances or `EndOfStream` arrives.
        def next_message : StreamMessage
          return @ready.shift unless @ready.empty?
          return EndOfStream.new if @closed

          loop do
            @cancellation.check!
            msg = @input.next_message
            case msg
            when Arrow::RecordBatch
              begin
                ingest_batch(msg) unless msg.empty?
              ensure
                msg.release
              end
            when Watermark
              handle_watermark(msg)
              return @ready.shift unless @ready.empty?
            when CheckpointBarrier
              snapshot_windowed_checkpoint!(msg.epoch)
              return msg
            when EndOfStream
              # Flush any remaining open windows on clean EOS
              flush_closed_windows(Int64::MAX)
              @ready << EndOfStream.new
              return @ready.shift
            else
              return msg
            end
          end
        end

        # Builds the Arrow schema and accumulator state column ranges used to
        # serialize per-window checkpoint payloads.
        private def build_window_state_schema : {Arrow::Schema, Array({Int32, Int32})}
          fields = [] of Arrow::Field
          @group_exprs.each_with_index do |_, idx|
            # In windowed schema, cols 0 and 1 are window_start & window_end
            fields << @schema[idx + 2]
          end
          ranges = [] of {Int32, Int32}
          @aggr_specs.each_with_index do |spec, a_idx|
            start_idx = fields.size
            spec.state_types.each_with_index do |st_dt, s_idx|
              fields << Arrow::Field.new("__chk_#{a_idx}_#{s_idx}", st_dt, nullable: true)
            end
            ranges << {start_idx, fields.size - start_idx}
          end
          {Arrow::Schema.new(fields), ranges}
        end

        # Persists the current watermark and all open window states to `@state_store` under `epoch`.
        private def snapshot_windowed_checkpoint!(epoch : UInt64) : Nil
          store = @state_store
          return unless store
          return unless @aggr_specs.all?(&.supports_partial_merge?)

          st_schema, _ = build_window_state_schema
          io = IO::Memory.new
          io.write_bytes(@current_watermark, IO::ByteFormat::LittleEndian)
          io.write_bytes(@windows.size.to_i32, IO::ByteFormat::LittleEndian)
          @windows.each do |w_end, state|
            io.write_bytes(state.window_start, IO::ByteFormat::LittleEndian)
            io.write_bytes(w_end, IO::ByteFormat::LittleEndian)
            groups = state.group_count
            io.write_bytes(groups, IO::ByteFormat::LittleEndian)
            next if groups == 0

            cols = [] of Arrow::ColumnArray
            begin
              if tbl = state.table
                cols.concat(tbl.decode_keys(@group_types, @pool))
              end
              state.accumulators.each { |acc| cols.concat(acc.state(groups, @pool)) }
              batch = Arrow::RecordBatch.new(st_schema, cols, groups, nil)
            rescue ex
              cols.each(&.release)
              raise ex
            end
            begin
              ColumnarSpillCodec.write_batch(io, batch, @pool)
            ensure
              batch.release
            end
          end
          store.put(epoch, @operator_id, @partition, io.to_slice)
        end

        # Restores watermark and open window states from `@state_store` for `@restore_epoch`.
        private def restore_windowed_checkpoint! : Nil
          store = @state_store
          ep = @restore_epoch
          return unless store && ep
          payload = store.get(ep, @operator_id, @partition)
          return unless payload && !payload.empty?

          st_schema, ranges = build_window_state_schema
          io = IO::Memory.new(payload, writable: false)
          @current_watermark = io.read_bytes(Int64, IO::ByteFormat::LittleEndian)
          win_count = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
          win_count.times do
            w_start = io.read_bytes(Int64, IO::ByteFormat::LittleEndian)
            w_end = io.read_bytes(Int64, IO::ByteFormat::LittleEndian)
            groups = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
            next if groups == 0

            batch = ColumnarSpillCodec.read_batch(io, st_schema, @pool)
            next unless batch
            begin
              state = @windows[w_end] ||= WindowState.new(
                w_start, w_end, !@group_exprs.empty?, @aggr_specs, @pool, @max_groups
              )
              state.has_rows = true
              rc = batch.row_count
              gids = Array(Int32).new(rc, 0)
              if tbl = state.table
                group_cols = Array(Arrow::ColumnArray).new(@group_exprs.size) { |i| batch[i] }
                encoded = Arrow::RowEncoder.encode(group_cols, rc, @pool)
                begin
                  rc.times do |r|
                    ptr = encoded.row_ptr(r)
                    len = encoded.row_len(r)
                    h = Arrow::RowEncoder.hash_bytes(ptr, len)
                    gid, _ = tbl.find_or_insert(ptr, len, h)
                    gids[r] = gid
                  end
                ensure
                  encoded.release
                end
              end
              total_g = state.group_count
              @aggr_specs.each_with_index do |_, idx|
                start_col, cnt = ranges[idx]
                state_cols = Array(Arrow::ColumnArray).new(cnt) { |k| batch[start_col + k] }
                state.accumulators[idx].merge_batch(state_cols, gids.to_unsafe, rc, total_g)
              end
            ensure
              batch.release
            end
          end
        end

        # Releases all open window states, drains queued messages, and closes upstream.
        def close : Nil
          return if @closed
          @closed = true
          @windows.each_value(&.release)
          @windows.clear
          until @ready.empty?
            msg = @ready.shift
            msg.release if msg.is_a?(Arrow::RecordBatch)
          end
          @input.close
        end

        # Routes rows of `batch` into their target event-time windows, dropping
        # late rows behind `@current_watermark`, and updates per-window accumulators.
        private def ingest_batch(batch : Arrow::RecordBatch) : Nil
          row_count = batch.row_count

          # Extract logical-row timestamps (honoring any SelectionVector)
          ts_raw = if sel = batch.selection
                     Arrow::Kernels.take(batch[@time_col_index], sel, @pool)
                   else
                     batch[@time_col_index].retain
                   end

          group_cols = Array(Arrow::ColumnArray).new(@group_exprs.size)
          arg_cols = Array(Arrow::ColumnArray?).new(@aggr_specs.size, nil)
          encoded : Arrow::EncodedRows? = nil

          begin
            ts_arr = ts_raw.as(Arrow::Int64Array)
            ts_ptr = ts_arr.values_ptr
            ts_valid = ts_arr.validity

            # Evaluate group key expressions and aggregate operands ONCE per batch
            @group_exprs.each do |ge|
              raw = ge.evaluate(batch, @pool)
              if raw.is_a?(Arrow::ConstantArray)
                begin
                  group_cols << QueryFlow.materialize_if_constant(raw, @pool)
                ensure
                  raw.release
                end
              else
                group_cols << raw
              end
            end

            unless group_cols.empty?
              encoded = Arrow::RowEncoder.encode(group_cols, row_count, @pool)
            end

            @aggr_specs.each_with_index do |spec, idx|
              if arg_expr = spec.arg_expr
                raw = arg_expr.evaluate(batch, @pool)
                if raw.is_a?(Arrow::ConstantArray)
                  begin
                    arg_cols[idx] = QueryFlow.materialize_if_constant(raw, @pool)
                  ensure
                    raw.release
                  end
                else
                  arg_cols[idx] = raw
                end
              end
            end

            # Partition rows by target window_end -> {row_indices, group_ids}
            per_window_rows = {} of Int64 => Array(Int32)
            per_window_gids = {} of Int64 => Array(Int32)

            row_count.times do |r|
              next if ts_valid && ts_valid.null?(r)
              ts = ts_ptr[r]

              each_window_for(ts) do |w_start, w_end|
                if w_end <= @current_watermark
                  @dropped_late_rows += 1
                  next
                end

                state = @windows[w_end] ||= WindowState.new(
                  w_start, w_end, !@group_exprs.empty?, @aggr_specs, @pool, @max_groups
                )
                state.has_rows = true

                gid = if (tbl = state.table) && (enc = encoded)
                        ptr = enc.row_ptr(r)
                        len = enc.row_len(r)
                        h = Arrow::RowEncoder.hash_bytes(ptr, len)
                        g, _ = tbl.find_or_insert(ptr, len, h)
                        g
                      else
                        0
                      end

                (per_window_rows[w_end] ||= [] of Int32) << r
                (per_window_gids[w_end] ||= [] of Int32) << gid
              end
            end

            # Vectorized per-window accumulator updates
            per_window_rows.each do |w_end, rows|
              state = @windows[w_end]
              gids = per_window_gids[w_end]
              cnt = rows.size
              total_groups = state.group_count

              @aggr_specs.each_with_index do |_, idx|
                state.accumulators[idx].update_batch_indexed(
                  arg_cols[idx],
                  rows.to_unsafe,
                  gids.to_unsafe,
                  cnt,
                  total_groups
                )
              end
            end
          ensure
            encoded.try(&.release)
            arg_cols.each { |c| c.try(&.release) }
            group_cols.each(&.release)
            ts_raw.release
          end
        end

        # Yields every `{window_start, window_end}` interval containing timestamp `ts`.
        private def each_window_for(ts : Int64, &) : Nil
          case w = @window
          when TumbleWindow
            w_start = HashAggregateExec.floor_div(ts, w.size_ns) * w.size_ns
            yield w_start, w_start + w.size_ns
          when HopWindow
            last_start = HashAggregateExec.floor_div(ts, w.slide_ns) * w.slide_ns
            first_start = HashAggregateExec.floor_div(ts - w.size_ns + w.slide_ns, w.slide_ns) * w.slide_ns
            s = first_start
            while s <= last_start
              yield s, s + w.size_ns
              s += w.slide_ns
            end
          end
        end

        # Advances `@current_watermark`, flushes windows ending at or before it,
        # and enqueues `wm` downstream.
        private def handle_watermark(wm : Watermark) : Nil
          return if wm.timestamp <= @current_watermark
          @current_watermark = wm.timestamp
          flush_closed_windows(@current_watermark)
          @ready << wm
        end

        # Evaluates, enqueues, and evicts all open windows with `window_end <= cutoff`
        # in ascending `window_end` order.
        private def flush_closed_windows(cutoff : Int64) : Nil
          closed_ends = [] of Int64
          @windows.each_key do |w_end|
            closed_ends << w_end if w_end <= cutoff
          end
          return if closed_ends.empty?

          closed_ends.sort!
          closed_ends.each do |w_end|
            state = @windows.delete(w_end).not_nil!
            begin
              groups = state.group_count
              next if groups == 0

              cols = Array(Arrow::ColumnArray).new(@schema.size)
              begin
                cols << filled_ts_array(state.window_start, groups)
                cols << filled_ts_array(state.window_end, groups)
                if tbl = state.table
                  cols.concat(HashAggregateExec.decode_group_keys(tbl, @group_types, @pool))
                end
                state.accumulators.each do |acc|
                  cols << acc.evaluate(groups, @pool)
                end
                @ready << Arrow::RecordBatch.new(@schema, cols, groups, nil)
              rescue ex
                cols.each(&.release)
                raise ex
              end
            ensure
              state.release
            end
          end
        end

        # Allocates a dense `Int64Array` of length `count` filled with timestamp `value`.
        private def filled_ts_array(value : Int64, count : Int32) : Arrow::Int64Array
          buf = Arrow::AlignedBuffer.allocate(count * sizeof(Int64), pool: @pool, zero: false)
          ptr = buf.as_ptr(Int64)
          count.times { |i| ptr[i] = value }
          Arrow::Int64Array.new(buf, count, nil, @ts_data_type)
        end
      end

      # ------------------------------------------------------------------
      # Incremental Changelog / Retraction Aggregation Stream (`EMIT CHANGES`)
      #
      # Emits `+I` on first group appearance, `-U` + `+U` on updates, and `-D`
      # when all rows for a group have been retracted. Composes across chained
      # `EMIT CHANGES` operators via `RecordBatch#ops`.
      # ------------------------------------------------------------------
      private class ChangelogHashAggStream < RecordBatchStream
        # Returns the output `Arrow::Schema` produced by this changelog stream.
        getter schema : Arrow::Schema

        @input : RecordBatchStream
        @group_exprs : Array(PhysicalExpr)
        @aggr_specs : Array(PhysicalAggregateSpec)
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @max_groups : Int64?
        @group_types : Array(Arrow::DataType)
        @table : QueryFlow::FlatGroupTable?
        @accumulators : Array(RetractableAccumulator)
        @group_row_counts = [] of Int64
        @group_active = [] of Bool
        @emitted_values = [] of Array(ScalarValue)
        @closed = false

        # Creates a `ChangelogHashAggStream` maintaining retractable aggregate states.
        def initialize(
          @input,
          @group_exprs,
          @aggr_specs,
          @schema,
          @pool,
          @cancellation = CancellationToken.new,
          @max_groups = nil,
        )
          @group_types = @group_exprs.map(&.data_type)
          tbl : QueryFlow::FlatGroupTable? = nil
          accs = Array(RetractableAccumulator).new(@aggr_specs.size)
          begin
            tbl = @group_exprs.empty? ? nil : QueryFlow::FlatGroupTable.new(64, pool: @pool, max_groups: @max_groups)
            @aggr_specs.each { |s| accs << RetractableAccumulatorFactory.create(s.func, s.arg_type) }
          rescue ex
            tbl.try(&.release)
            raise ex
          end
          @table = tbl
          @accumulators = accs
        end

        # Pulls upstream messages, applying changelog batches incrementally and
        # emitting non-empty delta `RecordBatch`es with `ops` metadata.
        def next_message : StreamMessage
          return EndOfStream.new if @closed

          loop do
            @cancellation.check!
            msg = @input.next_message
            case msg
            when Arrow::RecordBatch
              delta = begin
                msg.empty? ? nil : process_changelog_batch(msg)
              ensure
                msg.release
              end
              return delta if delta
            when EndOfStream
              release_state
              return msg
            else
              # Forward Watermark & CheckpointBarrier immediately
              return msg
            end
          end
        end

        # Releases the group table and closes the upstream stream.
        def close : Nil
          return if @closed
          @closed = true
          release_state
          @input.close
        end

        # Applies insertions and retractions from `batch` to group row counts and
        # retractable accumulators, returning the resulting changelog delta batch if any.
        private def process_changelog_batch(batch : Arrow::RecordBatch) : Arrow::RecordBatch?
          row_count = batch.row_count
          group_ids_buf = Arrow::AlignedBuffer.allocate(row_count * sizeof(Int32), pool: @pool, zero: false)
          gids_ptr = group_ids_buf.as_ptr(Int32)

          ops_arr : Arrow::Int8Array? = nil
          touched = [] of Int32
          touched_set = Set(Int32).new

          begin
            # Extract logical-row ops (if input is itself a changelog stream)
            if o = batch.ops
              ops_arr = if sel = batch.selection
                          Arrow::Kernels.take_primitive(o, sel, @pool)
                        else
                          o.retain
                        end
            end

            total_groups = 1
            if tbl = @table
              group_cols = Array(Arrow::ColumnArray).new(@group_exprs.size)
              begin
                @group_exprs.each do |ge|
                  raw = ge.evaluate(batch, @pool)
                  dense = begin
                    QueryFlow.materialize_if_constant(raw, @pool)
                  rescue ex
                    raw.release
                    raise ex
                  end
                  raw.release unless dense.same?(raw)
                  group_cols << dense
                end

                encoded = Arrow::RowEncoder.encode(group_cols, row_count, @pool)
                begin
                  row_count.times do |r|
                    ptr = encoded.row_ptr(r)
                    len = encoded.row_len(r)
                    h = Arrow::RowEncoder.hash_bytes(ptr, len)
                    gid, _ = tbl.find_or_insert(ptr, len, h)
                    gids_ptr[r] = gid
                    if touched_set.add?(gid)
                      touched << gid
                    end
                  end
                ensure
                  encoded.release
                end
              ensure
                group_cols.each(&.release)
              end
              total_groups = tbl.group_count
              if (limit = @max_groups) && total_groups.to_i64 > limit
                raise CardinalityLimitError.new(total_groups.to_i64, limit)
              end
            else
              row_count.times { |r| gids_ptr[r] = 0 }
              touched << 0
              total_groups = 1
            end

            while @group_row_counts.size < total_groups
              @group_row_counts << 0_i64
              @group_active << false
              @emitted_values << [] of ScalarValue
            end

            # Update per-group active row counts using changelog signs (+1 / -1)
            ops_ptr = ops_arr.try(&.values_ptr)
            row_count.times do |r|
              sign = (ops_ptr && ops_ptr[r] < 0_i8) ? -1_i64 : 1_i64
              @group_row_counts[gids_ptr[r]] += sign
            end

            # Apply batch updates/retractions to each retractable accumulator
            @aggr_specs.each_with_index do |spec, idx|
              acc = @accumulators[idx]
              if arg_expr = spec.arg_expr
                raw = arg_expr.evaluate(batch, @pool)
                begin
                  dense = QueryFlow.materialize_if_constant(raw, @pool)
                  begin
                    acc.apply_batch(dense, ops_arr, gids_ptr, row_count, total_groups)
                  ensure
                    dense.release unless dense.same?(raw)
                  end
                ensure
                  raw.release
                end
              else
                acc.apply_batch(nil, ops_arr, gids_ptr, row_count, total_groups)
              end
            end

            emit_delta_for(touched)
          ensure
            ops_arr.try(&.release)
            group_ids_buf.release
          end
        end

        # Diffs current vs. previously emitted values for each `touched` group ID
        # and builds a changelog `RecordBatch` containing `+I`, `-U`/`+U`, and `-D` rows.
        private def emit_delta_for(touched : Array(Int32)) : Arrow::RecordBatch?
          emit_gids = [] of Int32
          emit_ops = [] of Int8
          emit_agg_vals = Array(Array(ScalarValue)).new(@aggr_specs.size) { [] of ScalarValue }

          touched.each do |gid|
            was_active = @group_active[gid]
            now_active = @group_row_counts[gid] > 0
            new_vals = now_active ? @accumulators.map(&.value_for_group(gid)) : [] of ScalarValue

            if !was_active && now_active
              emit_gids << gid
              emit_ops << ChangelogOp::Insert.value
              new_vals.each_with_index { |v, i| emit_agg_vals[i] << v }
              @group_active[gid] = true
              @emitted_values[gid] = new_vals
            elsif was_active && now_active
              prev_vals = @emitted_values[gid]
              if prev_vals != new_vals
                # Emit -U (retract old) then +U (insert new)
                emit_gids << gid
                emit_ops << ChangelogOp::UpdateBefore.value
                prev_vals.each_with_index { |v, i| emit_agg_vals[i] << v }

                emit_gids << gid
                emit_ops << ChangelogOp::UpdateAfter.value
                new_vals.each_with_index { |v, i| emit_agg_vals[i] << v }
                @emitted_values[gid] = new_vals
              end
            elsif was_active && !now_active
              prev_vals = @emitted_values[gid]
              emit_gids << gid
              emit_ops << ChangelogOp::Delete.value
              prev_vals.each_with_index { |v, i| emit_agg_vals[i] << v }
              @group_active[gid] = false
              @emitted_values[gid] = [] of ScalarValue
            end
          end

          return nil if emit_gids.empty?

          out_len = emit_gids.size
          cols = Array(Arrow::ColumnArray).new(@schema.size)
          out_ops = Arrow::Int8Array.from_values(emit_ops, pool: @pool)

          begin
            if tbl = @table
              all_keys = tbl.decode_keys(@group_types, @pool)
              begin
                sel = Arrow::SelectionVector.from_indices(emit_gids.map(&.to_u32), pool: @pool)
                begin
                  all_keys.each { |kc| cols << Arrow::Kernels.take(kc, sel, @pool) }
                ensure
                  sel.release
                end
              ensure
                all_keys.each(&.release)
              end
            end

            @accumulators.each_with_index do |acc, idx|
              cols << acc.build_array(emit_agg_vals[idx], @pool)
            end

            Arrow::RecordBatch.new(@schema, cols, out_len, nil, out_ops)
          rescue ex
            cols.each(&.release)
            out_ops.release
            raise ex
          end
        end

        # Releases the off-GC group table and clears retractable accumulators.
        private def release_state : Nil
          @table.try(&.release)
          @table = nil
          @accumulators.each(&.release)
          @accumulators.clear
        end
      end
    end
  end
end
