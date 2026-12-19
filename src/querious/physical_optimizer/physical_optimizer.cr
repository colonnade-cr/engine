require "../physical_plan/execution_plan"
require "../physical_plan/repartition"
require "../physical_plan/hash_aggregate"
require "../physical_plan/hash_join"
require "../physical_plan/sort"
require "../physical_plan/external_sort"
require "../physical_plan/values"
require "../physical_plan/advanced_operators"

module Querious
  struct PhysicalOptimizerConfig
    getter target_partitions : Int32
    getter? coalesce_batches : Bool
    getter batch_size : Int32

    def initialize(
      @target_partitions : Int32 = 1,
      @coalesce_batches : Bool = false,
      @batch_size : Int32 = 8_192,
    )
      raise ArgumentError.new("target_partitions must be >= 1") if @target_partitions < 1
      raise ArgumentError.new("batch_size must be >= 1") if @batch_size < 1
    end
  end

  # Extensible physical optimization rule contract.
  module PhysicalOptimizerRule
    abstract def name : String
    abstract def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
  end

  class PhysicalOptimizer
    getter rules : Array(PhysicalOptimizerRule)

    def self.default : PhysicalOptimizer
      new([
        PhysicalOptimizerRules::StreamingPlanValidator.new,
        PhysicalOptimizerRules::EliminateIdentityProjection.new,
        PhysicalOptimizerRules::AggregateStatistics.new,
        PhysicalOptimizerRules::PushLimitIntoSort.new,
        PhysicalOptimizerRules::PushLimitIntoFilter.new,
        PhysicalOptimizerRules::OptimizeJoinBuildSide.new,
        PhysicalOptimizerRules::PushProjectionIntoJoin.new,
        PhysicalOptimizerRules::CombinePartialFinalAggregate.new,
        PhysicalOptimizerRules::EnforceDistribution.new,
        PhysicalOptimizerRules::EnforceSorting.new,
        PhysicalOptimizerRules::CoalesceBatches.new,
        PhysicalOptimizerRules::PushDictionaryPreservation.new,
      ] of PhysicalOptimizerRule)
    end

    def initialize(@rules : Array(PhysicalOptimizerRule))
    end

    def add_rule(rule : PhysicalOptimizerRule) : Nil
      @rules << rule
    end

    def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
      current = plan
      @rules.each do |rule|
        current = rule.optimize(current, config)
      end
      current
    end
  end

  module PhysicalOptimizerRules
    # 1. Rejects invalid blocking operators over unbounded streams at plan time.
    struct StreamingPlanValidator
      include PhysicalOptimizerRule

      def name : String
        "streaming_plan_validator"
      end

      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        validate(plan)
        plan
      end

      private def validate(node : ExecutionPlan) : Nil
        node.children.each { |c| validate(c) }

        case node
        when Physical::SortExec
          if node.input.boundedness.unbounded?
            raise UnsupportedError.new(
              "StreamingPlanValidator: blocking SortExec cannot run over an unbounded stream"
            )
          end
        when Physical::HashAggregateExec
          if node.input.boundedness.unbounded? && node.window.nil? && !node.emit_mode.changes?
            raise UnsupportedError.new(
              "StreamingPlanValidator: unwindowed HashAggregateExec cannot run over an unbounded stream; use TUMBLE, HOP, or EMIT CHANGES"
            )
          end
        end
      end
    end

    # 1a. Removes no-op identity `ProjectionExec` operators (e.g. `SELECT *`)
    #     where output columns match input indices 0..N-1 with identical schema.
    struct EliminateIdentityProjection
      include PhysicalOptimizerRule

      def name : String
        "eliminate_identity_projection"
      end

      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        rewrite(plan)
      end

      private def rewrite(node : ExecutionPlan) : ExecutionPlan
        kids = node.children
        current = if kids.empty?
                    node
                  else
                    changed = false
                    new_kids = Array(ExecutionPlan).new(kids.size)
                    kids.each do |c|
                      opt_c = rewrite(c)
                      changed = true unless opt_c.same?(c)
                      new_kids << opt_c
                    end
                    changed ? node.with_new_children(new_kids) : node
                  end

        if current.is_a?(Physical::ProjectionExec)
          if idxs = current.pure_column_indices
            in_schema = current.input.schema
            if idxs.size == in_schema.size && current.schema == in_schema
              is_ident = true
              idxs.each_with_index do |col_idx, i|
                if col_idx != i
                  is_ident = false
                  break
                end
              end
              return current.input if is_ident
            end
          end
        end

        current
      end
    end

    # 1a2. Folds `LimitExec(skip, fetch) -> SortExec` into bounded Top-K `SortExec(fetch: skip + fetch)`.
    struct PushLimitIntoSort
      include PhysicalOptimizerRule

      def name : String
        "push_limit_into_sort"
      end

      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        rewrite(plan)
      end

      private def rewrite(node : ExecutionPlan) : ExecutionPlan
        kids = node.children
        current = if kids.empty?
                    node
                  else
                    changed = false
                    new_kids = Array(ExecutionPlan).new(kids.size)
                    kids.each do |c|
                      opt_c = rewrite(c)
                      changed = true unless opt_c.same?(c)
                      new_kids << opt_c
                    end
                    changed ? node.with_new_children(new_kids) : node
                  end

        if current.is_a?(Physical::LimitExec) && (fetch = current.fetch)
          if current.input.is_a?(Physical::SortExec)
            sort = current.input.as(Physical::SortExec)
            total_k = current.skip + fetch
            eff_k = if existing = sort.fetch
                      Math.min(existing, total_k)
                    else
                      total_k
                    end
            topk = Physical::SortExec.new(sort.input, sort.exprs, eff_k)
            if current.skip == 0_i64
              return topk
            else
              return Physical::LimitExec.new(topk, current.skip, fetch)
            end
          elsif current.input.is_a?(Physical::ExternalSortExec) && (current.skip + fetch) <= 100_000_i64
            ext = current.input.as(Physical::ExternalSortExec)
            total_k = current.skip + fetch
            topk = Physical::SortExec.new(ext.input, ext.exprs, total_k)
            if current.skip == 0_i64
              return topk
            else
              return Physical::LimitExec.new(topk, current.skip, fetch)
            end
          end
        end

        current
      end
    end

    # 1a2b. Propagates `LimitExec(skip == 0, fetch: k)` down into an underlying
    #       `FilterExec` (directly or through 1:1 `ProjectionExec`s) so `FilterExec`
    #       can stop scanning mid-batch as soon as `k` matching rows are found.
    #       Keeps the enclosing `LimitExec` intact for multi-partition safety.
    struct PushLimitIntoFilter
      include PhysicalOptimizerRule

      def name : String
        "push_limit_into_filter"
      end

      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        rewrite(plan)
      end

      private def rewrite(node : ExecutionPlan) : ExecutionPlan
        kids = node.children
        current = if kids.empty?
                    node
                  else
                    changed = false
                    new_kids = Array(ExecutionPlan).new(kids.size)
                    kids.each do |c|
                      opt_c = rewrite(c)
                      changed = true unless opt_c.same?(c)
                      new_kids << opt_c
                    end
                    changed ? node.with_new_children(new_kids) : node
                  end

        if current.is_a?(Physical::LimitExec) && current.skip == 0_i64 && (fetch = current.fetch)
          pushed = push_into_filter(current.input, fetch)
          return current.with_new_children([pushed]) unless pushed.same?(current.input)
        end

        current
      end

      private def push_into_filter(node : ExecutionPlan, fetch : Int64) : ExecutionPlan
        case node
        when Physical::FilterExec
          eff_fetch = if existing = node.fetch
                        Math.min(existing, fetch)
                      else
                        fetch
                      end
          return node if node.fetch == eff_fetch
          Physical::FilterExec.new(node.input, node.predicate, node.compact_threshold, eff_fetch)
        when Physical::ProjectionExec
          inner = push_into_filter(node.input, fetch)
          inner.same?(node.input) ? node : node.with_new_children([inner])
        else
          node
        end
      end
    end

    # 1a3. Builds the hash table on the smaller input of an `Inner` `HashJoinExec`
    #      based on `estimated_row_count` (preserving output column order).
    struct OptimizeJoinBuildSide
      include PhysicalOptimizerRule

      def name : String
        "optimize_join_build_side"
      end

      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        rewrite(plan)
      end

      private def rewrite(node : ExecutionPlan) : ExecutionPlan
        kids = node.children
        current = if kids.empty?
                    node
                  else
                    changed = false
                    new_kids = Array(ExecutionPlan).new(kids.size)
                    kids.each do |c|
                      opt_c = rewrite(c)
                      changed = true unless opt_c.same?(c)
                      new_kids << opt_c
                    end
                    changed ? node.with_new_children(new_kids) : node
                  end

        if current.is_a?(Physical::HashJoinExec) &&
           current.join_type.inner? &&
           !current.build_left? &&
           current.left.boundedness.bounded?
          left_cost = estimate_build_cost(current.left)
          right_cost = estimate_build_cost(current.right)
          if left_cost && right_cost && left_cost < right_cost
            return Physical::HashJoinExec.new(
              current.left,
              current.right,
              current.left_key_indices,
              current.right_key_indices,
              current.join_type,
              current.full_schema,
              build_left: true,
              preserve_dictionary: current.preserve_dictionary?,
              output_projection: current.output_projection,
            )
          end
        end

        current
      end

      private def estimate_build_cost(plan : ExecutionPlan) : Int64?
        if st = plan.statistics
          if bytes = st.total_byte_size
            return bytes
          end
          if rows = st.row_count
            return rows
          end
        end
        plan.estimated_row_count
      end
    end

    # 1a4. Pushes column projections from `ProjectionExec` and `HashAggregateExec`
    #      directly into an underlying `HashJoinExec#output_projection` so dropped
    #      join-key and unused payload columns are never gathered, retained, or
    #      dict-wrapped per batch.
    struct PushProjectionIntoJoin
      include PhysicalOptimizerRule

      def name : String
        "push_projection_into_join"
      end

      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        rewrite(plan)
      end

      private def rewrite(node : ExecutionPlan) : ExecutionPlan
        kids = node.children
        current = if kids.empty?
                    node
                  else
                    changed = false
                    new_kids = Array(ExecutionPlan).new(kids.size)
                    kids.each do |c|
                      opt_c = rewrite(c)
                      changed = true unless opt_c.same?(c)
                      new_kids << opt_c
                    end
                    changed ? node.with_new_children(new_kids) : node
                  end

        if current.is_a?(Physical::ProjectionExec) && current.input.is_a?(Physical::HashJoinExec)
          return push_projection(current, current.input.as(Physical::HashJoinExec))
        elsif current.is_a?(Physical::HashAggregateExec) && current.input.is_a?(Physical::HashJoinExec)
          return push_aggregate(current, current.input.as(Physical::HashJoinExec))
        end

        current
      end

      private def push_projection(
        proj : Physical::ProjectionExec,
        join : Physical::HashJoinExec,
      ) : ExecutionPlan
        ref_set = Set(Int32).new
        proj.exprs.each do |e|
          return proj unless Querious.collect_column_indices(e, ref_set)
        end

        if ref_set.empty?
          return proj if join.schema.size <= 1
          new_join = project_join(join, [minimal_join_column(join)])
          return proj.with_new_children([new_join])
        end

        return proj unless ref_set.size < join.schema.size

        if (pure = proj.pure_column_indices) &&
           pure.size == ref_set.size &&
           join.schema.project(pure) == proj.schema
          return project_join(join, pure)
        end

        sorted_refs = ref_set.to_a.sort!
        mapping = Hash(Int32, Int32).new(initial_capacity: sorted_refs.size)
        sorted_refs.each_with_index { |old_idx, new_idx| mapping[old_idx] = new_idx }

        new_exprs = Array(PhysicalExpr).new(proj.exprs.size)
        proj.exprs.each do |e|
          remapped = Querious.remap_column_indices(e, mapping)
          return proj unless remapped
          new_exprs << remapped
        end

        new_join = project_join(join, sorted_refs)
        Physical::ProjectionExec.new(new_join, new_exprs, proj.schema)
      end

      private def push_aggregate(
        agg : Physical::HashAggregateExec,
        join : Physical::HashJoinExec,
      ) : ExecutionPlan
        return agg if agg.mode.final?

        ref_set = Set(Int32).new
        agg.group_exprs.each do |ge|
          return agg unless Querious.collect_column_indices(ge, ref_set)
        end
        agg.aggr_specs.each do |spec|
          if ae = spec.arg_expr
            return agg unless Querious.collect_column_indices(ae, ref_set)
          end
          if se = spec.second_arg_expr
            return agg unless Querious.collect_column_indices(se, ref_set)
          end
          if fe = spec.filter_expr
            return agg unless Querious.collect_column_indices(fe, ref_set)
          end
          spec.order_by.each do |oe, _, _|
            return agg unless Querious.collect_column_indices(oe, ref_set)
          end
        end
        if agg.window
          t_idx = agg.time_col_index
          return agg unless t_idx
          ref_set << t_idx
        end

        if ref_set.empty?
          return agg if join.schema.size <= 1
          new_join = project_join(join, [minimal_join_column(join)])
          return agg.with_new_children([new_join])
        end

        return agg unless ref_set.size < join.schema.size

        sorted_refs = ref_set.to_a.sort!
        mapping = Hash(Int32, Int32).new(initial_capacity: sorted_refs.size)
        sorted_refs.each_with_index { |old_idx, new_idx| mapping[old_idx] = new_idx }

        new_join = project_join(join, sorted_refs)
        if w = agg.window
          t_idx = agg.time_col_index.not_nil!
          return agg unless new_join.schema.index_of?(w.time_column) == mapping[t_idx]?
        end

        new_groups = Array(PhysicalExpr).new(agg.group_exprs.size)
        agg.group_exprs.each do |ge|
          remapped = Querious.remap_column_indices(ge, mapping)
          return agg unless remapped
          new_groups << remapped
        end

        new_specs = Array(Physical::PhysicalAggregateSpec).new(agg.aggr_specs.size)
        agg.aggr_specs.each do |spec|
          new_arg = if ae = spec.arg_expr
                      remapped = Querious.remap_column_indices(ae, mapping)
                      return agg unless remapped
                      remapped
                    else
                      nil
                    end
          new_sec = if se = spec.second_arg_expr
                      remapped = Querious.remap_column_indices(se, mapping)
                      return agg unless remapped
                      remapped
                    else
                      nil
                    end
          new_filter = if fe = spec.filter_expr
                         remapped = Querious.remap_column_indices(fe, mapping)
                         return agg unless remapped
                         remapped
                       else
                         nil
                       end
          new_order = Array({PhysicalExpr, Bool, Bool}).new(spec.order_by.size)
          spec.order_by.each do |oe, asc, nf|
            remapped = Querious.remap_column_indices(oe, mapping)
            return agg unless remapped
            new_order << {remapped, asc, nf}
          end
          new_specs << Physical::PhysicalAggregateSpec.new(
            spec.func,
            new_arg,
            spec.output_name,
            arg_type: spec.arg_type,
            state_indices: spec.state_indices,
            quantile: spec.quantile,
            delimiter: spec.delimiter,
            second_arg_expr: new_sec,
            second_arg_type: spec.second_arg_type,
            filter_expr: new_filter,
            order_by: new_order,
            udaf: spec.udaf,
          )
        end

        Physical::HashAggregateExec.new(
          new_join,
          new_groups,
          new_specs,
          agg.schema,
          agg.window,
          agg.mode,
          agg.emit_mode,
          agg.operator_id,
        )
      end

      private def project_join(join : Physical::HashJoinExec, indices : Array(Int32)) : Physical::HashJoinExec
        composed = if existing = join.output_projection
                     indices.map { |i| existing[i] }
                   else
                     indices
                   end
        Physical::HashJoinExec.new(
          join.left,
          join.right,
          join.left_key_indices,
          join.right_key_indices,
          join.join_type,
          join.full_schema,
          build_left: join.build_left?,
          preserve_dictionary: join.preserve_dictionary?,
          output_projection: composed,
        )
      end

      private def minimal_join_column(join : Physical::HashJoinExec) : Int32
        left_width = join.left.schema.size
        if existing = join.output_projection
          existing.each_with_index do |orig, i|
            is_probe = join.build_left? ? orig >= left_width : orig < left_width
            return i if is_probe
          end
          return 0
        end
        if join.build_left? && join.right.schema.size > 0 && !(join.join_type.left_semi? || join.join_type.left_anti?)
          left_width
        else
          0
        end
      end
    end

    # 1b. Rewrites single-stage bounded `HashAggregateExec` into two-phase
    #     `Partial -> (Repartition) -> Final` when `target_partitions > 1`
    #     and the input has multiple partitions (or shards `MemorySourceExec`
    #     across `target_partitions` first), shrinking shuffle volume by orders
    #     of magnitude!
    struct CombinePartialFinalAggregate
      include PhysicalOptimizerRule

      def name : String
        "combine_partial_final_aggregate"
      end

      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        rewrite(plan, config.target_partitions)
      end

      private def rewrite(node : ExecutionPlan, target_partitions : Int32) : ExecutionPlan
        # Small-LIMIT streaming filter/projection queries short-circuit after the
        # first few matching batches; fanning out to N partitions with eager
        # CoalescePartitionsExec channels wastes work scanning all partitions.
        # Propagate a soft limit hint to leaf scans so they decode small prefix
        # windows before `LimitExec` closes the stream.
        if node.is_a?(Physical::LimitExec) &&
           (f = node.fetch) &&
           (node.skip + f <= 4096_i64) &&
           streaming_filter_scan_only?(node.input)
          hint = node.skip + f
          if hint > 0_i64
            opt_in = propagate_soft_limit_hint(node.input, hint)
            return opt_in.same?(node.input) ? node : node.with_new_children([opt_in])
          end
          return node
        end

        # Allow any leaf scan operator (MemorySourceExec or custom partitioned scan)
        # to shard itself across `target_partitions`.
        if node.children.empty?
          return target_partitions > 1 ? node.with_target_partitions(target_partitions) : node
        end

        kids = node.children
        current = if kids.empty?
                    node
                  else
                    changed = false
                    new_kids = Array(ExecutionPlan).new(kids.size)
                    kids.each do |c|
                      opt_c = rewrite(c, target_partitions)
                      changed = true unless opt_c.same?(c)
                      new_kids << opt_c
                    end
                    changed ? node.with_new_children(new_kids) : node
                  end

        if target_partitions > 1 &&
           current.is_a?(Physical::HashAggregateExec) &&
           current.mode.single? &&
           current.emit_mode.final? &&
           current.window.nil? &&
           current.input.boundedness.bounded? &&
           current.input.output_partitions > 1 &&
           current.aggr_specs.all?(&.supports_partial_merge?)
          return split_partial_final(current)
        end

        current
      end

      private def streaming_filter_scan_only?(node : ExecutionPlan) : Bool
        return true if node.children.empty?
        case node
        when Physical::FilterExec, Physical::ProjectionExec, Physical::LimitExec
          node.children.all? { |c| streaming_filter_scan_only?(c) }
        else
          false
        end
      end

      private def propagate_soft_limit_hint(node : ExecutionPlan, hint : Int64) : ExecutionPlan
        return node.with_soft_limit_hint(hint) if node.children.empty?
        kids = node.children
        changed = false
        new_kids = Array(ExecutionPlan).new(kids.size)
        kids.each do |c|
          opt_c = propagate_soft_limit_hint(c, hint)
          changed = true unless opt_c.same?(c)
          new_kids << opt_c
        end
        changed ? node.with_new_children(new_kids) : node
      end

      private def split_partial_final(agg : Physical::HashAggregateExec) : ExecutionPlan
        # Build intermediate Partial schema: [group_keys..., state_cols...]
        partial_fields = [] of Columnar::Field
        final_groups = [] of PhysicalExpr

        agg.group_exprs.each_with_index do |ge, idx|
          f = agg.schema[idx]
          partial_fields << f
          final_groups << PhysicalColumn.new(f.name, idx, f.data_type, f.nullable?)
        end

        final_specs = [] of Physical::PhysicalAggregateSpec
        agg.aggr_specs.each_with_index do |spec, a_idx|
          st_indices = [] of Int32
          spec.state_types.each_with_index do |st_dt, s_idx|
            col_idx = partial_fields.size
            st_indices << col_idx
            partial_fields << Columnar::Field.new("__state_#{a_idx}_#{s_idx}", st_dt, nullable: true)
          end
          final_specs << Physical::PhysicalAggregateSpec.new(
            spec.func,
            nil,
            spec.output_name,
            arg_type: spec.arg_type,
            state_indices: st_indices,
            quantile: spec.quantile,
            delimiter: spec.delimiter,
            second_arg_type: spec.second_arg_type,
            udaf: spec.udaf,
          )
        end

        partial_schema = Columnar::Schema.new(partial_fields)
        partial_exec = Physical::HashAggregateExec.new(
          agg.input,
          agg.group_exprs,
          agg.aggr_specs,
          partial_schema,
          nil,
          Physical::AggregateMode::Partial
        )
        Physical::HashAggregateExec.new(
          partial_exec,
          final_groups,
          final_specs,
          agg.schema,
          nil,
          Physical::AggregateMode::Final
        )
      end
    end

    # 2. Enforces operator `required_input_distribution` by inserting
    #    `RepartitionExec` (Hash) and `CoalescePartitionsExec` (SinglePartition)
    #    only where needed.
    struct EnforceDistribution
      include PhysicalOptimizerRule

      def name : String
        "enforce_distribution"
      end

      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        enforce(plan, config, single_partition_hint: false)
      end

      private def enforce(
        node : ExecutionPlan,
        config : PhysicalOptimizerConfig,
        single_partition_hint : Bool,
      ) : ExecutionPlan
        kids = node.children
        return node if kids.empty?

        reqs = node.required_input_distribution
        changed = false
        new_kids = Array(ExecutionPlan).new(kids.size)

        kids.each_with_index do |child, idx|
          req = reqs[idx]
          child_single_hint = case req
                              when Distribution::SinglePartition
                                true
                              when Distribution::Unspecified
                                single_partition_hint && kids.size == 1
                              else
                                false
                              end
          opt_child = enforce(child, config, single_partition_hint: child_single_hint)

          adjusted = case req
                     when Distribution::SinglePartition
                       if opt_child.output_partitions > 1
                         Physical::CoalescePartitionsExec.new(opt_child)
                       else
                         opt_child
                       end
                     when Distribution::HashPartitioned
                       # When a bounded two-phase Final HashAggregate feeds an upstream
                       # SinglePartition consumer (e.g. SortExec / GlobalLimitExec) and its
                       # Partial input has already locally collapsed each partition to a
                       # bounded group table, coalesce directly into a single Final partition
                       # instead of fanning out through RepartitionExec(Hash, N) -> N Final
                       # hash tables -> CoalescePartitionsExec.
                       if single_partition_hint &&
                          node.is_a?(Physical::HashAggregateExec) &&
                          node.mode.final? &&
                          opt_child.is_a?(Physical::HashAggregateExec) &&
                          opt_child.mode.partial? &&
                          opt_child.boundedness.bounded? &&
                          opt_child.output_partitions > 1 &&
                          ((est = opt_child.estimated_row_count).nil? || est <= 65_536_i64)
                         Physical::CoalescePartitionsExec.new(opt_child)
                       else
                         # Avoid fanning a small M-partition input out to N >> M hash
                         # partitions (e.g. 3 Vortex chunks -> 18 Final aggregate partitions,
                         # or a 1-partition bounded scan -> 18 partitions for a single-input
                         # HashAggregateExec where all keys already live on partition 0).
                         eff_hash_parts = if opt_child.output_partitions > 1
                                            Math.min(config.target_partitions, opt_child.output_partitions)
                                          elsif kids.size == 1 && opt_child.boundedness.bounded?
                                            1
                                          else
                                            config.target_partitions
                                          end
                         if eff_hash_parts > 1 && !same_hash_partitioning?(opt_child.output_partitioning, req.exprs, eff_hash_parts)
                           Physical::RepartitionExec.new(
                             opt_child,
                             Partitioning::Hash.new(req.exprs, eff_hash_parts)
                           )
                         else
                           opt_child
                         end
                       end
                     else
                       opt_child
                     end

          changed = true unless adjusted.same?(child)
          new_kids << adjusted
        end

        changed ? node.with_new_children(new_kids) : node
      end

      private def same_hash_partitioning?(
        part : Partitioning,
        exprs : Array(PhysicalExpr),
        target_partitions : Int32,
      ) : Bool
        return false unless part.is_a?(Partitioning::Hash)
        part.partition_count == target_partitions &&
          part.exprs.map(&.to_s) == exprs.map(&.to_s)
      end
    end

    # 3. Enforces operator `required_input_ordering` (inserting `SortExec` where
    #    needed, e.g. for `SortMergeJoinExec` or `BoundedWindowAggExec`) and
    #    eliminates redundant `SortExec` operators when input ordering already
    #    satisfies the required sort keys.
    struct EnforceSorting
      include PhysicalOptimizerRule

      def name : String
        "enforce_sorting"
      end

      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        rewrite(plan)
      end

      private def rewrite(node : ExecutionPlan) : ExecutionPlan
        kids = node.children
        current = if kids.empty?
                    node
                  else
                    reqs = node.required_input_ordering
                    changed = false
                    new_kids = Array(ExecutionPlan).new(kids.size)
                    kids.each_with_index do |c, idx|
                      opt_c = rewrite(c)
                      if idx < reqs.size && (req_order = reqs[idx]) && !req_order.empty?
                        existing = opt_c.output_ordering
                        unless existing && satisfies?(existing, req_order)
                          opt_c = Physical::SortExec.new(opt_c, req_order)
                        end
                      end
                      changed = true unless opt_c.same?(c)
                      new_kids << opt_c
                    end
                    changed ? node.with_new_children(new_kids) : node
                  end

        if current.is_a?(Physical::SortExec)
          if existing = current.input.output_ordering
            if satisfies?(existing, current.exprs)
              return current.input
            end
          end
        end

        current
      end

      private def satisfies?(
        existing : Array(Physical::PhysicalSortExpr),
        required : Array(Physical::PhysicalSortExpr),
      ) : Bool
        return false if existing.size < required.size
        required.each_with_index do |req, i|
          ex = existing[i]
          return false unless ex.expr.to_s == req.expr.to_s &&
                              ex.asc? == req.asc? &&
                              ex.nulls_first? == req.nulls_first?
        end
        true
      end
    end

    # 4. Shortcuts global `COUNT(*)` over a leaf source (or pure projection over
    #    a leaf source) with exact `TableStatistics#row_count` into a single-row
    #    `ValuesExec`, avoiding a full table scan.
    struct AggregateStatistics
      include PhysicalOptimizerRule

      def name : String
        "aggregate_statistics"
      end

      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        rewrite(plan)
      end

      private def rewrite(node : ExecutionPlan) : ExecutionPlan
        kids = node.children
        current = if kids.empty?
                    node
                  else
                    changed = false
                    new_kids = Array(ExecutionPlan).new(kids.size)
                    kids.each do |c|
                      opt_c = rewrite(c)
                      changed = true unless opt_c.same?(c)
                      new_kids << opt_c
                    end
                    changed ? node.with_new_children(new_kids) : node
                  end

        if current.is_a?(Physical::HashAggregateExec) &&
           current.mode.single? &&
           current.emit_mode.final? &&
           current.window.nil? &&
           current.group_exprs.empty? &&
           current.aggr_specs.size == 1 &&
           current.aggr_specs[0].func.count_all? &&
           current.aggr_specs[0].filter_expr.nil?
          if exact_rows = extract_exact_row_count(current.input)
            lit = PhysicalLiteral.new(ScalarValue.from(exact_rows)).as(PhysicalExpr)
            return Physical::ValuesExec.new(current.schema, [[lit]])
          end
        end

        current
      end

      private def extract_exact_row_count(node : ExecutionPlan) : Int64?
        case node
        when Physical::ProjectionExec
          extract_exact_row_count(node.input)
        else
          return nil unless node.children.empty? && node.boundedness.bounded?
          # Ensure no filters were pushed into a scan without updating statistics
          if node.is_a?(Physical::MemorySourceExec)
            return node.statistics.try(&.row_count)
          end
          node.statistics.try(&.row_count)
        end
      end
    end

    # 5. Inserts `CoalesceBatchesExec` above selective operators (`FilterExec`,
    #    `HashJoinExec`) when `config.coalesce_batches?` is enabled so downstream
    #    vectorized operators receive fuller batches.
    struct CoalesceBatches
      include PhysicalOptimizerRule

      def name : String
        "coalesce_batches"
      end

      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        return plan unless config.coalesce_batches?
        rewrite(plan, config.batch_size)
      end

      private def rewrite(node : ExecutionPlan, batch_size : Int32) : ExecutionPlan
        kids = node.children
        current = if kids.empty?
                    node
                  else
                    changed = false
                    new_kids = Array(ExecutionPlan).new(kids.size)
                    kids.each do |c|
                      opt_c = rewrite(c, batch_size)
                      changed = true unless opt_c.same?(c)
                      new_kids << opt_c
                    end
                    changed ? node.with_new_children(new_kids) : node
                  end

        if current.is_a?(Physical::FilterExec) || current.is_a?(Physical::HashJoinExec)
          return Physical::CoalesceBatchesExec.new(current, target_batch_size: batch_size)
        end
        current
      end
    end

    # 6. Pushes `with_preserve_dictionary(true)` from dictionary-aware
    #    `HashAggregateExec` nodes (1 or 2 plain `PhysicalColumn` group keys
    #    where all aggregate expressions are dictionary-safe) down through
    #    verified pass-through operators into leaf scans and small-build
    #    `HashJoinExec`s so low-cardinality UTF-8 columns stay zero-copy
    #    `DictionaryArray`s end-to-end while `HashAggregateExec` still emits
    #    exact `Utf8ViewArray`s matching its output schema.
    struct PushDictionaryPreservation
      include PhysicalOptimizerRule

      def name : String
        "push_dictionary_preservation"
      end

      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        rewrite(plan)
      end

      private def rewrite(node : ExecutionPlan) : ExecutionPlan
        kids = node.children
        current = if kids.empty?
                    node
                  else
                    changed = false
                    new_kids = Array(ExecutionPlan).new(kids.size)
                    kids.each do |c|
                      opt_c = rewrite(c)
                      changed = true unless opt_c.same?(c)
                      new_kids << opt_c
                    end
                    changed ? node.with_new_children(new_kids) : node
                  end

        if current.is_a?(Physical::HashAggregateExec) && eligible_for_dictionary_preservation?(current)
          pushed_input = current.input.with_preserve_dictionary(true)
          return current.with_new_children([pushed_input]) unless pushed_input.same?(current.input)
        end

        current
      end

      private def eligible_for_dictionary_preservation?(agg : Physical::HashAggregateExec) : Bool
        return false unless agg.window.nil? && agg.emit_mode.final? && !agg.mode.final?
        gsize = agg.group_exprs.size
        return false unless gsize == 1 || gsize == 2
        return false unless agg.group_exprs.all?(&.is_a?(PhysicalColumn))
        return false unless agg.group_exprs.any? do |ge|
                              k = ge.data_type.kind
                              k.utf8_view? || k.binary_view? || k.dictionary?
                            end

        agg.aggr_specs.all? do |spec|
          next false unless spec.order_by.empty?
          if fexpr = spec.filter_expr
            next false unless Querious.expr_safe_for_dictionary?(fexpr)
          end
          if spec.func.count_all?
            true
          elsif spec.func.count?
            arg = spec.arg_expr
            arg.nil? || arg.is_a?(PhysicalColumn) || Querious.expr_safe_for_dictionary?(arg)
          else
            arg_ok = (arg = spec.arg_expr).nil? || Querious.expr_safe_for_dictionary?(arg)
            sec_ok = (sec = spec.second_arg_expr).nil? || Querious.expr_safe_for_dictionary?(sec)
            arg_ok && sec_ok
          end
        end
      end
    end
  end
end
