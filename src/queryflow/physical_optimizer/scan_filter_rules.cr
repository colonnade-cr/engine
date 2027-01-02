require "./physical_optimizer"
require "../physical_plan/runtime_filter"

module QueryFlow
  # Scan-level and runtime-filter physical optimization rules.
  module PhysicalOptimizerRules
    # Moves `FilterExec` predicates into scans that support them through
    # `ExecutionPlan#with_row_filter`, so that these need not decode the other
    # columns of rows that are filtered out.
    #
    # ```
    # rule = QueryFlow::PhysicalOptimizerRules::PushFilterIntoScan.new
    # rule.optimize(plan, config)
    # ```
    struct PushFilterIntoScan
      include PhysicalOptimizerRule

      # Creates a `PushFilterIntoScan` rule instance.
      def initialize
      end

      # Returns `"push_filter_into_scan"`.
      def name : String
        "push_filter_into_scan"
      end

      # Rewrites `plan` bottom-up, replacing filters directly above scans.
      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        children = plan.children
        optimized = children.map { |child| optimize(child, config).as(ExecutionPlan) }
        changed = optimized.zip(children).any? { |(new_child, old_child)| !new_child.same?(old_child) }
        plan = plan.with_new_children(optimized) if changed

        if plan.is_a?(Physical::FilterExec) && plan.fetch.nil? && plan.input.children.empty?
          return plan.input.with_row_filter(plan.predicate) || plan
        end
        plan
      end
    end

    # Lets hash joins pass the keys of their build side to scans on their probe
    # side, which then skip rows that cannot match.
    #
    # Only applies when the build side is expected to hold a minority of the keys,
    # as the scans have to wait for it.
    #
    # ```
    # rule = QueryFlow::PhysicalOptimizerRules::PushRuntimeJoinFilters.new
    # rule.optimize(plan, config)
    # ```
    struct PushRuntimeJoinFilters
      include PhysicalOptimizerRule

      # Largest estimated share of matching probe rows worth filtering for.
      MAX_SELECTIVITY = 0.5

      # Creates a `PushRuntimeJoinFilters` rule instance.
      def initialize
      end

      # Returns `"push_runtime_join_filters"`.
      def name : String
        "push_runtime_join_filters"
      end

      # Rewrites `plan` top-down, so filters of outer joins reach the inputs of inner ones.
      def optimize(plan : ExecutionPlan, config : PhysicalOptimizerConfig) : ExecutionPlan
        plan = add_filters(plan) if plan.is_a?(Physical::HashJoinExec)
        children = plan.children
        return plan if children.empty?
        optimized = children.map { |child| optimize(child, config).as(ExecutionPlan) }
        changed = optimized.zip(children).any? { |(new_child, old_child)| !new_child.same?(old_child) }
        changed ? plan.with_new_children(optimized) : plan
      end

      # Inspects `join` and attaches runtime filters to probe-side scans for each
      # selective equi-join key.
      private def add_filters(join : Physical::HashJoinExec) : ExecutionPlan
        build, probe = join.build_left? ? {join.left, join.right} : {join.right, join.left}
        build_keys, probe_keys = join.left_key_indices, join.right_key_indices
        build_keys, probe_keys = probe_keys, build_keys unless join.build_left?
        return join unless join.discards_unmatched_probe_rows?
        return join unless build.boundedness.bounded? && probe.boundedness.bounded? && build.output_partitions == 1

        sources = [] of Physical::RuntimeFilterSource
        build_keys.each_with_index do |build_key, i|
          probe_key = probe_keys[i]
          kind = build.schema[build_key].data_type.kind
          next unless kind == probe.schema[probe_key].data_type.kind && Physical::RuntimeFilter.supported?(kind)
          selectivity = estimate_selectivity(build, build_key, probe, probe_key)
          next unless selectivity && selectivity <= MAX_SELECTIVITY

          source = Physical::RuntimeFilterSource.new(i)
          if filtered = push(probe, Physical::RuntimeFilterTarget.new(source.id, probe_key, selectivity))
            probe = filtered
            sources << source
          end
        end
        sources.empty? ? join : join.with_runtime_filters(sources, probe)
      end

      # Estimates the share of probe rows whose key is on the build side.
      private def estimate_selectivity(build : ExecutionPlan, build_key : Int32, probe : ExecutionPlan, probe_key : Int32) : Float64?
        keys = estimate_keys(build, build_key)
        build_domain = build.column_domain(build_key)
        probe_domain = probe.column_domain(probe_key)
        return nil unless keys && build_domain && probe_domain
        # Domains may be overestimated, so this uses the smallest one: waiting for a
        # build side takes longer than filtering saves unless that is certain to help.
        all = Math.min(build_domain.join_size(probe_domain), build_domain.distinct)
        all > 0 ? Math.min(1.0, keys / all) : 1.0
      end

      # Estimates the number of distinct values that `node` returns in `column`.
      # That is at most the number of rows of any operator the column passes
      # through, or of any input it was joined to.
      private def estimate_keys(node : ExecutionPlan, column : Int32) : Int64?
        rows = node.statistics.try(&.row_count) || node.estimated_row_count
        below = case node
                when Physical::ProjectionExec
                  node.exprs[column].as?(PhysicalColumn).try { |expr| estimate_keys(node.input, expr.index) }
                when Physical::HashAggregateExec
                  node.group_exprs[column]?.as?(PhysicalColumn).try { |expr| estimate_keys(node.input, expr.index) }
                when Physical::FilterExec, Physical::CoalescePartitionsExec, Physical::CoalesceBatchesExec, Physical::RepartitionExec
                  estimate_keys(node.children[0], column)
                when Physical::HashJoinExec
                  estimate_join_keys(node, column)
                end
        known = [rows, below, node.column_domain(column).try(&.distinct)].compact
        known.min unless known.empty? || (rows.nil? && below.nil?)
      end

      # Estimates the number of distinct values for `column` produced by `join`
      # by combining estimates from its left and right inputs.
      private def estimate_join_keys(join : Physical::HashJoinExec, column : Int32) : Int64?
        source = (projection = join.output_projection) ? projection[column] : column
        width = join.left.schema.size
        type = join.join_type
        if source < width
          return nil if type.right? || type.full?
          own = estimate_keys(join.left, source)
          key = join.left_key_indices.index(source)
          return own unless key && (type.inner? || type.left_semi?)
          other = estimate_keys(join.right, join.right_key_indices[key])
        else
          return nil if type.left? || type.full?
          own = estimate_keys(join.right, source - width)
          key = join.right_key_indices.index(source - width)
          return own unless key && type.inner?
          other = estimate_keys(join.left, join.left_key_indices[key])
        end
        own && other ? Math.min(own, other) : own || other
      end

      # Adds `target`, a filter on an output column of `node`, to every scan below
      # that the column comes from. Returns `nil` if there is none.
      private def push(node : ExecutionPlan, target : Physical::RuntimeFilterTarget) : ExecutionPlan?
        case node
        when Physical::ProjectionExec
          column = node.exprs[target.column].as?(PhysicalColumn)
          column && push_into_input(node, column.index, target)
        when Physical::HashAggregateExec
          column = node.group_exprs[target.column]?.as?(PhysicalColumn)
          return nil unless column && node.window.nil? && node.emit_mode.final?
          push_into_input(node, column.index, target)
        when Physical::FilterExec, Physical::SortExec
          node.fetch.nil? ? push_into_input(node, target.column, target) : nil
        when Physical::CoalescePartitionsExec, Physical::CoalesceBatchesExec, Physical::RepartitionExec
          push_into_input(node, target.column, target)
        when Physical::UnionExec
          push_into_union(node, target)
        when Physical::HashJoinExec
          push_into_join(node, target)
        else
          node.children.empty? ? node.with_runtime_filter(target) : nil
        end
      end

      # Pushes `target` remapped to `column` into a single-child operator's input.
      private def push_into_input(node : ExecutionPlan, column : Int32, target : Physical::RuntimeFilterTarget) : ExecutionPlan?
        push(node.children[0], target.copy_with(column: column)).try { |input| node.with_new_children([input]) }
      end

      # Pushes `target` into each branch of `UnionExec` whose column type matches.
      private def push_into_union(node : Physical::UnionExec, target : Physical::RuntimeFilterTarget) : ExecutionPlan?
        kind = node.schema[target.column].data_type.kind
        left, right = {node.left, node.right}.map do |input|
          push(input, target) if input.schema[target.column].data_type.kind == kind
        end
        node.with_new_children([left || node.left, right || node.right]) if left || right
      end

      # A filter on a join key applies to both inputs: rows with other keys could
      # only contribute to output rows that are dropped anyway.
      private def push_into_join(node : Physical::HashJoinExec, target : Physical::RuntimeFilterTarget) : ExecutionPlan?
        column = (projection = node.output_projection) ? projection[target.column] : target.column
        width = node.left.schema.size
        left_column = right_column = nil
        type = node.join_type
        if column < width
          return nil unless type.inner? || type.left? || type.left_semi? || type.left_anti?
          left_column = column
          node.left_key_indices.index(column).try { |i| right_column = node.right_key_indices[i] }
        else
          return nil unless type.inner? || type.right?
          right_column = column - width
          node.right_key_indices.index(right_column).try { |i| left_column = node.left_key_indices[i] }
        end

        kind = node.full_schema[column].data_type.kind
        left = push_into_side(node.left, left_column, kind, target)
        right = push_into_side(node.right, right_column, kind, target)
        node.with_new_children([left || node.left, right || node.right]) if left || right
      end

      # Pushes `target` into one join input side when `column` is present and matches `kind`.
      private def push_into_side(input : ExecutionPlan, column : Int32?, kind : Arrow::TypeKind, target : Physical::RuntimeFilterTarget) : ExecutionPlan?
        return nil unless column && input.schema[column].data_type.kind == kind
        push(input, target.copy_with(column: column))
      end
    end
  end
end
