require "./optimizer"
require "./rules"

module QueryFlow
  # Join-focused logical optimization rules (`ReorderCrossJoins`, `DeriveDisjunctFilters`, `PushJoinFilter`).
  module OptimizerRules
    # Reorders comma-style inner joins (`FROM a, b, c WHERE ...`) so relations
    # are joined along equi-join predicates instead of forming cross products
    # between neighbours that merely happen to be adjacent in the `FROM` clause.
    #
    # Starting from the first relation, repeatedly joins the next relation (in
    # `FROM` order) connected to those already joined. A filtered table known to
    # be smaller than one already joined goes first, as it usually discards rows
    # that later joins would otherwise carry. The plan is left untouched unless
    # this removes a cross product, or changes the order without needing any.
    struct ReorderCrossJoins
      include OptimizerRule

      # Creates a `ReorderCrossJoins` rule instance.
      def initialize
      end

      # Returns `"reorder_cross_joins"`.
      def name : String
        "reorder_cross_joins"
      end

      # Rewrites `plan` bottom-up, reordering comma-style cross joins along equi-join edges.
      def rewrite(plan : LogicalPlan) : LogicalPlan
        rewrite_node(plan)
      end

      # Recursively rewrites children and attempts to reorder `Filter(CrossJoin)` nodes.
      private def rewrite_node(node : LogicalPlan) : LogicalPlan
        current = OptimizerRules.rewrite_children(node) { |c| rewrite_node(c) }
        return current unless current.is_a?(Plan::Filter) && current.input.is_a?(Plan::CrossJoin)
        reorder(current, current.input.as(Plan::CrossJoin)) || current
      end

      # Flattens a `CrossJoin` tree under `filter`, orders relations along equi-join edges,
      # and returns a replacement plan (or `nil` if no improvement is possible).
      private def reorder(filter : Plan::Filter, cross : Plan::CrossJoin) : LogicalPlan?
        return nil if cross.boundedness.unbounded?
        out_names = cross.schema.column_names
        # Columns are tracked by output name, so names must be unambiguous.
        return nil unless out_names.uniq.size == out_names.size

        relations = [] of LogicalPlan
        relation_names = [] of Array(String)
        flatten(cross, out_names, relations, relation_names)
        count = relations.size
        return nil if count < 3

        owner = {} of String => Int32
        types = {} of String => Arrow::DataType
        relation_names.each_with_index do |names, idx|
          names.each_with_index do |col, ci|
            owner[col] = idx
            types[col] = relations[idx].schema[ci].data_type
          end
        end

        edges = [] of {Int32, Int32, String, String}
        residual = [] of LogicalExpr
        filter.predicate.split_conjuncts.each do |conj|
          if conj.is_a?(BinaryExpr) && conj.op.eq? &&
             (l = conj.left).is_a?(ColumnExpr) && (r = conj.right).is_a?(ColumnExpr) &&
             (lo = owner[l.name]?) && (ro = owner[r.name]?) && lo != ro &&
             types[l.name] == types[r.name]
            edges << {lo, ro, l.name, r.name}
          else
            residual << conj
          end
        end
        return nil if edges.empty?

        sizes = relations.map { |rel| row_count(rel) }
        filtered = relations.map { |rel| filtered?(rel) }
        residual.each do |conj|
          tables = conj.referenced_columns.map { |col| owner[col]? }.uniq!
          if tables.size == 1 && (idx = tables.first)
            filtered[idx] = true
          end
        end

        from_order = (0...count).to_a
        order = connected_order(count, edges, sizes, filtered)
        needed = cross_products(order, edges)
        return nil unless needed < cross_products(from_order, edges) || (needed == 0 && order != from_order)

        inputs = relations.map_with_index { |rel, idx| rename(rel, relation_names[idx]) }
        joined = Set{order[0]}
        plan = inputs[order[0]]
        order.skip(1).each do |idx|
          keys = [] of {String, String}
          edges.each do |lo, ro, l, r|
            if ro == idx && joined.includes?(lo)
              keys << {l, r}
            elsif lo == idx && joined.includes?(ro)
              keys << {r, l}
            end
          end
          plan = if keys.empty?
                   Plan::CrossJoin.new(plan, inputs[idx], cross.right_suffix)
                 else
                   Plan::Join.new(plan, inputs[idx], keys, JoinType::Inner, right_suffix: cross.right_suffix)
                 end
          joined << idx
        end

        if rem = LogicalExpr.combine_conjuncts(residual)
          plan = Plan::Filter.new(plan, rem)
        end
        # Restore the original column order.
        Plan::Projection.new(plan, out_names.map { |n| ColumnExpr.new(n).as(LogicalExpr) })
      end

      # Recursively collects leaf relations and their disambiguated output column names from `node`.
      private def flatten(
        node : LogicalPlan,
        names : Array(String),
        relations : Array(LogicalPlan),
        relation_names : Array(Array(String)),
      ) : Nil
        if node.is_a?(Plan::CrossJoin)
          width = node.left.schema.size
          flatten(node.left, names[0, width], relations, relation_names)
          flatten(node.right, names[width..], relations, relation_names)
        else
          relations << node
          relation_names << names
        end
      end

      # Computes a greedy connected join order starting from relation 0, preferring smaller filtered tables.
      private def connected_order(
        count : Int32,
        edges : Array({Int32, Int32, String, String}),
        sizes : Array(Int64?),
        filtered : Array(Bool),
      ) : Array(Int32)
        order = [0]
        remaining = (1...count).to_a
        until remaining.empty?
          candidates = remaining.select { |idx| connected?(idx, order, edges) }
          largest = order.max_of { |idx| sizes[idx] || 0_i64 }
          pick = candidates
            .select { |idx| filtered[idx] && (size = sizes[idx]) && size < largest }
            .min_by? { |idx| sizes[idx] || Int64::MAX }
          pick ||= candidates.first? || remaining.first
          remaining.delete(pick)
          order << pick
        end
        order
      end

      # Returns the row count of the table under `relation`, before any filter.
      private def row_count(relation : LogicalPlan) : Int64?
        case relation
        when Plan::TableScan                then relation.provider.statistics.try(&.row_count)
        when Plan::Filter, Plan::Projection then row_count(relation.input)
        end
      end

      # Returns `true` if `relation` already has a filter or pushed-down scan predicate.
      private def filtered?(relation : LogicalPlan) : Bool
        case relation
        when Plan::Filter     then true
        when Plan::TableScan  then !relation.filters.empty?
        when Plan::Projection then filtered?(relation.input)
        else                       false
        end
      end

      # Counts how many join steps in `order` lack an equi-join edge to previously joined relations.
      private def cross_products(order : Array(Int32), edges : Array({Int32, Int32, String, String})) : Int32
        (1...order.size).count { |pos| !connected?(order[pos], order[0, pos], edges) }
      end

      # Returns `true` if relation `idx` shares at least one equi-join edge with `joined`.
      private def connected?(idx : Int32, joined : Array(Int32), edges : Array({Int32, Int32, String, String})) : Bool
        edges.any? { |lo, ro, _, _| (lo == idx && joined.includes?(ro)) || (ro == idx && joined.includes?(lo)) }
      end

      # Gives `relation`'s columns the names they carry in the full join output,
      # so later joins never have to disambiguate them.
      private def rename(relation : LogicalPlan, names : Array(String)) : LogicalPlan
        current = relation.schema.column_names
        return relation if current == names
        Plan::Projection.new(relation, current.map_with_index { |col, i|
          expr = ColumnExpr.new(col)
          (col == names[i] ? expr : expr.alias(names[i])).as(LogicalExpr)
        })
      end
    end

    # Derives single-table filters from an `OR` that spans several joined tables,
    # so each table can be filtered before joining. For example
    #
    #     (a.x = 1 AND b.y = 2) OR (a.x = 3 AND b.y = 4)
    #
    # can only hold if `a.x = 1 OR a.x = 3` and `b.y = 2 OR b.y = 4`. These are
    # added next to the original predicate, which still decides the result, and
    # `FilterPushdown` then moves them to their tables.
    struct DeriveDisjunctFilters
      include OptimizerRule

      # Creates a `DeriveDisjunctFilters` rule instance.
      def initialize
      end

      # Returns `"derive_disjunct_filters"`.
      def name : String
        "derive_disjunct_filters"
      end

      # Returns `true` so derived predicates are added only on the optimizer's first pass.
      def once? : Bool
        true
      end

      # Rewrites `plan` bottom-up, conjoining derived single-table `OR` filters to multi-table `Filter` nodes.
      def rewrite(plan : LogicalPlan) : LogicalPlan
        current = OptimizerRules.rewrite_children(plan) { |c| rewrite(c) }
        return current unless current.is_a?(Plan::Filter)

        conjuncts = current.predicate.split_conjuncts
        disjunctions = conjuncts.map { |conj| split_disjuncts(conj) }.select { |parts| parts.size > 1 }
        return current if disjunctions.empty?

        tables = {} of String => Int32
        assign_tables(current.input, current.schema.column_names, tables, 0)
        derived = disjunctions.flat_map { |parts| derive(parts, tables) }.reject { |expr| conjuncts.includes?(expr) }
        return current if derived.empty?
        Plan::Filter.new(current.input, LogicalExpr.combine_conjuncts(conjuncts + derived).not_nil!)
      end

      # Extracts per-table `OR` predicates implied by every branch of `disjuncts`.
      private def derive(disjuncts : Array(LogicalExpr), tables : Hash(String, Int32)) : Array(LogicalExpr)
        # For each disjunct, its conjuncts grouped by the one table they need.
        by_table = disjuncts.map do |disjunct|
          groups = {} of Int32 => Array(LogicalExpr)
          disjunct.split_conjuncts.each do |conj|
            next if volatile?(conj)
            used = conj.referenced_columns.map { |col| tables[col]? }.uniq!
            if used.size == 1 && (table = used.first)
              (groups[table] ||= [] of LogicalExpr) << conj
            end
          end
          groups
        end

        spanned = disjuncts.flat_map { |disjunct| disjunct.referenced_columns.map { |col| tables[col]? } }.uniq!
        return [] of LogicalExpr if spanned.size < 2

        by_table.first.keys.select { |table| by_table.all?(&.has_key?(table)) }.map do |table|
          by_table
            .map { |groups| LogicalExpr.combine_conjuncts(groups[table]).not_nil! }
            .uniq!
            .reduce { |l, r| BinaryExpr.new(l, BinaryOp::Or, r).as(LogicalExpr) }
        end
      end

      # Flattens a tree of `OR` expressions into its constituent disjuncts.
      private def split_disjuncts(expr : LogicalExpr) : Array(LogicalExpr)
        return [expr] of LogicalExpr unless expr.is_a?(BinaryExpr) && expr.op.or?
        split_disjuncts(expr.left) + split_disjuncts(expr.right)
      end

      # Returns `true` if `expr` contains any volatile `ScalarUdfExpr`.
      private def volatile?(expr : LogicalExpr) : Bool
        found = false
        expr.transform_up do |node|
          found = true if node.is_a?(ScalarUdfExpr) && node.udf.volatile?
          node
        end
        found
      end

      # Numbers the joined tables under `node` and maps each of their output
      # columns, named `names` at the top, to its table. Returns the next number.
      private def assign_tables(node : LogicalPlan, names : Array(String), tables : Hash(String, Int32), number : Int32) : Int32
        case node
        when Plan::Filter
          assign_tables(node.input, names, tables, number)
        when Plan::CrossJoin
          assign_sides(node.left, node.right, names, tables, number)
        when Plan::Join
          return assign_tables(node.left, names, tables, number) if node.join_type.left_semi? || node.join_type.left_anti?
          assign_sides(node.left, node.right, names, tables, number)
        else
          names.each { |name| tables[name] = number }
          number + 1
        end
      end

      # Assigns table numbers to `left` and `right` join inputs using their slice of `names`.
      private def assign_sides(left, right, names : Array(String), tables : Hash(String, Int32), number : Int32) : Int32
        width = left.schema.size
        number = assign_tables(left, names[0, width], tables, number)
        assign_tables(right, names[width..], tables, number)
      end
    end

    # Pushes join `ON` predicates that reference only one input down into that
    # input whenever unmatched rows of that input are discarded anyway:
    # the right side of `LEFT`, the left side of `RIGHT`, and both sides of
    # `INNER` joins. Outer joins left with only equi-keys can then use a hash
    # join instead of a nested loop.
    struct PushJoinFilter
      include OptimizerRule

      # Creates a `PushJoinFilter` rule instance.
      def initialize
      end

      # Returns `"push_join_filter"`.
      def name : String
        "push_join_filter"
      end

      # Rewrites `plan` bottom-up, pushing single-side join `ON` filters into eligible join inputs.
      def rewrite(plan : LogicalPlan) : LogicalPlan
        rewrite_node(plan)
      end

      # Recursively rewrites children and splits single-side conjuncts out of `Plan::Join#filter`.
      private def rewrite_node(node : LogicalPlan) : LogicalPlan
        current = OptimizerRules.rewrite_children(node) { |c| rewrite_node(c) }
        return current unless current.is_a?(Plan::Join) && current.interval.nil? && (filter = current.filter)

        type = current.join_type
        push_left = type.inner? || type.right?
        push_right = type.inner? || type.left?
        return current unless push_left || push_right

        left_schema = current.left.schema
        right_names = current.right_output_names
        left_preds = [] of LogicalExpr
        right_preds = [] of LogicalExpr
        residual = [] of LogicalExpr

        filter.split_conjuncts.each do |conj|
          has_cols = false
          all_left = true
          all_right = true
          conj.each_referenced_column do |col|
            has_cols = true
            # Left columns win: right duplicates are always suffixed in the join output.
            if left_schema.index_of?(col)
              all_right = false
            else
              all_left = false
              all_right = false unless right_names.includes?(col)
            end
          end

          if has_cols && all_left && push_left
            left_preds << conj
          elsif has_cols && all_right && push_right
            right_preds << to_right_input(conj, right_names, current.right.schema)
          else
            residual << conj
          end
        end

        # A join needs at least one key or predicate of its own.
        return current if (left_preds.empty? && right_preds.empty?) || (current.on.empty? && residual.empty?)

        Plan::Join.new(
          filtered(current.left, left_preds),
          filtered(current.right, right_preds),
          current.on,
          type,
          nil,
          current.right_suffix,
          LogicalExpr.combine_conjuncts(residual),
        )
      end

      # Wraps `input` in a `Plan::Filter` when `preds` is non-empty, otherwise returns `input`.
      private def filtered(input : LogicalPlan, preds : Array(LogicalExpr)) : LogicalPlan
        pred = LogicalExpr.combine_conjuncts(preds)
        pred ? Plan::Filter.new(input, pred) : input
      end

      # Rewrites disambiguated right-side column names in `expr` back to `right`'s original column names.
      private def to_right_input(expr : LogicalExpr, right_names : Array(String), right : Arrow::Schema) : LogicalExpr
        expr.transform_up do |e|
          if e.is_a?(ColumnExpr) && (idx = right_names.index(e.name)) && right[idx].name != e.name
            ColumnExpr.new(right[idx].name)
          else
            e
          end
        end
      end
    end
  end
end
