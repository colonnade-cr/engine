require "./optimizer"

module QueryFlow
  # Built-in logical query optimization rules used by `LogicalOptimizer.default`.
  module OptimizerRules
    # :nodoc:
    protected def self.rewrite_children(node : LogicalPlan, &) : LogicalPlan
      case node
      when Plan::TableScan, Plan::EmptyRelation, Plan::Values
        node
      when Plan::Projection
        c = (yield node.input).as(LogicalPlan)
        if c.same?(node.input)
          node
        elsif c.schema.same?(node.input.schema)
          node.with_input_preserving_schema(c)
        else
          Plan::Projection.new(c, node.exprs)
        end
      when Plan::Filter
        c = (yield node.input).as(LogicalPlan)
        if c.same?(node.input)
          node
        elsif c.schema.same?(node.input.schema)
          node.with_input_preserving_schema(c)
        else
          Plan::Filter.new(c, node.predicate)
        end
      when Plan::Limit
        c = (yield node.input).as(LogicalPlan)
        c.same?(node.input) ? node : Plan::Limit.new(c, node.skip, node.fetch)
      when Plan::Sort
        c = (yield node.input).as(LogicalPlan)
        c.same?(node.input) ? node : Plan::Sort.new(c, node.exprs)
      when Plan::Aggregate
        c = (yield node.input).as(LogicalPlan)
        if c.same?(node.input)
          node
        elsif c.schema.same?(node.input.schema)
          node.with_input_preserving_schema(c)
        else
          Plan::Aggregate.new(c, node.group_exprs, node.aggr_exprs, node.window, node.emit_mode)
        end
      when Plan::Window
        c = (yield node.input).as(LogicalPlan)
        if c.same?(node.input)
          node
        elsif c.schema.same?(node.input.schema)
          node.with_input_preserving_schema(c)
        else
          Plan::Window.new(c, node.window_exprs)
        end
      when Plan::Distinct
        c = (yield node.input).as(LogicalPlan)
        c.same?(node.input) ? node : Plan::Distinct.new(c)
      when Plan::WatermarkAssign
        c = (yield node.input).as(LogicalPlan)
        c.same?(node.input) ? node : Plan::WatermarkAssign.new(c, node.column, node.max_out_of_orderness_ns)
      when Plan::Unnest
        c = (yield node.input).as(LogicalPlan)
        c.same?(node.input) ? node : Plan::Unnest.new(c, node.column_name, node.output_name)
      when Plan::SharedCte
        c = (yield node.input).as(LogicalPlan)
        c.same?(node.input) ? node : Plan::SharedCte.new(node.name, c, node.cte_id, node.consumer_count)
      when Plan::Join
        l = (yield node.left).as(LogicalPlan)
        r = (yield node.right).as(LogicalPlan)
        if l.same?(node.left) && r.same?(node.right)
          node
        elsif l.schema.same?(node.left.schema) && r.schema.same?(node.right.schema)
          node.with_inputs_preserving_schema(l, r)
        else
          Plan::Join.new(l, r, node.on, node.join_type, node.interval, node.right_suffix, node.filter)
        end
      when Plan::CrossJoin
        l = (yield node.left).as(LogicalPlan)
        r = (yield node.right).as(LogicalPlan)
        if l.same?(node.left) && r.same?(node.right)
          node
        elsif l.schema.same?(node.left.schema) && r.schema.same?(node.right.schema)
          node.with_inputs_preserving_schema(l, r)
        else
          Plan::CrossJoin.new(l, r, node.right_suffix)
        end
      when Plan::SetOp
        l = (yield node.left).as(LogicalPlan)
        r = (yield node.right).as(LogicalPlan)
        (l.same?(node.left) && r.same?(node.right)) ? node : Plan::SetOp.new(l, r, node.kind, node.all?)
      else
        kids = node.children
        return node if kids.empty?
        changed = false
        new_kids = kids.map do |k|
          nk = (yield k).as(LogicalPlan)
          changed = true unless nk.same?(k)
          nk
        end
        changed ? node.with_new_children(new_kids) : node
      end
    end

    # 1. Constant folding & boolean simplification + empty-relation pruning.
    struct ConstantFolding
      include OptimizerRule

      # Creates a `ConstantFolding` rule instance.
      def initialize
      end

      # Returns `"constant_folding"`.
      def name : String
        "constant_folding"
      end

      # Rewrites `plan` bottom-up, folding constant expressions and pruning provably empty subtrees.
      def rewrite(plan : LogicalPlan) : LogicalPlan
        rewrite_node(plan)
      end

      # Recursively folds expressions and collapses always-false filters or zero-row limits.
      private def rewrite_node(node : LogicalPlan) : LogicalPlan
        case node
        when Plan::Filter
          new_input = rewrite_node(node.input)
          if new_input.is_a?(Plan::EmptyRelation) && !new_input.produce_one_row?
            return Plan::EmptyRelation.new(node.schema)
          end
          folded = fold_expr(node.predicate)
          if folded.is_a?(LiteralExpr)
            case folded.value.value
            when true  then return new_input
            when false then return Plan::EmptyRelation.new(node.schema)
            when nil   then return Plan::EmptyRelation.new(node.schema)
            end
          end
          if new_input.same?(node.input) && folded.same?(node.predicate)
            node
          else
            Plan::Filter.new(new_input, folded)
          end
        when Plan::Projection
          new_input = rewrite_node(node.input)
          if new_input.is_a?(Plan::EmptyRelation) && !new_input.produce_one_row?
            return Plan::EmptyRelation.new(node.schema)
          end
          orig_exprs = node.exprs
          new_exprs : Array(LogicalExpr)? = nil
          orig_exprs.each_with_index do |e, idx|
            fe = fold_expr(e)
            if !fe.same?(e)
              arr = new_exprs
              unless arr
                arr = Array(LogicalExpr).new(orig_exprs.size)
                idx.times { |k| arr << orig_exprs[k] }
                new_exprs = arr
              end
              arr << fe
            elsif arr = new_exprs
              arr << fe
            end
          end
          if new_exprs.nil? && new_input.same?(node.input)
            node
          else
            Plan::Projection.new(new_input, new_exprs || orig_exprs)
          end
        when Plan::Limit
          new_input = rewrite_node(node.input)
          if (new_input.is_a?(Plan::EmptyRelation) && !new_input.produce_one_row?) || node.fetch == 0_i64
            Plan::EmptyRelation.new(node.schema)
          elsif new_input.same?(node.input)
            node
          else
            Plan::Limit.new(new_input, node.skip, node.fetch)
          end
        when Plan::WatermarkAssign
          new_input = rewrite_node(node.input)
          if new_input.is_a?(Plan::EmptyRelation) && !new_input.produce_one_row?
            Plan::EmptyRelation.new(node.schema)
          elsif new_input.same?(node.input)
            node
          else
            Plan::WatermarkAssign.new(new_input, node.column, node.max_out_of_orderness_ns)
          end
        else
          OptimizerRules.rewrite_children(node) { |child| rewrite_node(child) }
        end
      end

      # Recursively folds constant subexpressions within `expr`.
      private def fold_expr(expr : LogicalExpr) : LogicalExpr
        case expr
        when ColumnExpr, LiteralExpr
          expr
        when BinaryExpr
          nl = fold_expr(expr.left)
          nr = fold_expr(expr.right)
          target = (nl.same?(expr.left) && nr.same?(expr.right)) ? expr : BinaryExpr.new(nl, expr.op, nr)
          fold_binary(target)
        when NotExpr
          ne = fold_expr(expr.expr)
          if lit_expr = ne.as?(LiteralExpr)
            case v = lit_expr.value.value
            when Bool then return LiteralExpr.new(ScalarValue.from(!v))
            when nil  then return LiteralExpr.new(ScalarValue.null(Arrow::DataType.boolean))
            end
          end
          ne.same?(expr.expr) ? expr : NotExpr.new(ne)
        when AliasExpr
          ne = fold_expr(expr.expr)
          ne.same?(expr.expr) ? expr : AliasExpr.new(ne, expr.name)
        when CastExpr
          ne = fold_expr(expr.expr)
          ne.same?(expr.expr) ? expr : CastExpr.new(ne, expr.target_type, expr.strict?)
        when AggregateExpr
          if e = expr.expr
            ne = fold_expr(e)
            ne.same?(e) ? expr : AggregateExpr.new(expr.func, ne, expr.quantile, expr.delimiter)
          else
            expr
          end
        else
          expr.transform_up do |node|
            case node
            when NotExpr
              if lit = node.expr.as?(LiteralExpr)
                case v = lit.value.value
                when Bool then LiteralExpr.new(ScalarValue.from(!v))
                when nil  then LiteralExpr.new(ScalarValue.null(Arrow::DataType.boolean))
                else           node
                end
              else
                node
              end
            when BinaryExpr
              fold_binary(node)
            else
              node
            end
          end
        end
      end

      # Applies boolean short-circuit identities and constant evaluation to a `BinaryExpr`.
      private def fold_binary(node : BinaryExpr) : LogicalExpr
        l = node.left
        r = node.right

        # Boolean short-circuit identities
        if node.op.and?
          if l.is_a?(LiteralExpr)
            return r if l.value.value == true
            return LiteralExpr.new(ScalarValue.from(false)) if l.value.value == false
          end
          if r.is_a?(LiteralExpr)
            return l if r.value.value == true
            return LiteralExpr.new(ScalarValue.from(false)) if r.value.value == false
          end
        elsif node.op.or?
          if l.is_a?(LiteralExpr)
            return LiteralExpr.new(ScalarValue.from(true)) if l.value.value == true
            return r if l.value.value == false
          end
          if r.is_a?(LiteralExpr)
            return LiteralExpr.new(ScalarValue.from(true)) if r.value.value == true
            return l if r.value.value == false
          end
        end

        return node unless l.is_a?(LiteralExpr) && r.is_a?(LiteralExpr)
        lv = l.value.value
        rv = r.value.value

        # Null propagation for non-logical literal binary ops
        if lv.nil? || rv.nil?
          return node if node.op.logical?
          dt = node.op.comparison? ? Arrow::DataType.boolean : l.value.data_type
          return LiteralExpr.new(ScalarValue.null(dt))
        end

        if lv.is_a?(Int64) && rv.is_a?(Int64)
          return fold_int64(lv, rv, node.op) || node
        elsif lv.is_a?(Float64) && rv.is_a?(Float64)
          return fold_float64(lv, rv, node.op) || node
        elsif lv.is_a?(Int32) && rv.is_a?(Int32)
          return fold_int32(lv, rv, node.op) || node
        elsif lv.is_a?(String) && rv.is_a?(String)
          return fold_string(lv, rv, node.op) || node
        end

        node
      end

      # Evaluates a constant `Int64` binary operation `op`, returning `nil` for division by zero or unsupported ops.
      private def fold_int64(a : Int64, b : Int64, op : BinaryOp) : LogicalExpr?
        case op
        when .add? then LiteralExpr.new(ScalarValue.from(a &+ b))
        when .sub? then LiteralExpr.new(ScalarValue.from(a &- b))
        when .mul? then LiteralExpr.new(ScalarValue.from(a &* b))
        when .div? then b == 0 ? nil : LiteralExpr.new(ScalarValue.from(a.tdiv(b)))
        when .eq?  then LiteralExpr.new(ScalarValue.from(a == b))
        when .neq? then LiteralExpr.new(ScalarValue.from(a != b))
        when .lt?  then LiteralExpr.new(ScalarValue.from(a < b))
        when .lte? then LiteralExpr.new(ScalarValue.from(a <= b))
        when .gt?  then LiteralExpr.new(ScalarValue.from(a > b))
        when .gte? then LiteralExpr.new(ScalarValue.from(a >= b))
        else            nil
        end
      end

      # Evaluates a constant `Int32` binary operation `op`, returning `nil` for division by zero or unsupported ops.
      private def fold_int32(a : Int32, b : Int32, op : BinaryOp) : LogicalExpr?
        case op
        when .add? then LiteralExpr.new(ScalarValue.from(a &+ b))
        when .sub? then LiteralExpr.new(ScalarValue.from(a &- b))
        when .mul? then LiteralExpr.new(ScalarValue.from(a &* b))
        when .div? then b == 0 ? nil : LiteralExpr.new(ScalarValue.from(a.tdiv(b)))
        when .eq?  then LiteralExpr.new(ScalarValue.from(a == b))
        when .neq? then LiteralExpr.new(ScalarValue.from(a != b))
        when .lt?  then LiteralExpr.new(ScalarValue.from(a < b))
        when .lte? then LiteralExpr.new(ScalarValue.from(a <= b))
        when .gt?  then LiteralExpr.new(ScalarValue.from(a > b))
        when .gte? then LiteralExpr.new(ScalarValue.from(a >= b))
        else            nil
        end
      end

      # Evaluates a constant `Float64` binary operation `op`, returning `nil` for unsupported ops.
      private def fold_float64(a : Float64, b : Float64, op : BinaryOp) : LogicalExpr?
        case op
        when .add? then LiteralExpr.new(ScalarValue.from(a + b))
        when .sub? then LiteralExpr.new(ScalarValue.from(a - b))
        when .mul? then LiteralExpr.new(ScalarValue.from(a * b))
        when .div? then LiteralExpr.new(ScalarValue.from(a / b))
        when .eq?  then LiteralExpr.new(ScalarValue.from(a == b))
        when .neq? then LiteralExpr.new(ScalarValue.from(a != b))
        when .lt?  then LiteralExpr.new(ScalarValue.from(a < b))
        when .lte? then LiteralExpr.new(ScalarValue.from(a <= b))
        when .gt?  then LiteralExpr.new(ScalarValue.from(a > b))
        when .gte? then LiteralExpr.new(ScalarValue.from(a >= b))
        else            nil
        end
      end

      # Evaluates a constant `String` comparison `op`, returning `nil` for non-comparison ops.
      private def fold_string(a : String, b : String, op : BinaryOp) : LogicalExpr?
        case op
        when .eq?  then LiteralExpr.new(ScalarValue.from(a == b))
        when .neq? then LiteralExpr.new(ScalarValue.from(a != b))
        when .lt?  then LiteralExpr.new(ScalarValue.from(a < b))
        when .lte? then LiteralExpr.new(ScalarValue.from(a <= b))
        when .gt?  then LiteralExpr.new(ScalarValue.from(a > b))
        when .gte? then LiteralExpr.new(ScalarValue.from(a >= b))
        else            nil
        end
      end
    end

    # 2. Predicate pushdown past `Projection` and into `TableScan`.
    #
    # Streaming invariant: filters are NEVER pushed below `WatermarkAssign`,
    # because filtered-out rows still carry event-time progress needed to
    # advance watermarks accurately.
    struct FilterPushdown
      include OptimizerRule

      # Creates a `FilterPushdown` rule instance.
      def initialize
      end

      # Returns `"filter_pushdown"`.
      def name : String
        "filter_pushdown"
      end

      # Rewrites `plan` by pushing `Plan::Filter` predicates as far down the tree as semantics allow.
      def rewrite(plan : LogicalPlan) : LogicalPlan
        push(plan)
      end

      # Recursively descends `node` and pushes any encountered `Plan::Filter` into its input.
      private def push(node : LogicalPlan) : LogicalPlan
        if node.is_a?(Plan::Filter)
          inner = push(node.input)
          orig = inner.same?(node.input) ? node : nil
          push_filter_into(inner, node.predicate, orig)
        else
          OptimizerRules.rewrite_children(node) { |child| push(child) }
        end
      end

      # Pushes `predicate` through `input` (merging filters, rewriting projections, pushing into joins/scans/aggregates/windows).
      private def push_filter_into(
        input : LogicalPlan,
        predicate : LogicalExpr,
        orig_filter : Plan::Filter? = nil,
      ) : LogicalPlan
        case input
        when Plan::Filter
          # Combine adjacent filters so all conjuncts can be analyzed together
          push_filter_into(input.input, input.predicate.and(predicate), nil)
        when Plan::Projection
          # Build map of output column name -> underlying expression
          mapping = Hash(String, LogicalExpr).new(initial_capacity: input.exprs.size)
          input.exprs.each do |e|
            if e.is_a?(AliasExpr)
              mapping[e.name] = e.expr
            else
              mapping[e.output_name] = e
            end
          end

          pushable = [] of LogicalExpr
          remaining = [] of LogicalExpr

          predicate.split_conjuncts.each do |conj|
            # Push conjunct if every referenced column maps to a column or alias of a column
            all_col = true
            conj.each_referenced_column do |c|
              all_col = false if all_col && !mapping[c]?.is_a?(ColumnExpr)
            end
            if all_col
              rewritten = rewrite_columns(conj, mapping)
              pushable << rewritten
            else
              remaining << conj
            end
          end

          if pushable.empty?
            return orig_filter || Plan::Filter.new(input, predicate)
          end

          new_input = if combined = LogicalExpr.combine_conjuncts(pushable)
                        push_filter_into(input.input, combined, nil)
                      else
                        input.input
                      end
          proj = new_input.same?(input.input) ? input : input.with_input_preserving_schema(new_input)
          if rem = LogicalExpr.combine_conjuncts(remaining)
            Plan::Filter.new(proj, rem)
          else
            proj
          end
        when Plan::TableScan
          conjuncts = predicate.split_conjuncts
          support = input.provider.supports_filter_pushdown(conjuncts)

          pushed : Array(LogicalExpr)? = nil
          residual = [] of LogicalExpr

          conjuncts.each_with_index do |conj, idx|
            case support[idx]
            when ::QueryFlow::FilterPushdown::Exact
              cur_pushed = pushed || input.filters
              unless cur_pushed.includes?(conj)
                arr = pushed || (pushed = input.filters.dup)
                arr << conj
              end
            when ::QueryFlow::FilterPushdown::Inexact
              cur_pushed = pushed || input.filters
              unless cur_pushed.includes?(conj)
                arr = pushed || (pushed = input.filters.dup)
                arr << conj
              end
              residual << conj
            else
              residual << conj
            end
          end

          if pushed.nil? && residual.size == conjuncts.size
            return orig_filter || Plan::Filter.new(input, predicate)
          end

          scan = pushed ? input.with_filters(pushed) : input
          if rem = LogicalExpr.combine_conjuncts(residual)
            Plan::Filter.new(scan, rem)
          else
            scan
          end
        when Plan::Join
          left_schema = input.left.schema
          can_push_left = input.join_type.inner? || input.join_type.left? || input.join_type.left_semi? || input.join_type.left_anti?
          can_push_right = input.join_type.inner? || input.join_type.right?

          right_out_names = input.right_output_names
          right_fields = input.right.schema.fields

          left_preds = [] of LogicalExpr
          right_preds = [] of LogicalExpr
          remaining = [] of LogicalExpr

          predicate.split_conjuncts.each do |conj|
            has_cols = false
            all_left = can_push_left
            all_right = can_push_right && !right_out_names.empty?
            conj.each_referenced_column do |c|
              has_cols = true
              all_left = false if all_left && left_schema.index_of?(c).nil?
              all_right = false if all_right && right_out_names.index(c).nil?
            end

            if has_cols && all_left
              left_preds << conj
            elsif has_cols && all_right
              rewritten = rewrite_right_join_columns(conj, right_out_names, right_fields)
              right_preds << rewritten
            else
              remaining << conj
            end
          end

          if left_preds.empty? && right_preds.empty?
            return orig_filter || Plan::Filter.new(input, predicate)
          end

          new_left = if lp = LogicalExpr.combine_conjuncts(left_preds)
                       push_filter_into(input.left, lp, nil)
                     else
                       input.left
                     end
          new_right = if rp = LogicalExpr.combine_conjuncts(right_preds)
                        push_filter_into(input.right, rp, nil)
                      else
                        input.right
                      end
          joined = if new_left.same?(input.left) && new_right.same?(input.right)
                     input
                   else
                     input.with_inputs_preserving_schema(new_left, new_right)
                   end
          if rem = LogicalExpr.combine_conjuncts(remaining)
            Plan::Filter.new(joined, rem)
          else
            joined
          end
        when Plan::CrossJoin
          left_schema = input.left.schema
          right_out_names = input.right_output_names
          right_fields = input.right.schema.fields

          left_preds = [] of LogicalExpr
          right_preds = [] of LogicalExpr
          remaining = [] of LogicalExpr

          predicate.split_conjuncts.each do |conj|
            has_cols = false
            all_left = true
            all_right = !right_out_names.empty?
            conj.each_referenced_column do |c|
              has_cols = true
              all_left = false if all_left && left_schema.index_of?(c).nil?
              all_right = false if all_right && right_out_names.index(c).nil?
            end

            if has_cols && all_left
              left_preds << conj
            elsif has_cols && all_right
              rewritten = rewrite_right_join_columns(conj, right_out_names, right_fields)
              right_preds << rewritten
            else
              remaining << conj
            end
          end

          if left_preds.empty? && right_preds.empty?
            return orig_filter || Plan::Filter.new(input, predicate)
          end

          new_left = if lp = LogicalExpr.combine_conjuncts(left_preds)
                       push_filter_into(input.left, lp, nil)
                     else
                       input.left
                     end
          new_right = if rp = LogicalExpr.combine_conjuncts(right_preds)
                        push_filter_into(input.right, rp, nil)
                      else
                        input.right
                      end
          joined = if new_left.same?(input.left) && new_right.same?(input.right)
                     input
                   else
                     input.with_inputs_preserving_schema(new_left, new_right)
                   end
          if rem = LogicalExpr.combine_conjuncts(remaining)
            Plan::Filter.new(joined, rem)
          else
            joined
          end
        when Plan::Aggregate
          if input.window.nil? && input.emit_mode.final? && !input.group_exprs.empty?
            group_map : Hash(String, LogicalExpr)? = nil
            pushable = [] of LogicalExpr
            remaining = [] of LogicalExpr

            predicate.split_conjuncts.each do |conj|
              has_cols = false
              all_group = true
              conj.each_referenced_column do |c|
                has_cols = true
                if all_group
                  matched = false
                  input.group_exprs.each do |ge|
                    name = ge.is_a?(AliasExpr) ? ge.name : ge.output_name
                    if name == c
                      matched = true
                      break
                    end
                  end
                  all_group = false unless matched
                end
              end

              if has_cols && all_group
                gm = group_map
                unless gm
                  gm = Hash(String, LogicalExpr).new(initial_capacity: input.group_exprs.size)
                  input.group_exprs.each do |ge|
                    if ge.is_a?(AliasExpr)
                      gm[ge.name] = ge.expr
                    else
                      gm[ge.output_name] = ge
                    end
                  end
                  group_map = gm
                end
                pushable << rewrite_columns(conj, gm)
              else
                remaining << conj
              end
            end

            if pushable.empty?
              return orig_filter || Plan::Filter.new(input, predicate)
            end

            new_input = if p = LogicalExpr.combine_conjuncts(pushable)
                          push_filter_into(input.input, p, nil)
                        else
                          input.input
                        end
            agg = if new_input.same?(input.input)
                    input
                  else
                    input.with_input_preserving_schema(new_input)
                  end
            if rem = LogicalExpr.combine_conjuncts(remaining)
              Plan::Filter.new(agg, rem)
            else
              agg
            end
          else
            orig_filter || Plan::Filter.new(input, predicate)
          end
        when Plan::Window
          # Push predicates referencing only PARTITION BY columns shared by all window expressions
          common_parts : Set(String)? = nil
          input.window_exprs.each do |we|
            unwrapped = we.is_a?(AliasExpr) ? we.expr : we
            if unwrapped.is_a?(WindowExpr)
              pcols = Set(String).new
              unwrapped.partition_by.each do |pb|
                pcols << pb.name if pb.is_a?(ColumnExpr)
              end
              common_parts = common_parts ? (common_parts & pcols) : pcols
            else
              common_parts = Set(String).new
            end
          end

          if cp = common_parts
            unless cp.empty?
              pushable = [] of LogicalExpr
              remaining = [] of LogicalExpr
              predicate.split_conjuncts.each do |conj|
                has_cols = false
                all_part = true
                conj.each_referenced_column do |c|
                  has_cols = true
                  all_part = false if all_part && !cp.includes?(c)
                end
                if has_cols && all_part
                  pushable << conj
                else
                  remaining << conj
                end
              end
              if p = LogicalExpr.combine_conjuncts(pushable)
                new_input = push_filter_into(input.input, p, nil)
                win = new_input.same?(input.input) ? input : Plan::Window.new(new_input, input.window_exprs)
                return (rem = LogicalExpr.combine_conjuncts(remaining)) ? Plan::Filter.new(win, rem) : win
              end
            end
          end
          orig_filter || Plan::Filter.new(input, predicate)
        when Plan::Distinct
          Plan::Distinct.new(push_filter_into(input.input, predicate, nil))
        when Plan::Sort
          Plan::Sort.new(push_filter_into(input.input, predicate, nil), input.exprs)
        when Plan::WatermarkAssign
          # Do NOT push filters below WatermarkAssign (preserves event-time watermark progress).
          orig_filter || Plan::Filter.new(input, predicate)
        else
          orig_filter || Plan::Filter.new(input, predicate)
        end
      end

      # Replaces `ColumnExpr` references in `expr` using `mapping`.
      private def rewrite_columns(expr : LogicalExpr, mapping : Hash(String, LogicalExpr)) : LogicalExpr
        case expr
        when ColumnExpr
          mapping[expr.name]? || expr
        when LiteralExpr
          expr
        when BinaryExpr
          nl = rewrite_columns(expr.left, mapping)
          nr = rewrite_columns(expr.right, mapping)
          (nl.same?(expr.left) && nr.same?(expr.right)) ? expr : BinaryExpr.new(nl, expr.op, nr)
        when NotExpr
          ne = rewrite_columns(expr.expr, mapping)
          ne.same?(expr.expr) ? expr : NotExpr.new(ne)
        when CastExpr
          ne = rewrite_columns(expr.expr, mapping)
          ne.same?(expr.expr) ? expr : CastExpr.new(ne, expr.target_type, expr.strict?)
        when AliasExpr
          ne = rewrite_columns(expr.expr, mapping)
          ne.same?(expr.expr) ? expr : AliasExpr.new(ne, expr.name)
        else
          expr.transform_up do |e|
            if e.is_a?(ColumnExpr) && (mapped = mapping[e.name]?)
              mapped
            else
              e
            end
          end
        end
      end

      # Rewrites disambiguated right-side join column names in `expr` back to their original `right_fields` names.
      private def rewrite_right_join_columns(
        expr : LogicalExpr,
        right_out_names : Array(String),
        right_fields : Array(Arrow::Field),
      ) : LogicalExpr
        case expr
        when ColumnExpr
          if col_idx = right_out_names.index(expr.name)
            orig = right_fields[col_idx].name
            orig == expr.name ? expr : ColumnExpr.new(orig)
          else
            expr
          end
        when LiteralExpr
          expr
        when BinaryExpr
          nl = rewrite_right_join_columns(expr.left, right_out_names, right_fields)
          nr = rewrite_right_join_columns(expr.right, right_out_names, right_fields)
          (nl.same?(expr.left) && nr.same?(expr.right)) ? expr : BinaryExpr.new(nl, expr.op, nr)
        when NotExpr
          ne = rewrite_right_join_columns(expr.expr, right_out_names, right_fields)
          ne.same?(expr.expr) ? expr : NotExpr.new(ne)
        when CastExpr
          ne = rewrite_right_join_columns(expr.expr, right_out_names, right_fields)
          ne.same?(expr.expr) ? expr : CastExpr.new(ne, expr.target_type, expr.strict?)
        when AliasExpr
          ne = rewrite_right_join_columns(expr.expr, right_out_names, right_fields)
          ne.same?(expr.expr) ? expr : AliasExpr.new(ne, expr.name)
        else
          expr.transform_up do |e|
            if e.is_a?(ColumnExpr) && (idx = right_out_names.index(e.name))
              orig = right_fields[idx].name
              orig == e.name ? e : ColumnExpr.new(orig)
            else
              e
            end
          end
        end
      end
    end

    # 3. Top-down projection pruning pushing required columns into `TableScan`.
    struct ProjectionPushdown
      include OptimizerRule

      # Creates a `ProjectionPushdown` rule instance.
      def initialize
      end

      # Lightweight column name set: avoids Hash/SipHash allocations for typical
      # queries with <= 16 columns, promoting transparently to Set(String) above 16.
      private struct ColSet
        @small : Array(String)
        @large : Set(String)?

        # Creates a `ColSet` pre-sized for `capacity` column names.
        def initialize(capacity : Int32 = 8)
          if capacity > 16
            @small = [] of String
            @large = Set(String).new(initial_capacity: capacity)
          else
            @small = Array(String).new(capacity)
            @large = nil
          end
        end

        # Internal copy constructor for `#dup`.
        # :nodoc:
        protected def initialize(@small : Array(String), @large : Set(String)?)
        end

        # Returns `true` if no column names are stored in this set.
        def empty? : Bool
          if l = @large
            l.empty?
          else
            @small.empty?
          end
        end

        # Returns `true` if `name` is present in this set.
        def includes?(name : String) : Bool
          if l = @large
            l.includes?(name)
          else
            @small.each { |s| return true if s.same?(name) || s == name }
            false
          end
        end

        # Inserts `name` into this set, promoting to `Set(String)` once size exceeds 16.
        def <<(name : String) : self
          if l = @large
            l << name
          else
            @small.each { |s| return self if s.same?(name) || s == name }
            if @small.size >= 16
              set = Set(String).new(initial_capacity: 32)
              @small.each { |s| set << s }
              set << name
              @small.clear
              @large = set
            else
              @small << name
            end
          end
          self
        end

        # Removes `name` from this set if present.
        def delete(name : String) : Nil
          if l = @large
            l.delete(name)
          else
            @small.delete(name)
          end
        end

        # Returns a shallow copy of this column set.
        def dup : ColSet
          if l = @large
            ColSet.new([] of String, l.dup)
          else
            ColSet.new(@small.dup, nil)
          end
        end
      end

      # Returns `"projection_pushdown"`.
      def name : String
        "projection_pushdown"
      end

      # Rewrites `plan` top-down, pruning unused columns and pushing column projections into `Plan::TableScan`.
      def rewrite(plan : LogicalPlan) : LogicalPlan
        sch = plan.schema
        required = ColSet.new(sch.size)
        sch.fields.each { |f| required << f.name }
        prune(plan, required)
      end

      # Adds all columns referenced by `expr` to `required` (copy-on-write via `copied`).
      private def ensure_expr_columns(required : ColSet, expr : LogicalExpr, copied : Bool) : {ColSet, Bool}
        out = required
        c_flag = copied
        expr.each_referenced_column do |c|
          unless out.includes?(c)
            unless c_flag
              out = required.dup
              c_flag = true
            end
            out << c
          end
        end
        {out, c_flag}
      end

      # Recursively prunes unused columns from `node` given the `required` upstream column set.
      private def prune(node : LogicalPlan, required : ColSet) : LogicalPlan
        case node
        when Plan::Projection
          # Drop outputs nothing upstream reads (keeping one so row counts survive).
          kept = node.exprs.select { |expr| required.includes?(expr.output_name) }
          kept << node.exprs.first if kept.empty? && !node.exprs.empty?
          needed = ColSet.new(kept.size)
          kept.each do |expr|
            expr.each_referenced_column { |c| needed << c }
          end
          new_input = prune(node.input, needed)
          if kept.size != node.exprs.size
            Plan::Projection.new(new_input, kept)
          elsif new_input.same?(node.input)
            node
          else
            node.with_input_preserving_schema(new_input)
          end
        when Plan::Filter
          needed, _ = ensure_expr_columns(required, node.predicate, false)
          new_input = prune(node.input, needed)
          new_input.same?(node.input) ? node : node.with_input_preserving_schema(new_input)
        when Plan::WatermarkAssign
          needed = required.includes?(node.column) ? required : (s = required.dup; s << node.column; s)
          new_input = prune(node.input, needed)
          new_input.same?(node.input) ? node : Plan::WatermarkAssign.new(new_input, node.column, node.max_out_of_orderness_ns)
        when Plan::Limit
          new_input = prune(node.input, required)
          new_input.same?(node.input) ? node : Plan::Limit.new(new_input, node.skip, node.fetch)
        when Plan::Sort
          needed = required
          copied = false
          node.exprs.each do |se|
            needed, copied = ensure_expr_columns(needed, se.expr, copied)
          end
          new_input = prune(node.input, needed)
          new_input.same?(node.input) ? node : Plan::Sort.new(new_input, node.exprs)
        when Plan::Window
          needed = required
          copied = false
          node.window_exprs.each do |we|
            needed, copied = ensure_expr_columns(needed, we, copied)
          end
          new_input = prune(node.input, needed)
          new_input.same?(node.input) ? node : Plan::Window.new(new_input, node.window_exprs)
        when Plan::Aggregate
          needed = ColSet.new(node.group_exprs.size + node.aggr_exprs.size + 1)
          if w = node.window
            needed << w.time_column
          end
          node.group_exprs.each do |g|
            g.each_referenced_column { |c| needed << c }
          end
          node.aggr_exprs.each do |a|
            a.each_referenced_column { |c| needed << c }
          end
          new_input = prune(node.input, needed)
          new_input.same?(node.input) ? node : node.with_input_preserving_schema(new_input)
        when Plan::Join
          left_sch = node.left.schema
          right_sch = node.right.schema
          left_needed = ColSet.new(left_sch.size)
          right_needed = ColSet.new(right_sch.size)

          # Always retain join keys and interval timestamp columns
          node.on.each do |lk, rk|
            left_needed << lk
            right_needed << rk
          end
          if iv = node.interval
            left_needed << iv.left_time_col
            right_needed << iv.right_time_col
          end
          if jf = node.filter
            right_names = node.right_filter_names
            jf.each_referenced_column do |c|
              if !left_sch.index_of?(c).nil?
                left_needed << c
              elsif r_idx = right_names.index(c)
                right_name = right_sch.fields[r_idx].name
                right_needed << right_name
                # Keep the left column that caused the suffix, or the name in the filter changes.
                left_needed << right_name if right_name != c && !left_sch.index_of?(right_name).nil?
              end
            end
          end

          left_sch.fields.each do |f|
            left_needed << f.name if required.includes?(f.name)
          end

          unless node.join_type.left_semi? || node.join_type.left_anti?
            right_sch.fields.each_with_index do |rf, idx|
              out_name = node.right_output_names[idx]
              if required.includes?(out_name)
                right_needed << rf.name
                # If suffixing happened because left had the same name, keep left's name
                # so the suffixed output name stays stable.
                left_needed << rf.name if out_name != rf.name && !left_sch.index_of?(rf.name).nil?
              end
            end
          end

          new_left = prune(node.left, left_needed)
          new_right = prune(node.right, right_needed)
          if new_left.same?(node.left) && new_right.same?(node.right)
            node
          else
            Plan::Join.new(
              new_left,
              new_right,
              node.on,
              node.join_type,
              node.interval,
              node.right_suffix,
              node.filter,
            )
          end
        when Plan::CrossJoin
          left_sch = node.left.schema
          right_sch = node.right.schema
          left_needed = ColSet.new(left_sch.size)
          right_needed = ColSet.new(right_sch.size)
          left_sch.fields.each do |f|
            left_needed << f.name if required.includes?(f.name)
          end
          right_sch.fields.each_with_index do |rf, idx|
            out_name = node.right_output_names[idx]
            if required.includes?(out_name)
              right_needed << rf.name
              left_needed << rf.name if out_name != rf.name && !left_sch.index_of?(rf.name).nil?
            end
          end
          # Keep at least 1 column on each side if empty so row count is preserved
          left_needed << left_sch[0].name if left_needed.empty? && left_sch.size > 0
          right_needed << right_sch[0].name if right_needed.empty? && right_sch.size > 0
          new_left = prune(node.left, left_needed)
          new_right = prune(node.right, right_needed)
          if new_left.same?(node.left) && new_right.same?(node.right)
            node
          else
            Plan::CrossJoin.new(new_left, new_right, node.right_suffix)
          end
        when Plan::Distinct
          in_sch = node.input.schema
          all_cols = ColSet.new(in_sch.size)
          in_sch.fields.each { |f| all_cols << f.name }
          new_input = prune(node.input, all_cols)
          new_input.same?(node.input) ? node : Plan::Distinct.new(new_input)
        when Plan::Unnest
          needed = required.dup
          needed.delete(node.output_name)
          needed << node.column_name
          new_input = prune(node.input, needed)
          new_input.same?(node.input) ? node : Plan::Unnest.new(new_input, node.column_name, node.output_name)
        when Plan::SetOp
          ls = node.left.schema
          rs = node.right.schema
          l_cols = ColSet.new(ls.size)
          ls.fields.each { |f| l_cols << f.name }
          r_cols = ColSet.new(rs.size)
          rs.fields.each { |f| r_cols << f.name }
          new_left = prune(node.left, l_cols)
          new_right = prune(node.right, r_cols)
          if new_left.same?(node.left) && new_right.same?(node.right)
            node
          else
            Plan::SetOp.new(new_left, new_right, node.kind, node.all?)
          end
        when Plan::SharedCte
          in_sch = node.input.schema
          all_cols = ColSet.new(in_sch.size)
          in_sch.fields.each { |f| all_cols << f.name }
          new_input = prune(node.input, all_cols)
          new_input.same?(node.input) ? node : Plan::SharedCte.new(node.name, new_input, node.cte_id, node.consumer_count)
        when Plan::TableScan
          needed = required
          copied = false
          node.filters.each do |f|
            needed, copied = ensure_expr_columns(needed, f, copied)
          end

          full = node.provider.schema
          full_fields = full.fields
          count = 0
          full_fields.each do |field|
            count += 1 if needed.includes?(field.name)
          end

          if count == full_fields.size
            node.projection.nil? ? node : node.with_projection(nil)
          else
            if existing = node.projection
              if existing.size == count
                matches = true
                pos = 0
                full_fields.each_with_index do |field, idx|
                  if needed.includes?(field.name)
                    if existing[pos] != idx
                      matches = false
                      break
                    end
                    pos += 1
                  end
                end
                return node if matches
              end
            end
            indices = Array(Int32).new(count)
            full_fields.each_with_index do |field, idx|
              indices << idx if needed.includes?(field.name)
            end
            node.with_projection(indices)
          end
        else
          # Unknown operators may read anything, so keep every column they
          # receive while still pruning within each input.
          OptimizerRules.rewrite_children(node) do |child|
            child_schema = child.schema
            all_cols = ColSet.new(child_schema.size)
            child_schema.fields.each { |f| all_cols << f.name }
            prune(child, all_cols)
          end
        end
      end
    end

    # 4. Limit composition and pushdown past `Projection` / `WatermarkAssign` into `TableScan`.
    struct LimitPushdown
      include OptimizerRule

      # Creates a `LimitPushdown` rule instance.
      def initialize
      end

      # Returns `"limit_pushdown"`.
      def name : String
        "limit_pushdown"
      end

      # Rewrites `plan` by composing adjacent limits and pushing `Limit` nodes into scans.
      def rewrite(plan : LogicalPlan) : LogicalPlan
        push(plan)
      end

      # Recursively descends `node` and pushes any encountered `Plan::Limit` into its input.
      private def push(node : LogicalPlan) : LogicalPlan
        if node.is_a?(Plan::Limit)
          inner = push(node.input)
          orig = inner.same?(node.input) ? node : nil
          push_limit(inner, node.skip, node.fetch, orig)
        else
          OptimizerRules.rewrite_children(node) { |child| push(child) }
        end
      end

      # Pushes `skip` and `fetch` through `Projection`, `WatermarkAssign`, adjacent `Limit`, or into `TableScan#fetch`.
      private def push_limit(
        input : LogicalPlan,
        skip : Int64,
        fetch : Int64?,
        orig_limit : Plan::Limit? = nil,
      ) : LogicalPlan
        case input
        when Plan::Limit
          # Compose inner (skip1, fetch1) then outer (skip, fetch)
          combined_skip = input.skip + skip
          combined_fetch = if f1 = input.fetch
                             rem = Math.max(f1 - skip, 0_i64)
                             fetch ? Math.min(rem, fetch) : rem
                           else
                             fetch
                           end
          push_limit(input.input, combined_skip, combined_fetch, nil)
        when Plan::Projection
          # Projection is 1:1 per row, so Limit can safely run underneath it
          Plan::Projection.new(push_limit(input.input, skip, fetch, nil), input.exprs)
        when Plan::WatermarkAssign
          # WatermarkAssign is 1:1 per row, so Limit can push underneath
          Plan::WatermarkAssign.new(push_limit(input.input, skip, fetch, nil), input.column, input.max_out_of_orderness_ns)
        when Plan::TableScan
          if skip == 0 && fetch
            # Push fetch hint into TableScan and keep Limit only if skip > 0
            # (MemorySourceExec/ChannelSourceExec honors fetch directly when set,
            # while Limit guarantees exactness for custom TableProviders).
            existing = input.fetch
            if existing && existing <= fetch
              return orig_limit || Plan::Limit.new(input, 0_i64, fetch)
            end
            Plan::Limit.new(input.with_fetch(fetch), 0_i64, fetch)
          else
            orig_limit || Plan::Limit.new(input, skip, fetch)
          end
        else
          orig_limit || Plan::Limit.new(input, skip, fetch)
        end
      end
    end

    # 5. Expression simplification: CASE folding, InList simplification, boolean
    #    identities, comparison negation pushdown, and numeric range canonicalization.
    struct SimplifyExpressions
      include OptimizerRule

      # Creates a `SimplifyExpressions` rule instance.
      def initialize
      end

      # Returns `"simplify_expressions"`.
      def name : String
        "simplify_expressions"
      end

      # Rewrites `plan` bottom-up, simplifying filter predicates and projection expressions.
      def rewrite(plan : LogicalPlan) : LogicalPlan
        rewrite_node(plan)
      end

      # Recursively simplifies predicates in `Plan::Filter` and expressions in `Plan::Projection`.
      private def rewrite_node(node : LogicalPlan) : LogicalPlan
        case node
        when Plan::Filter
          new_input = rewrite_node(node.input)
          simp = simplify_predicate(node.predicate)
          if new_input.same?(node.input) && simp.same?(node.predicate)
            node
          else
            Plan::Filter.new(new_input, simp)
          end
        when Plan::Projection
          new_input = rewrite_node(node.input)
          changed = !new_input.same?(node.input)
          new_exprs = node.exprs.map do |e|
            se = simplify_expr(e)
            changed = true unless se.same?(e)
            se
          end
          changed ? Plan::Projection.new(new_input, new_exprs) : node
        else
          OptimizerRules.rewrite_children(node) { |c| rewrite_node(c) }
        end
      end

      # Simplifies a filter predicate, deduplicating conjuncts and tightening/checking numeric column bounds.
      private def simplify_predicate(expr : LogicalExpr) : LogicalExpr
        simp = simplify_expr(expr)
        conjuncts = simp.split_conjuncts
        return simp if conjuncts.size <= 1

        # Deduplicate identical conjuncts and canonicalize numeric bounds per column
        deduped = [] of LogicalExpr
        seen = Set(String).new
        # Track tightest numeric bounds per column: {col_name => {min_val, min_inclusive, max_val, max_inclusive}}
        lower_bounds = {} of String => {Float64, Bool, LogicalExpr}
        upper_bounds = {} of String => {Float64, Bool, LogicalExpr}
        other = [] of LogicalExpr

        conjuncts.each do |c|
          key = c.to_s
          next if seen.includes?(key)
          seen.add(key)

          if bound = extract_numeric_bound(c)
            col_name, is_lower, inclusive, num_val = bound
            if is_lower
              if cur = lower_bounds[col_name]?
                if num_val > cur[0] || (num_val == cur[0] && !inclusive && cur[1])
                  lower_bounds[col_name] = {num_val, inclusive, c}
                end
              else
                lower_bounds[col_name] = {num_val, inclusive, c}
              end
            else
              if cur = upper_bounds[col_name]?
                if num_val < cur[0] || (num_val == cur[0] && !inclusive && cur[1])
                  upper_bounds[col_name] = {num_val, inclusive, c}
                end
              else
                upper_bounds[col_name] = {num_val, inclusive, c}
              end
            end
          else
            other << c
          end
        end

        # Check for unsatisfiable ranges (e.g. a > 10 AND a < 5 -> false)
        lower_bounds.each do |col_name, (lo, lo_inc, _)|
          if hi_entry = upper_bounds[col_name]?
            hi, hi_inc, _ = hi_entry
            if lo > hi || (lo == hi && (!lo_inc || !hi_inc))
              return LiteralExpr.new(ScalarValue.from(false))
            end
          end
        end

        other.each { |c| deduped << c }
        lower_bounds.each_value { |(_, _, c)| deduped << c }
        upper_bounds.each_value { |(_, _, c)| deduped << c }

        if deduped.size == conjuncts.size && deduped.each_with_index.all? { |e, i| e.same?(conjuncts[i]) }
          simp
        else
          LogicalExpr.combine_conjuncts(deduped) || LiteralExpr.new(ScalarValue.from(true))
        end
      end

      # Rewrites `(A AND B) OR (A AND C)` into `A AND (B OR C)` so `A` can be
      # pushed down or used as a join key. Returns `nil` when nothing is shared.
      private def factor_common_conjuncts(node : BinaryExpr) : LogicalExpr?
        left = node.left.split_conjuncts
        right = node.right.split_conjuncts
        common, left_rest = left.partition { |c| right.any? { |o| o == c } }
        return nil if common.empty?
        right_rest = right.reject { |c| common.any? { |o| o == c } }

        l = LogicalExpr.combine_conjuncts(left_rest)
        r = LogicalExpr.combine_conjuncts(right_rest)
        # A branch that is exactly the common factor absorbs the other: A OR (A AND C) = A.
        common << BinaryExpr.new(l, BinaryOp::Or, r) if l && r
        LogicalExpr.combine_conjuncts(common)
      end

      # Extracts `{column_name, is_lower, inclusive, value}` from a simple column-vs-literal range comparison.
      private def extract_numeric_bound(expr : LogicalExpr) : {String, Bool, Bool, Float64}?
        return nil unless expr.is_a?(BinaryExpr)
        if expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)
          col = expr.left.as(ColumnExpr).name
          num = literal_to_f64(expr.right.as(LiteralExpr).value)
          return nil unless num
          case expr.op
          when .gt?  then {col, true, false, num}
          when .gte? then {col, true, true, num}
          when .lt?  then {col, false, false, num}
          when .lte? then {col, false, true, num}
          else            nil
          end
        elsif expr.right.is_a?(ColumnExpr) && expr.left.is_a?(LiteralExpr)
          col = expr.right.as(ColumnExpr).name
          num = literal_to_f64(expr.left.as(LiteralExpr).value)
          return nil unless num
          case expr.op
          when .lt?  then {col, true, false, num}
          when .lte? then {col, true, true, num}
          when .gt?  then {col, false, false, num}
          when .gte? then {col, false, true, num}
          else            nil
          end
        else
          nil
        end
      end

      # Converts a numeric `ScalarValue` to `Float64`, returning `nil` for non-numeric or `NaN` values.
      private def literal_to_f64(sv : ScalarValue) : Float64?
        case v = sv.value
        when Int8    then v.to_f64
        when Int16   then v.to_f64
        when Int32   then v.to_f64
        when Int64   then v.to_f64
        when UInt8   then v.to_f64
        when UInt16  then v.to_f64
        when UInt32  then v.to_f64
        when UInt64  then v.to_f64
        when Float32 then v.to_f64
        when Float64 then v.nan? ? nil : v
        else              nil
        end
      end

      # Rewrites `expr` bottom-up using algebraic/boolean identities (`NOT`, `AND`/`OR`, `IN`, `CASE`).
      private def simplify_expr(expr : LogicalExpr) : LogicalExpr
        expr.transform_up do |node|
          case node
          when NotExpr
            inner = node.expr
            if inner.is_a?(NotExpr)
              inner.expr
            elsif inner.is_a?(BinaryExpr)
              neg_op = case inner.op
                       when .eq?  then BinaryOp::Neq
                       when .neq? then BinaryOp::Eq
                       when .lt?  then BinaryOp::Gte
                       when .lte? then BinaryOp::Gt
                       when .gt?  then BinaryOp::Lte
                       when .gte? then BinaryOp::Lt
                       else            nil
                       end
              neg_op ? BinaryExpr.new(inner.left, neg_op, inner.right) : node
            elsif inner.is_a?(IsNullExpr)
              IsNullExpr.new(inner.expr, !inner.negated?)
            else
              node
            end
          when BinaryExpr
            if (node.op.and? || node.op.or?) && node.left.to_s == node.right.to_s
              node.left
            elsif node.op.or?
              factor_common_conjuncts(node) || node
            else
              node
            end
          when InListExpr
            if node.list.empty?
              LiteralExpr.new(ScalarValue.from(node.negated?))
            elsif node.list.size == 1
              op = node.negated? ? BinaryOp::Neq : BinaryOp::Eq
              BinaryExpr.new(node.expr, op, node.list[0])
            else
              node
            end
          when CaseExpr
            kept = [] of {LogicalExpr, LogicalExpr}
            short_circuit : LogicalExpr? = nil
            node.branches.each do |cond, val|
              if cond.is_a?(LiteralExpr)
                if cond.value.value == true
                  if kept.empty?
                    short_circuit = val
                  else
                    # Unreachable branches after an always-true branch become the ELSE
                    kept_case = CaseExpr.new(kept, val)
                    short_circuit = kept_case
                  end
                  break
                elsif cond.value.value == false || cond.value.value.nil?
                  next
                end
              end
              kept << {cond, val}
            end
            if sc = short_circuit
              sc
            elsif kept.empty?
              node.else_expr || LiteralExpr.new(ScalarValue.null(Arrow::DataType.null))
            elsif kept.size == node.branches.size
              node
            else
              CaseExpr.new(kept, node.else_expr)
            end
          else
            node
          end
        end
      end
    end

    # 6. Common Subexpression Elimination (CSE) within `Projection` nodes.
    #    Hoists repeated non-trivial subexpressions into an inner `Projection`
    #    so each subexpression is evaluated once per batch.
    struct CommonSubexprEliminate
      include OptimizerRule

      # Creates a `CommonSubexprEliminate` rule instance.
      def initialize
      end

      # Returns `"common_subexpr_eliminate"`.
      def name : String
        "common_subexpr_eliminate"
      end

      # Rewrites `plan` bottom-up, hoisting repeated subexpressions inside `Plan::Projection` nodes.
      def rewrite(plan : LogicalPlan) : LogicalPlan
        rewrite_node(plan)
      end

      # Recursively visits children and applies CSE to each `Plan::Projection`.
      private def rewrite_node(node : LogicalPlan) : LogicalPlan
        current = OptimizerRules.rewrite_children(node) { |c| rewrite_node(c) }
        return current unless current.is_a?(Plan::Projection)
        eliminate_in_projection(current)
      end

      # Splits `proj` into an inner CSE-computing projection and an outer projection referencing hoisted columns.
      private def eliminate_in_projection(proj : Plan::Projection) : LogicalPlan
        counts = Hash(String, Int32).new(0)
        expr_by_key = {} of String => LogicalExpr
        key_cache = {} of UInt64 => String

        proj.exprs.each do |e|
          unwrapped = e.is_a?(AliasExpr) ? e.expr : e
          count_subexprs(unwrapped, counts, expr_by_key, key_cache)
        end

        # Pick repeated non-trivial candidates (preferring largest / deepest first)
        repeated = [] of {String, LogicalExpr}
        counts.each do |k, cnt|
          if cnt >= 2 && (ex = expr_by_key[k]?)
            repeated << {k, ex}
          end
        end
        return proj if repeated.empty?

        # Sort by descending expression string length so parent CSEs replace before children
        repeated.sort_by! { |k, _| -k.size }

        # Keep only maximal repeated subexpressions that still occur >= 2 times after hoisting
        cse_map = {} of String => String
        cse_defs = [] of {String, LogicalExpr}
        working_exprs = proj.exprs.dup

        repeated.each do |key, candidate|
          # Count current occurrences in working_exprs
          occ = 0
          working_exprs.each do |we|
            occ += count_occurrences(we.is_a?(AliasExpr) ? we.expr : we, key, key_cache)
          end
          next if occ < 2
          col_name = "__cse_#{cse_defs.size}"
          cse_map[key] = col_name
          cse_defs << {col_name, candidate}
          working_exprs = working_exprs.map do |we|
            replace_key_preserving_alias(we, key, col_name, key_cache)
          end
        end

        return proj if cse_defs.empty?

        # Build inner projection keeping only input columns still referenced by working_exprs plus CSE columns
        cse_names = cse_defs.map { |cn, _| cn }.to_set
        needed_inputs = Set(String).new
        working_exprs.each do |we|
          we.each_referenced_column do |col|
            needed_inputs.add(col) unless cse_names.includes?(col)
          end
        end
        inner_exprs = [] of LogicalExpr
        proj.input.schema.fields.each do |f|
          inner_exprs << ColumnExpr.new(f.name) if needed_inputs.includes?(f.name)
        end
        cse_defs.each do |col_name, cand|
          inner_exprs << cand.alias(col_name)
        end

        inner_proj = Plan::Projection.new(proj.input, inner_exprs)
        Plan::Projection.new(inner_proj, working_exprs)
      end

      # Returns `true` if `expr` is a non-trivial, non-volatile expression worth hoisting.
      private def eligible_cse?(expr : LogicalExpr) : Bool
        case expr
        when BinaryExpr, ExtendedBinaryExpr, CastExpr, CaseExpr, LikeExpr, InListExpr
          true
        when ScalarUdfExpr
          !expr.udf.volatile? && !expr.args.empty?
        else
          false
        end
      end

      # Returns `true` if `expr` or any descendant invokes a volatile `ScalarUDF`.
      private def contains_volatile?(expr : LogicalExpr) : Bool
        return true if expr.is_a?(ScalarUdfExpr) && expr.udf.volatile?
        expr.children.any? { |c| contains_volatile?(c) }
      end

      # Returns the cached canonical string key for `expr`.
      private def expr_key(expr : LogicalExpr, cache : Hash(UInt64, String)) : String
        cache[expr.object_id] ||= expr.to_s
      end

      # Counts occurrences of eligible non-volatile subexpressions in `expr`, returning whether any descendant is volatile.
      private def count_subexprs(
        expr : LogicalExpr,
        counts : Hash(String, Int32),
        expr_by_key : Hash(String, LogicalExpr),
        key_cache : Hash(UInt64, String) = {} of UInt64 => String,
      ) : Bool
        has_volatile = expr.is_a?(ScalarUdfExpr) && expr.udf.volatile?
        expr.children.each do |c|
          has_volatile = true if count_subexprs(c, counts, expr_by_key, key_cache)
        end
        if !has_volatile && eligible_cse?(expr)
          k = expr_key(expr, key_cache)
          counts[k] += 1
          expr_by_key[k] ||= expr
        end
        has_volatile
      end

      # Counts how many times eligible subexpressions matching `key` appear inside `expr`.
      private def count_occurrences(expr : LogicalExpr, key : String, key_cache : Hash(UInt64, String)) : Int32
        if eligible_cse?(expr) && expr_key(expr, key_cache) == key
          return 1
        end
        total = 0
        expr.children.each { |c| total += count_occurrences(c, key, key_cache) }
        total
      end

      # Replaces occurrences of `key` in `expr` with `ColumnExpr.new(col_name)` while preserving `expr`'s output column name.
      private def replace_key_preserving_alias(expr : LogicalExpr, key : String, col_name : String, key_cache : Hash(UInt64, String)) : LogicalExpr
        if expr.is_a?(AliasExpr)
          replaced = replace_key(expr.expr, key, col_name, key_cache)
          replaced.alias(expr.name)
        else
          orig_name = expr.output_name
          replaced = replace_key(expr, key, col_name, key_cache)
          replaced.output_name == orig_name ? replaced : replaced.alias(orig_name)
        end
      end

      # Replaces every eligible subexpression matching `key` in `expr` with `ColumnExpr.new(col_name)`.
      private def replace_key(expr : LogicalExpr, key : String, col_name : String, key_cache : Hash(UInt64, String)) : LogicalExpr
        return ColumnExpr.new(col_name) if eligible_cse?(expr) && expr_key(expr, key_cache) == key
        expr.transform_up do |n|
          (eligible_cse?(n) && expr_key(n, key_cache) == key) ? ColumnExpr.new(col_name) : n
        end
      end
    end

    # 7. Converts `Filter(CrossJoin(L, R), pred)` containing equi-join predicates
    #    between left and right columns into an inner `Plan::Join` (+ optional
    #    residual `Filter`).
    struct EliminateCrossJoin
      include OptimizerRule

      # Creates an `EliminateCrossJoin` rule instance.
      def initialize
      end

      # Returns `"eliminate_cross_join"`.
      def name : String
        "eliminate_cross_join"
      end

      # Rewrites `plan` bottom-up, converting `Filter(CrossJoin)` nodes with equi-join predicates into inner `Plan::Join`s.
      def rewrite(plan : LogicalPlan) : LogicalPlan
        rewrite_node(plan)
      end

      # Recursively visits children and extracts equi-join key pairs from `Filter(CrossJoin)` nodes.
      private def rewrite_node(node : LogicalPlan) : LogicalPlan
        current = OptimizerRules.rewrite_children(node) { |c| rewrite_node(c) }
        return current unless current.is_a?(Plan::Filter) && current.input.is_a?(Plan::CrossJoin)

        cross = current.input.as(Plan::CrossJoin)
        left_sch = cross.left.schema
        right_sch = cross.right.schema
        right_out_names = cross.right_output_names

        equi_keys = [] of {String, String}
        residual = [] of LogicalExpr

        current.predicate.split_conjuncts.each do |conj|
          if conj.is_a?(BinaryExpr) && conj.op.eq? &&
             conj.left.is_a?(ColumnExpr) && conj.right.is_a?(ColumnExpr)
            l_name = conj.left.as(ColumnExpr).name
            r_name = conj.right.as(ColumnExpr).name

            if !left_sch.index_of?(l_name).nil? && (r_idx = right_out_names.index(r_name))
              equi_keys << {l_name, right_sch.fields[r_idx].name}
            elsif !left_sch.index_of?(r_name).nil? && (r_idx = right_out_names.index(l_name))
              equi_keys << {r_name, right_sch.fields[r_idx].name}
            else
              residual << conj
            end
          else
            residual << conj
          end
        end

        return current if equi_keys.empty?

        joined : LogicalPlan = Plan::Join.new(
          cross.left,
          cross.right,
          equi_keys,
          JoinType::Inner,
          right_suffix: cross.right_suffix,
        )
        if rem = LogicalExpr.combine_conjuncts(residual)
          Plan::Filter.new(joined, rem)
        else
          joined
        end
      end
    end

    # 8. Downgrades `LEFT`/`RIGHT`/`FULL` outer joins to `INNER` (or `LEFT`/`RIGHT`)
    #    when an enclosing `Filter` rejects NULLs from the nullable side(s).
    struct EliminateOuterJoin
      include OptimizerRule

      # Creates an `EliminateOuterJoin` rule instance.
      def initialize
      end

      # Returns `"eliminate_outer_join"`.
      def name : String
        "eliminate_outer_join"
      end

      # Rewrites `plan` bottom-up, narrowing outer joins when an enclosing `Filter` rejects NULLs from nullable sides.
      def rewrite(plan : LogicalPlan) : LogicalPlan
        rewrite_node(plan)
      end

      # Recursively visits children and downgrades outer `Plan::Join` types under null-rejecting `Plan::Filter`s.
      private def rewrite_node(node : LogicalPlan) : LogicalPlan
        current = OptimizerRules.rewrite_children(node) { |c| rewrite_node(c) }
        return current unless current.is_a?(Plan::Filter) && current.input.is_a?(Plan::Join)

        join = current.input.as(Plan::Join)
        jtype = join.join_type
        return current unless jtype.left? || jtype.right? || jtype.full?

        left_cols = Set(String).new
        join.left.schema.fields.each { |f| left_cols.add(f.name) }
        right_cols = Set(String).new
        join.right_output_names.each { |n| right_cols.add(n) }

        rejects_left = false
        rejects_right = false
        current.predicate.split_conjuncts.each do |conj|
          rejects_left = true if rejects_nulls?(conj, left_cols)
          rejects_right = true if rejects_nulls?(conj, right_cols)
        end

        new_type = case jtype
                   when .left?
                     rejects_right ? JoinType::Inner : jtype
                   when .right?
                     rejects_left ? JoinType::Inner : jtype
                   when .full?
                     if rejects_left && rejects_right
                       JoinType::Inner
                     elsif rejects_left
                       JoinType::Left
                     elsif rejects_right
                       JoinType::Right
                     else
                       jtype
                     end
                   else
                     jtype
                   end

        return current if new_type == jtype

        new_join = Plan::Join.new(
          join.left,
          join.right,
          join.on,
          new_type,
          join.interval,
          join.right_suffix,
          join.filter,
        )
        Plan::Filter.new(new_join, current.predicate)
      end

      # Returns `true` if `expr` evaluates to `false` or `NULL` whenever all columns in `side_cols` are `NULL`.
      private def rejects_nulls?(expr : LogicalExpr, side_cols : Set(String)) : Bool
        case expr
        when IsNullExpr
          expr.negated? && expr.expr.is_a?(ColumnExpr) && side_cols.includes?(expr.expr.as(ColumnExpr).name)
        when BinaryExpr
          case expr.op
          when .and?
            rejects_nulls?(expr.left, side_cols) || rejects_nulls?(expr.right, side_cols)
          when .or?
            rejects_nulls?(expr.left, side_cols) && rejects_nulls?(expr.right, side_cols)
          when .eq?, .neq?, .lt?, .lte?, .gt?, .gte?, .add?, .sub?, .mul?, .div?
            strictly_propagates_null?(expr.left, side_cols) || strictly_propagates_null?(expr.right, side_cols)
          else
            false
          end
        when LikeExpr
          !expr.negated? && strictly_propagates_null?(expr.expr, side_cols)
        when InListExpr
          !expr.negated? && strictly_propagates_null?(expr.expr, side_cols)
        when NotExpr
          # NOT(NULL) is still NULL (rejected by WHERE), so any strict expression inside NOT rejects NULL
          strictly_propagates_null?(expr.expr, side_cols)
        else
          false
        end
      end

      # Returns `true` if `expr` strictly evaluates to `NULL` when any column in `side_cols` is `NULL`.
      private def strictly_propagates_null?(expr : LogicalExpr, side_cols : Set(String)) : Bool
        case expr
        when ColumnExpr
          side_cols.includes?(expr.name)
        when CastExpr
          strictly_propagates_null?(expr.expr, side_cols)
        when BinaryExpr
          return false if expr.op.and? || expr.op.or?
          strictly_propagates_null?(expr.left, side_cols) || strictly_propagates_null?(expr.right, side_cols)
        else
          false
        end
      end
    end

    # 9. Deduplicates identical expressions in `Sort#exprs` and `Aggregate#group_exprs`.
    struct EliminateDuplicatedExpr
      include OptimizerRule

      # Creates an `EliminateDuplicatedExpr` rule instance.
      def initialize
      end

      # Returns `"eliminate_duplicated_expr"`.
      def name : String
        "eliminate_duplicated_expr"
      end

      # Rewrites `plan` bottom-up, removing duplicate sort keys and group-by expressions.
      def rewrite(plan : LogicalPlan) : LogicalPlan
        rewrite_node(plan)
      end

      # Recursively visits children and deduplicates expressions in `Plan::Sort` and `Plan::Aggregate`.
      private def rewrite_node(node : LogicalPlan) : LogicalPlan
        current = OptimizerRules.rewrite_children(node) { |c| rewrite_node(c) }
        case current
        when Plan::Sort
          seen = Set(String).new
          deduped = [] of SortExpr
          current.exprs.each do |se|
            k = se.expr.to_s
            next if seen.includes?(k)
            seen.add(k)
            deduped << se
          end
          deduped.size == current.exprs.size ? current : Plan::Sort.new(current.input, deduped)
        when Plan::Aggregate
          return current if current.group_exprs.size <= 1
          seen = Set(String).new
          deduped = [] of LogicalExpr
          current.group_exprs.each do |ge|
            k = ge.to_s
            next if seen.includes?(k)
            seen.add(k)
            deduped << ge
          end
          if deduped.size == current.group_exprs.size
            current
          else
            Plan::Aggregate.new(current.input, deduped, current.aggr_exprs, current.window, current.emit_mode)
          end
        else
          current
        end
      end
    end

    # 10. Unwraps widening `CAST(col AS WideType) op literal` comparisons into
    #     direct `col op narrowed_literal` comparisons when the literal converts
    #     losslessly, enabling index/predicate pushdown and avoiding per-row casts.
    struct UnwrapCastInComparison
      include OptimizerRule

      # Creates an `UnwrapCastInComparison` rule instance.
      def initialize
      end

      # Returns `"unwrap_cast_in_comparison"`.
      def name : String
        "unwrap_cast_in_comparison"
      end

      # Rewrites `plan` bottom-up, unwrapping widening numeric casts in `Plan::Filter` comparisons.
      def rewrite(plan : LogicalPlan) : LogicalPlan
        rewrite_node(plan)
      end

      # Recursively visits children and unwraps widening casts inside `Plan::Filter#predicate`.
      private def rewrite_node(node : LogicalPlan) : LogicalPlan
        current = OptimizerRules.rewrite_children(node) { |c| rewrite_node(c) }
        return current unless current.is_a?(Plan::Filter)

        schema = current.input.schema
        rewritten = unwrap_expr(current.predicate, schema)
        rewritten.same?(current.predicate) ? current : Plan::Filter.new(current.input, rewritten)
      end

      # Rewrites comparisons of the form `CAST(col AS Wide) op lit` into `col op narrowed_lit` when lossless.
      private def unwrap_expr(expr : LogicalExpr, schema : Arrow::Schema) : LogicalExpr
        expr.transform_up do |n|
          if n.is_a?(BinaryExpr) && n.op.comparison?
            if (cast = n.left.as?(CastExpr)) && (lit = n.right.as?(LiteralExpr))
              if narrowed = try_narrow(cast, lit, schema)
                BinaryExpr.new(cast.expr, n.op, narrowed)
              else
                n
              end
            elsif (lit = n.left.as?(LiteralExpr)) && (cast = n.right.as?(CastExpr))
              if narrowed = try_narrow(cast, lit, schema)
                BinaryExpr.new(narrowed, n.op, cast.expr)
              else
                n
              end
            else
              n
            end
          else
            n
          end
        end
      end

      # Attempts to losslessly narrow `lit` to the source type of a widening `cast`, returning `nil` if not exact.
      private def try_narrow(cast : CastExpr, lit : LiteralExpr, schema : Arrow::Schema) : LiteralExpr?
        return nil if lit.value.null?
        src_dt = begin
          cast.expr.data_type(schema)
        rescue
          return nil
        end
        wide_dt = cast.target_type
        return nil unless widening_numeric_cast?(src_dt, wide_dt)

        v = lit.value.value
        case src_dt.kind
        when .int8?
          i = exact_int64?(v) || return nil
          return nil if i < Int8::MIN || i > Int8::MAX
          LiteralExpr.new(ScalarValue.from(i.to_i8))
        when .int16?
          i = exact_int64?(v) || return nil
          return nil if i < Int16::MIN || i > Int16::MAX
          LiteralExpr.new(ScalarValue.from(i.to_i16))
        when .int32?
          i = exact_int64?(v) || return nil
          return nil if i < Int32::MIN || i > Int32::MAX
          LiteralExpr.new(ScalarValue.from(i.to_i32))
        when .int64?
          i = exact_int64?(v) || return nil
          LiteralExpr.new(ScalarValue.from(i))
        when .uint8?
          i = exact_int64?(v) || return nil
          return nil if i < 0 || i > UInt8::MAX
          LiteralExpr.new(ScalarValue.from(i.to_u8))
        when .uint16?
          i = exact_int64?(v) || return nil
          return nil if i < 0 || i > UInt16::MAX
          LiteralExpr.new(ScalarValue.from(i.to_u16))
        when .uint32?
          i = exact_int64?(v) || return nil
          return nil if i < 0 || i > UInt32::MAX
          LiteralExpr.new(ScalarValue.from(i.to_u32))
        when .float32?
          if v.is_a?(Float64) && !v.nan? && v.to_f32.to_f64 == v
            LiteralExpr.new(ScalarValue.from(v.to_f32))
          else
            nil
          end
        else
          nil
        end
      end

      # Returns `true` if casting from `src` to `dst` is a widening numeric conversion.
      private def widening_numeric_cast?(src : Arrow::DataType, dst : Arrow::DataType) : Bool
        case src.kind
        when .int8?    then dst.kind.int16? || dst.kind.int32? || dst.kind.int64? || dst.kind.float32? || dst.kind.float64?
        when .int16?   then dst.kind.int32? || dst.kind.int64? || dst.kind.float32? || dst.kind.float64?
        when .int32?   then dst.kind.int64? || dst.kind.float64?
        when .int64?   then dst.kind.float64?
        when .uint8?   then dst.kind.uint16? || dst.kind.uint32? || dst.kind.uint64? || dst.kind.int16? || dst.kind.int32? || dst.kind.int64? || dst.kind.float32? || dst.kind.float64?
        when .uint16?  then dst.kind.uint32? || dst.kind.uint64? || dst.kind.int32? || dst.kind.int64? || dst.kind.float32? || dst.kind.float64?
        when .uint32?  then dst.kind.uint64? || dst.kind.int64? || dst.kind.float64?
        when .float32? then dst.kind.float64?
        else                false
        end
      end

      # Returns `v` as an exact `Int64` if representable without precision loss, otherwise `nil`.
      private def exact_int64?(v) : Int64?
        case v
        when Int8   then v.to_i64
        when Int16  then v.to_i64
        when Int32  then v.to_i64
        when Int64  then v
        when UInt8  then v.to_i64
        when UInt16 then v.to_i64
        when UInt32 then v.to_i64
        when UInt64 then v <= Int64::MAX.to_u64 ? v.to_i64 : nil
        when Float64
          return nil unless v.finite?
          return nil if v < -9_007_199_254_740_992.0 || v > 9_007_199_254_740_992.0
          i = v.to_i64
          i.to_f64 == v ? i : nil
        when Float32
          return nil unless v.finite?
          i = v.to_i64
          i.to_f32 == v ? i : nil
        else
          nil
        end
      end
    end
  end
end
