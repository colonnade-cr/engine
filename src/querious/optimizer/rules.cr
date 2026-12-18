require "./optimizer"

module Querious
  module OptimizerRules
    protected def self.rewrite_children(node : LogicalPlan, &) : LogicalPlan
      case node
      when Plan::TableScan, Plan::EmptyRelation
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
          Plan::Join.new(l, r, node.on, node.join_type, node.interval, node.right_suffix)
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

      def name : String
        "constant_folding"
      end

      def rewrite(plan : LogicalPlan) : LogicalPlan
        rewrite_node(plan)
      end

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
            when nil  then return LiteralExpr.new(ScalarValue.null(Columnar::DataType.boolean))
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
                when nil  then LiteralExpr.new(ScalarValue.null(Columnar::DataType.boolean))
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
          dt = node.op.comparison? ? Columnar::DataType.boolean : l.value.data_type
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

      def name : String
        "filter_pushdown"
      end

      def rewrite(plan : LogicalPlan) : LogicalPlan
        push(plan)
      end

      private def push(node : LogicalPlan) : LogicalPlan
        if node.is_a?(Plan::Filter)
          inner = push(node.input)
          orig = inner.same?(node.input) ? node : nil
          push_filter_into(inner, node.predicate, orig)
        else
          OptimizerRules.rewrite_children(node) { |child| push(child) }
        end
      end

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
            when ::Querious::FilterPushdown::Exact
              cur_pushed = pushed || input.filters
              unless cur_pushed.includes?(conj)
                arr = pushed || (pushed = input.filters.dup)
                arr << conj
              end
            when ::Querious::FilterPushdown::Inexact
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

      private def rewrite_right_join_columns(
        expr : LogicalExpr,
        right_out_names : Array(String),
        right_fields : Array(Columnar::Field),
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

      # Lightweight column name set: avoids Hash/SipHash allocations for typical
      # queries with <= 16 columns, promoting transparently to Set(String) above 16.
      private struct ColSet
        @small : Array(String)
        @large : Set(String)?

        def initialize(capacity : Int32 = 8)
          if capacity > 16
            @small = [] of String
            @large = Set(String).new(initial_capacity: capacity)
          else
            @small = Array(String).new(capacity)
            @large = nil
          end
        end

        protected def initialize(@small : Array(String), @large : Set(String)?)
        end

        def empty? : Bool
          if l = @large
            l.empty?
          else
            @small.empty?
          end
        end

        def includes?(name : String) : Bool
          if l = @large
            l.includes?(name)
          else
            @small.each { |s| return true if s.same?(name) || s == name }
            false
          end
        end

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

        def delete(name : String) : Nil
          if l = @large
            l.delete(name)
          else
            @small.delete(name)
          end
        end

        def dup : ColSet
          if l = @large
            ColSet.new([] of String, l.dup)
          else
            ColSet.new(@small.dup, nil)
          end
        end
      end

      def name : String
        "projection_pushdown"
      end

      def rewrite(plan : LogicalPlan) : LogicalPlan
        sch = plan.schema
        required = ColSet.new(sch.size)
        sch.fields.each { |f| required << f.name }
        prune(plan, required)
      end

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

      private def prune(node : LogicalPlan, required : ColSet) : LogicalPlan
        case node
        when Plan::Projection
          needed = ColSet.new(node.exprs.size)
          node.exprs.each do |expr|
            expr.each_referenced_column { |c| needed << c }
          end
          new_input = prune(node.input, needed)
          new_input.same?(node.input) ? node : node.with_input_preserving_schema(new_input)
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
              node.right_suffix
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
          node
        end
      end
    end

    # 4. Limit composition and pushdown past `Projection` / `WatermarkAssign` into `TableScan`.
    struct LimitPushdown
      include OptimizerRule

      def name : String
        "limit_pushdown"
      end

      def rewrite(plan : LogicalPlan) : LogicalPlan
        push(plan)
      end

      private def push(node : LogicalPlan) : LogicalPlan
        if node.is_a?(Plan::Limit)
          inner = push(node.input)
          orig = inner.same?(node.input) ? node : nil
          push_limit(inner, node.skip, node.fetch, orig)
        else
          OptimizerRules.rewrite_children(node) { |child| push(child) }
        end
      end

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
  end
end
