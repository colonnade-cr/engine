require "./optimizer"

module Querious
  module OptimizerRules
    # 1. Constant folding & boolean simplification + empty-relation pruning.
    struct ConstantFolding
      include OptimizerRule

      def name : String
        "constant_folding"
      end

      def rewrite(plan : LogicalPlan) : LogicalPlan
        plan.transform_up do |node|
          case node
          when Plan::Filter
            if node.input.is_a?(Plan::EmptyRelation) && !node.input.as(Plan::EmptyRelation).produce_one_row?
              Plan::EmptyRelation.new(node.schema)
            else
              folded = fold_expr(node.predicate)
              if folded.is_a?(LiteralExpr)
                case folded.value.value
                when true  then node.input
                when false then Plan::EmptyRelation.new(node.schema)
                when nil   then Plan::EmptyRelation.new(node.schema)
                else            Plan::Filter.new(node.input, folded)
                end
              else
                Plan::Filter.new(node.input, folded)
              end
            end
          when Plan::Projection
            if node.input.is_a?(Plan::EmptyRelation) && !node.input.as(Plan::EmptyRelation).produce_one_row?
              Plan::EmptyRelation.new(node.schema)
            else
              Plan::Projection.new(node.input, node.exprs.map { |e| fold_expr(e) })
            end
          when Plan::Limit
            if (node.input.is_a?(Plan::EmptyRelation) && !node.input.as(Plan::EmptyRelation).produce_one_row?) || node.fetch == 0_i64
              Plan::EmptyRelation.new(node.schema)
            else
              node
            end
          when Plan::WatermarkAssign
            if node.input.is_a?(Plan::EmptyRelation) && !node.input.as(Plan::EmptyRelation).produce_one_row?
              Plan::EmptyRelation.new(node.schema)
            else
              node
            end
          else
            node
          end
        end
      end

      private def fold_expr(expr : LogicalExpr) : LogicalExpr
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
        case node
        when Plan::Filter
          inner = push(node.input)
          push_filter_into(inner, node.predicate)
        else
          kids = node.children
          return node if kids.empty?
          node.with_new_children(kids.map { |k| push(k) })
        end
      end

      private def push_filter_into(input : LogicalPlan, predicate : LogicalExpr) : LogicalPlan
        case input
        when Plan::Filter
          # Combine adjacent filters so all conjuncts can be analyzed together
          push_filter_into(input.input, input.predicate.and(predicate))
        when Plan::Projection
          # Build map of output column name -> underlying expression
          mapping = {} of String => LogicalExpr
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
            cols = conj.referenced_columns
            if cols.all? { |c| mapping[c]?.is_a?(ColumnExpr) }
              rewritten = conj.transform_up do |e|
                if e.is_a?(ColumnExpr) && (mapped = mapping[e.name]?)
                  mapped
                else
                  e
                end
              end
              pushable << rewritten
            else
              remaining << conj
            end
          end

          new_input = if combined = LogicalExpr.combine_conjuncts(pushable)
                        push_filter_into(input.input, combined)
                      else
                        input.input
                      end
          proj = Plan::Projection.new(new_input, input.exprs)
          if rem = LogicalExpr.combine_conjuncts(remaining)
            Plan::Filter.new(proj, rem)
          else
            proj
          end
        when Plan::TableScan
          conjuncts = predicate.split_conjuncts
          support = input.provider.supports_filter_pushdown(conjuncts)

          pushed = input.filters.dup
          residual = [] of LogicalExpr

          conjuncts.each_with_index do |conj, idx|
            case support[idx]
            when ::Querious::FilterPushdown::Exact
              pushed << conj unless pushed.includes?(conj)
            when ::Querious::FilterPushdown::Inexact
              pushed << conj unless pushed.includes?(conj)
              residual << conj
            else
              residual << conj
            end
          end

          scan = pushed.size == input.filters.size ? input : input.with_filters(pushed)
          if rem = LogicalExpr.combine_conjuncts(residual)
            Plan::Filter.new(scan, rem)
          else
            scan
          end
        when Plan::Join
          left_cols = input.left.schema.column_names.to_set
          right_out_to_orig = {} of String => String
          unless input.join_type.left_semi? || input.join_type.left_anti?
            input.right.schema.fields.each_with_index do |rf, idx|
              right_out_to_orig[input.right_output_names[idx]] = rf.name
            end
          end

          can_push_left = input.join_type.inner? || input.join_type.left? || input.join_type.left_semi? || input.join_type.left_anti?
          can_push_right = input.join_type.inner? || input.join_type.right?

          left_preds = [] of LogicalExpr
          right_preds = [] of LogicalExpr
          remaining = [] of LogicalExpr

          predicate.split_conjuncts.each do |conj|
            cols = conj.referenced_columns
            if !cols.empty? && can_push_left && cols.all? { |c| left_cols.includes?(c) }
              left_preds << conj
            elsif !cols.empty? && can_push_right && cols.all? { |c| right_out_to_orig.has_key?(c) }
              rewritten = conj.transform_up do |e|
                if e.is_a?(ColumnExpr) && (orig = right_out_to_orig[e.name]?)
                  ColumnExpr.new(orig)
                else
                  e
                end
              end
              right_preds << rewritten
            else
              remaining << conj
            end
          end

          new_left = if lp = LogicalExpr.combine_conjuncts(left_preds)
                       push_filter_into(input.left, lp)
                     else
                       input.left
                     end
          new_right = if rp = LogicalExpr.combine_conjuncts(right_preds)
                        push_filter_into(input.right, rp)
                      else
                        input.right
                      end
          joined = Plan::Join.new(new_left, new_right, input.on, input.join_type, input.interval, input.right_suffix)
          if rem = LogicalExpr.combine_conjuncts(remaining)
            Plan::Filter.new(joined, rem)
          else
            joined
          end
        when Plan::CrossJoin
          left_cols = input.left.schema.column_names.to_set
          right_out_to_orig = {} of String => String
          input.right.schema.fields.each_with_index do |rf, idx|
            right_out_to_orig[input.right_output_names[idx]] = rf.name
          end

          left_preds = [] of LogicalExpr
          right_preds = [] of LogicalExpr
          remaining = [] of LogicalExpr

          predicate.split_conjuncts.each do |conj|
            cols = conj.referenced_columns
            if !cols.empty? && cols.all? { |c| left_cols.includes?(c) }
              left_preds << conj
            elsif !cols.empty? && cols.all? { |c| right_out_to_orig.has_key?(c) }
              rewritten = conj.transform_up do |e|
                if e.is_a?(ColumnExpr) && (orig = right_out_to_orig[e.name]?)
                  ColumnExpr.new(orig)
                else
                  e
                end
              end
              right_preds << rewritten
            else
              remaining << conj
            end
          end

          new_left = if lp = LogicalExpr.combine_conjuncts(left_preds)
                       push_filter_into(input.left, lp)
                     else
                       input.left
                     end
          new_right = if rp = LogicalExpr.combine_conjuncts(right_preds)
                        push_filter_into(input.right, rp)
                      else
                        input.right
                      end
          joined = Plan::CrossJoin.new(new_left, new_right, input.right_suffix)
          if rem = LogicalExpr.combine_conjuncts(remaining)
            Plan::Filter.new(joined, rem)
          else
            joined
          end
        when Plan::Aggregate
          if input.window.nil? && input.emit_mode.final? && !input.group_exprs.empty?
            group_map = {} of String => LogicalExpr
            input.group_exprs.each do |ge|
              if ge.is_a?(AliasExpr)
                group_map[ge.name] = ge.expr
              else
                group_map[ge.output_name] = ge
              end
            end

            pushable = [] of LogicalExpr
            remaining = [] of LogicalExpr
            predicate.split_conjuncts.each do |conj|
              cols = conj.referenced_columns
              if !cols.empty? && cols.all? { |c| group_map.has_key?(c) }
                rewritten = conj.transform_up do |e|
                  if e.is_a?(ColumnExpr) && (mapped = group_map[e.name]?)
                    mapped
                  else
                    e
                  end
                end
                pushable << rewritten
              else
                remaining << conj
              end
            end

            new_input = if p = LogicalExpr.combine_conjuncts(pushable)
                          push_filter_into(input.input, p)
                        else
                          input.input
                        end
            agg = Plan::Aggregate.new(new_input, input.group_exprs, input.aggr_exprs, input.window, input.emit_mode)
            if rem = LogicalExpr.combine_conjuncts(remaining)
              Plan::Filter.new(agg, rem)
            else
              agg
            end
          else
            Plan::Filter.new(input, predicate)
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
                cols = conj.referenced_columns
                if !cols.empty? && cols.all? { |c| cp.includes?(c) }
                  pushable << conj
                else
                  remaining << conj
                end
              end
              if p = LogicalExpr.combine_conjuncts(pushable)
                new_input = push_filter_into(input.input, p)
                win = Plan::Window.new(new_input, input.window_exprs)
                return (rem = LogicalExpr.combine_conjuncts(remaining)) ? Plan::Filter.new(win, rem) : win
              end
            end
          end
          Plan::Filter.new(input, predicate)
        when Plan::Distinct
          Plan::Distinct.new(push_filter_into(input.input, predicate))
        when Plan::Sort
          Plan::Sort.new(push_filter_into(input.input, predicate), input.exprs)
        when Plan::WatermarkAssign
          # Do NOT push filters below WatermarkAssign (preserves event-time watermark progress).
          Plan::Filter.new(input, predicate)
        else
          Plan::Filter.new(input, predicate)
        end
      end
    end

    # 3. Top-down projection pruning pushing required columns into `TableScan`.
    struct ProjectionPushdown
      include OptimizerRule

      def name : String
        "projection_pushdown"
      end

      def rewrite(plan : LogicalPlan) : LogicalPlan
        required = plan.schema.column_names.to_set
        prune(plan, required)
      end

      private def prune(node : LogicalPlan, required : Set(String)) : LogicalPlan
        case node
        when Plan::Projection
          needed = Set(String).new
          node.exprs.each do |expr|
            expr.referenced_columns.each { |c| needed << c }
          end
          Plan::Projection.new(prune(node.input, needed), node.exprs)
        when Plan::Filter
          needed = required.dup
          node.predicate.referenced_columns.each { |c| needed << c }
          Plan::Filter.new(prune(node.input, needed), node.predicate)
        when Plan::WatermarkAssign
          needed = required.dup
          needed << node.column
          Plan::WatermarkAssign.new(prune(node.input, needed), node.column, node.max_out_of_orderness_ns)
        when Plan::Limit
          Plan::Limit.new(prune(node.input, required), node.skip, node.fetch)
        when Plan::Sort
          needed = required.dup
          node.exprs.each do |se|
            se.expr.referenced_columns.each { |c| needed << c }
          end
          Plan::Sort.new(prune(node.input, needed), node.exprs)
        when Plan::Window
          needed = required.dup
          node.window_exprs.each do |we|
            we.referenced_columns.each { |c| needed << c }
          end
          Plan::Window.new(prune(node.input, needed), node.window_exprs)
        when Plan::Aggregate
          needed = Set(String).new
          if w = node.window
            needed << w.time_column
          end
          node.group_exprs.each do |g|
            g.referenced_columns.each { |c| needed << c }
          end
          node.aggr_exprs.each do |a|
            a.referenced_columns.each { |c| needed << c }
          end
          Plan::Aggregate.new(prune(node.input, needed), node.group_exprs, node.aggr_exprs, node.window, node.emit_mode)
        when Plan::Join
          left_needed = Set(String).new
          right_needed = Set(String).new

          # Always retain join keys and interval timestamp columns
          node.on.each do |lk, rk|
            left_needed << lk
            right_needed << rk
          end
          if iv = node.interval
            left_needed << iv.left_time_col
            right_needed << iv.right_time_col
          end

          left_names = node.left.schema.column_names.to_set
          node.left.schema.fields.each do |f|
            left_needed << f.name if required.includes?(f.name)
          end

          unless node.join_type.left_semi? || node.join_type.left_anti?
            node.right.schema.fields.each_with_index do |rf, idx|
              out_name = node.right_output_names[idx]
              if required.includes?(out_name)
                right_needed << rf.name
                # If suffixing happened because left had the same name, keep left's name
                # so the suffixed output name stays stable.
                left_needed << rf.name if out_name != rf.name && left_names.includes?(rf.name)
              end
            end
          end

          Plan::Join.new(
            prune(node.left, left_needed),
            prune(node.right, right_needed),
            node.on,
            node.join_type,
            node.interval,
            node.right_suffix
          )
        when Plan::CrossJoin
          left_needed = Set(String).new
          right_needed = Set(String).new
          left_names = node.left.schema.column_names.to_set
          node.left.schema.fields.each do |f|
            left_needed << f.name if required.includes?(f.name)
          end
          node.right.schema.fields.each_with_index do |rf, idx|
            out_name = node.right_output_names[idx]
            if required.includes?(out_name)
              right_needed << rf.name
              left_needed << rf.name if out_name != rf.name && left_names.includes?(rf.name)
            end
          end
          # Keep at least 1 column on each side if empty so row count is preserved
          left_needed << node.left.schema[0].name if left_needed.empty? && node.left.schema.size > 0
          right_needed << node.right.schema[0].name if right_needed.empty? && node.right.schema.size > 0
          Plan::CrossJoin.new(prune(node.left, left_needed), prune(node.right, right_needed), node.right_suffix)
        when Plan::Distinct
          all_cols = node.input.schema.column_names.to_set
          Plan::Distinct.new(prune(node.input, all_cols))
        when Plan::Unnest
          needed = required.dup
          needed.delete(node.output_name)
          needed << node.column_name
          Plan::Unnest.new(prune(node.input, needed), node.column_name, node.output_name)
        when Plan::SetOp
          l_cols = node.left.schema.column_names.to_set
          r_cols = node.right.schema.column_names.to_set
          Plan::SetOp.new(prune(node.left, l_cols), prune(node.right, r_cols), node.kind, node.all?)
        when Plan::SharedCte
          all_cols = node.input.schema.column_names.to_set
          Plan::SharedCte.new(node.name, prune(node.input, all_cols), node.cte_id, node.consumer_count)
        when Plan::TableScan
          needed = required.dup
          node.filters.each do |f|
            f.referenced_columns.each { |c| needed << c }
          end

          full = node.provider.schema
          indices = [] of Int32
          full.fields.each_with_index do |field, idx|
            indices << idx if needed.includes?(field.name)
          end

          if indices.size == full.size
            node.projection.nil? ? node : node.with_projection(nil)
          else
            node.projection == indices ? node : node.with_projection(indices)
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
        case node
        when Plan::Limit
          inner = push(node.input)
          push_limit(inner, node.skip, node.fetch)
        else
          kids = node.children
          return node if kids.empty?
          node.with_new_children(kids.map { |k| push(k) })
        end
      end

      private def push_limit(input : LogicalPlan, skip : Int64, fetch : Int64?) : LogicalPlan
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
          push_limit(input.input, combined_skip, combined_fetch)
        when Plan::Projection
          # Projection is 1:1 per row, so Limit can safely run underneath it
          Plan::Projection.new(push_limit(input.input, skip, fetch), input.exprs)
        when Plan::WatermarkAssign
          # WatermarkAssign is 1:1 per row, so Limit can push underneath
          Plan::WatermarkAssign.new(push_limit(input.input, skip, fetch), input.column, input.max_out_of_orderness_ns)
        when Plan::TableScan
          if skip == 0 && fetch
            # Push fetch hint into TableScan and keep Limit only if skip > 0
            # (MemorySourceExec/ChannelSourceExec honors fetch directly when set,
            # while Limit guarantees exactness for custom TableProviders).
            Plan::Limit.new(input.with_fetch(fetch), 0_i64, fetch)
          else
            Plan::Limit.new(input, skip, fetch)
          end
        else
          Plan::Limit.new(input, skip, fetch)
        end
      end
    end
  end
end
