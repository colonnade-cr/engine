require "querious-sqlparser"
require "../expr/plan_builder"
require "../expr/udf"
require "../expr/window_expr"
require "../physical_plan/sort"

module Querious
  module SQL
    # Translates a parsed `SQL::Statement` into a `Querious::LogicalPlan`
    # using the active `Session`'s catalogs, schemas, and UDF registry.
    class SqlToRel
      # Tracks table aliases -> available column names & remapping after joins.
      private class RelationScope
        # Maps alias (e.g. "o") -> Hash(original_col_name -> resolved_col_name_in_plan_schema)
        getter aliases = {} of String => Hash(String, String)

        def register(alias_name : String, schema : Columnar::Schema, name_map : Hash(String, String)? = nil) : Nil
          map = {} of String => String
          schema.fields.each do |f|
            map[f.name] = name_map ? (name_map[f.name]? || f.name) : f.name
          end
          @aliases[alias_name] = map
        end

        def merge_join(left_scope : RelationScope, right_scope : RelationScope, join_plan : Plan::Join) : Nil
          left_scope.aliases.each { |k, v| @aliases[k] = v.dup }
          right_fields = join_plan.right.schema.fields
          right_remap = {} of String => String
          right_fields.each_with_index do |rf, idx|
            unless join_plan.join_type.left_semi? || join_plan.join_type.left_anti?
              right_remap[rf.name] = join_plan.right_output_names[idx]
            end
          end

          right_scope.aliases.each do |k, v|
            mapped = {} of String => String
            v.each do |orig, cur|
              mapped[orig] = right_remap[cur]? || cur
            end
            @aliases[k] = mapped
          end
        end

        def merge_cross_join(left_scope : RelationScope, right_scope : RelationScope, cross_plan : Plan::CrossJoin) : Nil
          left_scope.aliases.each { |k, v| @aliases[k] = v.dup }
          right_fields = cross_plan.right.schema.fields
          right_remap = {} of String => String
          right_fields.each_with_index do |rf, idx|
            right_remap[rf.name] = cross_plan.right_output_names[idx]
          end
          right_scope.aliases.each do |k, v|
            mapped = {} of String => String
            v.each do |orig, cur|
              mapped[orig] = right_remap[cur]? || cur
            end
            @aliases[k] = mapped
          end
        end

        def resolve_qualified(qualifier : String, col_name : String) : String
          table_map = @aliases[qualifier]? || raise SchemaError.new("Unknown table alias #{qualifier.inspect}")
          table_map[col_name]? || raise SchemaError.new("Column #{col_name.inspect} not found in #{qualifier.inspect}")
        end

        def columns_for_alias(qualifier : String) : Array(String)
          table_map = @aliases[qualifier]? || raise SchemaError.new("Unknown table alias #{qualifier.inspect}")
          table_map.values
        end
      end

      @@next_cte_id = Atomic(UInt64).new(1_u64)

      @session : Session
      @ctes = {} of String => LogicalPlan
      @subq_counter = 0

      def initialize(@session : Session)
      end

      def plan_statement(stmt : Statement) : LogicalPlan
        case stmt
        when QueryStatement
          plan_query(stmt.query)
        when ExplainStatement
          inner = plan_statement(stmt.statement)
          optimized = @session.optimize(inner)
          rows = [
            {"logical_plan", inner.explain.strip},
            {"optimized_logical_plan", optimized.explain.strip},
          ]
          if stmt.verbose? || stmt.analyze?
            phys = @session.create_physical_plan(optimized)
            rows << {"physical_plan", phys.explain.strip}
            if stmt.analyze?
              if analyzed = @session.run_explain_analyze(phys)
                rows << {"explain_analyze", analyzed}
              end
            end
          end
          Plan::ExplainPlan.new(rows)
        else
          raise UnsupportedError.new("Unsupported SQL statement #{stmt.class}")
        end
      end

      def plan_query(query : Query) : LogicalPlan
        saved_ctes = @ctes.dup
        begin
          unless query.ctes.empty?
            cte_refs = count_cte_references(query)
            query.ctes.each do |cte|
              planned = plan_query(cte.query)
              refs = cte_refs[cte.name]? || 0
              if refs >= 2
                cid = @@next_cte_id.add(1_u64)
                @ctes[cte.name] = Plan::SharedCte.new(cte.name, planned, cid, refs)
              else
                @ctes[cte.name] = planned
              end
            end
          end

          unless query.set_ops.empty?
            plan = plan_set_op_query(query)
            return apply_order_and_limit(plan, query, nil, RelationScope.new, is_aggregate: true)
          end

          if lq = query.left_query
            plan = plan_query(lq)
            return apply_order_and_limit(plan, query, nil, RelationScope.new, is_aggregate: true)
          end

          plan_select_with_modifiers(query)
        ensure
          @ctes = saved_ctes
        end
      end

      private def count_cte_references(query : Query) : Hash(String, Int32)
        counts = Hash(String, Int32).new(0)
        cte_names = query.ctes.map(&.name).to_set
        query.ctes.each_with_index do |cte, i|
          # Only earlier CTEs can be referenced by later CTEs
          earlier = query.ctes[0...i].map(&.name).to_set
          count_refs_in_query(cte.query, earlier, counts) unless earlier.empty?
        end
        if lq = query.left_query
          count_refs_in_query(lq, cte_names, counts)
        else
          count_refs_in_select(query.select, cte_names, counts)
        end
        query.set_ops.each do |br|
          count_refs_in_query(br.right, cte_names, counts)
        end
        counts
      end

      private def count_refs_in_query(q : Query, names : Set(String), counts : Hash(String, Int32)) : Nil
        shadowed = names - q.ctes.map(&.name).to_set
        q.ctes.each { |c| count_refs_in_query(c.query, shadowed, counts) }
        if lq = q.left_query
          count_refs_in_query(lq, shadowed, counts)
        else
          count_refs_in_select(q.select, shadowed, counts)
        end
        q.set_ops.each { |br| count_refs_in_query(br.right, shadowed, counts) }
      end

      private def count_refs_in_select(sel : Select, names : Set(String), counts : Hash(String, Int32)) : Nil
        if f = sel.from
          count_refs_in_factor(f, names, counts)
        end
        sel.joins.each do |jc|
          count_refs_in_factor(jc.relation, names, counts)
          if c = jc.condition
            count_refs_in_expr(c, names, counts)
          end
        end
        if w = sel.selection
          count_refs_in_expr(w, names, counts)
        end
        sel.projection.each do |item|
          count_refs_in_expr(item.expr, names, counts) if item.is_a?(ExprItem)
        end
        if h = sel.having
          count_refs_in_expr(h, names, counts)
        end
      end

      private def count_refs_in_factor(factor : TableFactor, names : Set(String), counts : Hash(String, Int32)) : Nil
        case factor
        when NamedTable
          if factor.reference.catalog.nil? && factor.reference.schema.nil? && names.includes?(factor.reference.table)
            counts[factor.reference.table] += 1
          end
        when SubqueryTable
          count_refs_in_query(factor.query, names, counts)
        when WindowTvf
          count_refs_in_factor(factor.table, names, counts)
        end
      end

      private def count_refs_in_expr(expr : SqlExpr, names : Set(String), counts : Hash(String, Int32)) : Nil
        case expr
        when SqlSubquery
          count_refs_in_query(expr.query, names, counts)
        when SqlExists
          count_refs_in_query(expr.subquery, names, counts)
        when SqlInSubquery
          count_refs_in_expr(expr.expr, names, counts)
          count_refs_in_query(expr.subquery, names, counts)
        when SqlInList
          count_refs_in_expr(expr.expr, names, counts)
          expr.list.each { |e| count_refs_in_expr(e, names, counts) }
        when SqlBinary
          count_refs_in_expr(expr.left, names, counts)
          count_refs_in_expr(expr.right, names, counts)
        when SqlUnary  then count_refs_in_expr(expr.expr, names, counts)
        when SqlCast   then count_refs_in_expr(expr.expr, names, counts)
        when SqlIsNull then count_refs_in_expr(expr.expr, names, counts)
        when SqlLike
          count_refs_in_expr(expr.expr, names, counts)
          count_refs_in_expr(expr.pattern, names, counts)
        when SqlBetween
          count_refs_in_expr(expr.expr, names, counts)
          count_refs_in_expr(expr.low, names, counts)
          count_refs_in_expr(expr.high, names, counts)
        when SqlCase
          expr.branches.each do |c, v|
            count_refs_in_expr(c, names, counts)
            count_refs_in_expr(v, names, counts)
          end
          if e = expr.else_expr
            count_refs_in_expr(e, names, counts)
          end
        when SqlFunction
          expr.args.each { |a| count_refs_in_expr(a, names, counts) }
        end
      end

      private def plan_set_op_query(query : Query) : LogicalPlan
        # Respect SQL precedence: INTERSECT binds tighter than UNION / EXCEPT
        terms = [] of LogicalPlan
        ops = [] of {SetOpKind, Bool}

        first_plan = if lq = query.left_query
                       plan_query(lq)
                     else
                       plan_select_with_modifiers(Query.new(query.select, emit_mode: query.emit_mode))
                     end
        terms << first_plan

        query.set_ops.each do |br|
          rhs = plan_query(br.right)
          if br.kind.intersect?
            lhs = terms.pop
            terms << Plan::SetOp.new(lhs, rhs, SetOpKind::Intersect, all: br.all?)
          else
            ops << {br.kind, br.all?}
            terms << rhs
          end
        end

        acc = terms[0]
        ops.each_with_index do |(kind, all), i|
          acc = Plan::SetOp.new(acc, terms[i + 1], kind, all: all)
        end
        acc
      end

      private def plan_select_with_modifiers(query : Query) : LogicalPlan
        sel = query.select
        plan, scope, window_spec = if from_factor = sel.from
                                     plan_table_factor(from_factor)
                                   else
                                     {
                                       Plan::EmptyRelation.new(Columnar::Schema.new([] of Columnar::Field), produce_one_row: true).as(LogicalPlan),
                                       RelationScope.new,
                                       nil.as(WindowSpec?),
                                     }
                                   end

        # Apply JOINs (including CROSS JOIN and CROSS JOIN UNNEST(...))
        sel.joins.each do |jc|
          if jc.cross?
            if (ut = jc.relation).is_a?(UnnestTable)
              plan, scope = plan_cross_unnest(plan, scope, ut)
            else
              right_plan, right_scope, right_win = plan_table_factor(jc.relation)
              raise UnsupportedError.new("Window TVF on right side of CROSS JOIN is not supported") if right_win
              cross_plan = Plan::CrossJoin.new(plan, right_plan)
              merged = RelationScope.new
              merged.merge_cross_join(scope, right_scope, cross_plan)
              plan = cross_plan
              scope = merged
            end
          else
            right_plan, right_scope, right_win = plan_table_factor(jc.relation)
            raise UnsupportedError.new("Window TVF on right side of JOIN is not supported") if right_win
            plan, scope = plan_join(plan, scope, right_plan, right_scope, jc)
          end
        end

        # Apply WHERE (including IN subquery, EXISTS subquery, and scalar subqueries)
        if where_expr = sel.selection
          plan = apply_where_with_subqueries(plan, scope, where_expr)
        end

        # Rewrite any scalar subqueries in SELECT projection into LEFT JOINed columns
        proj_items = sel.projection.map do |item|
          if item.is_a?(ExprItem) && contains_scalar_subquery?(item.expr)
            rewritten, new_plan = rewrite_scalar_subqueries(item.expr, plan, scope)
            plan = new_plan
            ExprItem.new(rewritten, item.alias_name).as(SelectItem)
          else
            item
          end
        end
        effective_sel = if proj_items == sel.projection
                          sel
                        else
                          Select.new(proj_items, sel.from, sel.joins, sel.selection, sel.group_by, sel.having, distinct: sel.distinct?)
                        end

        # Support `SELECT ..., UNNEST(col) [AS alias], ... FROM t`
        unnest_items = effective_sel.projection.select do |item|
          item.is_a?(ExprItem) && item.expr.is_a?(SqlFunction) && item.expr.as(SqlFunction).name.upcase == "UNNEST"
        end
        unless unnest_items.empty?
          rewritten_items = effective_sel.projection.map do |item|
            if item.is_a?(ExprItem) && item.expr.is_a?(SqlFunction) && item.expr.as(SqlFunction).name.upcase == "UNNEST"
              fn = item.expr.as(SqlFunction)
              raise ParseError.new("UNNEST expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
              arg_expr = plan_expr(fn.args[0], plan.schema, scope)
              list_col_name = if arg_expr.is_a?(ColumnExpr)
                                arg_expr.name
                              else
                                tmp = "__unnest_src_#{@subq_counter += 1}"
                                keep_exprs = plan.schema.fields.map { |f| ColumnExpr.new(f.name).as(LogicalExpr) }
                                keep_exprs << arg_expr.alias(tmp)
                                plan = Plan::Projection.new(plan, keep_exprs)
                                tmp
                              end
              out_col = item.alias_name || list_col_name
              plan = Plan::Unnest.new(plan, list_col_name, out_col)
              ExprItem.new(SqlIdent.new([out_col]), item.alias_name).as(SelectItem)
            else
              item
            end
          end
          effective_sel = Select.new(rewritten_items, effective_sel.from, effective_sel.joins, effective_sel.selection, effective_sel.group_by, effective_sel.having, distinct: effective_sel.distinct?)
        end

        # Determine whether this query performs aggregation / windowing
        is_aggregate = !effective_sel.group_by.empty? || !window_spec.nil? || !effective_sel.having.nil? ||
                       effective_sel.projection.any? { |item| item.is_a?(ExprItem) && contains_aggregate?(item.expr) }

        pre_proj_plan = plan
        if is_aggregate
          plan = plan_aggregate_select(plan, scope, effective_sel, window_spec, query.emit_mode)
        elsif effective_sel.projection.any? { |item| item.is_a?(ExprItem) && contains_window?(item.expr) }
          plan = plan_window_select(plan, scope, effective_sel)
        else
          proj_exprs = build_projection_list(effective_sel.projection, plan.schema, scope)
          plan = Plan::Projection.new(plan, proj_exprs)
        end

        if effective_sel.distinct?
          plan = Plan::Distinct.new(plan)
        end

        apply_order_and_limit(plan, query, effective_sel.distinct? ? nil : pre_proj_plan, scope, is_aggregate: is_aggregate || effective_sel.distinct?)
      end

      private def apply_order_and_limit(
        plan : LogicalPlan,
        query : Query,
        pre_proj_plan : LogicalPlan?,
        scope : RelationScope,
        is_aggregate : Bool,
      ) : LogicalPlan
        # Apply ORDER BY (resolving against output schema first, including 1-based positional ordinals;
        # for non-aggregate projections, also allow sorting by columns from the pre-projection FROM scope).
        unless query.order_by.empty?
          empty_scope = RelationScope.new
          if !is_aggregate && plan.is_a?(Plan::Projection) && pre_proj_plan
            proj_input = plan.input
            extra_exprs = [] of LogicalExpr
            extra_names = Set(String).new
            plan.schema.fields.each { |f| extra_names.add(f.name) }

            sort_exprs = query.order_by.map do |ob|
              if ord_col = resolve_ordinal_column(ob.expr, plan.schema)
                SortExpr.new(ord_col, asc: ob.asc?, nulls_first: ob.nulls_first?)
              else
                begin
                  e = plan_expr(ob.expr, plan.schema, empty_scope)
                  SortExpr.new(e, asc: ob.asc?, nulls_first: ob.nulls_first?)
                rescue SchemaError
                  e = plan_expr(ob.expr, proj_input.schema, scope)
                  e.referenced_columns.each do |col_name|
                    unless extra_names.includes?(col_name)
                      extra_names.add(col_name)
                      extra_exprs << ColumnExpr.new(col_name).as(LogicalExpr)
                    end
                  end
                  SortExpr.new(e, asc: ob.asc?, nulls_first: ob.nulls_first?)
                end
              end
            end

            if extra_exprs.empty?
              plan = Plan::Sort.new(plan, sort_exprs)
            else
              orig_fields = plan.schema.fields
              wide_exprs = plan.exprs.dup
              extra_exprs.each { |ee| wide_exprs << ee }
              wide_proj = Plan::Projection.new(proj_input, wide_exprs)
              sorted = Plan::Sort.new(wide_proj, sort_exprs)
              trim_exprs = Array(LogicalExpr).new(orig_fields.size)
              orig_fields.each { |f| trim_exprs << ColumnExpr.new(f.name).as(LogicalExpr) }
              plan = Plan::Projection.new(sorted, trim_exprs)
            end
          else
            sort_exprs = query.order_by.map do |ob|
              e = resolve_ordinal_column(ob.expr, plan.schema) || plan_expr(ob.expr, plan.schema, empty_scope)
              SortExpr.new(e, asc: ob.asc?, nulls_first: ob.nulls_first?)
            end
            plan = Plan::Sort.new(plan, sort_exprs)
          end
        end

        # Apply LIMIT / OFFSET
        if query.limit || query.offset
          plan = Plan::Limit.new(plan, skip: query.offset || 0_i64, fetch: query.limit)
        end

        plan
      end

      private def plan_cross_unnest(
        left : LogicalPlan,
        scope : RelationScope,
        ut : UnnestTable,
      ) : {LogicalPlan, RelationScope}
        arg_expr = plan_expr(ut.expr, left.schema, scope)
        plan = left
        list_col_name = if arg_expr.is_a?(ColumnExpr)
                          arg_expr.name
                        else
                          tmp = "__unnest_src_#{@subq_counter += 1}"
                          exprs = plan.schema.fields.map { |f| ColumnExpr.new(f.name).as(LogicalExpr) }
                          exprs << arg_expr.alias(tmp)
                          plan = Plan::Projection.new(plan, exprs)
                          tmp
                        end
        out_name = ut.alias_name || list_col_name
        unnested = Plan::Unnest.new(plan, list_col_name, out_name)
        new_scope = RelationScope.new
        scope.aliases.each do |al, map|
          updated = {} of String => String
          map.each { |k, v| updated[k] = (v == list_col_name ? out_name : v) }
          new_scope.aliases[al] = updated
        end
        if al = ut.alias_name
          new_scope.aliases[al] = {al => out_name, out_name => out_name}
        end
        {unnested, new_scope}
      end

      private def apply_where_with_subqueries(
        plan : LogicalPlan,
        scope : RelationScope,
        where_expr : SqlExpr,
      ) : LogicalPlan
        conjuncts = split_sql_and(where_expr)
        regular = [] of LogicalExpr

        conjuncts.each do |conj|
          if conj.is_a?(SqlInSubquery)
            plan = apply_in_subquery(plan, scope, conj)
          elsif conj.is_a?(SqlExists)
            plan = apply_exists_subquery(plan, scope, conj.subquery, conj.negated?)
          elsif conj.is_a?(SqlUnary) && conj.op.not? && conj.expr.is_a?(SqlExists)
            ex = conj.expr.as(SqlExists)
            plan = apply_exists_subquery(plan, scope, ex.subquery, !ex.negated?)
          else
            eff_conj = if contains_scalar_subquery?(conj)
                         rewritten, plan = rewrite_scalar_subqueries(conj, plan, scope)
                         rewritten
                       else
                         conj
                       end
            regular << plan_expr(eff_conj, plan.schema, scope)
          end
        end

        if combined = LogicalExpr.combine_conjuncts(regular)
          plan = Plan::Filter.new(plan, combined)
        end
        plan
      end

      private def apply_in_subquery(
        outer : LogicalPlan,
        scope : RelationScope,
        in_sub : SqlInSubquery,
      ) : LogicalPlan
        orig_cols = outer.schema.column_names
        lhs_expr = plan_expr(in_sub.expr, outer.schema, scope)
        sub_plan = plan_query(in_sub.subquery)
        unless sub_plan.schema.size == 1
          raise SchemaError.new("IN subquery must return exactly 1 column, got #{sub_plan.schema.size}")
        end

        sub_col = sub_plan.schema[0].name
        lhs_dt = lhs_expr.data_type(outer.schema)
        rhs_dt = sub_plan.schema[0].data_type
        common_dt = lhs_dt == rhs_dt ? lhs_dt : TypeCoercion.common_type(lhs_dt, rhs_dt)

        work_outer = outer
        lhs_key_col : String
        added_temp_lhs = false
        if lhs_expr.is_a?(ColumnExpr) && lhs_dt == common_dt
          lhs_key_col = lhs_expr.name
        else
          lhs_key_col = "__in_lhs_#{@subq_counter += 1}"
          added_temp_lhs = true
          exprs = outer.schema.fields.map { |f| ColumnExpr.new(f.name).as(LogicalExpr) }
          casted_lhs = lhs_dt == common_dt ? lhs_expr : CastExpr.new(lhs_expr, common_dt)
          exprs << casted_lhs.alias(lhs_key_col)
          work_outer = Plan::Projection.new(outer, exprs)
        end

        work_sub = if rhs_dt == common_dt
                     sub_plan
                   else
                     Plan::Projection.new(sub_plan, [CastExpr.new(ColumnExpr.new(sub_col), common_dt).alias(sub_col).as(LogicalExpr)])
                   end

        result : LogicalPlan = if in_sub.negated?
          # SQL NOT IN 3VL semantics:
          # - If subquery is empty (total_cnt == 0): ALL outer rows pass (even when lhs IS NULL).
          # - If subquery contains any NULL (total_cnt != non_null_cnt): 0 rows pass.
          # - Otherwise (total_cnt > 0 and no NULLs): pass iff lhs IS NOT NULL and not matched in LeftAnti.
          anti = Plan::Join.new(work_outer, work_sub, [{lhs_key_col, sub_col}], JoinType::LeftAnti)
          total_cnt_col = "__notin_total_#{@subq_counter += 1}"
          non_null_cnt_col = "__notin_nonnull_#{@subq_counter += 1}"
          sub_stats = Plan::Aggregate.new(
            work_sub,
            [] of LogicalExpr,
            [
              AggregateExpr.new(AggregateFunc::CountAll, nil).alias(total_cnt_col).as(LogicalExpr),
              AggregateExpr.new(AggregateFunc::Count, ColumnExpr.new(sub_col)).alias(non_null_cnt_col).as(LogicalExpr),
            ]
          )
          crossed = Plan::CrossJoin.new(anti, sub_stats)
          empty_sub = BinaryExpr.new(ColumnExpr.new(total_cnt_col), BinaryOp::Eq, LiteralExpr.new(ScalarValue.from(0_i64)))
          no_sub_nulls = BinaryExpr.new(ColumnExpr.new(total_cnt_col), BinaryOp::Eq, ColumnExpr.new(non_null_cnt_col))
          lhs_not_null = IsNullExpr.new(ColumnExpr.new(lhs_key_col), negated: true)
          cond = BinaryExpr.new(empty_sub, BinaryOp::Or, BinaryExpr.new(no_sub_nulls, BinaryOp::And, lhs_not_null))
          Plan::Filter.new(crossed, cond)
        else
          Plan::Join.new(work_outer, work_sub, [{lhs_key_col, sub_col}], JoinType::LeftSemi)
        end

        if added_temp_lhs || result.schema.column_names != orig_cols
          trim = orig_cols.map { |c| ColumnExpr.new(c).as(LogicalExpr) }
          result = Plan::Projection.new(result, trim)
        end
        result
      end

      private def apply_exists_subquery(
        outer : LogicalPlan,
        outer_scope : RelationScope,
        subquery : Query,
        negated : Bool,
      ) : LogicalPlan
        # Try correlated EXISTS decorrelation when subquery is a simple SELECT with WHERE referencing outer scope
        if subquery.set_ops.empty? && subquery.ctes.empty? && subquery.limit.nil? && subquery.offset.nil?
          sub_sel = subquery.select
          if (sub_from = sub_sel.from) && (sub_where = sub_sel.selection)
            inner_plan, inner_scope, inner_win = plan_table_factor(sub_from)
            if inner_win.nil? && sub_sel.joins.empty? && sub_sel.group_by.empty?
              corr_pairs = [] of {String, String}
              inner_only = [] of SqlExpr
              can_decorrelate = true

              split_sql_and(sub_where).each do |piece|
                if pair = try_extract_equi_pair(piece, outer.schema, outer_scope, inner_plan.schema, inner_scope)
                  corr_pairs << pair
                elsif references_outer_only?(piece, outer.schema, outer_scope, inner_plan.schema, inner_scope)
                  can_decorrelate = false
                else
                  inner_only << piece
                end
              end

              if can_decorrelate && !corr_pairs.empty?
                unless inner_only.empty?
                  inner_preds = inner_only.map { |e| plan_expr(e, inner_plan.schema, inner_scope) }
                  if combined = LogicalExpr.combine_conjuncts(inner_preds)
                    inner_plan = Plan::Filter.new(inner_plan, combined)
                  end
                end
                jtype = negated ? JoinType::LeftAnti : JoinType::LeftSemi
                return Plan::Join.new(outer, inner_plan, corr_pairs, jtype)
              end
            end
          end
        end

        # Uncorrelated EXISTS: check if subquery produces >= 1 row
        orig_cols = outer.schema.column_names
        sub_plan = plan_query(subquery)
        cnt_col = "__exists_cnt_#{@subq_counter += 1}"
        exists_agg = Plan::Aggregate.new(
          Plan::Limit.new(sub_plan, 0_i64, 1_i64),
          [] of LogicalExpr,
          [AggregateExpr.new(AggregateFunc::CountAll, nil).alias(cnt_col).as(LogicalExpr)]
        )
        crossed = Plan::CrossJoin.new(outer, exists_agg)
        cond = if negated
                 BinaryExpr.new(ColumnExpr.new(cnt_col), BinaryOp::Eq, LiteralExpr.new(ScalarValue.from(0_i64)))
               else
                 BinaryExpr.new(ColumnExpr.new(cnt_col), BinaryOp::Gt, LiteralExpr.new(ScalarValue.from(0_i64)))
               end
        filtered = Plan::Filter.new(crossed, cond)
        trim = orig_cols.map { |c| ColumnExpr.new(c).as(LogicalExpr) }
        Plan::Projection.new(filtered, trim)
      end

      private def references_outer_only?(
        expr : SqlExpr,
        outer_schema : Columnar::Schema,
        outer_scope : RelationScope,
        inner_schema : Columnar::Schema,
        inner_scope : RelationScope,
      ) : Bool
        case expr
        when SqlIdent
          resolve_ident_in_side(expr, inner_schema, inner_scope).nil? &&
            !resolve_ident_in_side(expr, outer_schema, outer_scope).nil?
        when SqlBinary
          references_outer_only?(expr.left, outer_schema, outer_scope, inner_schema, inner_scope) ||
            references_outer_only?(expr.right, outer_schema, outer_scope, inner_schema, inner_scope)
        when SqlUnary  then references_outer_only?(expr.expr, outer_schema, outer_scope, inner_schema, inner_scope)
        when SqlCast   then references_outer_only?(expr.expr, outer_schema, outer_scope, inner_schema, inner_scope)
        when SqlIsNull then references_outer_only?(expr.expr, outer_schema, outer_scope, inner_schema, inner_scope)
        else                false
        end
      end

      private def contains_scalar_subquery?(expr : SqlExpr) : Bool
        case expr
        when SqlSubquery then true
        when SqlBinary   then contains_scalar_subquery?(expr.left) || contains_scalar_subquery?(expr.right)
        when SqlUnary    then contains_scalar_subquery?(expr.expr)
        when SqlCast     then contains_scalar_subquery?(expr.expr)
        when SqlIsNull   then contains_scalar_subquery?(expr.expr)
        when SqlLike     then contains_scalar_subquery?(expr.expr) || contains_scalar_subquery?(expr.pattern)
        when SqlBetween  then contains_scalar_subquery?(expr.expr) || contains_scalar_subquery?(expr.low) || contains_scalar_subquery?(expr.high)
        when SqlInList   then contains_scalar_subquery?(expr.expr) || expr.list.any? { |e| contains_scalar_subquery?(e) }
        when SqlCase
          expr.branches.any? { |c, v| contains_scalar_subquery?(c) || contains_scalar_subquery?(v) } ||
            (expr.else_expr ? contains_scalar_subquery?(expr.else_expr.not_nil!) : false)
        when SqlFunction then expr.args.any? { |a| contains_scalar_subquery?(a) }
        else                  false
        end
      end

      private def rewrite_scalar_subqueries(
        expr : SqlExpr,
        plan : LogicalPlan,
        scope : RelationScope,
      ) : {SqlExpr, LogicalPlan}
        case expr
        when SqlSubquery
          sub_plan = plan_query(expr.query)
          unless sub_plan.schema.size == 1
            raise SchemaError.new("Scalar subquery must return exactly 1 column, got #{sub_plan.schema.size}")
          end
          id = @subq_counter += 1
          val_col = "__subq_val_#{id}"
          key_col = "__subq_key_#{id}"
          sub_src_col = sub_plan.schema[0].name

          # Add dummy constant key = 1 to both sides and LEFT JOIN so 0 rows -> NULL, 1 row -> scalar value
          outer_cols = plan.schema.fields.map { |f| ColumnExpr.new(f.name).as(LogicalExpr) }
          outer_cols << LiteralExpr.new(ScalarValue.from(1_i64)).alias(key_col)
          outer_with_key = Plan::Projection.new(plan, outer_cols)

          sub_limited = Plan::Limit.new(sub_plan, 0_i64, 1_i64)
          sub_with_key = Plan::Projection.new(sub_limited, [
            ColumnExpr.new(sub_src_col).alias(val_col).as(LogicalExpr),
            LiteralExpr.new(ScalarValue.from(1_i64)).alias(key_col).as(LogicalExpr),
          ])

          joined = Plan::Join.new(outer_with_key, sub_with_key, [{key_col, key_col}], JoinType::Left)
          keep = plan.schema.fields.map { |f| ColumnExpr.new(f.name).as(LogicalExpr) }
          keep << ColumnExpr.new(val_col)
          new_plan = Plan::Projection.new(joined, keep)
          {SqlIdent.new([val_col]).as(SqlExpr), new_plan.as(LogicalPlan)}
        when SqlBinary
          nl, plan = rewrite_scalar_subqueries(expr.left, plan, scope)
          nr, plan = rewrite_scalar_subqueries(expr.right, plan, scope)
          {SqlBinary.new(nl, expr.op, nr).as(SqlExpr), plan}
        when SqlUnary
          ni, plan = rewrite_scalar_subqueries(expr.expr, plan, scope)
          {SqlUnary.new(expr.op, ni).as(SqlExpr), plan}
        when SqlCast
          ni, plan = rewrite_scalar_subqueries(expr.expr, plan, scope)
          {SqlCast.new(ni, expr.data_type).as(SqlExpr), plan}
        when SqlIsNull
          ni, plan = rewrite_scalar_subqueries(expr.expr, plan, scope)
          {SqlIsNull.new(ni, expr.negated?).as(SqlExpr), plan}
        when SqlLike
          ne, plan = rewrite_scalar_subqueries(expr.expr, plan, scope)
          np, plan = rewrite_scalar_subqueries(expr.pattern, plan, scope)
          {SqlLike.new(ne, np, expr.case_insensitive?, expr.negated?, expr.escape).as(SqlExpr), plan}
        when SqlBetween
          ne, plan = rewrite_scalar_subqueries(expr.expr, plan, scope)
          nl, plan = rewrite_scalar_subqueries(expr.low, plan, scope)
          nh, plan = rewrite_scalar_subqueries(expr.high, plan, scope)
          {SqlBetween.new(ne, nl, nh, expr.negated?).as(SqlExpr), plan}
        when SqlInList
          ne, plan = rewrite_scalar_subqueries(expr.expr, plan, scope)
          new_list = expr.list.map do |it|
            ni, plan = rewrite_scalar_subqueries(it, plan, scope)
            ni
          end
          {SqlInList.new(ne, new_list, expr.negated?).as(SqlExpr), plan}
        when SqlCase
          new_branches = expr.branches.map do |c, v|
            nc, plan = rewrite_scalar_subqueries(c, plan, scope)
            nv, plan = rewrite_scalar_subqueries(v, plan, scope)
            {nc, nv}
          end
          new_else = if e = expr.else_expr
                       ne, plan = rewrite_scalar_subqueries(e, plan, scope)
                       ne
                     else
                       nil
                     end
          {SqlCase.new(new_branches, new_else).as(SqlExpr), plan}
        when SqlFunction
          new_args = expr.args.map do |a|
            na, plan = rewrite_scalar_subqueries(a, plan, scope)
            na
          end
          {SqlFunction.new(expr.name, new_args, expr.wildcard?, expr.over, expr.distinct?).as(SqlExpr), plan}
        else
          {expr, plan}
        end
      end

      private def plan_table_factor(factor : TableFactor) : {LogicalPlan, RelationScope, WindowSpec?}
        scope = RelationScope.new
        case factor
        when NamedTable
          if factor.reference.catalog.nil? && factor.reference.schema.nil? && (cte_plan = @ctes[factor.reference.table]?)
            alias_name = factor.alias_name || factor.reference.table
            scope.register(alias_name, cte_plan.schema)
            return {cte_plan, scope, nil}
          end

          provider = @session.resolve_table(factor.reference)
          scan = Plan::TableScan.new(factor.reference.to_s, provider)
          alias_name = factor.alias_name || factor.reference.table
          scope.register(alias_name, scan.schema)
          {scan, scope, nil}
        when SubqueryTable
          sub_plan = plan_query(factor.query)
          scope.register(factor.alias_name, sub_plan.schema)
          {sub_plan, scope, nil}
        when WindowTvf
          inner_plan, inner_scope, _ = plan_table_factor(factor.table)
          if al = factor.alias_name
            inner_scope.register(al, inner_plan.schema)
          end
          win : WindowSpec = if factor.kind.tumble?
            TumbleWindow.new(factor.time_col, factor.size_ns)
          else
            HopWindow.new(factor.time_col, factor.size_ns, factor.slide_ns.not_nil!)
          end
          {inner_plan, inner_scope, win}
        else
          raise UnsupportedError.new("Unsupported FROM relation #{factor.class}")
        end
      end

      private def plan_join(
        left : LogicalPlan,
        left_scope : RelationScope,
        right : LogicalPlan,
        right_scope : RelationScope,
        jc : JoinClause,
      ) : {LogicalPlan, RelationScope}
        conjuncts = split_sql_and(jc.condition.not_nil!)
        equi_keys = [] of {String, String}
        residual = [] of SqlExpr
        interval : IntervalBound? = nil

        # Track directional time bounds for interval extraction:
        # `left.ts - right.ts >= lower_ns` and `left.ts - right.ts <= upper_ns`
        iv_left_col : String? = nil
        iv_right_col : String? = nil
        iv_lower : Int64? = nil
        iv_upper : Int64? = nil

        conjuncts.each do |c|
          # Expand `a BETWEEN lo AND hi` into `a >= lo` and `a <= hi` for interval detection
          expanded = if c.is_a?(SqlBetween) && !c.negated?
                       [
                         SqlBinary.new(c.expr, BinaryOp::Gte, c.low),
                         SqlBinary.new(c.expr, BinaryOp::Lte, c.high),
                       ] of SqlExpr
                     else
                       [c] of SqlExpr
                     end

          expanded.each do |piece|
            if pair = try_extract_equi_pair(piece, left.schema, left_scope, right.schema, right_scope)
              equi_keys << pair
            elsif bound_part = try_extract_interval_bound(piece, left.schema, left_scope, right.schema, right_scope)
              lcol, rcol, is_lower, ns = bound_part
              iv_left_col ||= lcol
              iv_right_col ||= rcol
              if is_lower
                iv_lower = iv_lower ? Math.max(iv_lower.not_nil!, ns) : ns
              else
                iv_upper = iv_upper ? Math.min(iv_upper.not_nil!, ns) : ns
              end
            else
              residual << piece
            end
          end
        end

        if iv_left_col && iv_right_col && iv_lower && iv_upper
          interval = IntervalBound.new(iv_left_col, iv_right_col, iv_lower, iv_upper)
        end

        join_plan = Plan::Join.new(left, right, equi_keys, jc.join_type, interval)
        merged_scope = RelationScope.new
        merged_scope.merge_join(left_scope, right_scope, join_plan)

        result : LogicalPlan = join_plan
        unless residual.empty?
          unless jc.join_type.inner?
            raise UnsupportedError.new("Non-equi residual predicates in ON clause are only supported for INNER JOIN")
          end
          res_exprs = residual.map { |r| plan_expr(r, result.schema, merged_scope) }
          if combined = LogicalExpr.combine_conjuncts(res_exprs)
            result = Plan::Filter.new(result, combined)
          end
        end

        {result, merged_scope}
      end

      private def split_sql_and(expr : SqlExpr) : Array(SqlExpr)
        if expr.is_a?(SqlBinary) && expr.op.and?
          split_sql_and(expr.left) + split_sql_and(expr.right)
        else
          [expr] of SqlExpr
        end
      end

      private def try_extract_equi_pair(
        expr : SqlExpr,
        left_schema : Columnar::Schema,
        left_scope : RelationScope,
        right_schema : Columnar::Schema,
        right_scope : RelationScope,
      ) : {String, String}?
        return nil unless expr.is_a?(SqlBinary) && expr.op.eq?
        return nil unless expr.left.is_a?(SqlIdent) && expr.right.is_a?(SqlIdent)

        l_ident = expr.left.as(SqlIdent)
        r_ident = expr.right.as(SqlIdent)

        l_in_left = resolve_ident_in_side(l_ident, left_schema, left_scope)
        r_in_right = resolve_ident_in_side(r_ident, right_schema, right_scope)
        return {l_in_left, r_in_right} if l_in_left && r_in_right

        l_in_right = resolve_ident_in_side(l_ident, right_schema, right_scope)
        r_in_left = resolve_ident_in_side(r_ident, left_schema, left_scope)
        return {r_in_left, l_in_right} if r_in_left && l_in_right

        nil
      end

      # Extracts event-time interval bounds of the form:
      #   `left_ts >= right_ts [+|- INTERVAL]` -> `{left_col, right_col, true, offset_ns}`
      #   `left_ts <= right_ts [+|- INTERVAL]` -> `{left_col, right_col, false, offset_ns}`
      private def try_extract_interval_bound(
        expr : SqlExpr,
        left_schema : Columnar::Schema,
        left_scope : RelationScope,
        right_schema : Columnar::Schema,
        right_scope : RelationScope,
      ) : {String, String, Bool, Int64}?
        return nil unless expr.is_a?(SqlBinary) && (expr.op.gte? || expr.op.lte?)
        return nil unless expr.left.is_a?(SqlIdent)

        lcol = resolve_ident_in_side(expr.left.as(SqlIdent), left_schema, left_scope)
        return nil unless lcol

        rcol, offset = extract_col_plus_interval(expr.right, right_schema, right_scope)
        return nil unless rcol

        {lcol, rcol, expr.op.gte?, offset}
      end

      private def extract_col_plus_interval(
        expr : SqlExpr,
        schema : Columnar::Schema,
        scope : RelationScope,
      ) : {String?, Int64}
        case expr
        when SqlIdent
          {resolve_ident_in_side(expr, schema, scope), 0_i64}
        when SqlBinary
          if (expr.op.add? || expr.op.sub?) && expr.left.is_a?(SqlIdent) && expr.right.is_a?(SqlInterval)
            col = resolve_ident_in_side(expr.left.as(SqlIdent), schema, scope)
            ns = expr.right.as(SqlInterval).nanoseconds
            {col, expr.op.add? ? ns : -ns}
          else
            {nil, 0_i64}
          end
        else
          {nil, 0_i64}
        end
      end

      private def resolve_ident_in_side(
        ident : SqlIdent,
        schema : Columnar::Schema,
        scope : RelationScope,
      ) : String?
        if ident.parts.size == 2
          qual, name = ident.parts[0], ident.parts[1]
          return nil unless scope.aliases.has_key?(qual)
          scope.aliases[qual][name]?
        elsif ident.parts.size == 1
          name = ident.parts[0]
          schema.index_of?(name) ? name : nil
        else
          nil
        end
      end

      private def resolve_ordinal_column(expr : SqlExpr, schema : Columnar::Schema) : LogicalExpr?
        return nil unless expr.is_a?(SqlLiteral)
        v = expr.value.value
        ord = case v
              when Int64 then v
              when Int32 then v.to_i64
              else            return nil
              end
        if ord < 1 || ord > schema.fields.size
          raise SchemaError.new("ORDER BY position #{ord} is out of range (1..#{schema.fields.size})")
        end
        ColumnExpr.new(schema.fields[ord - 1].name)
      end

      private def plan_aggregate_select(
        input : LogicalPlan,
        scope : RelationScope,
        sel : Select,
        window_spec : WindowSpec?,
        emit_mode : EmitMode? = nil,
      ) : LogicalPlan
        in_schema = input.schema

        # Index SELECT item aliases for `GROUP BY alias` resolution
        select_aliases = {} of String => SqlExpr
        sel.projection.each do |item|
          if item.is_a?(ExprItem) && (al = item.alias_name)
            select_aliases[al] = item.expr
          end
        end

        # Resolve GROUP BY items:
        # - Skip `window_start` / `window_end` when a window TVF is active
        # - Support 1-based positional ordinals (`GROUP BY 1, 2`)
        # - Support SELECT alias references (`GROUP BY label`) when not a direct input column
        # - Give non-column expressions clean output names and track both inner & aliased keys
        group_exprs = [] of LogicalExpr
        group_names = {} of String => String
        used_group_cols = Set(String).new

        sel.group_by.each do |g|
          if window_spec && g.is_a?(SqlIdent) && g.parts.size == 1 &&
             (g.parts[0] == "window_start" || g.parts[0] == "window_end")
            next
          end

          preferred_alias : String? = nil
          resolved_sql : SqlExpr = g

          if g.is_a?(SqlLiteral)
            v = g.value.value
            ord = case v
                  when Int64 then v
                  when Int32 then v.to_i64
                  else            nil
                  end
            if ord
              if ord < 1 || ord > sel.projection.size
                raise SchemaError.new("GROUP BY position #{ord} is out of range (1..#{sel.projection.size})")
              end
              proj_item = sel.projection[ord - 1]
              unless proj_item.is_a?(ExprItem)
                raise SchemaError.new("GROUP BY position #{ord} cannot reference wildcard item")
              end
              raise SchemaError.new("GROUP BY position #{ord} cannot reference an aggregate expression") if contains_aggregate?(proj_item.expr)
              resolved_sql = proj_item.expr
              preferred_alias = proj_item.alias_name
            end
          elsif g.is_a?(SqlIdent) && g.parts.size == 1
            ident_name = g.parts[0]
            if !in_schema.index_of?(ident_name) && (aliased_sql = select_aliases[ident_name]?)
              raise SchemaError.new("GROUP BY alias #{ident_name.inspect} cannot reference an aggregate expression") if contains_aggregate?(aliased_sql)
              resolved_sql = aliased_sql
              preferred_alias = ident_name
            end
          end

          planned = plan_expr(resolved_sql, in_schema, scope)
          if planned.is_a?(ColumnExpr)
            out_col = planned.name
            unless used_group_cols.includes?(out_col)
              used_group_cols.add(out_col)
              group_exprs << planned
            end
            group_names[planned.to_s] = out_col
            group_names[preferred_alias] = out_col if preferred_alias
          else
            base_name = preferred_alias && !used_group_cols.includes?(preferred_alias) ? preferred_alias : "__grp_#{group_exprs.size}"
            out_col = base_name
            while used_group_cols.includes?(out_col)
              out_col = "__grp_#{group_exprs.size}_#{used_group_cols.size}"
            end
            used_group_cols.add(out_col)
            aliased = planned.alias(out_col)
            group_exprs << aliased
            group_names[planned.to_s] = out_col
            group_names[aliased.to_s] = out_col
            group_names[preferred_alias] = out_col if preferred_alias
          end
        end

        # Collect all aggregate expressions from SELECT and HAVING
        agg_exprs = [] of LogicalExpr
        agg_by_key = {} of String => String # expr.to_s -> output column name in Plan::Aggregate

        collect_aggs = ->(e : SqlExpr) do
          extract_aggregates(e, in_schema, scope, agg_exprs, agg_by_key)
        end

        sel.projection.each do |item|
          collect_aggs.call(item.expr) if item.is_a?(ExprItem)
        end
        if hav = sel.having
          collect_aggs.call(hav)
        end

        agg_plan : LogicalPlan = Plan::Aggregate.new(input, group_exprs, agg_exprs, window_spec, emit_mode)

        if hav = sel.having
          hav_expr = plan_post_agg_expr(hav, in_schema, agg_plan.schema, scope, group_names, agg_by_key, select_aliases)
          agg_plan = Plan::Filter.new(agg_plan, hav_expr)
        end

        proj_exprs = [] of LogicalExpr
        sel.projection.each do |item|
          case item
          when WildcardItem
            agg_plan.schema.fields.each { |f| proj_exprs << ColumnExpr.new(f.name) }
          when ExprItem
            e = plan_post_agg_expr(item.expr, in_schema, agg_plan.schema, scope, group_names, agg_by_key)
            proj_exprs << (item.alias_name ? e.alias(item.alias_name.not_nil!) : e)
          end
        end

        Plan::Projection.new(agg_plan, proj_exprs)
      end

      private def extract_aggregates(
        expr : SqlExpr,
        schema : Columnar::Schema,
        scope : RelationScope,
        agg_exprs : Array(LogicalExpr),
        agg_by_key : Hash(String, String),
      ) : Nil
        case expr
        when SqlFunction
          if agg = try_build_aggregate(expr, schema, scope)
            key = agg.to_s
            unless agg_by_key.has_key?(key)
              col_name = "__agg_#{agg_exprs.size}"
              agg_by_key[key] = col_name
              agg_exprs << agg.alias(col_name)
            end
          else
            expr.args.each { |a| extract_aggregates(a, schema, scope, agg_exprs, agg_by_key) }
          end
        when SqlBinary
          extract_aggregates(expr.left, schema, scope, agg_exprs, agg_by_key)
          extract_aggregates(expr.right, schema, scope, agg_exprs, agg_by_key)
        when SqlUnary
          extract_aggregates(expr.expr, schema, scope, agg_exprs, agg_by_key)
        when SqlCast
          extract_aggregates(expr.expr, schema, scope, agg_exprs, agg_by_key)
        when SqlIsNull
          extract_aggregates(expr.expr, schema, scope, agg_exprs, agg_by_key)
        when SqlLike
          extract_aggregates(expr.expr, schema, scope, agg_exprs, agg_by_key)
          extract_aggregates(expr.pattern, schema, scope, agg_exprs, agg_by_key)
        when SqlInList
          extract_aggregates(expr.expr, schema, scope, agg_exprs, agg_by_key)
          expr.list.each { |e| extract_aggregates(e, schema, scope, agg_exprs, agg_by_key) }
        when SqlBetween
          extract_aggregates(expr.expr, schema, scope, agg_exprs, agg_by_key)
          extract_aggregates(expr.low, schema, scope, agg_exprs, agg_by_key)
          extract_aggregates(expr.high, schema, scope, agg_exprs, agg_by_key)
        when SqlCase
          expr.branches.each do |c, v|
            extract_aggregates(c, schema, scope, agg_exprs, agg_by_key)
            extract_aggregates(v, schema, scope, agg_exprs, agg_by_key)
          end
          if e = expr.else_expr
            extract_aggregates(e, schema, scope, agg_exprs, agg_by_key)
          end
        end
      end

      private def plan_post_agg_expr(
        expr : SqlExpr,
        in_schema : Columnar::Schema,
        agg_schema : Columnar::Schema,
        scope : RelationScope,
        group_names : Hash(String, String),
        agg_by_key : Hash(String, String),
        select_aliases : Hash(String, SqlExpr)? = nil,
      ) : LogicalExpr
        # If the whole non-aggregate expression matches a GROUP BY expression (e.g. COALESCE(...), CASE ... END),
        # substitute the aggregated group key column directly instead of requiring inner columns individually.
        unless expr.is_a?(SqlIdent) || expr.is_a?(SqlLiteral) || contains_aggregate?(expr)
          begin
            planned_full = plan_expr(expr, in_schema, scope)
            if gname = group_names[planned_full.to_s]?
              return ColumnExpr.new(gname)
            end
          rescue
          end
        end

        case expr
        when SqlFunction
          if agg = try_build_aggregate(expr, in_schema, scope)
            col_name = agg_by_key[agg.to_s]
            return ColumnExpr.new(col_name)
          end
          args = Array(LogicalExpr).new(expr.args.size)
          expr.args.each { |a| args << plan_post_agg_expr(a, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases).as(LogicalExpr) }
          plan_scalar_function(expr.name, args)
        when SqlIdent
          if expr.parts.size == 1 && (expr.parts[0] == "window_start" || expr.parts[0] == "window_end")
            return ColumnExpr.new(expr.parts[0])
          end
          if expr.parts.size == 1 && (aliases = select_aliases)
            ident_name = expr.parts[0]
            if !in_schema.index_of?(ident_name) && (aliased_sql = aliases[ident_name]?)
              return plan_post_agg_expr(aliased_sql, in_schema, agg_schema, scope, group_names, agg_by_key, nil)
            end
          end
          resolved = plan_ident(expr, in_schema, scope)
          if gname = group_names[resolved.to_s]?
            ColumnExpr.new(gname)
          elsif agg_schema.index_of?(resolved.name)
            ColumnExpr.new(resolved.name)
          elsif expr.parts.size == 1 && (aliases = select_aliases) && (aliased_sql = aliases[expr.parts[0]]?)
            plan_post_agg_expr(aliased_sql, in_schema, agg_schema, scope, group_names, agg_by_key, nil)
          else
            raise SchemaError.new("Column #{resolved.name.inspect} must appear in GROUP BY or an aggregate function")
          end
        when SqlLiteral
          LiteralExpr.new(expr.value)
        when SqlInterval
          LiteralExpr.new(ScalarValue.from(expr.nanoseconds))
        when SqlBinary
          l = plan_post_agg_expr(expr.left, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases)
          r = plan_post_agg_expr(expr.right, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases)
          BinaryExpr.new(l, expr.op, r)
        when SqlUnary
          inner = plan_post_agg_expr(expr.expr, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases)
          expr.op.not? ? NotExpr.new(inner) : BinaryExpr.new(LiteralExpr.new(ScalarValue.from(0_i64)), BinaryOp::Sub, inner)
        when SqlCast
          inner = plan_post_agg_expr(expr.expr, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases)
          CastExpr.new(inner, expr.data_type)
        when SqlIsNull
          inner = plan_post_agg_expr(expr.expr, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases)
          IsNullExpr.new(inner, expr.negated?)
        when SqlLike
          e = plan_post_agg_expr(expr.expr, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases)
          p = plan_post_agg_expr(expr.pattern, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases)
          LikeExpr.new(e, p, expr.case_insensitive?, expr.negated?, expr.escape)
        when SqlInList
          e = plan_post_agg_expr(expr.expr, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases)
          list = expr.list.map { |it| plan_post_agg_expr(it, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases).as(LogicalExpr) }
          InListExpr.new(e, list, expr.negated?)
        when SqlBetween
          val = plan_post_agg_expr(expr.expr, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases)
          lo = plan_post_agg_expr(expr.low, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases)
          hi = plan_post_agg_expr(expr.high, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases)
          between = val.gte(lo).and(val.lte(hi))
          expr.negated? ? between.not : between
        when SqlCase
          branches = Array({LogicalExpr, LogicalExpr}).new(expr.branches.size)
          expr.branches.each do |c, v|
            branches << {
              plan_post_agg_expr(c, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases).as(LogicalExpr),
              plan_post_agg_expr(v, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases).as(LogicalExpr),
            }
          end
          else_e = expr.else_expr.try { |e| plan_post_agg_expr(e, in_schema, agg_schema, scope, group_names, agg_by_key, select_aliases) }
          CaseExpr.new(branches, else_e)
        else
          raise UnsupportedError.new("Unsupported post-aggregate SQL expression #{expr.class}")
        end
      end

      private def build_projection_list(
        items : Array(SelectItem),
        schema : Columnar::Schema,
        scope : RelationScope,
      ) : Array(LogicalExpr)
        out = [] of LogicalExpr
        items.each do |item|
          case item
          when WildcardItem
            if qual = item.qualifier
              scope.columns_for_alias(qual).each { |c| out << ColumnExpr.new(c) }
            else
              schema.fields.each { |f| out << ColumnExpr.new(f.name) }
            end
          when ExprItem
            e = plan_expr(item.expr, schema, scope)
            out << (item.alias_name ? e.alias(item.alias_name.not_nil!) : e)
          end
        end
        out
      end

      private def plan_expr(
        expr : SqlExpr,
        schema : Columnar::Schema,
        scope : RelationScope,
      ) : LogicalExpr
        case expr
        when SqlIdent
          plan_ident(expr, schema, scope)
        when SqlLiteral
          LiteralExpr.new(expr.value)
        when SqlInterval
          LiteralExpr.new(ScalarValue.from(expr.nanoseconds))
        when SqlUnary
          inner = plan_expr(expr.expr, schema, scope)
          if expr.op.not?
            NotExpr.new(inner)
          else
            BinaryExpr.new(LiteralExpr.new(ScalarValue.from(0_i64)), BinaryOp::Sub, inner)
          end
        when SqlBinary
          BinaryExpr.new(plan_expr(expr.left, schema, scope), expr.op, plan_expr(expr.right, schema, scope))
        when SqlIsNull
          IsNullExpr.new(plan_expr(expr.expr, schema, scope), expr.negated?)
        when SqlLike
          LikeExpr.new(plan_expr(expr.expr, schema, scope), plan_expr(expr.pattern, schema, scope), expr.case_insensitive?, expr.negated?, expr.escape)
        when SqlInList
          list = expr.list.map { |it| plan_expr(it, schema, scope).as(LogicalExpr) }
          InListExpr.new(plan_expr(expr.expr, schema, scope), list, expr.negated?)
        when SqlBetween
          val = plan_expr(expr.expr, schema, scope)
          lo = plan_expr(expr.low, schema, scope)
          hi = plan_expr(expr.high, schema, scope)
          between = val.gte(lo).and(val.lte(hi))
          expr.negated? ? between.not : between
        when SqlCast
          CastExpr.new(plan_expr(expr.expr, schema, scope), expr.data_type)
        when SqlCase
          branches = Array({LogicalExpr, LogicalExpr}).new(expr.branches.size)
          expr.branches.each do |c, v|
            branches << {plan_expr(c, schema, scope).as(LogicalExpr), plan_expr(v, schema, scope).as(LogicalExpr)}
          end
          else_e = expr.else_expr.try { |e| plan_expr(e, schema, scope) }
          CaseExpr.new(branches, else_e)
        when SqlFunction
          if agg = try_build_aggregate(expr, schema, scope)
            return agg
          end
          udf_args = Array(LogicalExpr).new(expr.args.size)
          expr.args.each { |a| udf_args << plan_expr(a, schema, scope).as(LogicalExpr) }
          plan_scalar_function(expr.name, udf_args)
        else
          raise UnsupportedError.new("Unsupported SQL expression #{expr.class}")
        end
      end

      private def plan_ident(
        ident : SqlIdent,
        schema : Columnar::Schema,
        scope : RelationScope,
      ) : ColumnExpr
        if ident.parts.size == 2
          resolved = scope.resolve_qualified(ident.parts[0], ident.parts[1])
          ColumnExpr.new(resolved)
        elsif ident.parts.size == 1
          name = ident.parts[0]
          schema.index_of(name) # validate exists
          ColumnExpr.new(name)
        else
          raise SchemaError.new("Unsupported multi-part column reference #{ident.parts.join('.')}")
        end
      end

      private def contains_aggregate?(expr : SqlExpr) : Bool
        case expr
        when SqlFunction
          return false if expr.over # Window function OVER (...), not a grouped aggregate
          return true if aggregate_name?(expr.name)
          expr.args.any? { |a| contains_aggregate?(a) }
        when SqlBinary
          contains_aggregate?(expr.left) || contains_aggregate?(expr.right)
        when SqlUnary   then contains_aggregate?(expr.expr)
        when SqlCast    then contains_aggregate?(expr.expr)
        when SqlIsNull  then contains_aggregate?(expr.expr)
        when SqlLike    then contains_aggregate?(expr.expr) || contains_aggregate?(expr.pattern)
        when SqlInList  then contains_aggregate?(expr.expr) || expr.list.any? { |e| contains_aggregate?(e) }
        when SqlBetween then contains_aggregate?(expr.expr) || contains_aggregate?(expr.low) || contains_aggregate?(expr.high)
        when SqlCase
          expr.branches.any? { |c, v| contains_aggregate?(c) || contains_aggregate?(v) } ||
            (expr.else_expr ? contains_aggregate?(expr.else_expr.not_nil!) : false)
        else
          false
        end
      end

      private def contains_window?(expr : SqlExpr) : Bool
        case expr
        when SqlFunction
          return true unless expr.over.nil?
          expr.args.any? { |a| contains_window?(a) }
        when SqlBinary  then contains_window?(expr.left) || contains_window?(expr.right)
        when SqlUnary   then contains_window?(expr.expr)
        when SqlCast    then contains_window?(expr.expr)
        when SqlIsNull  then contains_window?(expr.expr)
        when SqlLike    then contains_window?(expr.expr) || contains_window?(expr.pattern)
        when SqlInList  then contains_window?(expr.expr) || expr.list.any? { |e| contains_window?(e) }
        when SqlBetween then contains_window?(expr.expr) || contains_window?(expr.low) || contains_window?(expr.high)
        when SqlCase
          expr.branches.any? { |c, v| contains_window?(c) || contains_window?(v) } ||
            (expr.else_expr ? contains_window?(expr.else_expr.not_nil!) : false)
        else
          false
        end
      end

      private def plan_window_select(
        input : LogicalPlan,
        scope : RelationScope,
        sel : Select,
      ) : LogicalPlan
        in_schema = input.schema
        win_exprs = [] of LogicalExpr
        win_by_key = {} of String => String

        sel.projection.each do |item|
          extract_windows(item.expr, in_schema, scope, win_exprs, win_by_key) if item.is_a?(ExprItem)
        end

        win_plan = Plan::Window.new(input, win_exprs)

        proj_exprs = [] of LogicalExpr
        sel.projection.each do |item|
          case item
          when WildcardItem
            if qual = item.qualifier
              scope.columns_for_alias(qual).each { |c| proj_exprs << ColumnExpr.new(c) }
            else
              in_schema.fields.each { |f| proj_exprs << ColumnExpr.new(f.name) }
            end
          when ExprItem
            e = plan_post_window_expr(item.expr, in_schema, scope, win_by_key)
            proj_exprs << (item.alias_name ? e.alias(item.alias_name.not_nil!) : e)
          end
        end

        Plan::Projection.new(win_plan, proj_exprs)
      end

      private def extract_windows(
        expr : SqlExpr,
        schema : Columnar::Schema,
        scope : RelationScope,
        win_exprs : Array(LogicalExpr),
        win_by_key : Hash(String, String),
      ) : Nil
        case expr
        when SqlFunction
          if over = expr.over
            w = build_window_expr(expr, over, schema, scope)
            key = w.to_s
            unless win_by_key.has_key?(key)
              col_name = "__win_#{win_exprs.size}"
              win_by_key[key] = col_name
              win_exprs << w.alias(col_name)
            end
          else
            expr.args.each { |a| extract_windows(a, schema, scope, win_exprs, win_by_key) }
          end
        when SqlBinary
          extract_windows(expr.left, schema, scope, win_exprs, win_by_key)
          extract_windows(expr.right, schema, scope, win_exprs, win_by_key)
        when SqlUnary  then extract_windows(expr.expr, schema, scope, win_exprs, win_by_key)
        when SqlCast   then extract_windows(expr.expr, schema, scope, win_exprs, win_by_key)
        when SqlIsNull then extract_windows(expr.expr, schema, scope, win_exprs, win_by_key)
        when SqlBetween
          extract_windows(expr.expr, schema, scope, win_exprs, win_by_key)
          extract_windows(expr.low, schema, scope, win_exprs, win_by_key)
          extract_windows(expr.high, schema, scope, win_exprs, win_by_key)
        when SqlCase
          expr.branches.each do |c, v|
            extract_windows(c, schema, scope, win_exprs, win_by_key)
            extract_windows(v, schema, scope, win_exprs, win_by_key)
          end
          if e = expr.else_expr
            extract_windows(e, schema, scope, win_exprs, win_by_key)
          end
        end
      end

      private def plan_post_window_expr(
        expr : SqlExpr,
        schema : Columnar::Schema,
        scope : RelationScope,
        win_by_key : Hash(String, String),
      ) : LogicalExpr
        case expr
        when SqlFunction
          if over = expr.over
            w = build_window_expr(expr, over, schema, scope)
            return ColumnExpr.new(win_by_key[w.to_s])
          end
          args = Array(LogicalExpr).new(expr.args.size)
          expr.args.each { |a| args << plan_post_window_expr(a, schema, scope, win_by_key).as(LogicalExpr) }
          plan_scalar_function(expr.name, args)
        when SqlBinary
          BinaryExpr.new(
            plan_post_window_expr(expr.left, schema, scope, win_by_key),
            expr.op,
            plan_post_window_expr(expr.right, schema, scope, win_by_key)
          )
        when SqlUnary
          inner = plan_post_window_expr(expr.expr, schema, scope, win_by_key)
          expr.op.not? ? NotExpr.new(inner) : BinaryExpr.new(LiteralExpr.new(ScalarValue.from(0_i64)), BinaryOp::Sub, inner)
        when SqlCast
          CastExpr.new(plan_post_window_expr(expr.expr, schema, scope, win_by_key), expr.data_type)
        when SqlIsNull
          IsNullExpr.new(plan_post_window_expr(expr.expr, schema, scope, win_by_key), expr.negated?)
        else
          plan_expr(expr, schema, scope)
        end
      end

      private def build_window_expr(
        fn : SqlFunction,
        over : SqlWindowSpec,
        schema : Columnar::Schema,
        scope : RelationScope,
      ) : WindowExpr
        wfunc = case fn.name.upcase
                when "ROW_NUMBER" then WindowFunc::RowNumber
                when "RANK"       then WindowFunc::Rank
                when "DENSE_RANK" then WindowFunc::DenseRank
                when "LAG"        then WindowFunc::Lag
                when "LEAD"       then WindowFunc::Lead
                when "SUM"        then WindowFunc::Sum
                when "AVG"        then WindowFunc::Avg
                when "MIN"         then WindowFunc::Min
                when "MAX"         then WindowFunc::Max
                when "COUNT"       then fn.wildcard? ? WindowFunc::CountAll : WindowFunc::Count
                when "FIRST_VALUE" then WindowFunc::FirstValue
                when "LAST_VALUE"  then WindowFunc::LastValue
                else
                  raise UnsupportedError.new("Unsupported window function #{fn.name.inspect}")
                end

        args = Array(LogicalExpr).new(fn.args.size)
        fn.args.each { |a| args << plan_expr(a, schema, scope).as(LogicalExpr) }

        parts = Array(LogicalExpr).new(over.partition_by.size)
        over.partition_by.each { |p| parts << plan_expr(p, schema, scope).as(LogicalExpr) }

        orders = over.order_by.map do |ob|
          SortExpr.new(plan_expr(ob.expr, schema, scope), asc: ob.asc?, nulls_first: ob.nulls_first?)
        end

        WindowExpr.new(wfunc, args, parts, orders, frame: over.frame)
      end

      private def plan_scalar_function(name : String, args : Array(LogicalExpr)) : LogicalExpr
        up = name.upcase
        if up == "COALESCE"
          raise ParseError.new("COALESCE expects at least 1 argument", Span.new(1, 1, 0)) if args.empty?
          return args[0] if args.size == 1
          branches = Array({LogicalExpr, LogicalExpr}).new(args.size - 1)
          (0...(args.size - 1)).each do |i|
            branches << {IsNullExpr.new(args[i], true).as(LogicalExpr), args[i]}
          end
          return CaseExpr.new(branches, args.last)
        elsif up == "NULLIF"
          raise ParseError.new("NULLIF expects 2 arguments, got #{args.size}", Span.new(1, 1, 0)) unless args.size == 2
          cond = BinaryExpr.new(args[0], BinaryOp::Eq, args[1]).as(LogicalExpr)
          null_lit = LiteralExpr.new(ScalarValue.null(Columnar::DataType.null)).as(LogicalExpr)
          return CaseExpr.new([{cond, null_lit}], args[0])
        end
        udf = @session.udf?(name) || raise UnsupportedError.new("Unknown SQL function #{name.inspect}")
        ScalarUdfExpr.new(udf, args)
      end

      private def aggregate_name?(name : String) : Bool
        case name.upcase
        when "COUNT", "SUM", "AVG", "MIN", "MAX", "FIRST", "LAST",
             "MEDIAN", "PERCENTILE", "PERCENTILE_CONT",
             "APPROX_PERCENTILE", "APPROX_PERCENTILE_CONT",
             "APPROX_COUNT_DISTINCT",
             "STDDEV", "STDDEV_POP", "STDDEV_SAMP",
             "VARIANCE", "VAR_POP", "VAR_SAMP", "VARIANCE_POP", "VARIANCE_SAMP",
             "STRING_AGG", "ARRAY_AGG"
          true
        else
          false
        end
      end

      private def extract_quantile_literal(fn : SqlFunction) : Float64
        raise ParseError.new("#{fn.name.upcase} expects 2 arguments (expr, quantile)", Span.new(1, 1, 0)) unless fn.args.size == 2
        q_arg = fn.args[1]
        case q_arg
        when SqlLiteral
          v = q_arg.value.value
          case v
          when Float64 then v
          when Float32 then v.to_f64
          when Int64   then v.to_f64
          when Int32   then v.to_f64
          else              raise ParseError.new("#{fn.name.upcase} quantile must be a numeric literal", Span.new(1, 1, 0))
          end
        else
          raise ParseError.new("#{fn.name.upcase} quantile must be a numeric literal", Span.new(1, 1, 0))
        end
      end

      private def try_build_aggregate(
        fn : SqlFunction,
        schema : Columnar::Schema,
        scope : RelationScope,
      ) : AggregateExpr?
        case fn.name.upcase
        when "COUNT"
          if fn.wildcard?
            AggregateExpr.new(AggregateFunc::CountAll, nil)
          elsif fn.distinct?
            raise ParseError.new("COUNT(DISTINCT ...) expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
            AggregateExpr.new(AggregateFunc::CountDistinct, plan_expr(fn.args[0], schema, scope))
          else
            raise ParseError.new("COUNT expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
            AggregateExpr.new(AggregateFunc::Count, plan_expr(fn.args[0], schema, scope))
          end
        when "APPROX_COUNT_DISTINCT"
          raise ParseError.new("APPROX_COUNT_DISTINCT expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
          AggregateExpr.new(AggregateFunc::ApproxCountDistinct, plan_expr(fn.args[0], schema, scope))
        when "SUM"
          raise ParseError.new("SUM expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
          AggregateExpr.new(AggregateFunc::Sum, plan_expr(fn.args[0], schema, scope))
        when "AVG"
          raise ParseError.new("AVG expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
          AggregateExpr.new(AggregateFunc::Avg, plan_expr(fn.args[0], schema, scope))
        when "MIN"
          raise ParseError.new("MIN expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
          AggregateExpr.new(AggregateFunc::Min, plan_expr(fn.args[0], schema, scope))
        when "MAX"
          raise ParseError.new("MAX expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
          AggregateExpr.new(AggregateFunc::Max, plan_expr(fn.args[0], schema, scope))
        when "FIRST"
          raise ParseError.new("FIRST expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
          AggregateExpr.new(AggregateFunc::First, plan_expr(fn.args[0], schema, scope))
        when "LAST"
          raise ParseError.new("LAST expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
          AggregateExpr.new(AggregateFunc::Last, plan_expr(fn.args[0], schema, scope))
        when "MEDIAN"
          raise ParseError.new("MEDIAN expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
          AggregateExpr.new(AggregateFunc::Percentile, plan_expr(fn.args[0], schema, scope), quantile: 0.5)
        when "PERCENTILE", "PERCENTILE_CONT"
          q = extract_quantile_literal(fn)
          AggregateExpr.new(AggregateFunc::Percentile, plan_expr(fn.args[0], schema, scope), quantile: q)
        when "APPROX_PERCENTILE", "APPROX_PERCENTILE_CONT"
          q = extract_quantile_literal(fn)
          AggregateExpr.new(AggregateFunc::ApproxPercentile, plan_expr(fn.args[0], schema, scope), quantile: q)
        when "STDDEV", "STDDEV_SAMP"
          raise ParseError.new("#{fn.name.upcase} expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
          AggregateExpr.new(AggregateFunc::StddevSamp, plan_expr(fn.args[0], schema, scope))
        when "STDDEV_POP"
          raise ParseError.new("STDDEV_POP expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
          AggregateExpr.new(AggregateFunc::StddevPop, plan_expr(fn.args[0], schema, scope))
        when "VARIANCE", "VAR_SAMP", "VARIANCE_SAMP"
          raise ParseError.new("#{fn.name.upcase} expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
          AggregateExpr.new(AggregateFunc::VarianceSamp, plan_expr(fn.args[0], schema, scope))
        when "VAR_POP", "VARIANCE_POP"
          raise ParseError.new("#{fn.name.upcase} expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
          AggregateExpr.new(AggregateFunc::VariancePop, plan_expr(fn.args[0], schema, scope))
        when "STRING_AGG"
          unless fn.args.size == 1 || fn.args.size == 2
            raise ParseError.new("STRING_AGG expects 1 or 2 arguments (expr, delimiter?)", Span.new(1, 1, 0))
          end
          delim = if fn.args.size == 2
                    d_arg = fn.args[1]
                    if d_arg.is_a?(SqlLiteral) && d_arg.value.value.is_a?(String)
                      d_arg.value.value.as(String)
                    else
                      raise ParseError.new("STRING_AGG delimiter must be a string literal", Span.new(1, 1, 0))
                    end
                  else
                    ","
                  end
          AggregateExpr.new(AggregateFunc::StringAgg, plan_expr(fn.args[0], schema, scope), delimiter: delim)
        when "ARRAY_AGG"
          raise ParseError.new("ARRAY_AGG expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
          AggregateExpr.new(AggregateFunc::ArrayAgg, plan_expr(fn.args[0], schema, scope))
        else
          nil
        end
      end
    end
  end
end
