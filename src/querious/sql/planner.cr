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

        def resolve_qualified(qualifier : String, col_name : String) : String
          table_map = @aliases[qualifier]? || raise SchemaError.new("Unknown table alias #{qualifier.inspect}")
          table_map[col_name]? || raise SchemaError.new("Column #{col_name.inspect} not found in #{qualifier.inspect}")
        end

        def columns_for_alias(qualifier : String) : Array(String)
          table_map = @aliases[qualifier]? || raise SchemaError.new("Unknown table alias #{qualifier.inspect}")
          table_map.values
        end
      end

      @session : Session
      @ctes = {} of String => LogicalPlan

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
          query.ctes.each do |cte|
            planned = plan_query(cte.query)
            @ctes[cte.name] = planned
          end
          plan_select_with_modifiers(query)
        ensure
          @ctes = saved_ctes
        end
      end

      private def plan_select_with_modifiers(query : Query) : LogicalPlan
        sel = query.select
        from_factor = sel.from || raise UnsupportedError.new("SELECT without FROM is not supported yet")

        plan, scope, window_spec = plan_table_factor(from_factor)

        # Apply JOINs
        sel.joins.each do |jc|
          right_plan, right_scope, right_win = plan_table_factor(jc.relation)
          raise UnsupportedError.new("Window TVF on right side of JOIN is not supported") if right_win

          plan, scope = plan_join(plan, scope, right_plan, right_scope, jc)
        end

        # Apply WHERE
        if where_expr = sel.selection
          pred = plan_expr(where_expr, plan.schema, scope)
          plan = Plan::Filter.new(plan, pred)
        end

        # Determine whether this query performs aggregation / windowing
        is_aggregate = !sel.group_by.empty? || !window_spec.nil? || !sel.having.nil? ||
                       sel.projection.any? { |item| item.is_a?(ExprItem) && contains_aggregate?(item.expr) }

        pre_proj_plan = plan
        if is_aggregate
          plan = plan_aggregate_select(plan, scope, sel, window_spec, query.emit_mode)
        elsif sel.projection.any? { |item| item.is_a?(ExprItem) && contains_window?(item.expr) }
          plan = plan_window_select(plan, scope, sel)
        else
          proj_exprs = build_projection_list(sel.projection, plan.schema, scope)
          plan = Plan::Projection.new(plan, proj_exprs)
        end

        # Apply ORDER BY (resolving against output schema first, including 1-based positional ordinals;
        # for non-aggregate projections, also allow sorting by columns from the pre-projection FROM scope).
        unless query.order_by.empty?
          empty_scope = RelationScope.new
          if !is_aggregate && plan.is_a?(Plan::Projection)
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
                  e = plan_expr(ob.expr, pre_proj_plan.schema, scope)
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
              wide_proj = Plan::Projection.new(pre_proj_plan, wide_exprs)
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
        conjuncts = split_sql_and(jc.condition)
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
          hav_expr = plan_post_agg_expr(hav, in_schema, agg_plan.schema, scope, group_names, agg_by_key)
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
          expr.args.each { |a| args << plan_post_agg_expr(a, in_schema, agg_schema, scope, group_names, agg_by_key).as(LogicalExpr) }
          plan_scalar_function(expr.name, args)
        when SqlIdent
          if expr.parts.size == 1 && (expr.parts[0] == "window_start" || expr.parts[0] == "window_end")
            return ColumnExpr.new(expr.parts[0])
          end
          resolved = plan_ident(expr, in_schema, scope)
          if gname = group_names[resolved.to_s]?
            ColumnExpr.new(gname)
          elsif agg_schema.index_of?(resolved.name)
            ColumnExpr.new(resolved.name)
          else
            raise SchemaError.new("Column #{resolved.name.inspect} must appear in GROUP BY or an aggregate function")
          end
        when SqlLiteral
          LiteralExpr.new(expr.value)
        when SqlInterval
          LiteralExpr.new(ScalarValue.from(expr.nanoseconds))
        when SqlBinary
          l = plan_post_agg_expr(expr.left, in_schema, agg_schema, scope, group_names, agg_by_key)
          r = plan_post_agg_expr(expr.right, in_schema, agg_schema, scope, group_names, agg_by_key)
          BinaryExpr.new(l, expr.op, r)
        when SqlUnary
          inner = plan_post_agg_expr(expr.expr, in_schema, agg_schema, scope, group_names, agg_by_key)
          expr.op.not? ? NotExpr.new(inner) : BinaryExpr.new(LiteralExpr.new(ScalarValue.from(0_i64)), BinaryOp::Sub, inner)
        when SqlCast
          inner = plan_post_agg_expr(expr.expr, in_schema, agg_schema, scope, group_names, agg_by_key)
          CastExpr.new(inner, expr.data_type)
        when SqlIsNull
          inner = plan_post_agg_expr(expr.expr, in_schema, agg_schema, scope, group_names, agg_by_key)
          IsNullExpr.new(inner, expr.negated?)
        when SqlBetween
          val = plan_post_agg_expr(expr.expr, in_schema, agg_schema, scope, group_names, agg_by_key)
          lo = plan_post_agg_expr(expr.low, in_schema, agg_schema, scope, group_names, agg_by_key)
          hi = plan_post_agg_expr(expr.high, in_schema, agg_schema, scope, group_names, agg_by_key)
          between = val.gte(lo).and(val.lte(hi))
          expr.negated? ? between.not : between
        when SqlCase
          branches = Array({LogicalExpr, LogicalExpr}).new(expr.branches.size)
          expr.branches.each do |c, v|
            branches << {
              plan_post_agg_expr(c, in_schema, agg_schema, scope, group_names, agg_by_key).as(LogicalExpr),
              plan_post_agg_expr(v, in_schema, agg_schema, scope, group_names, agg_by_key).as(LogicalExpr),
            }
          end
          else_e = expr.else_expr.try { |e| plan_post_agg_expr(e, in_schema, agg_schema, scope, group_names, agg_by_key) }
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
                when "MIN"        then WindowFunc::Min
                when "MAX"        then WindowFunc::Max
                when "COUNT"      then fn.wildcard? ? WindowFunc::CountAll : WindowFunc::Count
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

        WindowExpr.new(wfunc, args, parts, orders)
      end

      private def plan_scalar_function(name : String, args : Array(LogicalExpr)) : LogicalExpr
        if name.upcase == "COALESCE"
          raise ParseError.new("COALESCE expects at least 1 argument", Span.new(1, 1, 0)) if args.empty?
          return args[0] if args.size == 1
          branches = Array({LogicalExpr, LogicalExpr}).new(args.size - 1)
          (0...(args.size - 1)).each do |i|
            branches << {IsNullExpr.new(args[i], true).as(LogicalExpr), args[i]}
          end
          return CaseExpr.new(branches, args.last)
        end
        udf = @session.udf?(name) || raise UnsupportedError.new("Unknown SQL function #{name.inspect}")
        ScalarUdfExpr.new(udf, args)
      end

      private def aggregate_name?(name : String) : Bool
        case name.upcase
        when "COUNT", "SUM", "AVG", "MIN", "MAX", "FIRST", "LAST", "MEDIAN", "PERCENTILE", "PERCENTILE_CONT", "APPROX_PERCENTILE_CONT"
          true
        else
          false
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
          else
            raise ParseError.new("COUNT expects 1 argument", Span.new(1, 1, 0)) unless fn.args.size == 1
            AggregateExpr.new(AggregateFunc::Count, plan_expr(fn.args[0], schema, scope))
          end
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
        when "PERCENTILE", "PERCENTILE_CONT", "APPROX_PERCENTILE_CONT"
          raise ParseError.new("#{fn.name.upcase} expects 2 arguments (expr, quantile)", Span.new(1, 1, 0)) unless fn.args.size == 2
          q_arg = fn.args[1]
          q = case q_arg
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
          AggregateExpr.new(AggregateFunc::Percentile, plan_expr(fn.args[0], schema, scope), quantile: q)
        else
          nil
        end
      end
    end
  end
end
