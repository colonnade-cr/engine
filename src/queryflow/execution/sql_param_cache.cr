require "../expr/logical_plan"
require "../expr/stateful_plans"
require "../expr/udf"
require "../physical_plan/sort"

module QueryFlow
  # Tier-2 literal-normalized SQL plan cache helper for `Session`.
  #
  # Extracts literal constants (`'...'`, integer/float literals after comparison
  # or LIKE/ILIKE operators in `WHERE`, plus positive `LIMIT`/`OFFSET` integers)
  # in a single zero-AST byte scan, caches the optimized `LogicalPlan` keyed by
  # `{normalized_sql, dialect}`, and rebinds ONLY the affected literal/limit
  # nodes on cache hits in O(plan_nodes) (~1-2 µs instead of full SQL parse +
  # SqlToRel + LogicalOptimizer).
  #
  # Safely returns `nil` (bypassing tier-2) whenever a query contains `CASE`,
  # `CAST`, `IN`, `BETWEEN`, subqueries, positional ordinals (`GROUP BY 1` /
  # `ORDER BY 1`), arithmetic in `WHERE`, comments, casts (`::`), or any
  # non-trivial construct where normalization could alter semantics.
  module SQLPlanParamCache
    extend self

    # Maximum number of normalized parameterized plan templates retained per `Session`.
    MAX_ENTRIES = 128

    # Kind of extracted SQL literal parameter placeholder.
    enum ParamKind : UInt8
      # Single-quoted SQL string literal (`$sN`).
      String
      # Integer literal in a `WHERE` comparison (`$iN`).
      Int64
      # Floating-point literal in a `WHERE` comparison (`$fN`).
      Float64
      # Positive integer argument to `LIMIT` (`$lN`).
      Limit
      # Positive integer argument to `OFFSET` (`$oN`).
      Offset
    end

    # Typed value extracted from a literal slot during SQL query normalization.
    struct ParamValue
      # Discriminator identifying which typed field is active.
      getter kind : ParamKind

      # Extracted string value when `#kind` is `ParamKind::String`.
      getter str_val : String

      # Extracted 64-bit integer value when `#kind` is `Int64`, `Limit`, or `Offset`.
      getter int_val : Int64

      # Extracted 64-bit float value when `#kind` is `ParamKind::Float64`.
      getter float_val : Float64

      # Creates a `ParamValue` with the given `kind` and typed payload.
      def initialize(@kind : ParamKind, @str_val : String = "", @int_val : Int64 = 0_i64, @float_val : Float64 = 0.0_f64)
      end

      # Creates a `ParamKind::String` parameter holding `v`.
      def self.string(v : String) : ParamValue
        new(ParamKind::String, str_val: v)
      end

      # Creates a `ParamKind::Int64` parameter holding `v`.
      def self.int64(v : Int64) : ParamValue
        new(ParamKind::Int64, int_val: v)
      end

      # Creates a `ParamKind::Float64` parameter holding `v`.
      def self.float64(v : Float64) : ParamValue
        new(ParamKind::Float64, float_val: v)
      end

      # Creates a `ParamKind::Limit` parameter holding `v`.
      def self.limit(v : Int64) : ParamValue
        new(ParamKind::Limit, int_val: v)
      end

      # Creates a `ParamKind::Offset` parameter holding `v`.
      def self.offset(v : Int64) : ParamValue
        new(ParamKind::Offset, int_val: v)
      end
    end

    # Result of normalizing a SQL query string into its placeholder form and extracted parameters.
    struct NormalizedQuery
      # SQL query text with eligible literals replaced by positional placeholders.
      getter normalized_sql : String

      # Extracted parameter values in placeholder order.
      getter params : Array(ParamValue)

      # Creates a `NormalizedQuery` pairing `normalized_sql` with its extracted `params`.
      def initialize(@normalized_sql : String, @params : Array(ParamValue))
      end
    end

    # Cached optimized `LogicalPlan` template paired with parameter binding metadata.
    class CachedParamPlan
      # Optimized seed `LogicalPlan` used as the template for rebinding.
      getter template : LogicalPlan

      # Maps template `LiteralExpr#object_id` to its positional index in `params`.
      getter literal_param_map : Hash(UInt64, Int32)

      # Positional parameter index bound to `LIMIT`, if present.
      getter limit_param_idx : Int32?

      # Positional parameter index bound to `OFFSET`, if present.
      getter offset_param_idx : Int32?

      # Expected number of extracted parameters for this template.
      getter param_count : Int32

      # Creates a `CachedParamPlan` for `template` and its parameter slot mappings.
      def initialize(
        @template : LogicalPlan,
        @literal_param_map : Hash(UInt64, Int32),
        @limit_param_idx : Int32?,
        @offset_param_idx : Int32?,
        @param_count : Int32,
      )
      end
    end

    # Scanner state tracking the immediately preceding operator or clause keyword.
    private enum PrevOp : UInt8
      # No eligible preceding operator.
      None
      # Preceded by a `WHERE` comparison operator (`=`, `<`, `>`, `<=`, `>=`, `<>`, `!=`).
      Comp
      # Preceded by `LIKE` or `ILIKE` in `WHERE`.
      Like
      # Preceded by `LIMIT`.
      Limit
      # Preceded by `OFFSET`.
      Offset
    end

    # Returns `true` if `b` is an ASCII whitespace byte.
    @[AlwaysInline]
    private def ascii_space?(b : UInt8) : Bool
      b == 32_u8 || b == 9_u8 || b == 10_u8 || b == 13_u8
    end

    # Returns `true` if `b` is an ASCII letter or underscore.
    @[AlwaysInline]
    private def ascii_alpha?(b : UInt8) : Bool
      (b >= 65_u8 && b <= 90_u8) || (b >= 97_u8 && b <= 122_u8) || b == 95_u8
    end

    # Returns `true` if `b` is an ASCII decimal digit (`0`-`9`).
    @[AlwaysInline]
    private def ascii_digit?(b : UInt8) : Bool
      b >= 48_u8 && b <= 57_u8
    end

    # Returns `true` if `b` is valid inside an ASCII SQL identifier.
    @[AlwaysInline]
    private def ascii_ident_cont?(b : UInt8) : Bool
      ascii_alpha?(b) || ascii_digit?(b)
    end

    # Converts lowercase ASCII letter bytes to uppercase, leaving other bytes unchanged.
    @[AlwaysInline]
    private def ascii_up(b : UInt8) : UInt8
      (b >= 97_u8 && b <= 122_u8) ? (b &- 32_u8) : b
    end

    # Case-insensitively compares `bytes[start, wlen]` against uppercase ASCII `target`.
    @[AlwaysInline]
    private def word_eq_upper?(bytes : Bytes, start : Int32, wlen : Int32, target : String) : Bool
      return false unless wlen == target.bytesize
      tptr = target.to_unsafe
      bptr = bytes.to_unsafe + start
      k = 0
      while k < wlen
        return false if ascii_up(bptr[k]) != tptr[k]
        k += 1
      end
      true
    end

    # Returns the next non-whitespace byte at or after `pos`, or `0_u8` at EOF.
    @[AlwaysInline]
    private def peek_next_non_space(bytes : Bytes, pos : Int32) : UInt8
      len = bytes.size
      p = pos
      while p < len && ascii_space?(bytes[p])
        p += 1
      end
      p < len ? bytes[p] : 0_u8
    end

    # Returns `true` if `b` is an operator that could combine with a preceding literal (arithmetic, cast, indexing).
    @[AlwaysInline]
    private def dangerous_after_literal?(b : UInt8) : Bool
      b == '+'.ord.to_u8 || b == '-'.ord.to_u8 || b == '*'.ord.to_u8 ||
        b == '/'.ord.to_u8 || b == '%'.ord.to_u8 || b == '|'.ord.to_u8 ||
        b == ':'.ord.to_u8 || b == '['.ord.to_u8 || b == '&'.ord.to_u8 ||
        b == '^'.ord.to_u8 || b == '~'.ord.to_u8
    end

    # Returns `true` if `bytes[start, wlen]` is a SQL keyword that disqualifies parameterized caching.
    private def forbidden_keyword?(bytes : Bytes, start : Int32, wlen : Int32) : Bool
      return false if wlen < 2 || wlen > 10
      case ascii_up(bytes[start])
      when 'A'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "ANY") ||
          word_eq_upper?(bytes, start, wlen, "ALL") ||
          word_eq_upper?(bytes, start, wlen, "ALTER")
      when 'B'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "BETWEEN")
      when 'C'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "CASE") ||
          word_eq_upper?(bytes, start, wlen, "CAST") ||
          word_eq_upper?(bytes, start, wlen, "CREATE") ||
          word_eq_upper?(bytes, start, wlen, "COPY")
      when 'D'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "DROP") ||
          word_eq_upper?(bytes, start, wlen, "DELETE")
      when 'E'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "EXISTS") ||
          word_eq_upper?(bytes, start, wlen, "EXCEPT") ||
          word_eq_upper?(bytes, start, wlen, "EXPLAIN") ||
          word_eq_upper?(bytes, start, wlen, "ESCAPE") ||
          word_eq_upper?(bytes, start, wlen, "EMIT")
      when 'F'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "FETCH")
      when 'H'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "HAVING") ||
          word_eq_upper?(bytes, start, wlen, "HOP")
      when 'I'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "IN") ||
          word_eq_upper?(bytes, start, wlen, "INSERT") ||
          word_eq_upper?(bytes, start, wlen, "INTERSECT") ||
          word_eq_upper?(bytes, start, wlen, "INTERVAL")
      when 'L'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "LATERAL")
      when 'O'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "OVER")
      when 'Q'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "QUALIFY")
      when 'R'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "REGEXP") ||
          word_eq_upper?(bytes, start, wlen, "RLIKE")
      when 'S'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "SOME") ||
          word_eq_upper?(bytes, start, wlen, "SIMILAR") ||
          word_eq_upper?(bytes, start, wlen, "SESSION")
      when 'T'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "TUMBLE")
      when 'U'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "UNION") ||
          word_eq_upper?(bytes, start, wlen, "UPDATE")
      when 'V'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "VALUES")
      when 'W'.ord.to_u8
        word_eq_upper?(bytes, start, wlen, "WITH") ||
          word_eq_upper?(bytes, start, wlen, "WINDOW") ||
          word_eq_upper?(bytes, start, wlen, "WATERMARK")
      else
        false
      end
    end

    # Single-pass zero-AST byte scanner that normalizes eligible SQL literals
    # into typed positional placeholders (`$s1`, `$i2`, `$f3`, `$l4`, `$o5`).
    # Returns `nil` when the query should bypass the parameterized cache.
    def normalize(query : String) : NormalizedQuery?
      bytes = query.to_slice
      len = bytes.size
      return nil if len < 12

      # Fast prefix check: must start with `SELECT ` (case-insensitive)
      i = 0
      while i < len && ascii_space?(bytes[i])
        i += 1
      end
      return nil if i + 7 >= len
      return nil unless word_eq_upper?(bytes, i, 6, "SELECT") && ascii_space?(bytes[i + 6])

      sb = String::Builder.new(len)
      params = [] of ParamValue
      select_count = 0
      in_where = false
      in_group_or_order = false
      prev_op = PrevOp::None
      limit_count = 0
      offset_count = 0

      i = 0
      while i < len
        b = bytes[i]

        if ascii_space?(b)
          sb.write_byte(b)
          i += 1
          next
        end

        # Comments or dollar-parameters -> bypass
        if b == '-'.ord.to_u8 && i + 1 < len && bytes[i + 1] == '-'.ord.to_u8
          return nil
        end
        if b == '/'.ord.to_u8 && i + 1 < len && bytes[i + 1] == '*'.ord.to_u8
          return nil
        end
        if b == '$'.ord.to_u8 || b == '?'.ord.to_u8
          return nil
        end

        # Semicolon: only allow trailing semicolon
        if b == ';'.ord.to_u8
          nxt = peek_next_non_space(bytes, i + 1)
          return nil unless nxt == 0_u8
          sb.write_byte(b)
          i += 1
          next
        end

        # Double-quoted identifier
        if b == '"'.ord.to_u8
          start = i
          i += 1
          while i < len
            if bytes[i] == '"'.ord.to_u8
              if i + 1 < len && bytes[i + 1] == '"'.ord.to_u8
                i += 2
              else
                i += 1
                break
              end
            else
              i += 1
            end
          end
          sb.write(bytes[start, i - start])
          prev_op = PrevOp::None
          next
        end

        # Single-quoted string literal
        if b == '\''.ord.to_u8
          start = i
          i += 1
          has_escaped = false
          closed = false
          while i < len
            if bytes[i] == '\''.ord.to_u8
              if i + 1 < len && bytes[i + 1] == '\''.ord.to_u8
                has_escaped = true
                i += 2
              else
                closed = true
                i += 1
                break
              end
            else
              i += 1
            end
          end
          return nil unless closed

          if prev_op.comp? || prev_op.like?
            return nil if dangerous_after_literal?(peek_next_non_space(bytes, i))
            inner_len = (i - 1) - (start + 1)
            str_val = if !has_escaped
                        String.new(bytes[start + 1, inner_len])
                      else
                        String.build(inner_len) do |sb|
                          k = start + 1
                          stop = i - 1
                          while k < stop
                            sb.write_byte(bytes[k])
                            if bytes[k] == '\''.ord.to_u8 && k + 1 < stop && bytes[k + 1] == '\''.ord.to_u8
                              k += 2
                            else
                              k += 1
                            end
                          end
                        end
                      end
            params << ParamValue.string(str_val)
            sb << "$s" << params.size
          else
            sb.write(bytes[start, i - start])
          end
          prev_op = PrevOp::None
          next
        end

        # Cast `::` or concat `||` -> bypass
        if b == ':'.ord.to_u8 && i + 1 < len && bytes[i + 1] == ':'.ord.to_u8
          return nil
        end
        if b == '|'.ord.to_u8 && i + 1 < len && bytes[i + 1] == '|'.ord.to_u8
          return nil
        end

        # Comparison operators: `<=`, `>=`, `<>`, `!=`, `=`, `<`, `>`
        if (b == '<'.ord.to_u8 || b == '>'.ord.to_u8 || b == '!'.ord.to_u8) && i + 1 < len
          nb = bytes[i + 1]
          if nb == '='.ord.to_u8 || (b == '<'.ord.to_u8 && nb == '>'.ord.to_u8)
            sb.write_byte(b)
            sb.write_byte(nb)
            i += 2
            prev_op = in_where ? PrevOp::Comp : PrevOp::None
            next
          end
        end
        if b == '='.ord.to_u8 || b == '<'.ord.to_u8 || b == '>'.ord.to_u8
          sb.write_byte(b)
          i += 1
          prev_op = in_where ? PrevOp::Comp : PrevOp::None
          next
        end

        # Numeric literal (or negative numeric literal after comparison operator in WHERE)
        is_neg_num = (b == '-'.ord.to_u8 && in_where && prev_op.comp? && i + 1 < len && ascii_digit?(bytes[i + 1]))
        if ascii_digit?(b) || is_neg_num
          # Positional ordinal in GROUP BY / ORDER BY -> bypass
          return nil if in_group_or_order

          start = i
          i += 1 if is_neg_num
          while i < len && ascii_digit?(bytes[i])
            i += 1
          end
          has_dot = false
          if i < len && bytes[i] == '.'.ord.to_u8 && i + 1 < len && ascii_digit?(bytes[i + 1])
            has_dot = true
            i += 1
            while i < len && ascii_digit?(bytes[i])
              i += 1
            end
          end

          # Scientific notation (1e5) or adjacent identifier -> bypass
          return nil if i < len && ascii_alpha?(bytes[i])

          if prev_op.comp? || prev_op.limit? || prev_op.offset?
            return nil if dangerous_after_literal?(peek_next_non_space(bytes, i))
            num_str = String.new(bytes[start, i - start])
            if prev_op.limit?
              return nil if has_dot || is_neg_num
              val = num_str.to_i64? || return nil
              return nil if val <= 0_i64
              limit_count += 1
              return nil if limit_count > 1
              params << ParamValue.limit(val)
              sb << "$l" << params.size
            elsif prev_op.offset?
              return nil if has_dot || is_neg_num
              val = num_str.to_i64? || return nil
              return nil if val <= 0_i64
              offset_count += 1
              return nil if offset_count > 1
              params << ParamValue.offset(val)
              sb << "$o" << params.size
            elsif has_dot
              fval = num_str.to_f64? || return nil
              return nil unless fval.finite?
              params << ParamValue.float64(fval)
              sb << "$f" << params.size
            else
              ival = num_str.to_i64? || return nil
              params << ParamValue.int64(ival)
              sb << "$i" << params.size
            end
          else
            sb.write(bytes[start, i - start])
          end
          prev_op = PrevOp::None
          next
        end

        # Arithmetic operators inside WHERE -> bypass to avoid constant-folding mismatches
        if in_where && (b == '+'.ord.to_u8 || b == '-'.ord.to_u8 || b == '*'.ord.to_u8 || b == '/'.ord.to_u8 || b == '%'.ord.to_u8)
          return nil
        end

        # Keyword or identifier
        if ascii_alpha?(b)
          start = i
          i += 1
          while i < len && ascii_ident_cont?(bytes[i])
            i += 1
          end
          wlen = i - start

          return nil if forbidden_keyword?(bytes, start, wlen)

          if word_eq_upper?(bytes, start, wlen, "SELECT")
            select_count += 1
            return nil if select_count > 1
            in_where = false
            in_group_or_order = false
            prev_op = PrevOp::None
          elsif word_eq_upper?(bytes, start, wlen, "WHERE")
            in_where = true
            in_group_or_order = false
            prev_op = PrevOp::None
          elsif word_eq_upper?(bytes, start, wlen, "GROUP") || word_eq_upper?(bytes, start, wlen, "ORDER")
            in_where = false
            in_group_or_order = true
            prev_op = PrevOp::None
          elsif word_eq_upper?(bytes, start, wlen, "LIMIT")
            in_where = false
            in_group_or_order = false
            prev_op = PrevOp::Limit
          elsif word_eq_upper?(bytes, start, wlen, "OFFSET")
            in_where = false
            in_group_or_order = false
            prev_op = PrevOp::Offset
          elsif word_eq_upper?(bytes, start, wlen, "LIKE") || word_eq_upper?(bytes, start, wlen, "ILIKE")
            prev_op = in_where ? PrevOp::Like : PrevOp::None
          else
            prev_op = PrevOp::None
          end

          sb.write(bytes[start, wlen])
          next
        end

        # Punctuation / other tokens (`,`, `(`, `)`, `.`, `*`, etc.)
        sb.write_byte(b)
        i += 1
        prev_op = PrevOp::None
      end

      return nil if params.empty?
      NormalizedQuery.new(sb.to_s, params)
    end

    # Builds a `CachedParamPlan` mapping template `LiteralExpr` / `Limit` / `TableScan`
    # slots to positional parameter indices. Returns `nil` if any parameter is ambiguous
    # (duplicate literal values on the seed query), folded away by the optimizer, or
    # involves an unsupported plan node / volatile UDF.
    def build_template(opt_plan : LogicalPlan, params : Array(ParamValue)) : CachedParamPlan?
      return nil if params.empty?

      # Ensure distinct literal values per kind on the seed query so value -> slot mapping
      # is 100% unambiguous even after FilterPushdown / predicate reordering.
      limit_idx : Int32? = nil
      offset_idx : Int32? = nil
      seen_str = Set(String).new
      seen_int = Set(Int64).new
      seen_flt = Set(Float64).new

      params.each_with_index do |p, idx|
        case p.kind
        when .string?
          return nil if seen_str.includes?(p.str_val)
          seen_str.add(p.str_val)
        when .int64?
          return nil if seen_int.includes?(p.int_val)
          seen_int.add(p.int_val)
        when .float64?
          return nil if seen_flt.includes?(p.float_val)
          seen_flt.add(p.float_val)
        when .limit?
          return nil if limit_idx
          limit_idx = idx
        when .offset?
          return nil if offset_idx
          offset_idx = idx
        end
      end

      lit_map = Hash(UInt64, Int32).new
      matched = Array(Bool).new(params.size, false)
      return nil unless walk_template_plan(opt_plan, params, limit_idx, offset_idx, lit_map, matched)
      return nil unless matched.all?

      CachedParamPlan.new(opt_plan, lit_map, limit_idx, offset_idx, params.size)
    end

    # Clones/rebinds ONLY the literal/limit nodes in `cached.template` with `params`.
    # Returns `nil` if any rebound value overflows a narrowed column type (caller falls
    # back cleanly to full SQL parse + optimization).
    def rebind(cached : CachedParamPlan, params : Array(ParamValue)) : LogicalPlan?
      return nil unless params.size == cached.param_count
      rebind_plan(cached.template, cached, params)
    end

    # Recursively walks `node` to bind template `LiteralExpr` and `Limit` slots to `params`.
    private def walk_template_plan(
      node : LogicalPlan,
      params : Array(ParamValue),
      limit_idx : Int32?,
      offset_idx : Int32?,
      lit_map : Hash(UInt64, Int32),
      matched : Array(Bool),
    ) : Bool
      case node
      when Plan::TableScan
        node.filters.each do |f|
          return false unless walk_template_expr(f, params, lit_map, matched)
        end
        if (f = node.fetch) && (li = limit_idx) && params[li].int_val == f
          matched[li] = true
        end
        true
      when Plan::Filter
        return false unless walk_template_plan(node.input, params, limit_idx, offset_idx, lit_map, matched)
        walk_template_expr(node.predicate, params, lit_map, matched)
      when Plan::Limit
        return false unless walk_template_plan(node.input, params, limit_idx, offset_idx, lit_map, matched)
        if (li = limit_idx) && node.fetch == params[li].int_val
          matched[li] = true
        end
        if (oi = offset_idx) && node.skip == params[oi].int_val
          matched[oi] = true
        end
        true
      when Plan::Projection
        node.exprs.each { |e| return false if has_volatile_udf?(e) }
        walk_template_plan(node.input, params, limit_idx, offset_idx, lit_map, matched)
      when Plan::Aggregate
        walk_template_plan(node.input, params, limit_idx, offset_idx, lit_map, matched)
      when Plan::Sort
        walk_template_plan(node.input, params, limit_idx, offset_idx, lit_map, matched)
      when Plan::Distinct
        walk_template_plan(node.input, params, limit_idx, offset_idx, lit_map, matched)
      when Plan::Join
        return false unless walk_template_plan(node.left, params, limit_idx, offset_idx, lit_map, matched)
        return false unless walk_template_plan(node.right, params, limit_idx, offset_idx, lit_map, matched)
        if jf = node.filter
          return false unless walk_template_expr(jf, params, lit_map, matched)
        end
        true
      when Plan::CrossJoin
        walk_template_plan(node.left, params, limit_idx, offset_idx, lit_map, matched) &&
          walk_template_plan(node.right, params, limit_idx, offset_idx, lit_map, matched)
      else
        false
      end
    end

    # Returns `true` if `expr` or any descendant invokes a volatile `ScalarUDF`.
    private def has_volatile_udf?(expr : LogicalExpr) : Bool
      case expr
      when ScalarUdfExpr
        return true if expr.udf.volatile?
        expr.args.any? { |a| has_volatile_udf?(a) }
      when BinaryExpr
        has_volatile_udf?(expr.left) || has_volatile_udf?(expr.right)
      when AliasExpr
        has_volatile_udf?(expr.expr)
      when NotExpr
        has_volatile_udf?(expr.expr)
      when CastExpr
        has_volatile_udf?(expr.expr)
      when LikeExpr
        has_volatile_udf?(expr.expr) || has_volatile_udf?(expr.pattern)
      when ColumnExpr, LiteralExpr
        false
      else
        expr.children.any? { |c| has_volatile_udf?(c) }
      end
    end

    # Recursively inspects `expr` to map matching `LiteralExpr` nodes into `lit_map`.
    private def walk_template_expr(
      expr : LogicalExpr,
      params : Array(ParamValue),
      lit_map : Hash(UInt64, Int32),
      matched : Array(Bool),
    ) : Bool
      case expr
      when LiteralExpr
        v = expr.value.value
        case v
        when String
          params.each_with_index do |p, idx|
            if p.kind.string? && p.str_val == v
              lit_map[expr.object_id] = idx
              matched[idx] = true
              break
            end
          end
        when Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32
          iv = v.to_i64
          params.each_with_index do |p, idx|
            if p.kind.int64? && p.int_val == iv
              lit_map[expr.object_id] = idx
              matched[idx] = true
              break
            end
          end
        when UInt64
          if v <= Int64::MAX.to_u64
            iv = v.to_i64
            params.each_with_index do |p, idx|
              if p.kind.int64? && p.int_val == iv
                lit_map[expr.object_id] = idx
                matched[idx] = true
                break
              end
            end
          end
        when Float64, Float32
          fv = v.to_f64
          params.each_with_index do |p, idx|
            if p.kind.float64? && p.float_val == fv
              lit_map[expr.object_id] = idx
              matched[idx] = true
              break
            end
          end
        end
        true
      when ColumnExpr
        true
      when BinaryExpr
        walk_template_expr(expr.left, params, lit_map, matched) &&
          walk_template_expr(expr.right, params, lit_map, matched)
      when LikeExpr
        walk_template_expr(expr.expr, params, lit_map, matched) &&
          walk_template_expr(expr.pattern, params, lit_map, matched)
      when NotExpr
        walk_template_expr(expr.expr, params, lit_map, matched)
      when IsNullExpr
        walk_template_expr(expr.expr, params, lit_map, matched)
      when IsBoolExpr
        walk_template_expr(expr.expr, params, lit_map, matched)
      when CastExpr
        walk_template_expr(expr.expr, params, lit_map, matched)
      when ScalarUdfExpr
        return false if expr.udf.volatile?
        expr.args.all? { |a| walk_template_expr(a, params, lit_map, matched) }
      else
        expr.children.all? { |c| walk_template_expr(c, params, lit_map, matched) }
      end
    end

    # Clones only the plan nodes affected by rebound `params`, sharing unchanged subtrees.
    private def rebind_plan(
      node : LogicalPlan,
      cached : CachedParamPlan,
      params : Array(ParamValue),
    ) : LogicalPlan?
      case node
      when Plan::TableScan
        filters_changed = false
        new_filters = node.filters
        unless node.filters.empty?
          rebound_list = Array(LogicalExpr).new(node.filters.size)
          node.filters.each do |f|
            rf = rebind_expr(f, cached.literal_param_map, params) || return nil
            filters_changed = true unless rf.same?(f)
            rebound_list << rf
          end
          new_filters = rebound_list if filters_changed
        end

        new_fetch = node.fetch
        fetch_changed = false
        if node.fetch && (li = cached.limit_param_idx)
          nf = params[li].int_val
          if nf != node.fetch
            new_fetch = nf
            fetch_changed = true
          end
        end

        if filters_changed || fetch_changed
          Plan::TableScan.new(node.table_name, node.provider, node.projection, new_filters, new_fetch)
        else
          node
        end
      when Plan::Filter
        new_input = rebind_plan(node.input, cached, params) || return nil
        new_pred = rebind_expr(node.predicate, cached.literal_param_map, params) || return nil
        if new_input.same?(node.input) && new_pred.same?(node.predicate)
          node
        else
          Plan::Filter.new(new_input, new_pred)
        end
      when Plan::Limit
        new_input = rebind_plan(node.input, cached, params) || return nil
        new_skip = if oi = cached.offset_param_idx
                     params[oi].int_val
                   else
                     node.skip
                   end
        new_fetch = if li = cached.limit_param_idx
                      params[li].int_val
                    else
                      node.fetch
                    end
        if new_input.same?(node.input) && new_skip == node.skip && new_fetch == node.fetch
          node
        else
          Plan::Limit.new(new_input, new_skip, new_fetch)
        end
      when Plan::Projection
        new_input = rebind_plan(node.input, cached, params) || return nil
        new_input.same?(node.input) ? node : node.with_input_preserving_schema(new_input)
      when Plan::Aggregate
        new_input = rebind_plan(node.input, cached, params) || return nil
        new_input.same?(node.input) ? node : node.with_input_preserving_schema(new_input)
      when Plan::Sort
        new_input = rebind_plan(node.input, cached, params) || return nil
        new_input.same?(node.input) ? node : node.with_new_children([new_input] of LogicalPlan)
      when Plan::Distinct
        new_input = rebind_plan(node.input, cached, params) || return nil
        new_input.same?(node.input) ? node : node.with_new_children([new_input] of LogicalPlan)
      when Plan::Join
        new_left = rebind_plan(node.left, cached, params) || return nil
        new_right = rebind_plan(node.right, cached, params) || return nil
        new_filter = if jf = node.filter
                       rebind_expr(jf, cached.literal_param_map, params) || return nil
                     else
                       nil
                     end
        if new_left.same?(node.left) && new_right.same?(node.right) &&
           ((node.filter.nil? && new_filter.nil?) || (node.filter && new_filter && new_filter.same?(node.filter)))
          node
        else
          Plan::Join.new(new_left, new_right, node.on, node.join_type, node.interval, node.right_suffix, new_filter)
        end
      when Plan::CrossJoin
        new_left = rebind_plan(node.left, cached, params) || return nil
        new_right = rebind_plan(node.right, cached, params) || return nil
        if new_left.same?(node.left) && new_right.same?(node.right)
          node
        else
          node.with_inputs_preserving_schema(new_left, new_right)
        end
      else
        nil
      end
    end

    # Rewrites mapped `LiteralExpr` nodes inside `expr` with values from `params`.
    private def rebind_expr(
      expr : LogicalExpr,
      lit_map : Hash(UInt64, Int32),
      params : Array(ParamValue),
    ) : LogicalExpr?
      case expr
      when LiteralExpr
        p_idx = lit_map[expr.object_id]?
        return expr unless p_idx
        sv = coerce_param_scalar(params[p_idx], expr.value.data_type) || return nil
        LiteralExpr.new(sv)
      when ColumnExpr
        expr
      when BinaryExpr
        nl = rebind_expr(expr.left, lit_map, params) || return nil
        nr = rebind_expr(expr.right, lit_map, params) || return nil
        (nl.same?(expr.left) && nr.same?(expr.right)) ? expr : BinaryExpr.new(nl, expr.op, nr)
      when LikeExpr
        ne = rebind_expr(expr.expr, lit_map, params) || return nil
        np = rebind_expr(expr.pattern, lit_map, params) || return nil
        (ne.same?(expr.expr) && np.same?(expr.pattern)) ? expr : LikeExpr.new(ne, np, expr.case_insensitive?, expr.negated?, expr.escape)
      when NotExpr
        ne = rebind_expr(expr.expr, lit_map, params) || return nil
        ne.same?(expr.expr) ? expr : NotExpr.new(ne)
      when IsNullExpr
        ne = rebind_expr(expr.expr, lit_map, params) || return nil
        ne.same?(expr.expr) ? expr : IsNullExpr.new(ne, expr.negated?)
      when IsBoolExpr
        ne = rebind_expr(expr.expr, lit_map, params) || return nil
        ne.same?(expr.expr) ? expr : IsBoolExpr.new(ne, expr.expected?, expr.negated?)
      when CastExpr
        ne = rebind_expr(expr.expr, lit_map, params) || return nil
        ne.same?(expr.expr) ? expr : CastExpr.new(ne, expr.target_type, expr.strict?)
      else
        kids = expr.children
        return expr if kids.empty?
        changed = false
        new_kids = Array(LogicalExpr).new(kids.size)
        kids.each do |c|
          rc = rebind_expr(c, lit_map, params) || return nil
          changed = true unless rc.same?(c)
          new_kids << rc
        end
        changed ? expr.with_new_children(new_kids) : expr
      end
    end

    # Coerces a `ParamValue` into a `ScalarValue` matching `dt`, returning `nil` on overflow or type mismatch.
    private def coerce_param_scalar(p : ParamValue, dt : Arrow::DataType) : ScalarValue?
      case p.kind
      when .string?
        return nil unless dt.kind.utf8_view?
        ScalarValue.new(dt, p.str_val)
      when .int64?
        v = p.int_val
        case dt.kind
        when .int64?     then ScalarValue.from(v)
        when .timestamp? then ScalarValue.new(dt, v)
        when .duration?  then ScalarValue.new(dt, v)
        when .int32?
          return nil if v < Int32::MIN || v > Int32::MAX
          ScalarValue.from(v.to_i32)
        when .int16?
          return nil if v < Int16::MIN || v > Int16::MAX
          ScalarValue.from(v.to_i16)
        when .int8?
          return nil if v < Int8::MIN || v > Int8::MAX
          ScalarValue.from(v.to_i8)
        when .uint64?
          return nil if v < 0
          ScalarValue.from(v.to_u64)
        when .uint32?
          return nil if v < 0 || v > UInt32::MAX
          ScalarValue.from(v.to_u32)
        when .uint16?
          return nil if v < 0 || v > UInt16::MAX
          ScalarValue.from(v.to_u16)
        when .uint8?
          return nil if v < 0 || v > UInt8::MAX
          ScalarValue.from(v.to_u8)
        when .float64?
          ScalarValue.from(v.to_f64)
        else
          nil
        end
      when .float64?
        f = p.float_val
        case dt.kind
        when .float64?
          ScalarValue.from(f)
        when .float32?
          f32 = f.to_f32
          return nil unless f32.to_f64 == f
          ScalarValue.from(f32)
        else
          nil
        end
      else
        nil
      end
    end
  end
end
