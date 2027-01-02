require "arrow-predicate"
require "../expr/logical_expr"
require "../physical_plan/execution_plan"

module QueryFlow
  # Reopens `IOFormat` to add storage predicate translation and Arrow stream adaptation.
  module IOFormat
    # Canonical translator from `QueryFlow::LogicalExpr` filter expressions to
    # unified `Arrow::Predicate` trees shared across Parquet, ORC, Vortex,
    # Delta Lake, Apache Iceberg, and DuckLake adapters.
    #
    # ```
    # filter = QueryFlow::BinaryExpr.new(
    #   QueryFlow::ColumnExpr.new("age"),
    #   QueryFlow::BinaryOp::Gte,
    #   QueryFlow::LiteralExpr.new(QueryFlow::ScalarValue.int64(21_i64)),
    # )
    # preds = QueryFlow::IOFormat::PredicateTranslator.to_predicates([filter], schema)
    # ```
    module PredicateTranslator
      extend self

      # Translates all prunable expressions in `filters` into `Arrow::Predicate`
      # objects typed against `schema`, skipping expressions that cannot be pushed down.
      #
      # ```
      # preds = QueryFlow::IOFormat::PredicateTranslator.to_predicates(filters, schema)
      # ```
      def to_predicates(
        filters : Enumerable(LogicalExpr),
        schema : Arrow::Schema,
      ) : Array(Arrow::Predicate)
        out = Array(Arrow::Predicate).new
        filters.each do |f|
          if pred = expr_to_predicate(f, schema)
            out << pred
          end
        end
        out
      end

      # Translates a single `LogicalExpr` into an `Arrow::Predicate` typed against
      # `schema`, or returns `nil` if `expr` is not representable as a storage predicate.
      def to_predicate(
        expr : LogicalExpr,
        schema : Arrow::Schema,
      ) : Arrow::Predicate?
        expr_to_predicate(expr, schema)
      end

      # Returns `true` if `expr` has a structure supported for storage-level pruning
      # (comparisons, `IS [NOT] NULL`, `[NOT] IN` literal lists, and boolean combinations).
      def prunable_filter?(expr : LogicalExpr) : Bool
        case expr
        when NotExpr
          prunable_filter?(expr.expr)
        when IsNullExpr
          expr.expr.is_a?(ColumnExpr)
        when InListExpr
          expr.expr.is_a?(ColumnExpr) && expr.list.all?(&.is_a?(LiteralExpr))
        when BinaryExpr
          return prunable_filter?(expr.left) || prunable_filter?(expr.right) if expr.op.and?
          return prunable_filter?(expr.left) && prunable_filter?(expr.right) if expr.op.or?
          expr.op.comparison? && (
            (expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)) ||
              (expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr))
          )
        else
          false
        end
      end

      # Recursively translates `expr` into an `Arrow::Predicate` typed against `schema`, or `nil` if unsupported.
      private def expr_to_predicate(
        expr : LogicalExpr,
        schema : Arrow::Schema,
      ) : Arrow::Predicate?
        case expr
        when NotExpr
          not_expr_to_predicate(expr.expr, schema)
        when IsNullExpr
          col_expr = expr.expr.as?(ColumnExpr) || return nil
          return nil unless schema.index_of?(col_expr.name)
          expr.negated? ? Arrow::Predicate.is_not_null(col_expr.name) : Arrow::Predicate.is_null(col_expr.name)
        when InListExpr
          col_expr = expr.expr.as?(ColumnExpr) || return nil
          col_idx = schema.index_of?(col_expr.name) || return nil
          dt = schema[col_idx].data_type

          if expr.negated?
            return nil if expr.list.empty?
            vals = Array(Arrow::PredicateValue).new(expr.list.size)
            expr.list.each do |item|
              lit_expr = item.as?(LiteralExpr) || return nil
              return Arrow::Predicate.always_false if lit_expr.value.null?
              if pv = scalar_to_predicate_value(lit_expr.value, dt)
                vals << pv
              end
            end
            return nil if vals.empty?
            Arrow::Predicate.not_in_list(col_expr.name, vals)
          else
            return Arrow::Predicate.always_false if expr.list.empty?
            vals = Array(Arrow::PredicateValue).new(expr.list.size)
            expr.list.each do |item|
              lit_expr = item.as?(LiteralExpr) || return nil
              next if lit_expr.value.null?
              pv = scalar_to_predicate_value(lit_expr.value, dt)
              return nil if pv.nil?
              vals << pv
            end
            return Arrow::Predicate.always_false if vals.empty?
            Arrow::Predicate.in_list(col_expr.name, vals)
          end
        when BinaryExpr
          if expr.op.and?
            lp = expr_to_predicate(expr.left, schema)
            rp = expr_to_predicate(expr.right, schema)
            return Arrow::Predicate.and(lp, rp) if lp && rp
            return lp || rp
          elsif expr.op.or?
            lp = expr_to_predicate(expr.left, schema)
            rp = expr_to_predicate(expr.right, schema)
            return Arrow::Predicate.or(lp, rp) if lp && rp
            return nil
          end
          return nil unless expr.op.comparison?

          col_name : String? = nil
          lit : ScalarValue? = nil
          flipped = false
          if expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)
            col_name = expr.left.as(ColumnExpr).name
            lit = expr.right.as(LiteralExpr).value
          elsif expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr)
            col_name = expr.right.as(ColumnExpr).name
            lit = expr.left.as(LiteralExpr).value
            flipped = true
          else
            return nil
          end

          return nil if lit.nil? || lit.null?
          pred_op = to_predicate_op(expr.op) || return nil
          pred_op = pred_op.flip if flipped
          col_idx = schema.index_of?(col_name) || return nil
          pv = scalar_to_predicate_value(lit, schema[col_idx].data_type)
          return nil if pv.nil?
          Arrow::Predicate.new(
            Arrow::Predicate::Kind::Compare,
            column: col_name,
            op: pred_op,
            value: pv,
          )
        else
          nil
        end
      end

      # Pushes logical `NOT` through `inner` via De Morgan's laws and comparison negation.
      private def not_expr_to_predicate(
        inner : LogicalExpr,
        schema : Arrow::Schema,
      ) : Arrow::Predicate?
        case inner
        when NotExpr
          expr_to_predicate(inner.expr, schema)
        when IsNullExpr
          expr_to_predicate(IsNullExpr.new(inner.expr, !inner.negated?), schema)
        when InListExpr
          expr_to_predicate(InListExpr.new(inner.expr, inner.list, !inner.negated?), schema)
        when BinaryExpr
          if inner.op.and?
            # NOT (a AND b) => (NOT a) OR (NOT b)
            lp = not_expr_to_predicate(inner.left, schema)
            rp = not_expr_to_predicate(inner.right, schema)
            return Arrow::Predicate.or(lp, rp) if lp && rp
            nil
          elsif inner.op.or?
            # NOT (a OR b) => (NOT a) AND (NOT b)
            lp = not_expr_to_predicate(inner.left, schema)
            rp = not_expr_to_predicate(inner.right, schema)
            return Arrow::Predicate.and(lp, rp) if lp && rp
            lp || rp
          elsif neg_op = negate_comparison_op(inner.op)
            expr_to_predicate(BinaryExpr.new(inner.left, neg_op, inner.right), schema)
          else
            nil
          end
        else
          nil
        end
      end

      # Maps a QueryFlow comparison `BinaryOp` to the corresponding `Arrow::PredicateOp`.
      private def to_predicate_op(op : BinaryOp) : Arrow::PredicateOp?
        case op
        when .eq?  then Arrow::PredicateOp::Eq
        when .neq? then Arrow::PredicateOp::Neq
        when .lt?  then Arrow::PredicateOp::Lt
        when .lte? then Arrow::PredicateOp::Lte
        when .gt?  then Arrow::PredicateOp::Gt
        when .gte? then Arrow::PredicateOp::Gte
        else            nil
        end
      end

      # Returns the logical negation of a comparison `BinaryOp` (e.g., `Lt` -> `Gte`).
      private def negate_comparison_op(op : BinaryOp) : BinaryOp?
        case op
        when .eq?  then BinaryOp::Neq
        when .neq? then BinaryOp::Eq
        when .lt?  then BinaryOp::Gte
        when .lte? then BinaryOp::Gt
        when .gt?  then BinaryOp::Lte
        when .gte? then BinaryOp::Lt
        else            nil
        end
      end

      # Coerces a `ScalarValue` literal into an `Arrow::PredicateValue` matching column type `dt`, or `nil` on lossy/unsupported cast.
      private def scalar_to_predicate_value(
        lit : ScalarValue,
        dt : Arrow::DataType,
      ) : Arrow::PredicateValue
        return nil if lit.null?
        case dt.kind
        when .int8?, .int16?, .int32?, .int64?
          v = lit.value
          if v.is_a?(Float32) || v.is_a?(Float64)
            v.nan? ? nil : v.to_f64
          else
            lit.cast_to(Arrow::DataType.int64).value.as(Int64)
          end
        when .date32?, .timestamp?, .duration?
          if lit.data_type.kind.date32? || lit.data_type.kind.timestamp?
            v = lit.cast_to(dt).value
            case v
            when Int32 then v.to_i64
            when Int64 then v
            else            nil
            end
          else
            lit.cast_to(Arrow::DataType.int64).value.as(Int64)
          end
        when .uint8?, .uint16?, .uint32?, .uint64?
          v = lit.value
          if v.is_a?(Float32) || v.is_a?(Float64)
            v.nan? ? nil : v.to_f64
          else
            lit.cast_to(Arrow::DataType.uint64).value.as(UInt64)
          end
        when .float32?
          lit.cast_to(Arrow::DataType.float32).value.as(Float32)
        when .float64?
          lit.cast_to(Arrow::DataType.float64).value.as(Float64)
        when .decimal128?
          decimal_predicate_value(lit, dt)
        when .boolean?
          lit.value.as?(Bool)
        when .utf8_view?
          lit.value.as?(String)
        when .binary_view?
          lit.value.as?(Bytes) || lit.value.as?(String)
        else
          nil
        end
      rescue CastError | OverflowError
        nil
      end

      # Largest precision at which distinct decimals always stay distinct as `Float64`.
      private MAX_FLOAT_SAFE_PRECISION = 15

      # Returns `lit` as an unscaled value of the decimal type `dt`, or `nil`
      # unless the conversion is exact: rounding the literal could skip row
      # groups that contain matching rows.
      private def decimal_predicate_value(lit : ScalarValue, dt : Arrow::DataType) : Int128?
        value = lit.value
        if value.is_a?(Float32 | Float64)
          # The filter itself compares these as `Float64`.
          float = value.to_f64
          scale = dt.decimal_scale.to_i32
          return nil if scale < 0 || dt.decimal_precision > MAX_FLOAT_SAFE_PRECISION
          power = 10.0 ** scale
          unscaled = (float * power).round
          return nil unless unscaled.abs <= 1e15 && unscaled / power == float
          return unscaled.to_i128
        end
        converted = lit.cast_to(dt)
        converted.value.as?(Int128) if converted.cast_to(lit.data_type).value == value
      end
    end

    # Pull-based `RecordBatchStream` adapting any `Arrow::BatchStream` with
    # cooperative cancellation, scan-byte accounting, optional bounded
    # `Watermark::MAX`, and deterministic `close`.
    #
    # ```
    # stream = QueryFlow::IOFormat::ArrowBatchStreamAdapter.new(arrow_stream, context)
    # stream.each_batch do |batch|
    #   batch.release
    # end
    # ```
    class ArrowBatchStreamAdapter < RecordBatchStream
      # Returns the output `Arrow::Schema` of the wrapped `Arrow::BatchStream`.
      getter schema : Arrow::Schema

      @inner : Arrow::BatchStream
      @context : TaskContext
      @bounded : Bool
      @closed = false
      @watermark_sent = false

      # Wraps `inner` in a QueryFlow `RecordBatchStream` using `context` for
      # cancellation checks and scan-byte accounting. When `bounded` is `true`,
      # emits `Watermark::MAX` before `EndOfStream`.
      def initialize(@inner : Arrow::BatchStream, @context : TaskContext, @bounded : Bool = true)
        @schema = @inner.schema
      end

      # Pulls the next `StreamMessage` from the underlying stream, returning an
      # `Arrow::RecordBatch`, `Watermark::MAX`, `EndOfStream`, or `StreamError`.
      def next_message : StreamMessage
        return EndOfStream.new if @closed
        if @context.cancellation.cancelled?
          close
          return EndOfStream.new
        end

        if batch = @inner.next_batch
          begin
            @context.record_scan_bytes!(ColumnarSpillCodec.estimate_batch_bytes(batch))
          rescue ex
            batch.release
            close
            return StreamError.new(ex)
          end
          return batch
        end

        if @bounded && !@watermark_sent
          @watermark_sent = true
          return Watermark::MAX
        end

        close
        EndOfStream.new
      rescue ex
        close
        StreamError.new(ex)
      end

      # Idempotently closes this adapter and its underlying `Arrow::BatchStream`.
      def close : Nil
        return if @closed
        @closed = true
        @inner.close
      end
    end
  end
end
