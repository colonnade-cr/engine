require "arrow-vortex"
require "./object_store_compat"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"

module Querious
  module Vortex
    MAGIC          = Arrow::Vortex::MAGIC
    FORMAT_VERSION = Arrow::Vortex::FORMAT_VERSION
    EOF_SIZE       = Arrow::Vortex::EOF_SIZE

    LAYOUT_FLAT            = Arrow::Vortex::LAYOUT_FLAT
    LAYOUT_STRUCT          = Arrow::Vortex::LAYOUT_STRUCT
    LAYOUT_CHUNKED         = Arrow::Vortex::LAYOUT_CHUNKED
    LAYOUT_DICT            = Arrow::Vortex::LAYOUT_DICT
    LAYOUT_ZONED           = Arrow::Vortex::LAYOUT_ZONED
    LAYOUT_STATS           = Arrow::Vortex::LAYOUT_STATS
    LAYOUT_SEQUINS_INDEXED = "sequins.indexed"

    Arrow::Vortex.register_transparent_layout(LAYOUT_SEQUINS_INDEXED)

    EXT_TIMESTAMP = Arrow::Vortex::EXT_TIMESTAMP
    EXT_DATE      = Arrow::Vortex::EXT_DATE
    EXT_TIME      = Arrow::Vortex::EXT_TIME
    EXT_DURATION  = Arrow::Vortex::EXT_DURATION

    ENC_CONSTANT        = Arrow::Vortex::ENC_CONSTANT
    ENC_PRIMITIVE       = Arrow::Vortex::ENC_PRIMITIVE
    ENC_BOOL            = Arrow::Vortex::ENC_BOOL
    ENC_BYTEBOOL        = Arrow::Vortex::ENC_BYTEBOOL
    ENC_NULL            = Arrow::Vortex::ENC_NULL
    ENC_VARBINVIEW      = Arrow::Vortex::ENC_VARBINVIEW
    ENC_VARBIN          = Arrow::Vortex::ENC_VARBIN
    ENC_STRUCT          = Arrow::Vortex::ENC_STRUCT
    ENC_LIST            = Arrow::Vortex::ENC_LIST
    ENC_LISTVIEW        = Arrow::Vortex::ENC_LISTVIEW
    ENC_FIXED_SIZE_LIST = Arrow::Vortex::ENC_FIXED_SIZE_LIST
    ENC_EXT             = Arrow::Vortex::ENC_EXT
    ENC_MASKED          = Arrow::Vortex::ENC_MASKED
    ENC_CHUNKED         = Arrow::Vortex::ENC_CHUNKED
    ENC_RUNEND          = Arrow::Vortex::ENC_RUNEND
    ENC_DICT            = Arrow::Vortex::ENC_DICT
    ENC_SEQUENCE        = Arrow::Vortex::ENC_SEQUENCE
    ENC_SPARSE          = Arrow::Vortex::ENC_SPARSE
    ENC_DATETIMEPARTS   = Arrow::Vortex::ENC_DATETIMEPARTS
    ENC_ZIGZAG          = Arrow::Vortex::ENC_ZIGZAG
    ENC_FL_BITPACKED    = Arrow::Vortex::ENC_FL_BITPACKED
    ENC_FL_FOR          = Arrow::Vortex::ENC_FL_FOR
    ENC_FL_DELTA        = Arrow::Vortex::ENC_FL_DELTA
    ENC_FL_RLE          = Arrow::Vortex::ENC_FL_RLE
    ENC_ZSTD            = Arrow::Vortex::ENC_ZSTD
    ENC_ZSTD_BUFFERS    = Arrow::Vortex::ENC_ZSTD_BUFFERS
    ENC_FSST            = Arrow::Vortex::ENC_FSST
    ENC_ALP             = Arrow::Vortex::ENC_ALP
    ENC_ALPRD           = Arrow::Vortex::ENC_ALPRD
    ENC_PCO             = Arrow::Vortex::ENC_PCO
    ENC_DECIMAL         = Arrow::Vortex::ENC_DECIMAL

    alias FB = Arrow::Vortex::FB
    alias Proto = Arrow::Vortex::Proto
    alias VortexScalar = Arrow::Vortex::VortexScalar
    alias PatchesMeta = Arrow::Vortex::PatchesMeta
    alias PType = Arrow::Vortex::PType
    alias DTypeTag = Arrow::Vortex::DTypeTag
    alias DType = Arrow::Vortex::DType
    alias FastLanes = Arrow::Vortex::FastLanes
    alias Alp = Arrow::Vortex::Alp
    alias Fsst = Arrow::Vortex::Fsst
    alias ZstdCodec = Arrow::Vortex::ZstdCodec
    alias PcoCodec = Arrow::Vortex::PcoCodec
    alias Lz4Codec = Arrow::Vortex::Lz4Codec
    alias CompressionStrategy = Arrow::Vortex::CompressionStrategy
    alias EncodingRegistry = Arrow::Vortex::EncodingRegistry
    alias BufferEntry = Arrow::Vortex::BufferEntry
    alias ArrayNode = Arrow::Vortex::ArrayNode
    alias ArraySegmentCodec = Arrow::Vortex::ArraySegmentCodec
    alias Codec = Arrow::Vortex::Codec
    alias StatKind = Arrow::Vortex::StatKind
    alias SegmentSpec = Arrow::Vortex::SegmentSpec
    alias Postscript = Arrow::Vortex::Postscript
    alias Footer = Arrow::Vortex::Footer
    alias LayoutNode = Arrow::Vortex::LayoutNode
    alias FlatLayoutMeta = Arrow::Vortex::FlatLayoutMeta
    alias DictLayoutMeta = Arrow::Vortex::DictLayoutMeta
    alias ZoneLayoutMeta = Arrow::Vortex::ZoneLayoutMeta
    alias ZoneStatsBuilder = Arrow::Vortex::ZoneStatsBuilder
    alias ColumnZoneMap = Arrow::Vortex::ColumnZoneMap
    alias CachedZoneBound = Arrow::Vortex::CachedZoneBound
    alias CachedZoneMap = Arrow::Vortex::CachedZoneMap
    alias PredicateOp = Arrow::Vortex::PredicateOp
    alias PredicateValue = Arrow::Vortex::PredicateValue
    alias ZonePredicate = Arrow::Vortex::ZonePredicate
    alias WriterOptions = Arrow::Vortex::WriterOptions
    alias FileMetadata = Arrow::Vortex::FileMetadata
    alias Writer = Arrow::Vortex::Writer

    # Bridges `Querious::LogicalExpr` filters to pure `Arrow::Vortex::ZonePredicate`s
    # and delegates zone-map statistics pruning to `Arrow::Vortex::ZonePruner`.
    module ZonePruner
      extend self

      def to_predicates(
        filters : Array(LogicalExpr),
        schema : Arrow::Schema,
      ) : Array(Arrow::Vortex::ZonePredicate)
        out = Array(Arrow::Vortex::ZonePredicate).new(filters.size)
        filters.each do |f|
          if pred = expr_to_predicate(f, schema)
            out << pred
          end
        end
        out
      end

      def can_prune_range?(
        range_start : Int64,
        range_end : Int64,
        zone_maps : Hash(Int32, T),
        schema : Arrow::Schema,
        filters : Array(LogicalExpr),
      ) : Bool forall T
        preds = to_predicates(filters, schema)
        return false if preds.empty?
        Arrow::Vortex::ZonePruner.can_prune_range?(range_start, range_end, zone_maps, schema, preds)
      end

      def can_prune_range?(
        range_start : Int64,
        range_end : Int64,
        zone_maps : Hash(Int32, T),
        schema : Arrow::Schema,
        predicates : Array(Arrow::Vortex::ZonePredicate),
      ) : Bool forall T
        Arrow::Vortex::ZonePruner.can_prune_range?(range_start, range_end, zone_maps, schema, predicates)
      end

      private def expr_to_predicate(
        expr : LogicalExpr,
        schema : Arrow::Schema,
      ) : Arrow::Vortex::ZonePredicate?
        case expr
        when NotExpr
          not_expr_to_predicate(expr.expr, schema)
        when IsNullExpr
          col_expr = expr.expr.as?(ColumnExpr) || return nil
          return nil unless schema.index_of?(col_expr.name)
          expr.negated? ? Arrow::Vortex::ZonePredicate.is_not_null(col_expr.name) : Arrow::Vortex::ZonePredicate.is_null(col_expr.name)
        when InListExpr
          col_expr = expr.expr.as?(ColumnExpr) || return nil
          col_idx = schema.index_of?(col_expr.name) || return nil
          dt = schema[col_idx].data_type

          if expr.negated?
            vals = Array(Arrow::Vortex::PredicateValue).new(expr.list.size)
            expr.list.each do |item|
              lit_expr = item.as?(LiteralExpr) || return nil
              return Arrow::Vortex::ZonePredicate.always_false if lit_expr.value.null?
              if pv = scalar_to_predicate_value(lit_expr.value, dt)
                vals << pv
              end
            end
            return nil if vals.empty?
            Arrow::Vortex::ZonePredicate.not_in_list(col_expr.name, vals)
          else
            return Arrow::Vortex::ZonePredicate.always_false if expr.list.empty?
            vals = Array(Arrow::Vortex::PredicateValue).new(expr.list.size)
            expr.list.each do |item|
              lit_expr = item.as?(LiteralExpr) || return nil
              next if lit_expr.value.null?
              pv = scalar_to_predicate_value(lit_expr.value, dt)
              return nil if pv.nil?
              vals << pv
            end
            return Arrow::Vortex::ZonePredicate.always_false if vals.empty?
            Arrow::Vortex::ZonePredicate.in_list(col_expr.name, vals)
          end
        when BinaryExpr
          if expr.op.and?
            lp = expr_to_predicate(expr.left, schema)
            rp = expr_to_predicate(expr.right, schema)
            return Arrow::Vortex::ZonePredicate.and(lp, rp) if lp && rp
            return lp || rp
          elsif expr.op.or?
            lp = expr_to_predicate(expr.left, schema)
            rp = expr_to_predicate(expr.right, schema)
            return Arrow::Vortex::ZonePredicate.or(lp, rp) if lp && rp
            return nil
          end
          return nil unless expr.op.comparison?

          col_name : String? = nil
          lit : ScalarValue? = nil
          op = expr.op
          if expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)
            col_name = expr.left.as(ColumnExpr).name
            lit = expr.right.as(LiteralExpr).value
          elsif expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr)
            col_name = expr.right.as(ColumnExpr).name
            lit = expr.left.as(LiteralExpr).value
            op = flip_op(op)
          else
            return nil
          end

          return nil if lit.nil? || lit.null?
          pred_op = to_predicate_op(op) || return nil
          col_idx = schema.index_of?(col_name) || return nil
          pv = scalar_to_predicate_value(lit, schema[col_idx].data_type)
          return nil if pv.nil?
          Arrow::Vortex::ZonePredicate.new(
            Arrow::Vortex::ZonePredicate::Kind::Compare,
            column: col_name,
            op: pred_op,
            value: pv,
          )
        else
          nil
        end
      end

      private def not_expr_to_predicate(
        inner : LogicalExpr,
        schema : Arrow::Schema,
      ) : Arrow::Vortex::ZonePredicate?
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
            return Arrow::Vortex::ZonePredicate.or(lp, rp) if lp && rp
            nil
          elsif inner.op.or?
            # NOT (a OR b) => (NOT a) AND (NOT b)
            lp = not_expr_to_predicate(inner.left, schema)
            rp = not_expr_to_predicate(inner.right, schema)
            return Arrow::Vortex::ZonePredicate.and(lp, rp) if lp && rp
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

      private def to_predicate_op(op : BinaryOp) : Arrow::Vortex::PredicateOp?
        case op
        when .eq?  then Arrow::Vortex::PredicateOp::Eq
        when .neq? then Arrow::Vortex::PredicateOp::Neq
        when .lt?  then Arrow::Vortex::PredicateOp::Lt
        when .lte? then Arrow::Vortex::PredicateOp::Lte
        when .gt?  then Arrow::Vortex::PredicateOp::Gt
        when .gte? then Arrow::Vortex::PredicateOp::Gte
        else            nil
        end
      end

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

      private def flip_op(op : BinaryOp) : BinaryOp
        case op
        when .lt?  then BinaryOp::Gt
        when .lte? then BinaryOp::Gte
        when .gt?  then BinaryOp::Lt
        when .gte? then BinaryOp::Lte
        else            op
        end
      end

      private def scalar_to_predicate_value(
        lit : ScalarValue,
        dt : Arrow::DataType,
      ) : Arrow::Vortex::PredicateValue?
        return nil if lit.null?
        case dt.kind
        when .int8?, .int16?, .int32?, .int64?, .date32?, .timestamp?, .duration?
          lit.cast_to(Arrow::DataType.int64).value.as(Int64)
        when .uint8?, .uint16?, .uint32?, .uint64?
          lit.cast_to(Arrow::DataType.uint64).value.as(UInt64)
        when .float32?
          lit.cast_to(Arrow::DataType.float32).value.as(Float32)
        when .float64?
          lit.cast_to(Arrow::DataType.float64).value.as(Float64)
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
    end

    # Compatibility facade over `Arrow::Vortex::Reader` adding `LogicalExpr`-aware
    # `prune_chunks_cached` while delegating all file/segment/random-access operations
    # directly to `Arrow::Vortex::Reader`.
    module Reader
      extend self

      alias ScanIOContext = Arrow::Vortex::Reader::ScanIOContext

      def with_store_io(store : IOStore::ObjectStore, path : String, &)
        Arrow::Vortex::Reader.with_store_io(store, path) { |io| yield io }
      end

      def thread_safe_io?(io : IO) : Bool
        Arrow::Vortex::Reader.thread_safe_io?(io)
      end

      def read_metadata(io : IO) : FileMetadata
        Arrow::Vortex::Reader.read_metadata(io)
      end

      def read_metadata(store : IOStore::ObjectStore, path : String) : FileMetadata
        Arrow::Vortex::Reader.read_metadata(store, path)
      end

      def read_range(
        io : IO,
        metadata : FileMetadata,
        start_row : Int64,
        end_row : Int64,
        col_indices : Array(Int32),
        pool : Arrow::MemoryPool,
        dict_cache : Hash(UInt64, Arrow::ColumnArray)? = nil,
        preserve_dictionary : Bool = false,
        execution_context : Fiber::ExecutionContext? = nil,
        scan_ctx : ScanIOContext? = nil,
      ) : Arrow::RecordBatch
        Arrow::Vortex::Reader.read_range(
          io,
          metadata,
          start_row,
          end_row,
          col_indices,
          pool,
          dict_cache,
          preserve_dictionary: preserve_dictionary,
          execution_context: execution_context,
          scan_ctx: scan_ctx,
        )
      end

      def read_chunk(
        io : IO,
        metadata : FileMetadata,
        chunk_idx : Int32,
        col_indices : Array(Int32),
        pool : Arrow::MemoryPool,
        dict_cache : Hash(UInt64, Arrow::ColumnArray)? = nil,
        preserve_dictionary : Bool = false,
        execution_context : Fiber::ExecutionContext? = nil,
      ) : Arrow::RecordBatch
        Arrow::Vortex::Reader.read_chunk(
          io,
          metadata,
          chunk_idx,
          col_indices,
          pool,
          dict_cache,
          preserve_dictionary: preserve_dictionary,
          execution_context: execution_context,
        )
      end

      def read_slice(
        io : IO,
        metadata : FileMetadata,
        start_row : Int64,
        row_count : Int64,
        pool : Arrow::MemoryPool,
        projection : Array(Int32)? = nil,
        preserve_dictionary : Bool = false,
      ) : Arrow::RecordBatch
        Arrow::Vortex::Reader.read_slice(io, metadata, start_row, row_count, pool, projection, preserve_dictionary: preserve_dictionary)
      end

      def take_rows(
        io : IO,
        metadata : FileMetadata,
        row_indices : Array(Int64),
        pool : Arrow::MemoryPool,
        projection : Array(Int32)? = nil,
        preserve_dictionary : Bool = false,
      ) : Arrow::RecordBatch
        Arrow::Vortex::Reader.take_rows(io, metadata, row_indices, pool, projection, preserve_dictionary: preserve_dictionary)
      end

      def load_cached_zone_maps(
        store : IOStore::ObjectStore,
        path : String,
        metadata : FileMetadata,
        col_indices : Array(Int32),
        pool : Arrow::MemoryPool,
      ) : Hash(Int32, CachedZoneMap)
        Arrow::Vortex::Reader.load_cached_zone_maps(store, path, metadata, col_indices, pool)
      end

      def load_zone_maps(
        io : IO,
        metadata : FileMetadata,
        col_indices : Array(Int32),
        pool : Arrow::MemoryPool,
      ) : Hash(Int32, ColumnZoneMap)
        Arrow::Vortex::Reader.load_zone_maps(io, metadata, col_indices, pool)
      end

      def prune_chunks_cached(
        store : IOStore::ObjectStore,
        path : String,
        metadata : FileMetadata,
        full_schema : Arrow::Schema,
        filters : Array(LogicalExpr),
        pool : Arrow::MemoryPool,
        candidates : Array(Int32)? = nil,
      ) : {Array(Int32), Int32}
        preds = ZonePruner.to_predicates(filters, full_schema)
        Arrow::Vortex::Reader.prune_chunks_cached(store, path, metadata, full_schema, preds, pool, candidates: candidates)
      end

      def prune_chunks_cached(
        store : IOStore::ObjectStore,
        path : String,
        metadata : FileMetadata,
        full_schema : Arrow::Schema,
        predicates : Array(Arrow::Vortex::ZonePredicate),
        pool : Arrow::MemoryPool,
        candidates : Array(Int32)? = nil,
      ) : {Array(Int32), Int32}
        Arrow::Vortex::Reader.prune_chunks_cached(store, path, metadata, full_schema, predicates, pool, candidates: candidates)
      end

      def read_segment_spec(io : IO, spec : SegmentSpec, compression_specs : Array(UInt8)? = nil) : Bytes
        Arrow::Vortex::Reader.read_segment_spec(io, spec, compression_specs)
      end

      def validate_and_decode_segment(raw : Bytes, spec : SegmentSpec, compression_specs : Array(UInt8)? = nil) : Bytes
        Arrow::Vortex::Reader.validate_and_decode_segment(raw, spec, compression_specs)
      end

      def eval_range_eq_utf8_rows(
        io : IO,
        metadata : FileMetadata,
        start_row : Int64,
        end_row : Int64,
        col_idx : Int32,
        target : Bytes,
        pool : Arrow::MemoryPool,
      ) : Array(UInt32)?
        Arrow::Vortex::Reader.eval_range_eq_utf8_rows(io, metadata, start_row, end_row, col_idx, target, pool)
      end

      def eval_range_contains_utf8_rows(
        io : IO,
        metadata : FileMetadata,
        start_row : Int64,
        end_row : Int64,
        col_idx : Int32,
        needle : Bytes,
        start_local : Int32,
        limit : Int32,
        pool : Arrow::MemoryPool,
      ) : {Array(UInt32), Arrow::Utf8ViewArray, Int32}?
        Arrow::Vortex::Reader.eval_range_contains_utf8_rows(io, metadata, start_row, end_row, col_idx, needle, start_local, limit, pool)
      end

      def read_range_column_rows(
        io : IO,
        metadata : FileMetadata,
        start_row : Int64,
        end_row : Int64,
        col_idx : Int32,
        row_indices : Array(UInt32),
        sel : Arrow::SelectionVector,
        pool : Arrow::MemoryPool,
        dict_cache : Hash(UInt64, Arrow::ColumnArray)? = nil,
        preserve_dictionary : Bool = false,
        scan_ctx : ScanIOContext? = nil,
      ) : Arrow::ColumnArray
        Arrow::Vortex::Reader.read_range_column_rows(
          io,
          metadata,
          start_row,
          end_row,
          col_idx,
          row_indices,
          sel,
          pool,
          dict_cache,
          preserve_dictionary: preserve_dictionary,
          scan_ctx: scan_ctx,
        )
      end

      def read_layout_range(
        io : IO,
        metadata : FileMetadata,
        node : LayoutNode,
        dtype : DType,
        start_row : Int64,
        end_row : Int64,
        pool : Arrow::MemoryPool,
        dict_cache : Hash(UInt64, Arrow::ColumnArray)?,
        preserve_dictionary : Bool = false,
        scan_ctx : ScanIOContext? = nil,
      ) : Arrow::ColumnArray
        Arrow::Vortex::Reader.read_layout_range(
          io,
          metadata,
          node,
          dtype,
          start_row,
          end_row,
          pool,
          dict_cache,
          preserve_dictionary: preserve_dictionary,
          scan_ctx: scan_ctx,
        )
      end

      def schema_for_columns(
        base_schema : Arrow::Schema,
        cols : Array(Arrow::ColumnArray),
      ) : Arrow::Schema
        Arrow::Vortex::Reader.schema_for_columns(base_schema, cols)
      end
    end

    # Vortex `TableProvider` with column projection pushdown, zone-map statistics
    # predicate pruning, limit pushdown, and random-access helpers.
    class VortexTable
      include TableProvider

      getter store : IOStore::ObjectStore
      getter path : String
      getter metadata : FileMetadata
      getter schema : Arrow::Schema
      getter memory_pool : Arrow::MemoryPool?
      getter? preserve_dictionary : Bool

      def initialize(
        @store : IOStore::ObjectStore,
        @path : String,
        @memory_pool : Arrow::MemoryPool? = nil,
        @preserve_dictionary : Bool = false,
      )
        @metadata = Arrow::Vortex::Reader.read_metadata(@store, @path)
        @schema = @metadata.schema
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def statistics : TableStatistics?
        TableStatistics.new(row_count: @metadata.num_rows)
      end

      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |f|
          if prunable_expr?(f)
            FilterPushdown::Inexact
          else
            FilterPushdown::Unsupported
          end
        end
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        VortexScanExec.new(
          @store,
          @path,
          @metadata,
          @schema,
          projection,
          filters,
          fetch,
          pool: @memory_pool,
          preserve_dictionary: @preserve_dictionary,
        )
      end

      # Convenience random-access row slice directly from the backing `.vortex` file.
      def read_slice(
        start_row : Int64,
        row_count : Int64,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        projection : Array(Int32)? = nil,
        preserve_dictionary : Bool = @preserve_dictionary,
      ) : Arrow::RecordBatch
        Arrow::Vortex::Reader.with_store_io(@store, @path) do |io|
          Arrow::Vortex::Reader.read_slice(io, @metadata, start_row, row_count, pool, projection, preserve_dictionary: preserve_dictionary)
        end
      end

      # Convenience random-access point lookup directly from the backing `.vortex` file.
      def take_rows(
        row_indices : Array(Int64),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        projection : Array(Int32)? = nil,
        preserve_dictionary : Bool = @preserve_dictionary,
      ) : Arrow::RecordBatch
        Arrow::Vortex::Reader.with_store_io(@store, @path) do |io|
          Arrow::Vortex::Reader.take_rows(io, @metadata, row_indices, pool, projection, preserve_dictionary: preserve_dictionary)
        end
      end

      private def prunable_expr?(expr : LogicalExpr) : Bool
        case expr
        when NotExpr
          prunable_expr?(expr.expr)
        when IsNullExpr
          expr.expr.is_a?(ColumnExpr)
        when InListExpr
          expr.expr.is_a?(ColumnExpr) && expr.list.all?(&.is_a?(LiteralExpr))
        when LikeExpr
          expr.expr.is_a?(ColumnExpr) && expr.pattern.is_a?(LiteralExpr)
        when BinaryExpr
          return prunable_expr?(expr.left) || prunable_expr?(expr.right) if expr.op.and?
          return prunable_expr?(expr.left) && prunable_expr?(expr.right) if expr.op.or?
          expr.op.comparison? && (
            (expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)) ||
              (expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr))
          )
        else
          false
        end
      end
    end

    # Physical scan operator for `.vortex` files with zone-map chunk pruning and
    # column projection pushdown.
    class VortexScanExec < ExecutionPlan
      getter store : IOStore::ObjectStore
      getter path : String
      getter metadata : FileMetadata
      getter full_schema : Arrow::Schema
      getter schema : Arrow::Schema
      getter projection : Array(Int32)?
      getter filters : Array(LogicalExpr)
      getter fetch : Int64?
      getter soft_limit_hint : Int64?
      getter pruned_chunks : Int32
      getter partitions : Int32
      getter? preserve_dictionary : Bool

      @active_chunk_indices : Array(Int32)
      @scan_ranges : Array({Int64, Int64})?
      @shared_scan_ctx : Arrow::Vortex::Reader::ScanIOContext? = nil

      def initialize(
        @store : IOStore::ObjectStore,
        @path : String,
        @metadata : FileMetadata,
        @full_schema : Arrow::Schema,
        @projection : Array(Int32)? = nil,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
        pool : Arrow::MemoryPool? = nil,
        @partitions : Int32 = 1,
        active_chunk_indices : Array(Int32)? = nil,
        pruned_chunks : Int32? = nil,
        restrict_chunks : Array(Int32)? = nil,
        @soft_limit_hint : Int64? = nil,
        @preserve_dictionary : Bool = false,
        @scan_ranges : Array({Int64, Int64})? = nil,
      )
        raise ArgumentError.new("VortexScanExec partitions must be >= 1, got #{@partitions}") if @partitions < 1
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
        @shared_scan_ctx = @partitions > 1 ? Arrow::Vortex::Reader::ScanIOContext.new(@store, @path) : nil

        if precomputed = active_chunk_indices
          @active_chunk_indices = precomputed
          @pruned_chunks = pruned_chunks || 0
          return
        end

        zm_pool = pool || Arrow::MemoryPool.default
        @active_chunk_indices, @pruned_chunks = Reader.prune_chunks_cached(
          @store,
          @path,
          @metadata,
          @full_schema,
          @filters,
          zm_pool,
          candidates: restrict_chunks,
        )

        # When there are no filters or explicit chunk restrictions, compute chunk ranges
        # ONLY from the projected columns so projecting unchunked columns does not
        # inherit over-chunking from unprojected columns.
        if @scan_ranges.nil? && @filters.empty? && restrict_chunks.nil? && (proj = @projection)
          @scan_ranges = @metadata.chunk_ranges_for_columns(proj)
        end
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def output_partitioning : Partitioning
        Partitioning::Unknown.new(@partitions)
      end

      def with_soft_limit_hint(limit : Int64) : ExecutionPlan
        return self if limit <= 0_i64 || @soft_limit_hint == limit
        VortexScanExec.new(
          @store,
          @path,
          @metadata,
          @full_schema,
          @projection,
          @filters,
          @fetch,
          partitions: @partitions,
          active_chunk_indices: @active_chunk_indices,
          pruned_chunks: @pruned_chunks,
          soft_limit_hint: limit,
          preserve_dictionary: @preserve_dictionary,
          scan_ranges: @scan_ranges,
        )
      end

      def with_preserve_dictionary(enabled : Bool = true) : ExecutionPlan
        return self if @preserve_dictionary == enabled
        VortexScanExec.new(
          @store,
          @path,
          @metadata,
          @full_schema,
          @projection,
          @filters,
          @fetch,
          partitions: @partitions,
          active_chunk_indices: @active_chunk_indices,
          pruned_chunks: @pruned_chunks,
          soft_limit_hint: @soft_limit_hint,
          preserve_dictionary: enabled,
          scan_ranges: @scan_ranges,
        )
      end

      def with_target_partitions(target_partitions : Int32) : ExecutionPlan
        return self unless @partitions == 1 && @fetch.nil? && target_partitions > 1

        base_ranges = effective_scan_ranges
        return self if base_ranges.empty?

        # For small filtered scans (< 250k rows), late materialization runs faster on
        # a single partition without `CoalescePartitionsExec` channel/fiber overhead.
        total_rows = base_ranges.sum { |(s, e)| e - s }
        if !@filters.empty? && total_rows < 250_000_i64
          return self
        end

        row_capped_target = if total_rows < 1_000_000_i64
                              Math.min(target_partitions, Math.max(4, Math.min(6, (total_rows // 16_000_i64).to_i32)))
                            else
                              target_partitions
                            end

        col_indices = @projection || (0...@full_schema.size).to_a
        has_var_width = col_indices.any? do |ci|
          k = @full_schema[ci].data_type.kind
          k.utf8_view? || k.binary_view? || k.list? || k.struct?
        end

        ranges = if @filters.empty? && base_ranges.size < row_capped_target && total_rows >= 32_768_i64 && (has_var_width || col_indices.size >= 3)
                   split_ranges_for_parallelism(base_ranges, row_capped_target)
                 else
                   base_ranges
                 end

        if ranges.size > 1
          eff = Math.min(row_capped_target, ranges.size)
          VortexScanExec.new(
            @store,
            @path,
            @metadata,
            @full_schema,
            @projection,
            @filters,
            @fetch,
            partitions: eff,
            active_chunk_indices: @active_chunk_indices,
            pruned_chunks: @pruned_chunks,
            soft_limit_hint: @soft_limit_hint,
            preserve_dictionary: @preserve_dictionary,
            scan_ranges: ranges,
          )
        else
          self
        end
      end

      private def effective_scan_ranges : Array({Int64, Int64})
        if sr = @scan_ranges
          sr
        else
          cr = @metadata.chunk_ranges
          Array({Int64, Int64}).new(@active_chunk_indices.size) { |i| cr[@active_chunk_indices[i]] }
        end
      end

      private def split_ranges_for_parallelism(ranges : Array({Int64, Int64}), target_partitions : Int32) : Array({Int64, Int64})
        total = ranges.sum { |(s, e)| e - s }
        min_split = 8_192_i64
        desired = Math.max(min_split, ((total + target_partitions.to_i64 - 1_i64) // target_partitions.to_i64 + 1023_i64) & ~1023_i64)
        out = Array({Int64, Int64}).new(target_partitions)
        ranges.each do |(s, e)|
          cur = s
          while cur < e
            nxt = Math.min(cur + desired, e)
            nxt = e if e - nxt < 2_048_i64
            out << {cur, nxt}
            cur = nxt
          end
        end
        out
      end

      private def row_balanced_shard(
        all_ranges : Array({Int64, Int64}),
        partition : Int32,
        nparts : Int32,
      ) : Array({Int64, Int64})
        total = all_ranges.size
        return [] of {Int64, Int64} if total == 0
        if total <= nparts
          return partition < total ? [all_ranges[partition]] : [] of {Int64, Int64}
        end

        rem_rows = 0_i64
        all_ranges.each { |(s, e)| rem_rows += (e - s) }

        pos = 0
        nparts.times do |p|
          rem_parts = nparts - p
          if rem_parts == 1
            return p == partition ? all_ranges[pos..] : [] of {Int64, Int64}
          end
          target = rem_rows // rem_parts.to_i64
          max_end = total - (rem_parts - 1)
          start_pos = pos
          acc = 0_i64
          while pos < max_end
            rs, re = all_ranges[pos]
            rlen = re - rs
            if acc > 0_i64 && (acc + rlen - target).abs > (target - acc).abs
              break
            end
            acc += rlen
            pos += 1
          end
          return all_ranges[start_pos, pos - start_pos] if p == partition
          rem_rows -= acc
        end
        [] of {Int64, Int64}
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def estimated_row_count : Int64?
        total = effective_scan_ranges.sum { |(rs, re)| re - rs }
        if f = @fetch
          Math.min(total, f)
        else
          total
        end
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if partition < 0 || partition >= @partitions
          raise ArgumentError.new("VortexScanExec partition #{partition} out of range 0...#{@partitions}")
        end

        col_indices = @projection || (0...@full_schema.size).to_a
        all_ranges = effective_scan_ranges
        shard_ranges = if @partitions == 1
                         all_ranges
                       else
                         row_balanced_shard(all_ranges, partition, @partitions)
                       end

        stream_scan_ctx = @shared_scan_ctx || (shard_ranges.size > 1 ? Arrow::Vortex::Reader::ScanIOContext.new(@store, @path) : nil)
        VortexBatchStream.new(
          @store,
          @path,
          @metadata,
          shard_ranges,
          col_indices,
          @full_schema,
          @schema,
          @filters,
          @fetch,
          context,
          @soft_limit_hint,
          @preserve_dictionary,
          allow_parallel_cols: @partitions == 1,
          scan_ctx: stream_scan_ctx,
          total_partitions: @partitions,
        )
      end

      # Direct zero-fiber pull stream over a single `.vortex` file with optional
      # two-phase late materialization.
      private class VortexBatchStream < RecordBatchStream
        getter schema : Arrow::Schema

        @store : IOStore::ObjectStore
        @path : String
        @metadata : FileMetadata
        @ranges : Array({Int64, Int64})
        @col_indices : Array(Int32)
        @full_schema : Arrow::Schema
        @filters : Array(LogicalExpr)
        @fetch : Int64?
        @soft_limit_hint : Int64?
        @preserve_dictionary : Bool
        @allow_parallel_cols : Bool
        @scan_ctx : Arrow::Vortex::Reader::ScanIOContext?
        @total_partitions : Int32
        @scan_ctx_released : Bool = false
        @owns_io : Bool = false
        @context : TaskContext
        @pool : Arrow::MemoryPool

        @chunk_pos : Int32 = 0
        @chunk_cursor : Int64 = -1_i64
        @chunk_win : Int64 = 0_i64
        @emitted : Int64 = 0_i64
        @io : IO? = nil
        @dict_cache : Hash(UInt64, Arrow::ColumnArray)? = nil
        @watermark_sent : Bool = false
        @closed : Bool = false

        @late_pred : PhysicalExpr? = nil
        @late_filter_cols : Array(Int32) = [] of Int32
        @late_filter_col_pos : Hash(Int32, Int32) = {} of Int32 => Int32
        @late_all_filters_compiled : Bool = false
        @late_single_eq_col : Int32? = nil
        @late_single_eq_bytes : Bytes? = nil
        @late_single_contains_col : Int32? = nil
        @late_single_contains_bytes : Bytes? = nil

        def initialize(
          @store,
          @path,
          @metadata,
          @ranges,
          @col_indices,
          @full_schema,
          @schema,
          @filters,
          @fetch,
          @context,
          @soft_limit_hint : Int64? = nil,
          @preserve_dictionary : Bool = false,
          @allow_parallel_cols : Bool = false,
          @scan_ctx : Arrow::Vortex::Reader::ScanIOContext? = nil,
          @total_partitions : Int32 = 1,
        )
          @pool = @context.memory_pool
          @scan_ctx.try(&.acquire_stream)
          setup_late_materialization
        end

        private def setup_late_materialization : Nil
          return if @filters.empty? || @col_indices.empty?
          root = @metadata.unwrap_transparent(@metadata.layout)
          return unless @metadata.layout_id(root) == LAYOUT_STRUCT

          compilable = [] of LogicalExpr
          filter_col_set = Set(Int32).new
          filter_cols = [] of Int32
          all_compiled = true

          @filters.each do |f|
            f.split_conjuncts.each do |conj|
              refs = conj.referenced_columns
              if refs.empty?
                all_compiled = false
                next
              end
              col_idxs = [] of Int32
              ok = true
              refs.each do |cname|
                if ci = @full_schema.index_of?(cname)
                  col_idxs << ci
                else
                  ok = false
                  break
                end
              end
              if ok
                compilable << conj
                col_idxs.each do |ci|
                  if filter_col_set.add?(ci)
                    filter_cols << ci
                  end
                end
              else
                all_compiled = false
              end
            end
          end

          return if compilable.empty? || filter_cols.empty?
          has_non_filter_proj = @col_indices.any? { |ci| !filter_col_set.includes?(ci) }
          return unless has_non_filter_proj

          filter_schema = @full_schema.project(filter_cols)
          combined = compilable.reduce { |acc, c| BinaryExpr.new(acc, BinaryOp::And, c).as(LogicalExpr) }
          begin
            @late_pred = PhysicalExprCompiler.compile(combined, filter_schema)
            @late_filter_cols = filter_cols
            filter_cols.each_with_index { |ci, pos| @late_filter_col_pos[ci] = pos }
            @late_all_filters_compiled = all_compiled

            if compilable.size == 1 && filter_cols.size == 1
              single_conj = compilable[0]
              if single_conj.is_a?(BinaryExpr) && single_conj.op.eq?
                lit_str : String? = nil
                if single_conj.left.is_a?(ColumnExpr) && single_conj.right.is_a?(LiteralExpr)
                  lit_str = single_conj.right.as(LiteralExpr).value.value.as?(String)
                elsif single_conj.left.is_a?(LiteralExpr) && single_conj.right.is_a?(ColumnExpr)
                  lit_str = single_conj.left.as(LiteralExpr).value.value.as?(String)
                end
                if ls = lit_str
                  eq_ci = filter_cols[0]
                  if @full_schema[eq_ci].data_type == Arrow::DataType.utf8_view
                    @late_single_eq_col = eq_ci
                    @late_single_eq_bytes = ls.to_slice
                  end
                end
              elsif single_conj.is_a?(LikeExpr) &&
                    !single_conj.case_insensitive? &&
                    !single_conj.negated? &&
                    single_conj.expr.is_a?(ColumnExpr) &&
                    single_conj.pattern.is_a?(LiteralExpr)
                if pat = single_conj.pattern.as(LiteralExpr).value.value.as?(String)
                  fkind, fneedle = PhysicalLike.classify_fast_pattern(pat, false, single_conj.escape)
                  c_ci = filter_cols[0]
                  if fkind.contains? && !fneedle.empty? && @full_schema[c_ci].data_type == Arrow::DataType.utf8_view
                    @late_single_contains_col = c_ci
                    @late_single_contains_bytes = fneedle
                  end
                end
              end
            end
          rescue
            @late_pred = nil
          end
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed
          if @context.cancelled?
            close
            return EndOfStream.new
          end

          if @col_indices.empty?
            if @chunk_pos == 0 && !@ranges.empty?
              @chunk_pos = @ranges.size
              total = 0_i64
              @ranges.each do |(rs, re)|
                total += (re - rs)
              end
              if f = @fetch
                total = Math.min(total, f)
              end
              if total > 0
                @emitted = total
                return Arrow::RecordBatch.new(@schema, [] of Arrow::ColumnArray, total.to_i32, nil)
              end
            end
            return finish_stream
          end

          if @chunk_pos >= @ranges.size || (@fetch && @emitted >= @fetch.not_nil!)
            return finish_stream
          end

          begin
            if sc = @scan_ctx
              sc.ensure_woken(@context.execution_context, @total_partitions)
            end
            io = @io ||= begin
              if (sc = @scan_ctx) && (sio = sc.shared_io?)
                @owns_io = false
                sio
              else
                @owns_io = true
                @store.open_read_io(@path)
              end
            end
            dict_cache = @dict_cache ||= ({} of UInt64 => Arrow::ColumnArray)

            if pred = @late_pred
              batch = next_late_materialized_batch(io, dict_cache, pred)
              return finish_stream unless batch
            else
              s, e = @ranges[@chunk_pos]
              @chunk_pos += 1
              if f = @fetch
                rem = f - @emitted
                e = s + rem if e - s > rem
              end
              exec_ctx = @allow_parallel_cols ? @context.runtime_env.execution_context : nil
              batch = Arrow::Vortex::Reader.read_range(
                io,
                @metadata,
                s,
                e,
                @col_indices,
                @pool,
                dict_cache,
                preserve_dictionary: @preserve_dictionary,
                execution_context: exec_ctx,
                scan_ctx: @scan_ctx,
              )
            end

            begin
              @context.record_scan_bytes!(ColumnarSpillCodec.estimate_batch_bytes(batch))
            rescue ex
              batch.release
              raise ex
            end

            @emitted += batch.row_count

            if @chunk_pos >= @ranges.size || (@fetch && @emitted >= @fetch.not_nil!)
              release_resources
            end

            batch
          rescue ex : ScanLimitError
            close
            raise ex
          rescue ex
            close
            StreamError.new(ex)
          end
        end

        private def next_late_materialized_batch(
          io : IO,
          dict_cache : Hash(UInt64, Arrow::ColumnArray),
          pred : PhysicalExpr,
        ) : Arrow::RecordBatch?
          while @chunk_pos < @ranges.size
            break if @context.cancelled?
            s, e = @ranges[@chunk_pos]
            if e <= s
              @chunk_pos += 1
              @chunk_cursor = -1_i64
              next
            end

            if @chunk_cursor < 0_i64 && (eq_ci = @late_single_eq_col) && (eq_bytes = @late_single_eq_bytes)
              if fused_matches = Arrow::Vortex::Reader.eval_range_eq_utf8_rows(io, @metadata, s, e, eq_ci, eq_bytes, @pool)
                @chunk_pos += 1
                next if fused_matches.empty?
                match_rows = fused_matches
                if (f = @fetch) && @late_all_filters_compiled
                  rem = (f - @emitted).to_i32
                  return nil if rem <= 0
                  match_rows = match_rows[0, rem] if match_rows.size > rem
                end

                sel = Arrow::SelectionVector.from_indices(match_rows, pool: @pool)
                out_cols = Array(Arrow::ColumnArray).new(@col_indices.size)
                begin
                  @col_indices.each do |col_idx|
                    if col_idx == eq_ci
                      b = Arrow::Utf8ViewArrayBuilder.new(match_rows.size, pool: @pool)
                      begin
                        match_rows.size.times { b.append_bytes(eq_bytes) }
                        out_cols << b.finish
                      rescue ex
                        b.release
                        raise ex
                      end
                    else
                      out_cols << Arrow::Vortex::Reader.read_range_column_rows(
                        io,
                        @metadata,
                        s,
                        e,
                        col_idx,
                        match_rows,
                        sel,
                        @pool,
                        dict_cache,
                        preserve_dictionary: @preserve_dictionary,
                      )
                    end
                  end
                  out_schema = @preserve_dictionary ? Arrow::Vortex::Reader.schema_for_columns(@schema, out_cols) : @schema
                  return Arrow::RecordBatch.new(out_schema, out_cols, match_rows.size, nil)
                rescue ex
                  out_cols.each(&.release)
                  raise ex
                ensure
                  sel.release
                end
              end
            end

            if (c_ci = @late_single_contains_col) && (c_needle = @late_single_contains_bytes)
              cur_local = @chunk_cursor >= s ? (@chunk_cursor - s).to_i32 : 0
              eff_limit = if (f = @fetch) && @late_all_filters_compiled
                            rem = (f - @emitted).to_i32
                            return nil if rem <= 0
                            rem
                          elsif h = @soft_limit_hint
                            h.to_i32
                          else
                            0
                          end
              if fused_res = Arrow::Vortex::Reader.eval_range_contains_utf8_rows(io, @metadata, s, e, c_ci, c_needle, cur_local, eff_limit, @pool)
                match_rows, matched_col, next_local = fused_res
                begin
                  if s + next_local.to_i64 >= e
                    @chunk_pos += 1
                    @chunk_cursor = -1_i64
                  else
                    @chunk_cursor = s + next_local.to_i64
                  end
                  next if match_rows.empty?

                  sel = Arrow::SelectionVector.from_indices(match_rows, pool: @pool)
                  out_cols = Array(Arrow::ColumnArray).new(@col_indices.size)
                  begin
                    @col_indices.each do |col_idx|
                      if col_idx == c_ci
                        out_cols << matched_col.retain
                      else
                        out_cols << Arrow::Vortex::Reader.read_range_column_rows(
                          io,
                          @metadata,
                          s,
                          e,
                          col_idx,
                          match_rows,
                          sel,
                          @pool,
                          dict_cache,
                          preserve_dictionary: @preserve_dictionary,
                        )
                      end
                    end
                    out_schema = @preserve_dictionary ? Arrow::Vortex::Reader.schema_for_columns(@schema, out_cols) : @schema
                    return Arrow::RecordBatch.new(out_schema, out_cols, match_rows.size, nil)
                  rescue ex
                    out_cols.each(&.release)
                    raise ex
                  ensure
                    sel.release
                  end
                ensure
                  matched_col.release
                end
              end
            end

            hint = @soft_limit_hint
            cur = (@chunk_cursor >= s && @chunk_cursor < e) ? @chunk_cursor : s
            win_end = e
            unless hint
              @chunk_pos += 1
              @chunk_cursor = -1_i64
            end

            filter_batch = Arrow::Vortex::Reader.read_range(io, @metadata, cur, win_end, @late_filter_cols, @pool, dict_cache, scan_ctx: @scan_ctx)
            begin
              rc = filter_batch.row_count
              if rc == 0
                if hint
                  @chunk_pos += 1
                  @chunk_cursor = -1_i64
                end
                next
              end

              mask_arr = pred.evaluate(filter_batch, @pool)
              match_rows = [] of UInt32
              begin
                if mask_arr.is_a?(Arrow::ConstantArray)
                  inner = mask_arr.value
                  if !inner.null?(0) && inner.as(Arrow::BooleanArray).raw_value(0)
                    match_rows = Array(UInt32).new(rc) { |r| r.to_u32 }
                  end
                else
                  ba = mask_arr.as(Arrow::BooleanArray)
                  if ba.null_count == 0
                    rc.times { |r| match_rows << r.to_u32 if ba.raw_value(r) }
                  else
                    rc.times { |r| match_rows << r.to_u32 if !ba.null?(r) && ba.raw_value(r) }
                  end
                end
              ensure
                mask_arr.release
              end

              if match_rows.empty?
                if hint
                  @chunk_pos += 1
                  @chunk_cursor = -1_i64
                end
                next
              end

              if (f = @fetch) && @late_all_filters_compiled
                rem = (f - @emitted).to_i32
                return nil if rem <= 0
                if match_rows.size > rem
                  match_rows = match_rows[0, rem]
                end
              end

              if h = hint
                cap = h.to_i32
                if match_rows.size > cap
                  match_rows = match_rows[0, cap]
                  @chunk_cursor = cur + match_rows.last.to_i64 + 1_i64
                  if @chunk_cursor >= e
                    @chunk_pos += 1
                    @chunk_cursor = -1_i64
                  end
                else
                  @chunk_pos += 1
                  @chunk_cursor = -1_i64
                end
              end

              if cur == s && win_end == e && match_rows.size == rc
                out_cols = Array(Arrow::ColumnArray).new(@col_indices.size)
                begin
                  @col_indices.each do |col_idx|
                    if pos = @late_filter_col_pos[col_idx]?
                      out_cols << filter_batch[pos].retain
                    else
                      fnode = @metadata.root_struct_field_layout?(col_idx) ||
                              raise Error.new("Missing field child #{col_idx} in root StructLayout")
                      fdt = @metadata.dtype.field_dtypes[col_idx]
                      out_cols << Arrow::Vortex::Reader.read_layout_range(io, @metadata, fnode, fdt, s, e, @pool, dict_cache, preserve_dictionary: @preserve_dictionary)
                    end
                  end
                  out_schema = @preserve_dictionary ? Arrow::Vortex::Reader.schema_for_columns(@schema, out_cols) : @schema
                  return Arrow::RecordBatch.new(out_schema, out_cols, rc, nil)
                rescue ex
                  out_cols.each(&.release)
                  raise ex
                end
              end

              sel = Arrow::SelectionVector.from_indices(match_rows, pool: @pool)
              chunk_offset = (cur - s).to_u32
              chunk_match_rows = chunk_offset == 0_u32 ? match_rows : match_rows.map { |r| r + chunk_offset }
              chunk_sel = chunk_offset == 0_u32 ? sel : Arrow::SelectionVector.from_indices(chunk_match_rows, pool: @pool)
              out_cols = Array(Arrow::ColumnArray).new(@col_indices.size)
              begin
                @col_indices.each do |col_idx|
                  if pos = @late_filter_col_pos[col_idx]?
                    out_cols << Arrow::Kernels.take(filter_batch[pos], sel, @pool)
                  else
                    out_cols << Arrow::Vortex::Reader.read_range_column_rows(
                      io,
                      @metadata,
                      s,
                      e,
                      col_idx,
                      chunk_match_rows,
                      chunk_sel,
                      @pool,
                      dict_cache,
                      preserve_dictionary: @preserve_dictionary,
                      scan_ctx: @scan_ctx,
                    )
                  end
                end
                out_schema = @preserve_dictionary ? Arrow::Vortex::Reader.schema_for_columns(@schema, out_cols) : @schema
                return Arrow::RecordBatch.new(out_schema, out_cols, match_rows.size, nil)
              rescue ex
                out_cols.each(&.release)
                raise ex
              ensure
                chunk_sel.release unless chunk_sel.same?(sel)
                sel.release
              end
            ensure
              filter_batch.release
            end
          end
          nil
        end

        def close : Nil
          return if @closed
          @closed = true
          release_resources
        end

        private def finish_stream : StreamMessage
          release_resources
          unless @watermark_sent
            @watermark_sent = true
            return Watermark::MAX
          end
          @closed = true
          EndOfStream.new
        end

        private def release_resources : Nil
          if dc = @dict_cache
            dc.each_value(&.release)
            dc.clear
            @dict_cache = nil
          end
          if io = @io
            io.close rescue nil if @owns_io
            @io = nil
            @owns_io = false
          end
          if (sc = @scan_ctx) && !@scan_ctx_released
            @scan_ctx_released = true
            sc.release_stream
          end
        end
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["VortexScanExec: #{@path.inspect} chunks=#{@active_chunk_indices.size}/#{@metadata.num_chunks}"]
        parts << "partitions=#{@partitions}" if @partitions > 1
        parts << "pruned=#{@pruned_chunks}" if @pruned_chunks > 0
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end
    end
  end

  class Session
    # Registers a `.vortex` file (`vortex.dev`) as a queryable SQL table with
    # projection pushdown, zone-map predicate pruning, and limit pushdown.
    def register_vortex(name : String, uri : String, preserve_dictionary : Bool = false) : Vortex::VortexTable
      store, path = @object_stores.resolve(uri)
      tbl = Vortex::VortexTable.new(store, path, memory_pool: memory_pool, preserve_dictionary: preserve_dictionary)
      register_table(name, tbl)
      tbl
    end

    # Streams the results of `plan` into a `.vortex` file at `uri`, returning
    # the total number of rows written.
    def write_vortex(
      plan : LogicalPlan | LogicalPlanBuilder,
      uri : String,
      options : Arrow::Vortex::WriterOptions = Arrow::Vortex::WriterOptions.new,
    ) : Int64
      store, path = @object_stores.resolve(uri)
      rows = 0_i64
      store.open_write(path) do |io|
        rows = Arrow::Vortex::Writer.write_stream(execute_stream(plan), io, memory_pool, options)
      end
      rows
    end
  end
end
