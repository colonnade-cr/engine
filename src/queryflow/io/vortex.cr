require "arrow-vortex"
require "./object_store_compat"
require "./predicate_translator"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"

module QueryFlow
  # Vortex (`vortex.dev`) columnar file format integration for QueryFlow, providing
  # compressed columnar scans, zone-map statistics pruning, two-phase late
  # materialization, parallel range sharding, and random-access row lookups.
  #
  # ```
  # session = QueryFlow::Session.new
  # session.register_vortex("events", "file:///data/events.vortex")
  # batches = session.collect(session.sql("SELECT service, COUNT(*) FROM events GROUP BY service"))
  # batches.each(&.release)
  # ```
  module Vortex
    # Four-byte Vortex file magic header/footer identifier (`"VTXF"`).
    MAGIC = Arrow::Vortex::MAGIC
    # Supported Vortex binary container format version number.
    FORMAT_VERSION = Arrow::Vortex::FORMAT_VERSION
    # Fixed byte length of the Vortex EOF trailer record.
    EOF_SIZE = Arrow::Vortex::EOF_SIZE

    # Layout ID for a flat leaf array segment.
    LAYOUT_FLAT = Arrow::Vortex::LAYOUT_FLAT
    # Layout ID for a struct layout grouping child column layouts.
    LAYOUT_STRUCT = Arrow::Vortex::LAYOUT_STRUCT
    # Layout ID for a chunked layout partitioning rows across child ranges.
    LAYOUT_CHUNKED = Arrow::Vortex::LAYOUT_CHUNKED
    # Layout ID for a dictionary-encoded column layout sharing values and codes.
    LAYOUT_DICT = Arrow::Vortex::LAYOUT_DICT
    # Layout ID for a zone-map layout wrapping data with per-zone min/max statistics.
    LAYOUT_ZONED = Arrow::Vortex::LAYOUT_ZONED
    # Legacy alias layout ID for zone-map statistics layouts.
    LAYOUT_STATS = Arrow::Vortex::LAYOUT_STATS
    # Transparent extension layout ID for Sequins indexed Vortex wrapper nodes.
    LAYOUT_SEQUINS_INDEXED = "sequins.indexed"

    Arrow::Vortex.register_transparent_layout(LAYOUT_SEQUINS_INDEXED)

    # Extension dtype ID for Vortex timestamp columns.
    EXT_TIMESTAMP = Arrow::Vortex::EXT_TIMESTAMP
    # Extension dtype ID for Vortex date columns.
    EXT_DATE = Arrow::Vortex::EXT_DATE
    # Extension dtype ID for Vortex time-of-day columns.
    EXT_TIME = Arrow::Vortex::EXT_TIME
    # Extension dtype ID for Vortex duration columns.
    EXT_DURATION = Arrow::Vortex::EXT_DURATION

    # Encoding ID for constant-value arrays.
    ENC_CONSTANT = Arrow::Vortex::ENC_CONSTANT
    # Encoding ID for uncompressed primitive numeric arrays.
    ENC_PRIMITIVE = Arrow::Vortex::ENC_PRIMITIVE
    # Encoding ID for bit-packed boolean arrays.
    ENC_BOOL = Arrow::Vortex::ENC_BOOL
    # Encoding ID for byte-per-value boolean arrays.
    ENC_BYTEBOOL = Arrow::Vortex::ENC_BYTEBOOL
    # Encoding ID for all-null arrays.
    ENC_NULL = Arrow::Vortex::ENC_NULL
    # Encoding ID for Arrow-compatible variable-length binary/UTF-8 view arrays.
    ENC_VARBINVIEW = Arrow::Vortex::ENC_VARBINVIEW
    # Encoding ID for offset-based variable-length binary/UTF-8 arrays.
    ENC_VARBIN = Arrow::Vortex::ENC_VARBIN
    # Encoding ID for struct arrays.
    ENC_STRUCT = Arrow::Vortex::ENC_STRUCT
    # Encoding ID for offset-based list arrays.
    ENC_LIST = Arrow::Vortex::ENC_LIST
    # Encoding ID for offset+size list-view arrays.
    ENC_LISTVIEW = Arrow::Vortex::ENC_LISTVIEW
    # Encoding ID for fixed-size list arrays.
    ENC_FIXED_SIZE_LIST = Arrow::Vortex::ENC_FIXED_SIZE_LIST
    # Encoding ID for logical extension arrays.
    ENC_EXT = Arrow::Vortex::ENC_EXT
    # Encoding ID for validity-masked arrays.
    ENC_MASKED = Arrow::Vortex::ENC_MASKED
    # Encoding ID for chunked arrays.
    ENC_CHUNKED = Arrow::Vortex::ENC_CHUNKED
    # Encoding ID for run-end encoded arrays.
    ENC_RUNEND = Arrow::Vortex::ENC_RUNEND
    # Encoding ID for dictionary-encoded arrays.
    ENC_DICT = Arrow::Vortex::ENC_DICT
    # Encoding ID for arithmetic sequence encoded integer arrays.
    ENC_SEQUENCE = Arrow::Vortex::ENC_SEQUENCE
    # Encoding ID for sparse arrays storing fill value plus exception patches.
    ENC_SPARSE = Arrow::Vortex::ENC_SPARSE
    # Encoding ID for decomposed date/time-parts arrays.
    ENC_DATETIMEPARTS = Arrow::Vortex::ENC_DATETIMEPARTS
    # Encoding ID for ZigZag-encoded signed integer arrays.
    ENC_ZIGZAG = Arrow::Vortex::ENC_ZIGZAG
    # Encoding ID for FastLanes bit-packed integer arrays.
    ENC_FL_BITPACKED = Arrow::Vortex::ENC_FL_BITPACKED
    # Encoding ID for FastLanes Frame-of-Reference (FoR) integer arrays.
    ENC_FL_FOR = Arrow::Vortex::ENC_FL_FOR
    # Encoding ID for FastLanes delta-encoded integer arrays.
    ENC_FL_DELTA = Arrow::Vortex::ENC_FL_DELTA
    # Encoding ID for FastLanes run-length encoded arrays.
    ENC_FL_RLE = Arrow::Vortex::ENC_FL_RLE
    # Encoding ID for Zstandard-compressed arrays.
    ENC_ZSTD = Arrow::Vortex::ENC_ZSTD
    # Encoding ID for Zstandard-compressed raw buffer arrays.
    ENC_ZSTD_BUFFERS = Arrow::Vortex::ENC_ZSTD_BUFFERS
    # Encoding ID for FSST (Fast Static Symbol Table) compressed string arrays.
    ENC_FSST = Arrow::Vortex::ENC_FSST
    # Encoding ID for ALP (Adaptive Lossless Floating-Point) compressed float arrays.
    ENC_ALP = Arrow::Vortex::ENC_ALP
    # Encoding ID for ALP-RD (real-double) compressed float arrays.
    ENC_ALPRD = Arrow::Vortex::ENC_ALPRD
    # Encoding ID for Pcodec (PCO) compressed numeric arrays.
    ENC_PCO = Arrow::Vortex::ENC_PCO
    # Encoding ID for decimal fixed-precision numeric arrays.
    ENC_DECIMAL = Arrow::Vortex::ENC_DECIMAL

    # FlatBuffers reader/writer primitives for Vortex footer and layout metadata.
    alias FB = Arrow::Vortex::FB
    # Protobuf reader/writer primitives for Vortex array metadata messages.
    alias Proto = Arrow::Vortex::Proto
    # Typed scalar value decoded from Vortex metadata or constant encodings.
    alias VortexScalar = Arrow::Vortex::VortexScalar
    # Metadata describing sparse patch indices and values for compressed encodings.
    alias PatchesMeta = Arrow::Vortex::PatchesMeta
    # Vortex primitive numeric element type enumeration (`u8`..`f64`).
    alias PType = Arrow::Vortex::PType
    # Vortex logical data-type discriminant tag.
    alias DTypeTag = Arrow::Vortex::DTypeTag
    # Vortex logical data-type tree with Arrow schema conversion support.
    alias DType = Arrow::Vortex::DType
    # FastLanes SIMD-friendly bit-packing, FoR, delta, and RLE codecs.
    alias FastLanes = Arrow::Vortex::FastLanes
    # ALP and ALP-RD lossless floating-point compression codecs.
    alias Alp = Arrow::Vortex::Alp
    # FSST string compression and decompression codec.
    alias Fsst = Arrow::Vortex::Fsst
    # Zstandard buffer compression codec.
    alias ZstdCodec = Arrow::Vortex::ZstdCodec
    # Pcodec numeric compression codec.
    alias PcoCodec = Arrow::Vortex::PcoCodec
    # LZ4 frame/block compression codec.
    alias Lz4Codec = Arrow::Vortex::Lz4Codec
    # Compression strategy selector controlling Vortex writer encodings.
    alias CompressionStrategy = Arrow::Vortex::CompressionStrategy
    # Registry mapping Vortex encoding IDs to encoder/decoder implementations.
    alias EncodingRegistry = Arrow::Vortex::EncodingRegistry
    # Buffer offset/length descriptor within a decoded Vortex array segment.
    alias BufferEntry = Arrow::Vortex::BufferEntry
    # Tree node representing an encoded Vortex array and its child arrays.
    alias ArrayNode = Arrow::Vortex::ArrayNode
    # Codec serializing and deserializing Vortex array segments.
    alias ArraySegmentCodec = Arrow::Vortex::ArraySegmentCodec
    # Top-level Vortex array encoding/decoding dispatcher.
    alias Codec = Arrow::Vortex::Codec
    # Statistic kind stored in Vortex zone maps (e.g., min, max, null count).
    alias StatKind = Arrow::Vortex::StatKind
    # Byte offset, length, alignment, and compression descriptor for a file segment.
    alias SegmentSpec = Arrow::Vortex::SegmentSpec
    # Vortex file postscript pointing to the dtype, layout, and footer segments.
    alias Postscript = Arrow::Vortex::Postscript
    # Parsed Vortex file footer containing segment specs, layout tree, and registries.
    alias Footer = Arrow::Vortex::Footer
    # Node in a Vortex file's hierarchical layout tree.
    alias LayoutNode = Arrow::Vortex::LayoutNode
    # Metadata attached to a `LAYOUT_FLAT` leaf layout node.
    alias FlatLayoutMeta = Arrow::Vortex::FlatLayoutMeta
    # Metadata attached to a `LAYOUT_DICT` dictionary layout node.
    alias DictLayoutMeta = Arrow::Vortex::DictLayoutMeta
    # Metadata attached to a `LAYOUT_ZONED` zone-map layout node.
    alias ZoneLayoutMeta = Arrow::Vortex::ZoneLayoutMeta
    # Decoded per-zone min/max/null statistics for a single column.
    alias ColumnZoneMap = Arrow::Vortex::ColumnZoneMap
    # Cached scalar min/max bound entry for fast zone pruning.
    alias CachedZoneBound = Arrow::Vortex::CachedZoneBound
    # Cached per-zone statistics structure reused across repeated scans of a file.
    alias CachedZoneMap = Arrow::Vortex::CachedZoneMap
    # Comparison operator supported by Vortex `ZonePredicate`.
    alias PredicateOp = Arrow::Vortex::PredicateOp
    # Typed literal value used in a Vortex `ZonePredicate`.
    alias PredicateValue = Arrow::Vortex::PredicateValue
    # Column predicate evaluated against Vortex zone-map statistics.
    alias ZonePredicate = Arrow::Vortex::ZonePredicate
    # Configuration options for `Writer` (compression strategy, chunk size, zone maps).
    alias WriterOptions = Arrow::Vortex::WriterOptions
    # Parsed metadata for an open `.vortex` file (schema, row count, chunks, layout).
    alias FileMetadata = Arrow::Vortex::FileMetadata
    # Streaming Vortex file writer encoding Arrow record batches to `.vortex` format.
    alias Writer = Arrow::Vortex::Writer

    # Bridges `QueryFlow::LogicalExpr` filters to unified `Arrow::Predicate`s
    # (`Arrow::Vortex::ZonePredicate`) and delegates zone-map statistics pruning
    # to `Arrow::Vortex::ZonePruner`.
    #
    # ```
    # preds = QueryFlow::Vortex::ZonePruner.to_predicates(filters, schema)
    # skip = QueryFlow::Vortex::ZonePruner.can_prune_range?(0_i64, 8192_i64, zone_maps, schema, preds)
    # ```
    module ZonePruner
      extend self

      # Translates QueryFlow `LogicalExpr` filter expressions into Vortex
      # `ZonePredicate`s against `schema`.
      def to_predicates(
        filters : Enumerable(LogicalExpr),
        schema : Arrow::Schema,
      ) : Array(Arrow::Vortex::ZonePredicate)
        IOFormat::PredicateTranslator.to_predicates(filters, schema)
      end

      # Returns `true` if the row range `[range_start, range_end)` can be provably
      # skipped for `filters` using the column `zone_maps`.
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

      # Returns `true` if the row range `[range_start, range_end)` can be provably
      # skipped for pre-translated `predicates` using the column `zone_maps`.
      def can_prune_range?(
        range_start : Int64,
        range_end : Int64,
        zone_maps : Hash(Int32, T),
        schema : Arrow::Schema,
        predicates : Array(Arrow::Vortex::ZonePredicate),
      ) : Bool forall T
        Arrow::Vortex::ZonePruner.can_prune_range?(range_start, range_end, zone_maps, schema, predicates)
      end
    end

    # Compatibility facade over `Arrow::Vortex::Reader` adding `LogicalExpr`-aware
    # `prune_chunks_cached` while delegating all file/segment/random-access operations
    # directly to `Arrow::Vortex::Reader`.
    #
    # ```
    # meta = QueryFlow::Vortex::Reader.read_metadata(store, "events.vortex")
    # batch = QueryFlow::Vortex::Reader.with_store_io(store, "events.vortex") do |io|
    #   QueryFlow::Vortex::Reader.read_slice(io, meta, 0_i64, 100_i64, Arrow::MemoryPool.default)
    # end
    # batch.release
    # ```
    module Reader
      extend self

      # Shared I/O context coordinating pread/range reads across concurrent scan fibers.
      alias ScanIOContext = Arrow::Vortex::Reader::ScanIOContext

      # Opens a readable `IO` for `path` on `store`, yields it to the block, and
      # ensures the handle is closed afterward.
      def with_store_io(store : IOStore::ObjectStore, path : String, &)
        Arrow::Vortex::Reader.with_store_io(store, path) { |io| yield io }
      end

      # Returns `true` if `io` supports thread-safe concurrent positional reads.
      def thread_safe_io?(io : IO) : Bool
        Arrow::Vortex::Reader.thread_safe_io?(io)
      end

      # Reads and parses the Vortex footer and layout `FileMetadata` from `io`.
      def read_metadata(io : IO) : FileMetadata
        Arrow::Vortex::Reader.read_metadata(io)
      end

      # Reads and parses the Vortex `FileMetadata` for `path` on `store`.
      def read_metadata(store : IOStore::ObjectStore, path : String) : FileMetadata
        Arrow::Vortex::Reader.read_metadata(store, path)
      end

      # Decodes the row range `[start_row, end_row)` for `col_indices` from `io`
      # into an `Arrow::RecordBatch` allocated from `pool`.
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

      # Decodes chunk `chunk_idx` for `col_indices` from `io` into an `Arrow::RecordBatch`.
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

      # Reads `row_count` contiguous rows starting at `start_row` from `io`,
      # optionally projecting `projection` columns.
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

      # Random-access point lookup gathering the rows at `row_indices` from `io`,
      # optionally projecting `projection` columns.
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

      # Loads (or retrieves from cache) `CachedZoneMap` statistics for `col_indices`
      # in `path` on `store`.
      def load_cached_zone_maps(
        store : IOStore::ObjectStore,
        path : String,
        metadata : FileMetadata,
        col_indices : Array(Int32),
        pool : Arrow::MemoryPool,
      ) : Hash(Int32, CachedZoneMap)
        Arrow::Vortex::Reader.load_cached_zone_maps(store, path, metadata, col_indices, pool)
      end

      # Decodes `ColumnZoneMap` statistics directly from `io` for `col_indices`.
      def load_zone_maps(
        io : IO,
        metadata : FileMetadata,
        col_indices : Array(Int32),
        pool : Arrow::MemoryPool,
      ) : Hash(Int32, ColumnZoneMap)
        Arrow::Vortex::Reader.load_zone_maps(io, metadata, col_indices, pool)
      end

      # Prunes chunk indices using cached zone maps and QueryFlow `LogicalExpr`
      # `filters`, returning `{surviving_chunk_indices, pruned_count}`.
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

      # Prunes chunk indices using cached zone maps and pre-translated `ZonePredicate`s,
      # returning `{surviving_chunk_indices, pruned_count}`.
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

      # Reads and decompresses a raw segment described by `spec` from `io`.
      def read_segment_spec(io : IO, spec : SegmentSpec, compression_specs : Array(UInt8)? = nil) : Bytes
        Arrow::Vortex::Reader.read_segment_spec(io, spec, compression_specs)
      end

      # Validates checksums/alignment and decodes a pre-fetched segment buffer `raw`
      # according to `spec`.
      def validate_and_decode_segment(raw : Bytes, spec : SegmentSpec, compression_specs : Array(UInt8)? = nil) : Bytes
        Arrow::Vortex::Reader.validate_and_decode_segment(raw, spec, compression_specs)
      end

      # Fused equality fast path evaluating `col == target` directly over compressed
      # UTF-8 encodings in `[start_row, end_row)`, returning matching local row indices
      # or `nil` when the encoding does not support fused evaluation.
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

      # Fused substring-contains fast path evaluating `LIKE '%needle%'` directly over
      # UTF-8 encodings in `[start_row, end_row)`, returning `{matching_rows, matched_array, next_local}`
      # or `nil` when unsupported.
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

      # Decodes only the selected `row_indices` / `sel` for column `col_idx` within
      # `[start_row, end_row)`, used during two-phase late materialization.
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

      # Decodes a single layout subtree `node` of logical `dtype` over `[start_row, end_row)`.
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

      # Builds an `Arrow::Schema` matching the actual decoded `cols` (e.g., when
      # dictionary-encoded columns are preserved instead of expanded).
      def schema_for_columns(
        base_schema : Arrow::Schema,
        cols : Array(Arrow::ColumnArray),
      ) : Arrow::Schema
        Arrow::Vortex::Reader.schema_for_columns(base_schema, cols)
      end
    end

    # Vortex `TableProvider` with column projection pushdown, zone-map statistics
    # predicate pruning, limit pushdown, and random-access helpers (`#read_slice`, `#take_rows`).
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_vortex("events", "file:///data/events.vortex")
    # batches = session.collect(session.sql("SELECT service, COUNT(*) FROM events GROUP BY service"))
    # batches.each(&.release)
    # ```
    class VortexTable
      include TableProvider

      # Backing `IOStore::ObjectStore` storing the `.vortex` file.
      getter store : IOStore::ObjectStore
      # Relative path of the `.vortex` file on `#store`.
      getter path : String
      # Parsed Vortex `FileMetadata` read at initialization.
      getter metadata : FileMetadata
      # Arrow schema of the `.vortex` file.
      getter schema : Arrow::Schema
      # Optional `Arrow::MemoryPool` used for zone-map loading during scan planning.
      getter memory_pool : Arrow::MemoryPool?
      # Returns `true` when dictionary-encoded columns are kept as Arrow dictionary
      # arrays instead of expanding to flat arrays.
      getter? preserve_dictionary : Bool

      # Opens a `.vortex` file at `path` on `store` and parses its footer metadata.
      #
      # ```
      # table = QueryFlow::Vortex::VortexTable.new(store, "events.vortex")
      # ```
      def initialize(
        @store : IOStore::ObjectStore,
        @path : String,
        @memory_pool : Arrow::MemoryPool? = nil,
        @preserve_dictionary : Bool = false,
      )
        @metadata = Arrow::Vortex::Reader.read_metadata(@store, @path)
        @schema = @metadata.schema
      end

      # Returns `Boundedness::Bounded`, as a `.vortex` file contains a finite number of rows.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns table statistics populated with the exact row count from `#metadata`.
      def statistics : TableStatistics?
        TableStatistics.new(row_count: @metadata.num_rows)
      end

      # Reports `FilterPushdown::Inexact` for predicates usable in zone-map pruning
      # or late materialization, and `FilterPushdown::Unsupported` otherwise.
      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |f|
          if prunable_expr?(f)
            FilterPushdown::Inexact
          else
            FilterPushdown::Unsupported
          end
        end
      end

      # Builds a `VortexScanExec` physical plan with optional `projection`, pushed
      # `filters`, and `fetch` row limit.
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
      #
      # ```
      # batch = table.read_slice(1000_i64, 50_i64, projection: [0, 2])
      # batch.release
      # ```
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
      #
      # ```
      # batch = table.take_rows([5_i64, 42_i64, 999_i64])
      # batch.release
      # ```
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

      # Returns `true` if `expr` is eligible for Vortex zone-map pruning or late materialization.
      private def prunable_expr?(expr : LogicalExpr) : Bool
        return true if IOFormat::PredicateTranslator.prunable_filter?(expr)
        case expr
        when NotExpr
          prunable_expr?(expr.expr)
        when LikeExpr
          expr.expr.is_a?(ColumnExpr) && expr.pattern.is_a?(LiteralExpr)
        when BinaryExpr
          return prunable_expr?(expr.left) || prunable_expr?(expr.right) if expr.op.and?
          return prunable_expr?(expr.left) && prunable_expr?(expr.right) if expr.op.or?
          false
        else
          false
        end
      end
    end

    # Physical scan operator for `.vortex` files with zone-map chunk pruning,
    # two-phase late materialization, parallel range sharding, and column
    # projection pushdown.
    #
    # ```
    # exec = QueryFlow::Vortex::VortexScanExec.new(store, "events.vortex", meta, meta.schema, projection: [0, 1])
    # stream = exec.execute(0, context)
    # ```
    class VortexScanExec < ExecutionPlan
      # Backing `IOStore::ObjectStore` storing the `.vortex` file.
      getter store : IOStore::ObjectStore
      # Relative path of the `.vortex` file on `#store`.
      getter path : String
      # Parsed Vortex `FileMetadata` for the file being scanned.
      getter metadata : FileMetadata
      # Full unprojected Arrow schema of the `.vortex` file.
      getter full_schema : Arrow::Schema
      # Output Arrow schema produced by this scan after `#projection`.
      getter schema : Arrow::Schema
      # Optional projected column indices read from the file.
      getter projection : Array(Int32)?
      # Logical filter expressions used for zone-map pruning and late materialization.
      getter filters : Array(LogicalExpr)
      # Optional hard maximum number of rows emitted by this scan.
      getter fetch : Int64?
      # Optional advisory row-limit hint used to bound late-materialization windows.
      getter soft_limit_hint : Int64?
      # Number of file chunks skipped by zone-map statistics pruning.
      getter pruned_chunks : Int32
      # Number of parallel output partitions scheduled by this scan.
      getter partitions : Int32
      # Returns `true` when dictionary-encoded columns are preserved in output batches.
      getter? preserve_dictionary : Bool

      @active_chunk_indices : Array(Int32)
      @scan_ranges : Array({Int64, Int64})?
      @shared_scan_ctx : Arrow::Vortex::Reader::ScanIOContext? = nil

      # Creates a `VortexScanExec` scanning `path` on `store`, performing zone-map
      # chunk pruning for `filters` unless `active_chunk_indices` are precomputed.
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

      # Returns `Boundedness::Bounded`, as a `.vortex` file is finite.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns `Partitioning::Unknown` with `#partitions` output partitions.
      def output_partitioning : Partitioning
        Partitioning::Unknown.new(@partitions)
      end

      # Returns a copy of this scan configured with an advisory `limit` hint for
      # late-materialization batch sizing.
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

      # Returns a copy of this scan with dictionary preservation toggled to `enabled`.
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

      # Re-shards the scan into up to `target_partitions` balanced row-range
      # partitions when beneficial for parallel decoding.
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

      # Returns the effective row ranges to scan (either explicit `@scan_ranges` or surviving chunk ranges).
      private def effective_scan_ranges : Array({Int64, Int64})
        if sr = @scan_ranges
          sr
        else
          cr = @metadata.chunk_ranges
          Array({Int64, Int64}).new(@active_chunk_indices.size) { |i| cr[@active_chunk_indices[i]] }
        end
      end

      # Subdivides coarse row ranges into balanced sub-ranges targeting `target_partitions` parallel workers.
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

      # Assigns a row-count-balanced contiguous subset of `all_ranges` to `partition` out of `nparts`.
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

      # Returns an empty array because `VortexScanExec` is a leaf scan operator.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Returns the estimated number of rows scanned across surviving ranges,
      # capped by `#fetch` when set.
      def estimated_row_count : Int64?
        total = effective_scan_ranges.sum { |(rs, re)| re - rs }
        if f = @fetch
          Math.min(total, f)
        else
          total
        end
      end

      # Executes `partition` (in `0...#partitions`) and returns a pull-based
      # `RecordBatchStream` decoding that partition's row ranges.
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
        # Output Arrow schema emitted by this stream.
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
        @match_rows_scratch = [] of UInt32
        @match_rows_cap = 0
        @chunk_match_rows_scratch = [] of UInt32

        # Creates a pull-based Vortex scan stream over `ranges` and `col_indices`, initializing late materialization if eligible.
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

        # Compiles pushed-down filter conjuncts for two-phase late materialization and fused UTF-8 fast paths.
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

        # Pulls the next `Arrow::RecordBatch`, `Watermark::MAX`, `EndOfStream`, or `StreamError` from the Vortex file.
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

        # Evaluates late-materialized predicates on filter columns first and decodes remaining projected columns only for matching rows.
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
              all_match = false
              matched_count = 0
              limit_cap = rc
              if (f = @fetch) && @late_all_filters_compiled
                rem = (f - @emitted).to_i32
                if rem <= 0
                  mask_arr.release
                  return nil
                end
                limit_cap = rem if rem < limit_cap
              end
              if h = hint
                hcap = h.to_i32
                limit_cap = hcap if hcap < limit_cap
              end

              match_rows = @match_rows_scratch
              match_rows.clear
              begin
                if mask_arr.is_a?(Arrow::ConstantArray)
                  inner = mask_arr.value
                  if !inner.null?(0) && inner.as(Arrow::BooleanArray).raw_value(0)
                    matched_count = rc
                    if cur == s && win_end == e && rc <= limit_cap
                      all_match = true
                    else
                      need = Math.min(rc, limit_cap)
                      if @match_rows_cap < need
                        match_rows = Array(UInt32).new(need)
                        @match_rows_scratch = match_rows
                        @match_rows_cap = need
                      end
                      need.times { |r| match_rows << r.to_u32 }
                    end
                  end
                else
                  ba = mask_arr.as(Arrow::BooleanArray)
                  matched_count = ba.true_count
                  if matched_count == rc && cur == s && win_end == e && rc <= limit_cap
                    all_match = true
                  elsif matched_count > 0
                    need = Math.min(matched_count, limit_cap)
                    if @match_rows_cap < need
                      match_rows = Array(UInt32).new(need)
                      @match_rows_scratch = match_rows
                      @match_rows_cap = need
                    end
                    if ba.null_count == 0
                      r = 0
                      while r < rc && match_rows.size < need
                        match_rows << r.to_u32 if ba.raw_value(r)
                        r += 1
                      end
                    else
                      r = 0
                      while r < rc && match_rows.size < need
                        match_rows << r.to_u32 if !ba.null?(r) && ba.raw_value(r)
                        r += 1
                      end
                    end
                  end
                end
              ensure
                mask_arr.release
              end

              if matched_count == 0
                if hint
                  @chunk_pos += 1
                  @chunk_cursor = -1_i64
                end
                next
              end

              if all_match
                if hint
                  @chunk_pos += 1
                  @chunk_cursor = -1_i64
                end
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

              if h = hint
                cap = h.to_i32
                if matched_count > cap && match_rows.size == cap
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

              sel = Arrow::SelectionVector.from_indices(match_rows, pool: @pool)
              chunk_offset = (cur - s).to_u32
              chunk_match_rows = if chunk_offset == 0_u32
                                   match_rows
                                 else
                                   @chunk_match_rows_scratch.clear
                                   match_rows.each { |r| @chunk_match_rows_scratch << (r + chunk_offset) }
                                   @chunk_match_rows_scratch
                                 end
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

        # Idempotently closes the stream and releases cached dictionaries and I/O handles.
        def close : Nil
          return if @closed
          @closed = true
          release_resources
        end

        # Releases resources and emits `Watermark::MAX` once before transitioning to `EndOfStream`.
        private def finish_stream : StreamMessage
          release_resources
          unless @watermark_sent
            @watermark_sent = true
            return Watermark::MAX
          end
          @closed = true
          EndOfStream.new
        end

        # Releases cached dictionary arrays, owned I/O handles, and shared scan context leases.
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

      # Writes a human-readable summary of this Vortex scan operator to `io` at `indent`.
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

  # Reopens `Session` to expose Vortex registration and export helpers.
  class Session
    # Registers a `.vortex` file (`vortex.dev`) as a queryable SQL table with
    # projection pushdown, zone-map predicate pruning, and limit pushdown.
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_vortex("events", "file:///data/events.vortex")
    # ```
    def register_vortex(name : String, uri : String, preserve_dictionary : Bool = false) : Vortex::VortexTable
      store, path = @object_stores.resolve(uri)
      tbl = Vortex::VortexTable.new(store, path, memory_pool: memory_pool, preserve_dictionary: preserve_dictionary)
      register_table(name, tbl)
      tbl
    end

    # Streams the results of `plan` into a `.vortex` file at `uri`, returning
    # the total number of rows written.
    #
    # ```
    # rows = session.write_vortex(session.sql("SELECT * FROM events"), "file:///data/out.vortex")
    # ```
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
