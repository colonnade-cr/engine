require "arrow-parquet"
require "./object_store_compat"
require "./predicate_translator"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module Querious
  module IOFormat
    # Apache Parquet integration for Querious.
    #
    # Re-exports `Arrow::Parquet` format types, readers, writers, codecs, and
    # Bloom filter utilities alongside `RowGroupPruner`, `ParquetTable`, and
    # `ParquetScanExec` for high-performance columnar queries.
    #
    # ```
    # session = Querious::Session.new
    # session.register_parquet("sales", "file:///data/sales.parquet")
    # batches = session.collect(session.sql("SELECT region, SUM(amount) FROM sales GROUP BY region"))
    # batches.each(&.release)
    # ```
    module Parquet
      # 4-byte magic header and footer (`"PAR1"`) identifying an Apache Parquet file.
      MAGIC = Arrow::Parquet::MAGIC

      # Alias for `Arrow::Parquet::Compression`, specifying Parquet page compression codecs.
      alias Compression = Arrow::Parquet::Compression

      # Alias for `Arrow::Parquet::PhysicalType`, representing low-level Parquet physical storage types.
      alias PhysicalType = Arrow::Parquet::PhysicalType

      # Alias for `Arrow::Parquet::ConvertedType`, representing legacy Parquet logical annotations.
      alias ConvertedType = Arrow::Parquet::ConvertedType

      # Alias for `Arrow::Parquet::Encoding`, specifying Parquet data and level encodings.
      alias Encoding = Arrow::Parquet::Encoding

      # Alias for `Arrow::Parquet::PageType`, distinguishing data, dictionary, and index pages.
      alias PageType = Arrow::Parquet::PageType

      # Alias for `Arrow::Parquet::Repetition`, specifying required, optional, or repeated schema fields.
      alias Repetition = Arrow::Parquet::Repetition

      # Alias for `Arrow::Parquet::Thrift`, encoding and decoding Parquet Thrift compact metadata.
      alias Thrift = Arrow::Parquet::Thrift

      # Compatibility alias for `Arrow::Parquet::Thrift`.
      alias ThriftCompact = Arrow::Parquet::Thrift

      # Alias for `Arrow::Parquet::SchemaElement`, representing a node in the Parquet schema tree.
      alias SchemaElement = Arrow::Parquet::SchemaElement

      # Alias for `Arrow::Parquet::ColumnStatistics`, storing min/max, null count, and distinct count stats.
      alias ColumnStatistics = Arrow::Parquet::ColumnStatistics

      # Alias for `Arrow::Parquet::ColumnChunkMeta`, describing offsets, encodings, and stats of a column chunk.
      alias ColumnChunkMeta = Arrow::Parquet::ColumnChunkMeta

      # Alias for `Arrow::Parquet::RowGroupMeta`, describing column chunks and row count of a row group.
      alias RowGroupMeta = Arrow::Parquet::RowGroupMeta

      # Alias for `Arrow::Parquet::FileMetaData`, representing the parsed Parquet file footer metadata.
      alias FileMetaData = Arrow::Parquet::FileMetaData

      # Alias for `Arrow::Parquet::PageHeader`, describing the header of an individual Parquet page.
      alias PageHeader = Arrow::Parquet::PageHeader

      # Alias for `Arrow::Parquet::BloomFilterHeader`, describing a column chunk's Bloom filter header.
      alias BloomFilterHeader = Arrow::Parquet::BloomFilterHeader

      # Alias for `Arrow::Parquet::BloomFilterCache`, caching deserialized Split-Block Bloom Filters per column chunk.
      alias BloomFilterCache = Arrow::Parquet::BloomFilterCache

      # Alias for `Arrow::Parquet::SplitBlockBloomFilter`, evaluating point-lookup membership tests.
      alias SplitBlockBloomFilter = Arrow::Parquet::SplitBlockBloomFilter

      # Alias for `Arrow::Parquet::WriterOptions`, configuring compression, row-group sizing, and Bloom filters.
      alias WriterOptions = Arrow::Parquet::WriterOptions

      # Alias for `Arrow::Parquet::Writer`, encoding `Arrow::RecordBatch` streams to Parquet format.
      alias Writer = Arrow::Parquet::Writer

      # Alias for `Arrow::Parquet::Reader`, reading Parquet metadata, column chunks, and Bloom filters.
      alias Reader = Arrow::Parquet::Reader

      # Compatibility alias for `Arrow::Parquet::Writer`.
      alias ParquetWriter = Arrow::Parquet::Writer

      # Compatibility alias for `Arrow::Parquet::Reader`.
      alias ParquetReader = Arrow::Parquet::Reader

      # Alias for `Arrow::Parquet::SnappyCodec`, compressing and decompressing Snappy-encoded Parquet pages.
      alias SnappyCodec = Arrow::Parquet::SnappyCodec

      # Alias for `Arrow::Parquet::ZstdCodec`, compressing and decompressing Zstandard-encoded Parquet pages.
      alias ZstdCodec = Arrow::Parquet::ZstdCodec

      # Bridges `Querious::LogicalExpr` predicates to unified `Arrow::Predicate`s
      # (`Arrow::Parquet::RowGroupPredicate`) and delegates min/max + Split-Block
      # Bloom Filter pruning to `Arrow::Parquet::RowGroupPruner`.
      #
      # ```
      # preds = Querious::IOFormat::Parquet::RowGroupPruner.to_predicates(filters, schema)
      # pruned = Querious::IOFormat::Parquet::RowGroupPruner.can_prune?(row_group, schema, filters)
      # ```
      module RowGroupPruner
        extend self

        # Translates `filters` against `schema` into an array of `Arrow::Parquet::RowGroupPredicate`s.
        def to_predicates(
          filters : Enumerable(LogicalExpr),
          schema : Arrow::Schema,
        ) : Array(Arrow::Parquet::RowGroupPredicate)
          PredicateTranslator.to_predicates(filters, schema)
        end

        # Returns `true` if row group `rg`'s column min/max and null statistics
        # prove that no row in `rg` can satisfy `filters` under `schema`.
        def can_prune?(
          rg : Arrow::Parquet::RowGroupMeta,
          schema : Arrow::Schema,
          filters : Array(LogicalExpr),
        ) : Bool
          preds = to_predicates(filters, schema)
          return false if preds.empty?
          Arrow::Parquet::RowGroupPruner.can_prune?(rg, schema, preds)
        end

        # Evaluates both min/max statistics pruning and lazy Split-Block Bloom Filter
        # pruning on `rg`, invoking `bloom_loader` with a column index only when needed.
        #
        # Returns `{pruned, via_bloom}` where `via_bloom` is `true` if a Bloom filter
        # eliminated the row group.
        def prune_row_group(
          rg : Arrow::Parquet::RowGroupMeta,
          schema : Arrow::Schema,
          filters : Array(LogicalExpr),
          &bloom_loader : Int32 -> Arrow::Parquet::SplitBlockBloomFilter?
        ) : {Bool, Bool}
          return {false, false} if filters.empty?
          preds = to_predicates(filters, schema)
          return {false, false} if preds.empty?
          Arrow::Parquet::RowGroupPruner.prune_row_group(rg, schema, preds, &bloom_loader)
        end
      end

      # Parquet `TableProvider` with projection pushdown, limit pushdown,
      # row-group min/max statistics pruning, and Apache Parquet Split-Block Bloom Filter pruning.
      #
      # ```
      # session = Querious::Session.new
      # session.register_parquet("sales", "file:///data/sales.parquet")
      # batches = session.collect(session.sql("SELECT region, SUM(amount) FROM sales GROUP BY region"))
      # batches.each(&.release)
      # ```
      class ParquetTable
        include TableProvider

        # Returns the backing object store.
        getter store : IOStore::ObjectStore

        # Returns the Parquet file path within `#store`.
        getter path : String

        # Returns the parsed Parquet `FileMetaData` footer.
        getter metadata : Arrow::Parquet::FileMetaData

        # Returns the `Arrow::Schema` derived from `#metadata`.
        getter schema : Arrow::Schema

        # Returns the shared `BloomFilterCache` reused across scans of this table.
        getter bloom_cache : Arrow::Parquet::BloomFilterCache

        # Creates a `ParquetTable` for `path` in `store`, optionally reusing
        # pre-parsed `metadata` and a custom `bloom_cache`.
        def initialize(
          @store : IOStore::ObjectStore,
          @path : String,
          metadata : Arrow::Parquet::FileMetaData? = nil,
          @bloom_cache : Arrow::Parquet::BloomFilterCache = Arrow::Parquet::BloomFilterCache.new,
        )
          @metadata = metadata || Arrow::Parquet::Reader.read_metadata(@store, @path)
          @schema = @metadata.to_arrow_schema
        end

        # Returns `Boundedness::Bounded`.
        def boundedness : Boundedness
          Boundedness::Bounded
        end

        # Returns table-level row count statistics from the Parquet footer.
        def statistics : TableStatistics?
          TableStatistics.new(row_count: @metadata.num_rows)
        end

        # Classifies each expression in `filters` as `FilterPushdown::Inexact` when
        # eligible for row-group statistics or Bloom filter pruning, or `FilterPushdown::Unsupported` otherwise.
        def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
          filters.map do |f|
            if PredicateTranslator.prunable_filter?(f)
              FilterPushdown::Inexact
            else
              FilterPushdown::Unsupported
            end
          end
        end

        # Builds a `ParquetScanExec` physical plan applying `projection`, `filters`
        # pruning, and `fetch` limit pushdown.
        def scan(
          projection : Array(Int32)?,
          filters : Array(LogicalExpr),
          fetch : Int64?,
        ) : ExecutionPlan
          ParquetScanExec.new(@store, @path, @metadata, @schema, projection, filters, fetch, bloom_cache: @bloom_cache)
        end
      end

      # Physical scan operator for `ParquetTable` supporting parallel row-group
      # partitioning, projection pushdown, limit pushdown, min/max statistics
      # pruning, and Split-Block Bloom Filter pruning.
      #
      # ```
      # exec = Querious::IOFormat::Parquet::ParquetScanExec.new(
      #   store,
      #   "sales.parquet",
      #   table.metadata,
      #   table.schema,
      #   projection: [0, 1],
      #   partitions: 4,
      # )
      # ```
      class ParquetScanExec < ExecutionPlan
        # Returns the backing object store.
        getter store : IOStore::ObjectStore

        # Returns the Parquet file path within `#store`.
        getter path : String

        # Returns the parsed Parquet `FileMetaData` footer.
        getter metadata : Arrow::Parquet::FileMetaData

        # Returns the unprojected `Arrow::Schema` of the Parquet file.
        getter full_schema : Arrow::Schema

        # Returns the projected output `Arrow::Schema`.
        getter schema : Arrow::Schema

        # Returns the projected column indices, or `nil` when reading all columns.
        getter projection : Array(Int32)?

        # Returns the pushed-down filter expressions used for row-group pruning.
        getter filters : Array(LogicalExpr)

        # Returns the maximum number of rows to emit, or `nil` if unbounded.
        getter fetch : Int64?

        # Returns the total number of row groups eliminated by statistics or Bloom filters.
        getter pruned_row_groups : Int32

        # Returns the number of row groups eliminated specifically via Split-Block Bloom Filters.
        getter bloom_pruned_row_groups : Int32

        # Returns the number of parallel output partitions for this scan.
        getter partitions : Int32

        @active_row_groups : Array(Arrow::Parquet::RowGroupMeta)
        @bloom_cache : Arrow::Parquet::BloomFilterCache?

        # Creates a new `ParquetScanExec`, pruning row groups against `filters`
        # (and optional `bloom_cache`) unless precomputed `active_row_groups` are supplied.
        #
        # Raises `ArgumentError` if `partitions < 1`.
        def initialize(
          @store : IOStore::ObjectStore,
          @path : String,
          @metadata : Arrow::Parquet::FileMetaData,
          @full_schema : Arrow::Schema,
          @projection : Array(Int32)? = nil,
          @filters : Array(LogicalExpr) = [] of LogicalExpr,
          @fetch : Int64? = nil,
          @partitions : Int32 = 1,
          active_row_groups : Array(Arrow::Parquet::RowGroupMeta)? = nil,
          pruned_row_groups : Int32? = nil,
          bloom_pruned_row_groups : Int32? = nil,
          @bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
        )
          raise ArgumentError.new("ParquetScanExec partitions must be >= 1, got #{@partitions}") if @partitions < 1
          @schema = if proj = @projection
                      @full_schema.project(proj)
                    else
                      @full_schema
                    end
          if precomputed = active_row_groups
            @active_row_groups = precomputed
            @pruned_row_groups = pruned_row_groups || 0
            @bloom_pruned_row_groups = bloom_pruned_row_groups || 0
          else
            @active_row_groups = [] of Arrow::Parquet::RowGroupMeta
            pruned = 0
            bloom_pruned = 0
            cache = @bloom_cache
            @metadata.row_groups.each_with_index do |rg, rg_idx|
              is_pruned, via_bloom = RowGroupPruner.prune_row_group(rg, @full_schema, @filters) do |col_idx|
                col_meta = rg.columns[col_idx]
                if c = cache
                  c.fetch(@path, rg_idx, col_idx) do
                    Arrow::Parquet::Reader.read_bloom_filter(@store, @path, col_meta)
                  end
                else
                  Arrow::Parquet::Reader.read_bloom_filter(@store, @path, col_meta)
                end
              end
              if is_pruned
                pruned += 1
                bloom_pruned += 1 if via_bloom
              else
                @active_row_groups << rg
              end
            end
            @pruned_row_groups = pruned
            @bloom_pruned_row_groups = bloom_pruned
          end
        end

        # Returns `Boundedness::Bounded`.
        def boundedness : Boundedness
          Boundedness::Bounded
        end

        # Returns `Partitioning::Unknown` with `#partitions` parallel streams.
        def output_partitioning : Partitioning
          Partitioning::Unknown.new(@partitions)
        end

        # Scales this scan up to `target_partitions` (capped by active row-group count)
        # when multiple row groups remain and no `fetch` limit is set.
        def with_target_partitions(target_partitions : Int32) : ExecutionPlan
          if @partitions == 1 && @fetch.nil? && @active_row_groups.size > 1 && target_partitions > 1
            eff = Math.min(target_partitions, @active_row_groups.size)
            ParquetScanExec.new(
              @store,
              @path,
              @metadata,
              @full_schema,
              @projection,
              @filters,
              @fetch,
              partitions: eff,
              active_row_groups: @active_row_groups,
              pruned_row_groups: @pruned_row_groups,
              bloom_pruned_row_groups: @bloom_pruned_row_groups,
              bloom_cache: @bloom_cache,
            )
          else
            self
          end
        end

        # Estimates the output row count across active row groups, capped by `#fetch` if set.
        def estimated_row_count : Int64?
          total = @active_row_groups.sum(&.num_rows)
          if f = @fetch
            Math.min(total, f)
          else
            total
          end
        end

        # Returns an empty array because a scan operator is a leaf node.
        def children : Array(ExecutionPlan)
          [] of ExecutionPlan
        end

        # Executes the assigned row-group slice for `partition` using `context`,
        # reading only projected column chunks and accounting scanned bytes.
        def execute(partition : Int32, context : TaskContext) : RecordBatchStream
          if partition < 0 || partition >= @partitions
            raise ArgumentError.new("ParquetScanExec partition #{partition} out of range 0...#{@partitions}")
          end

          col_indices = @projection || (0...@full_schema.size).to_a
          pool = context.memory_pool
          store = @store
          path = @path
          rgs = if @partitions == 1
                  @active_row_groups
                else
                  total = @active_row_groups.size
                  base = total // @partitions
                  rem = total % @partitions
                  start = partition * base + Math.min(partition, rem)
                  len = base + (partition < rem ? 1 : 0)
                  len > 0 ? @active_row_groups[start, len] : [] of Arrow::Parquet::RowGroupMeta
                end
          full_schema = @full_schema
          out_schema = @schema
          fetch = @fetch

          ChannelBatchStream.spawn(out_schema, context) do |sender|
            emitted = 0_i64
            unless rgs.empty?
              scratch = Arrow::Parquet::Reader::Scratch.new
              begin
                store.open_read(path) do |io|
                  rgs.each do |rg|
                    break if sender.cancelled?
                    break if fetch && emitted >= fetch

                    cols = Array(Arrow::ColumnArray).new(col_indices.size)
                    begin
                      col_indices.each do |ci|
                        cols << Arrow::Parquet::Reader.read_column_chunk(io, rg.columns[ci], full_schema[ci], pool, scratch)
                      end
                      batch = Arrow::RecordBatch.new(out_schema, cols, rg.num_rows.to_i32, nil)
                    rescue ex
                      cols.each(&.release)
                      raise ex
                    end

                    if fetch
                      rem = (fetch - emitted).to_i32
                      if batch.row_count > rem
                        sliced = batch.slice(0, rem)
                        batch.release
                        batch = sliced
                      end
                    end

                    begin
                      context.record_scan_bytes!(ColumnarSpillCodec.estimate_batch_bytes(batch))
                    rescue ex
                      batch.release
                      raise ex
                    end

                    emitted += batch.row_count
                    break unless sender.send(batch)
                  end
                end
              ensure
                scratch.close
              end
            end
            sender.send(Watermark::MAX)
          end
        end

        # Writes a human-readable summary of this Parquet scan operator to `io`.
        def describe(io : IO, indent : Int32 = 0) : Nil
          parts = ["ParquetScanExec: #{@path.inspect} row_groups=#{@active_row_groups.size}/#{@metadata.row_groups.size}"]
          parts << "partitions=#{@partitions}" if @partitions > 1
          parts << "pruned=#{@pruned_row_groups}" if @pruned_row_groups > 0
          parts << "bloom_pruned=#{@bloom_pruned_row_groups}" if @bloom_pruned_row_groups > 0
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
  end

  class Session
    # Registers an Apache Parquet file at `uri` as a queryable SQL table with
    # projection pushdown, row-group statistics pruning, and Split-Block Bloom Filter pruning.
    #
    # ```
    # session = Querious::Session.new
    # tbl = session.register_parquet("sales", "file:///data/sales.parquet")
    # batches = session.collect(session.sql("SELECT * FROM sales LIMIT 10"))
    # batches.each(&.release)
    # ```
    def register_parquet(name : String, uri : String) : IOFormat::Parquet::ParquetTable
      store, path = @object_stores.resolve(uri)
      tbl = IOFormat::Parquet::ParquetTable.new(store, path)
      register_table(name, tbl)
      tbl
    end

    # Streams the results of `plan` into an Apache Parquet file at `uri`,
    # returning the total number of rows written.
    #
    # ```
    # session = Querious::Session.new
    # opts = Querious::IOFormat::Parquet::WriterOptions.new(
    #   compression: Querious::IOFormat::Parquet::Compression::Zstd,
    # )
    # rows = session.write_parquet(session.sql("SELECT 1 AS id"), "mem:///out.parquet", opts)
    # ```
    def write_parquet(
      plan : LogicalPlan | LogicalPlanBuilder,
      uri : String,
      options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
    ) : Int64
      store, path = @object_stores.resolve(uri)
      rows = 0_i64
      store.open_write(path) do |io|
        rows = Arrow::Parquet::Writer.write_stream(execute_stream(plan), io, memory_pool, options)
      end
      rows
    end
  end
end
