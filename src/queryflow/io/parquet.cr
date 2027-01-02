require "arrow-parquet"
require "./object_store_compat"
require "./predicate_translator"
require "./parquet_row_filter"
require "./parquet_row_groups"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module QueryFlow
  # Reopens `IOFormat` to add Apache Parquet integration.
  module IOFormat
    # Apache Parquet integration for QueryFlow.
    #
    # Re-exports `Arrow::Parquet` format types, readers, writers, codecs, and
    # Bloom filter utilities alongside `RowGroupPruner`, `ParquetTable`, and
    # `ParquetScanExec` for high-performance columnar queries.
    #
    # ```
    # session = QueryFlow::Session.new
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

      # Bridges `QueryFlow::LogicalExpr` predicates to unified `Arrow::Predicate`s
      # (`Arrow::Parquet::RowGroupPredicate`) and delegates min/max + Split-Block
      # Bloom Filter pruning to `Arrow::Parquet::RowGroupPruner`.
      #
      # ```
      # preds = QueryFlow::IOFormat::Parquet::RowGroupPruner.to_predicates(filters, schema)
      # pruned = QueryFlow::IOFormat::Parquet::RowGroupPruner.can_prune?(row_group, schema, filters)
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
      # session = QueryFlow::Session.new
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

        @statistics : TableStatistics?

        # Returns the row count and the ranges of numeric and date columns, taken
        # from the Parquet footer.
        def statistics : TableStatistics?
          @statistics ||= TableStatistics.new(row_count: @metadata.num_rows, column_statistics: column_statistics)
        end

        # Aggregates per-column numeric min/max ranges across all row groups in the Parquet footer.
        private def column_statistics : Hash(String, QueryFlow::ColumnStatistics)
          columns = {} of String => QueryFlow::ColumnStatistics
          @schema.fields.each_with_index do |field, idx|
            if range = numeric_range(idx)
              min, max = range
              columns[field.name] = QueryFlow::ColumnStatistics.new(
                ScalarValue.new(field.data_type, min),
                ScalarValue.new(field.data_type, max),
              )
            end
          end
          columns
        end

        # Computes the global `(min, max)` numeric range for column `idx` across all non-empty row groups, or `nil` if unavailable.
        private def numeric_range(idx : Int32) : {ScalarValue::RawValue, ScalarValue::RawValue}?
          low : Int32 | Int64 | UInt32 | UInt64 | Float32 | Float64 | Nil = nil
          high = low
          @metadata.row_groups.each do |rg|
            next if rg.num_rows == 0
            range = Arrow::Parquet::RowGroupPruner.column_range(rg, @schema, idx)
            return nil unless range
            min, max = range
            return nil unless min.is_a?(Int32 | Int64 | UInt32 | UInt64 | Float32 | Float64)
            return nil unless max.is_a?(Int32 | Int64 | UInt32 | UInt64 | Float32 | Float64)
            low = min if low.nil? || min < low
            high = max if high.nil? || max > high
          end
          low.nil? || high.nil? ? nil : {low, high}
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
          ParquetScanExec.new(@store, @path, @metadata, @schema, projection, filters, fetch, bloom_cache: @bloom_cache, table_statistics: statistics)
        end
      end

      # Physical scan operator for `ParquetTable` supporting parallel row-group
      # partitioning, projection pushdown, limit pushdown, min/max statistics
      # pruning, and Split-Block Bloom Filter pruning.
      #
      # ```
      # exec = QueryFlow::IOFormat::Parquet::ParquetScanExec.new(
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

        # Returns the predicate that emitted rows satisfy, compiled against `#schema`,
        # or `nil` if the scan emits every row of its row groups.
        getter row_filter : PhysicalExpr?

        # Returns the join key filters that the scan applies.
        getter runtime_filters : Array(Physical::RuntimeFilterTarget)

        @active_row_groups : Array(Arrow::Parquet::RowGroupMeta)
        @bloom_cache : Arrow::Parquet::BloomFilterCache?
        @table_statistics : TableStatistics?
        @queues = [] of RowGroupQueue
        @queues_mutex = Sync::Mutex.new

        # Creates a new `ParquetScanExec`, pruning row groups against `filters`
        # (and optional `bloom_cache`) unless precomputed `active_row_groups` are supplied.
        # `table_statistics` describe the whole file and help plan joins.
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
          @table_statistics : TableStatistics? = nil,
          @row_filter : PhysicalExpr? = nil,
          @runtime_filters : Array(Physical::RuntimeFilterTarget) = [] of Physical::RuntimeFilterTarget,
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
            copy(partitions: eff)
          else
            self
          end
        end

        # Returns a scan that evaluates `predicate` on the columns it reads and
        # decodes the others only for the rows that pass, unless a `#fetch` limit
        # is set or the columns `predicate` reads are unknown.
        def with_row_filter(predicate : PhysicalExpr) : ExecutionPlan?
          return nil if @fetch || !QueryFlow.collect_column_indices(predicate, Set(Int32).new)
          if current = @row_filter
            predicate = PhysicalBinary.new(current, BinaryOp::And, predicate, Arrow::DataType.boolean, current.nullable? || predicate.nullable?)
          end
          copy(row_filter: predicate)
        end

        # Returns a scan that skips row groups and rows not matching the join key
        # filter `target`, unless a `#fetch` limit is set.
        def with_runtime_filter(target : Physical::RuntimeFilterTarget) : ExecutionPlan?
          return nil if @fetch || !Physical::RuntimeFilter.supported?(@schema[target.column].data_type.kind)
          copy(runtime_filters: @runtime_filters + [target])
        end

        # Returns a copy of this scan preserving pruned row groups and metadata while overriding selected options.
        private def copy(
          partitions : Int32 = @partitions,
          row_filter : PhysicalExpr? = @row_filter,
          runtime_filters : Array(Physical::RuntimeFilterTarget) = @runtime_filters,
        ) : ParquetScanExec
          ParquetScanExec.new(
            @store,
            @path,
            @metadata,
            @full_schema,
            @projection,
            @filters,
            @fetch,
            partitions: partitions,
            active_row_groups: @active_row_groups,
            pruned_row_groups: @pruned_row_groups,
            bloom_pruned_row_groups: @bloom_pruned_row_groups,
            bloom_cache: @bloom_cache,
            table_statistics: @table_statistics,
            row_filter: row_filter,
            runtime_filters: runtime_filters,
          )
        end

        # Estimates the output row count across active row groups, capped by `#fetch` if set.
        def estimated_row_count : Int64?
          total = @active_row_groups.sum(&.num_rows)
          total = total // 2 if @row_filter
          @runtime_filters.each { |target| total = (total * target.selectivity).ceil.to_i64 }
          if f = @fetch
            Math.min(total, f)
          else
            total
          end
        end

        # Returns the number of rows in the active row groups, capped by `#fetch`,
        # and the column ranges of the whole file. The number is unknown if the scan
        # filters rows.
        def statistics : TableStatistics?
          columns = @table_statistics.try(&.column_statistics)
          columns ||= {} of String => QueryFlow::ColumnStatistics
          exact = @row_filter.nil? && @runtime_filters.empty?
          TableStatistics.new(row_count: exact ? estimated_row_count : nil, column_statistics: columns)
        end

        # Describes the table column behind output column `index`, before pruning.
        def column_domain(index : Int32) : ColumnDomain?
          stats = @table_statistics
          return nil unless stats
          ColumnDomain.from_statistics(@metadata.num_rows, stats.column(@schema[index].name))
        end

        # Returns an empty array because a scan operator is a leaf node.
        def children : Array(ExecutionPlan)
          [] of ExecutionPlan
        end

        # Scans the row groups of `partition` using `context`, reading only
        # projected column chunks and accounting scanned bytes. Partitions executed
        # with the same `context` share the work: one that finishes early takes over
        # row groups from the others.
        def execute(partition : Int32, context : TaskContext) : RecordBatchStream
          if partition < 0 || partition >= @partitions
            raise ArgumentError.new("ParquetScanExec partition #{partition} out of range 0...#{@partitions}")
          end

          col_indices = @projection || (0...@full_schema.size).to_a
          pool = context.memory_pool
          store = @store
          path = @path
          rgs = row_groups_for(partition, context)
          full_schema = @full_schema
          out_schema = @schema
          fetch = @fetch
          return execute_filtered(rgs, col_indices, context) if @row_filter || !@runtime_filters.empty?

          ChannelBatchStream.spawn(out_schema, context) do |sender|
            emitted = 0_i64
            unless rgs.empty?
              scratch = Arrow::Parquet::Reader::Scratch.acquire
              begin
                store.open_read(path) do |io|
                  while rg = rgs.next?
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

        # Returns the row groups for `partition`: a share of its own, and then those
        # that other partitions running in the same `context` have not got to.
        private def row_groups_for(partition : Int32, context : TaskContext) : RowGroupQueue::Reader
          return RowGroupQueue.new(@active_row_groups, 1, context).reader(0) if @partitions == 1
          @queues_mutex.synchronize do
            queue = @queues.find { |candidate| candidate.context.same?(context) && !candidate.claimed?(partition) }
            @queues << (queue = RowGroupQueue.new(@active_row_groups, @partitions, context)) unless queue
            reader = queue.reader(partition)
            @queues.delete(queue) if queue.fully_claimed?
            reader
          end
        end

        # Executes a scan with pushed-down row filters and/or join runtime filters using `FilteredRowGroupReader`.
        private def execute_filtered(
          row_groups : RowGroupQueue::Reader,
          col_indices : Array(Int32),
          context : TaskContext,
        ) : RecordBatchStream
          ChannelBatchStream.spawn(@schema, context) do |sender|
            reader = FilteredRowGroupReader.new(@full_schema, @schema, col_indices, @row_filter, context.memory_pool)
            matching = row_groups.empty? || reader.add_runtime_filters(@runtime_filters, context, sender.cancellation)
            unless row_groups.empty? || !matching
              begin
                @store.open_read(@path) do |io|
                  while rg = row_groups.next?
                    break if sender.cancelled?
                    batch = reader.read(io, rg) { |bytes| context.record_scan_bytes!(bytes) }
                    break if batch && !sender.send(batch)
                  end
                end
              ensure
                reader.close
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
          if predicate = @row_filter
            parts << "filter=#{predicate}"
          end
          unless @runtime_filters.empty?
            parts << "runtime_filters=[#{@runtime_filters.map { |target| @schema[target.column].name }.join(", ")}]"
          end
          write_line(io, indent, parts.join(' '))
        end
      end
    end
  end

  # Reopens `Session` to expose Apache Parquet registration and export helpers.
  class Session
    # Registers an Apache Parquet file at `uri` as a queryable SQL table with
    # projection pushdown, row-group statistics pruning, and Split-Block Bloom Filter pruning.
    #
    # ```
    # session = QueryFlow::Session.new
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
    # session = QueryFlow::Session.new
    # opts = QueryFlow::IOFormat::Parquet::WriterOptions.new(
    #   compression: QueryFlow::IOFormat::Parquet::Compression::Zstd,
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
