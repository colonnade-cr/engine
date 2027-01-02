require "arrow-orc"
require "./object_store_compat"
require "./predicate_translator"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module QueryFlow
  # Apache ORC v0.12 integration for QueryFlow.
  #
  # Re-exports `Arrow::ORC` reader, writer, compression, and metadata types
  # alongside `OrcPruner`, `OrcTableProvider`, and `OrcScanExec` for querying
  # and writing ORC files with stripe and row-group statistics pruning.
  #
  # ```
  # session = QueryFlow::Session.new
  # session.register_orc("orders", "file:///data/orders.orc")
  # batches = session.collect(session.sql("SELECT region, SUM(total) FROM orders GROUP BY region"))
  # batches.each(&.release)
  # ```
  module Orc
    # Alias for `Arrow::ORC::CompressionKind`, specifying ORC stream compression (e.g., none, zlib, snappy, lz4, zstd).
    alias CompressionKind = Arrow::ORC::CompressionKind

    # Alias for `Arrow::ORC::WriterOptions`, configuring ORC stripe size, compression, and row index stride.
    alias WriterOptions = Arrow::ORC::WriterOptions

    # Alias for `Arrow::ORC::OrcWriter`, encoding `Arrow::RecordBatch`es into an Apache ORC file.
    alias OrcWriter = Arrow::ORC::OrcWriter

    # Alias for `Arrow::ORC::OrcReader`, reading ORC file metadata and decoding stripes into `Arrow::RecordBatch`es.
    alias OrcReader = Arrow::ORC::OrcReader

    # Alias for `Arrow::ORC::OrcFileMeta`, holding parsed ORC postscript, footer, schema, and stripe statistics.
    alias OrcFileMeta = Arrow::ORC::OrcFileMeta

    # Alias for `Arrow::ORC::ReadMetrics`, tracking stripes pruned, bytes read, and row groups skipped during scans.
    alias ReadMetrics = Arrow::ORC::ReadMetrics

    # Alias for `Arrow::ORC::ColumnStatistics`, storing per-column min/max, count, and null statistics in ORC metadata.
    alias ColumnStatistics = Arrow::ORC::ColumnStatistics

    # Bridges `QueryFlow::LogicalExpr` filters to unified `Arrow::Predicate`s
    # (`Arrow::ORC::ColumnPredicate`) and delegates stripe & row-group pruning
    # to `Arrow::ORC::StatisticsPruner`.
    #
    # ```
    # filter = QueryFlow::BinaryExpr.new(
    #   QueryFlow::ColumnExpr.new("amount"),
    #   QueryFlow::BinaryOp::Gt,
    #   QueryFlow::LiteralExpr.new(QueryFlow::ScalarValue.int64(100_i64)),
    # )
    # QueryFlow::Orc::OrcPruner.prunable_filter?(filter) # => true
    # ```
    module OrcPruner
      extend self

      # Returns `true` if `expr` can be translated into a prunable ORC column predicate.
      def prunable_filter?(expr : LogicalExpr) : Bool
        IOFormat::PredicateTranslator.prunable_filter?(expr)
      end

      # Translates `filters` against `schema` into an array of `Arrow::ORC::ColumnPredicate`s.
      def to_predicates(
        filters : Enumerable(LogicalExpr),
        schema : Arrow::Schema,
      ) : Array(Arrow::ORC::ColumnPredicate)
        IOFormat::PredicateTranslator.to_predicates(filters, schema)
      end

      # Returns `true` if stripe `col_stats` prove that no row in the stripe can
      # satisfy all `filters` under `schema`.
      def can_prune_stripe?(
        col_stats : Array(Arrow::ORC::ColumnStatistics),
        schema : Arrow::Schema,
        filters : Array(LogicalExpr),
      ) : Bool
        preds = to_predicates(filters, schema)
        return false if preds.empty?
        Arrow::ORC::StatisticsPruner.can_prune_stripe?(col_stats, schema, preds)
      end
    end

    # Backwards-compatible alias for `OrcPruner`.
    alias StatisticsPruner = OrcPruner

    # `QueryFlow::TableProvider` reading an Apache ORC v0.12 file from any
    # `ObjectStore` with column projection pushdown, limit pushdown, and
    # stripe + row-group min/max/hasNull statistics pruning.
    #
    # ```
    # store = ObjectStore::LocalObjectStore.new("/data")
    # table = QueryFlow::Orc::OrcTableProvider.new(store, "orders.orc")
    # table.schema # => Arrow::Schema
    # table.statistics.try(&.row_count)
    # ```
    class OrcTableProvider
      include TableProvider

      # Returns the backing object store.
      getter store : ::ObjectStore

      # Returns the ORC file path within `#store`.
      getter path : String

      # Returns the parsed ORC file metadata (postscript, footer, stripe stats, and schema).
      getter file_meta : Arrow::ORC::OrcFileMeta

      # Returns the `Arrow::Schema` derived from `#file_meta`.
      getter schema : Arrow::Schema

      # Creates an `OrcTableProvider` for `path` in `store`, optionally reusing
      # pre-parsed `file_meta`.
      def initialize(@store : ::ObjectStore, @path : String, file_meta : Arrow::ORC::OrcFileMeta? = nil)
        @file_meta = file_meta || Arrow::ORC::OrcReader.read_file_meta(@store, @path)
        @schema = @file_meta.schema
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns table-level row count statistics from the ORC file footer.
      def statistics : TableStatistics?
        TableStatistics.new(row_count: @file_meta.num_rows)
      end

      # Classifies each expression in `filters` as `FilterPushdown::Inexact` when
      # eligible for stripe/row-group pruning, or `FilterPushdown::Unsupported` otherwise.
      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |f|
          if OrcPruner.prunable_filter?(f)
            FilterPushdown::Inexact
          else
            FilterPushdown::Unsupported
          end
        end
      end

      # Builds an `OrcScanExec` physical plan applying `projection`, `filters`
      # pruning, and `fetch` limit pushdown.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        OrcScanExec.new(@store, @path, @file_meta, @schema, projection, filters, fetch)
      end
    end

    # Physical scan operator for `OrcTableProvider` supporting parallel stripe
    # partitioning, projection pushdown, limit pushdown, and stripe/row-group
    # statistics pruning.
    #
    # ```
    # exec = QueryFlow::Orc::OrcScanExec.new(
    #   store,
    #   "orders.orc",
    #   table.file_meta,
    #   table.schema,
    #   projection: [0, 1],
    #   partitions: 4,
    # )
    # ```
    class OrcScanExec < ExecutionPlan
      # Returns the backing object store.
      getter store : ::ObjectStore

      # Returns the ORC file path within `#store`.
      getter path : String

      # Returns the parsed ORC file metadata.
      getter file_meta : Arrow::ORC::OrcFileMeta

      # Returns the unprojected `Arrow::Schema` of the ORC file.
      getter full_schema : Arrow::Schema

      # Returns the projected output `Arrow::Schema`.
      getter schema : Arrow::Schema

      # Returns the projected column indices, or `nil` when reading all columns.
      getter projection : Array(Int32)?

      # Returns the pushed-down filter expressions evaluated for stripe and row-group pruning.
      getter filters : Array(LogicalExpr)

      # Returns the maximum number of rows to emit, or `nil` if unbounded.
      getter fetch : Int64?

      # Returns the 0-based indices of ORC stripes remaining after statistics pruning.
      getter active_stripe_indices : Array(Int32)

      # Returns the number of stripes eliminated by statistics pruning.
      getter pruned_stripes : Int32

      # Returns the number of parallel output partitions for this scan.
      getter partitions : Int32

      # Returns the cumulative `Arrow::ORC::ReadMetrics` collected for this scan.
      getter metrics : Arrow::ORC::ReadMetrics

      @predicates : Array(Arrow::ORC::ColumnPredicate)

      # Creates a new `OrcScanExec`, pruning stripes upfront against `filters`
      # unless precomputed `active_stripe_indices` are provided.
      #
      # Raises `ArgumentError` if `partitions < 1`.
      def initialize(
        @store : ::ObjectStore,
        @path : String,
        @file_meta : Arrow::ORC::OrcFileMeta,
        @full_schema : Arrow::Schema,
        @projection : Array(Int32)? = nil,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
        @partitions : Int32 = 1,
        active_stripe_indices : Array(Int32)? = nil,
        pruned_stripes : Int32? = nil,
      )
        raise ArgumentError.new("OrcScanExec partitions must be >= 1, got #{@partitions}") if @partitions < 1
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
        @metrics = Arrow::ORC::ReadMetrics.new
        @predicates = OrcPruner.to_predicates(@filters, @full_schema)

        if precomputed = active_stripe_indices
          @active_stripe_indices = precomputed
          @pruned_stripes = pruned_stripes || 0
        else
          @active_stripe_indices = [] of Int32
          pruned = 0
          fm = @file_meta.metadata
          always_false = @predicates.any?(&.kind.always_false?)
          @file_meta.footer.stripes.each_index do |si|
            if always_false ||
               (!@predicates.empty? && fm && (ss = fm.stripe_stats[si]?) &&
               Arrow::ORC::StatisticsPruner.can_prune_stripe?(ss.col_stats, @full_schema, @predicates))
              pruned += 1
            else
              @active_stripe_indices << si
            end
          end
          @pruned_stripes = pruned
        end
        @metrics.record_stripes_pruned(@pruned_stripes) if @pruned_stripes > 0
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns `Partitioning::Unknown` with `#partitions` parallel streams.
      def output_partitioning : Partitioning
        Partitioning::Unknown.new(@partitions)
      end

      # Scales this scan up to `target_partitions` (capped by active stripe count)
      # when multiple stripes remain and no `fetch` limit is set.
      def with_target_partitions(target_partitions : Int32) : ExecutionPlan
        if @partitions == 1 && @fetch.nil? && @active_stripe_indices.size > 1 && target_partitions > 1
          eff = Math.min(target_partitions, @active_stripe_indices.size)
          OrcScanExec.new(
            @store,
            @path,
            @file_meta,
            @full_schema,
            @projection,
            @filters,
            @fetch,
            partitions: eff,
            active_stripe_indices: @active_stripe_indices,
            pruned_stripes: @pruned_stripes,
          )
        else
          self
        end
      end

      # Estimates the output row count across active stripes, capped by `#fetch` if set.
      def estimated_row_count : Int64?
        total = @active_stripe_indices.sum { |si| @file_meta.footer.stripes[si].number_of_rows.to_i64 }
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

      # Executes the assigned stripe slice for `partition` using `context`,
      # streaming `Arrow::RecordBatch`es with row-group pruning and byte accounting.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if partition < 0 || partition >= @partitions
          raise ArgumentError.new("OrcScanExec partition #{partition} out of range 0...#{@partitions}")
        end

        part_stripes = if @partitions == 1
                         @active_stripe_indices
                       else
                         total = @active_stripe_indices.size
                         base = total // @partitions
                         rem = total % @partitions
                         start = partition * base + Math.min(partition, rem)
                         len = base + (partition < rem ? 1 : 0)
                         len > 0 ? @active_stripe_indices[start, len] : [] of Int32
                       end

        store = @store
        path = @path
        file_meta = @file_meta
        projection = @projection
        predicates = @predicates
        fetch = @fetch
        out_schema = @schema
        pool = context.memory_pool
        metrics = @metrics

        ChannelBatchStream.spawn(out_schema, context) do |sender|
          emitted = 0_i64
          unless part_stripes.empty?
            io = ObjectStore::RangeReadIO.new(store, path, size: file_meta.file_size)
            begin
              part_stripes.each do |si|
                break if sender.cancelled?
                break if fetch && emitted >= fetch

                batch = Arrow::ORC::OrcReader.read_stripe(io, file_meta, si, projection, predicates, pool, metrics)
                next unless batch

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

                emitted += batch.row_count.to_i64
                break unless sender.send(batch)
              end
            ensure
              io.close
            end
          end
          sender.send(Watermark::MAX)
        end
      end

      # Writes a human-readable summary of this ORC scan operator to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["OrcScanExec: #{@path.inspect} stripes=#{@active_stripe_indices.size}/#{@file_meta.stripe_count}"]
        parts << "partitions=#{@partitions}" if @partitions > 1
        parts << "pruned_stripes=#{@pruned_stripes}" if @pruned_stripes > 0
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

  # Reopens `Session` to expose Apache ORC registration and export helpers.
  class Session
    # Registers an Apache ORC file at `uri` as a queryable SQL table named `name`,
    # enabling projection pushdown and stripe/row-group statistics pruning.
    #
    # ```
    # session = QueryFlow::Session.new
    # tbl = session.register_orc("orders", "file:///data/orders.orc")
    # batches = session.collect(session.sql("SELECT * FROM orders LIMIT 10"))
    # batches.each(&.release)
    # ```
    def register_orc(name : String, uri : String) : Orc::OrcTableProvider
      store, path = @object_stores.resolve(uri)
      tbl = Orc::OrcTableProvider.new(store, path)
      register_table(name, tbl)
      tbl
    end

    # Streams the results of `plan` into an Apache ORC file at `uri` using
    # `options`, returning the total number of rows written.
    #
    # ```
    # session = QueryFlow::Session.new
    # opts = QueryFlow::Orc::WriterOptions.new(compression: QueryFlow::Orc::CompressionKind::Zlib)
    # rows = session.write_orc(session.sql("SELECT 1 AS id"), "mem:///out.orc", opts)
    # ```
    def write_orc(
      plan : LogicalPlan | LogicalPlanBuilder,
      uri : String,
      options : Arrow::ORC::WriterOptions = Arrow::ORC::WriterOptions.new,
    ) : Int64
      store, path = @object_stores.resolve(uri)
      stream = execute_stream(plan)
      rows = 0_i64
      store.open_write(path) do |io|
        writer = Arrow::ORC::OrcWriter.new(io, stream.schema, options, memory_pool)
        begin
          stream.each_batch do |batch|
            begin
              rows += writer.write_batch(batch)
            ensure
              batch.release
            end
          end
        ensure
          writer.close
        end
      end
      rows
    end
  end
end
