require "arrow-orc"
require "./object_store_compat"
require "./predicate_translator"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module Querious
  module Orc
    alias CompressionKind = Arrow::ORC::CompressionKind
    alias WriterOptions = Arrow::ORC::WriterOptions
    alias OrcWriter = Arrow::ORC::OrcWriter
    alias OrcReader = Arrow::ORC::OrcReader
    alias OrcFileMeta = Arrow::ORC::OrcFileMeta
    alias ReadMetrics = Arrow::ORC::ReadMetrics
    alias ColumnStatistics = Arrow::ORC::ColumnStatistics

    # Bridges `Querious::LogicalExpr` filters to unified `Arrow::Predicate`s
    # (`Arrow::ORC::ColumnPredicate`) and delegates stripe & row-group pruning
    # to `Arrow::ORC::StatisticsPruner`.
    module OrcPruner
      extend self

      def prunable_filter?(expr : LogicalExpr) : Bool
        IOFormat::PredicateTranslator.prunable_filter?(expr)
      end

      def to_predicates(
        filters : Enumerable(LogicalExpr),
        schema : Arrow::Schema,
      ) : Array(Arrow::ORC::ColumnPredicate)
        IOFormat::PredicateTranslator.to_predicates(filters, schema)
      end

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

    alias StatisticsPruner = OrcPruner

    # `Querious::TableProvider` reading an Apache ORC v0.12 file from any
    # `ObjectStore` with column projection pushdown, limit pushdown, and
    # stripe + row-group min/max/hasNull statistics pruning.
    class OrcTableProvider
      include TableProvider

      getter store : ::ObjectStore
      getter path : String
      getter file_meta : Arrow::ORC::OrcFileMeta
      getter schema : Arrow::Schema

      def initialize(@store : ::ObjectStore, @path : String, file_meta : Arrow::ORC::OrcFileMeta? = nil)
        @file_meta = file_meta || Arrow::ORC::OrcReader.read_file_meta(@store, @path)
        @schema = @file_meta.schema
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def statistics : TableStatistics?
        TableStatistics.new(row_count: @file_meta.num_rows)
      end

      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |f|
          if OrcPruner.prunable_filter?(f)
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
        OrcScanExec.new(@store, @path, @file_meta, @schema, projection, filters, fetch)
      end
    end

    # Physical scan operator for `OrcTableProvider`.
    class OrcScanExec < ExecutionPlan
      getter store : ::ObjectStore
      getter path : String
      getter file_meta : Arrow::ORC::OrcFileMeta
      getter full_schema : Arrow::Schema
      getter schema : Arrow::Schema
      getter projection : Array(Int32)?
      getter filters : Array(LogicalExpr)
      getter fetch : Int64?
      getter active_stripe_indices : Array(Int32)
      getter pruned_stripes : Int32
      getter partitions : Int32
      getter metrics : Arrow::ORC::ReadMetrics

      @predicates : Array(Arrow::ORC::ColumnPredicate)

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

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def output_partitioning : Partitioning
        Partitioning::Unknown.new(@partitions)
      end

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

      def estimated_row_count : Int64?
        total = @active_stripe_indices.sum { |si| @file_meta.footer.stripes[si].number_of_rows.to_i64 }
        if f = @fetch
          Math.min(total, f)
        else
          total
        end
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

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

  class Session
    def register_orc(name : String, uri : String) : Orc::OrcTableProvider
      store, path = @object_stores.resolve(uri)
      tbl = Orc::OrcTableProvider.new(store, path)
      register_table(name, tbl)
      tbl
    end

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
