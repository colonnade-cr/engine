require "arrow-parquet"
require "./object_store_compat"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module Querious
  module IOFormat
    module Parquet
      MAGIC = Arrow::Parquet::MAGIC

      alias Compression = Arrow::Parquet::Compression
      alias PhysicalType = Arrow::Parquet::PhysicalType
      alias ConvertedType = Arrow::Parquet::ConvertedType
      alias Encoding = Arrow::Parquet::Encoding
      alias PageType = Arrow::Parquet::PageType
      alias Repetition = Arrow::Parquet::Repetition
      alias Thrift = Arrow::Parquet::Thrift
      alias ThriftCompact = Arrow::Parquet::Thrift
      alias SchemaElement = Arrow::Parquet::SchemaElement
      alias ColumnStatistics = Arrow::Parquet::ColumnStatistics
      alias ColumnChunkMeta = Arrow::Parquet::ColumnChunkMeta
      alias RowGroupMeta = Arrow::Parquet::RowGroupMeta
      alias FileMetaData = Arrow::Parquet::FileMetaData
      alias PageHeader = Arrow::Parquet::PageHeader
      alias BloomFilterHeader = Arrow::Parquet::BloomFilterHeader
      alias BloomFilterCache = Arrow::Parquet::BloomFilterCache
      alias SplitBlockBloomFilter = Arrow::Parquet::SplitBlockBloomFilter
      alias WriterOptions = Arrow::Parquet::WriterOptions
      alias Writer = Arrow::Parquet::Writer
      alias Reader = Arrow::Parquet::Reader
      alias ParquetWriter = Arrow::Parquet::Writer
      alias ParquetReader = Arrow::Parquet::Reader
      alias SnappyCodec = Arrow::Parquet::SnappyCodec
      alias ZstdCodec = Arrow::Parquet::ZstdCodec

      # Bridges `Querious::LogicalExpr` predicates to pure `Arrow::Parquet::RowGroupPredicate`s
      # and delegates min/max + Split-Block Bloom Filter pruning to `Arrow::Parquet::RowGroupPruner`.
      module RowGroupPruner
        extend self

        def to_predicates(
          filters : Array(LogicalExpr),
          schema : Arrow::Schema,
        ) : Array(Arrow::Parquet::RowGroupPredicate)
          out = Array(Arrow::Parquet::RowGroupPredicate).new(filters.size)
          filters.each do |f|
            if pred = expr_to_predicate(f, schema)
              out << pred
            end
          end
          out
        end

        def can_prune?(
          rg : Arrow::Parquet::RowGroupMeta,
          schema : Arrow::Schema,
          filters : Array(LogicalExpr),
        ) : Bool
          preds = to_predicates(filters, schema)
          return false if preds.empty?
          Arrow::Parquet::RowGroupPruner.can_prune?(rg, schema, preds)
        end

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

        private def expr_to_predicate(
          expr : LogicalExpr,
          schema : Arrow::Schema,
        ) : Arrow::Parquet::RowGroupPredicate?
          case expr
          when BinaryExpr
            if expr.op.and?
              lp = expr_to_predicate(expr.left, schema)
              rp = expr_to_predicate(expr.right, schema)
              return Arrow::Parquet::RowGroupPredicate.and(lp, rp) if lp && rp
              return lp || rp
            elsif expr.op.or?
              lp = expr_to_predicate(expr.left, schema)
              rp = expr_to_predicate(expr.right, schema)
              return Arrow::Parquet::RowGroupPredicate.or(lp, rp) if lp && rp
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
            pred_op = to_predicate_op(op)
            return nil unless pred_op
            col_idx = schema.index_of?(col_name)
            return nil unless col_idx
            pv = scalar_to_predicate_value(lit, schema[col_idx].data_type)
            return nil if pv.nil?
            Arrow::Parquet::RowGroupPredicate.new(
              Arrow::Parquet::RowGroupPredicate::Kind::Compare,
              column: col_name,
              op: pred_op,
              value: pv,
            )
          when InListExpr
            return nil if expr.negated?
            col_expr = expr.expr.as?(ColumnExpr)
            return nil unless col_expr
            return nil if expr.list.empty?
            col_idx = schema.index_of?(col_expr.name)
            return nil unless col_idx
            dt = schema[col_idx].data_type

            vals = Array(Arrow::Parquet::PredicateValue).new(expr.list.size)
            expr.list.each do |item|
              lit_expr = item.as?(LiteralExpr)
              return nil unless lit_expr
              next if lit_expr.value.null?
              pv = scalar_to_predicate_value(lit_expr.value, dt)
              return nil if pv.nil?
              vals << pv
            end
            return nil if vals.empty?
            Arrow::Parquet::RowGroupPredicate.in_list(col_expr.name, vals)
          else
            nil
          end
        end

        private def to_predicate_op(op : BinaryOp) : Arrow::Parquet::PredicateOp?
          case op
          when .eq?  then Arrow::Parquet::PredicateOp::Eq
          when .lt?  then Arrow::Parquet::PredicateOp::Lt
          when .lte? then Arrow::Parquet::PredicateOp::Lte
          when .gt?  then Arrow::Parquet::PredicateOp::Gt
          when .gte? then Arrow::Parquet::PredicateOp::Gte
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
        ) : Arrow::Parquet::PredicateValue?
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
            lit.value.as?(Bytes)
          else
            nil
          end
        rescue CastError | OverflowError
          nil
        end
      end

      # Parquet `TableProvider` with projection pushdown, limit pushdown,
      # row-group min/max statistics pruning, and Apache Parquet Split-Block Bloom Filter pruning.
      class ParquetTable
        include TableProvider

        getter store : IOStore::ObjectStore
        getter path : String
        getter metadata : Arrow::Parquet::FileMetaData
        getter schema : Arrow::Schema
        getter bloom_cache : Arrow::Parquet::BloomFilterCache

        def initialize(
          @store : IOStore::ObjectStore,
          @path : String,
          metadata : Arrow::Parquet::FileMetaData? = nil,
          @bloom_cache : Arrow::Parquet::BloomFilterCache = Arrow::Parquet::BloomFilterCache.new,
        )
          @metadata = metadata || Arrow::Parquet::Reader.read_metadata(@store, @path)
          @schema = @metadata.to_arrow_schema
        end

        def boundedness : Boundedness
          Boundedness::Bounded
        end

        def statistics : TableStatistics?
          TableStatistics.new(row_count: @metadata.num_rows)
        end

        def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
          filters.map do |f|
            if prunable_filter?(f)
              FilterPushdown::Inexact
            else
              FilterPushdown::Unsupported
            end
          end
        end

        private def prunable_filter?(expr : LogicalExpr) : Bool
          case expr
          when BinaryExpr
            return prunable_filter?(expr.left) || prunable_filter?(expr.right) if expr.op.and?
            return prunable_filter?(expr.left) && prunable_filter?(expr.right) if expr.op.or?
            expr.op.comparison? && (
              (expr.left.is_a?(ColumnExpr) && expr.right.is_a?(LiteralExpr)) ||
                (expr.left.is_a?(LiteralExpr) && expr.right.is_a?(ColumnExpr))
            )
          when InListExpr
            !expr.negated? &&
              expr.expr.is_a?(ColumnExpr) &&
              !expr.list.empty? &&
              expr.list.all?(&.is_a?(LiteralExpr))
          else
            false
          end
        end

        def scan(
          projection : Array(Int32)?,
          filters : Array(LogicalExpr),
          fetch : Int64?,
        ) : ExecutionPlan
          ParquetScanExec.new(@store, @path, @metadata, @schema, projection, filters, fetch, bloom_cache: @bloom_cache)
        end
      end

      class ParquetScanExec < ExecutionPlan
        getter store : IOStore::ObjectStore
        getter path : String
        getter metadata : Arrow::Parquet::FileMetaData
        getter full_schema : Arrow::Schema
        getter schema : Arrow::Schema
        getter projection : Array(Int32)?
        getter filters : Array(LogicalExpr)
        getter fetch : Int64?
        getter pruned_row_groups : Int32
        getter bloom_pruned_row_groups : Int32
        getter partitions : Int32

        @active_row_groups : Array(Arrow::Parquet::RowGroupMeta)
        @bloom_cache : Arrow::Parquet::BloomFilterCache?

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

        def boundedness : Boundedness
          Boundedness::Bounded
        end

        def output_partitioning : Partitioning
          Partitioning::Unknown.new(@partitions)
        end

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

        def estimated_row_count : Int64?
          total = @active_row_groups.sum(&.num_rows)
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
    def register_parquet(name : String, uri : String) : IOFormat::Parquet::ParquetTable
      store, path = @object_stores.resolve(uri)
      tbl = IOFormat::Parquet::ParquetTable.new(store, path)
      register_table(name, tbl)
      tbl
    end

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
