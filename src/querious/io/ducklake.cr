require "arrow-ducklake"
require "./object_store_compat"
require "./parquet"
require "../catalog/table_provider"
require "../catalog/catalog"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module Querious
  module DuckLake
    alias DuckLakeError = Arrow::DuckLake::DuckLakeError
    alias NotFoundError = Arrow::DuckLake::NotFoundError
    alias ConflictError = Arrow::DuckLake::ConflictError
    alias AlreadyExistsError = Arrow::DuckLake::AlreadyExistsError
    alias Types = Arrow::DuckLake::Types
    alias Snapshot = Arrow::DuckLake::Snapshot
    alias SchemaRecord = Arrow::DuckLake::SchemaRecord
    alias TableRecord = Arrow::DuckLake::TableRecord
    alias ColumnRecord = Arrow::DuckLake::ColumnRecord
    alias DataFileRecord = Arrow::DuckLake::DataFileRecord
    alias DeleteFileRecord = Arrow::DuckLake::DeleteFileRecord
    alias FileColumnStats = Arrow::DuckLake::FileColumnStats
    alias MetadataState = Arrow::DuckLake::MetadataState
    alias MetadataStore = Arrow::DuckLake::MetadataStore
    alias MemoryMetadataStore = Arrow::DuckLake::MemoryMetadataStore
    alias ObjectStoreMetadataStore = Arrow::DuckLake::ObjectStoreMetadataStore
    alias MetadataTables = Arrow::DuckLake::MetadataTables
    alias StatsCollector = Arrow::DuckLake::StatsCollector
    alias FilePredicate = Arrow::DuckLake::FilePredicate
    alias ColumnStatistics = Arrow::DuckLake::ColumnStatistics
    alias TableStatistics = Arrow::DuckLake::TableStatistics
    alias ScanPlan = Arrow::DuckLake::ScanPlan
    alias ScanStream = Arrow::DuckLake::ScanStream
    alias Table = Arrow::DuckLake::Table
    alias Catalog = Arrow::DuckLake::Catalog

    # Bridges `Querious::LogicalExpr` predicates to pure `Arrow::DuckLake::FilePredicate`s
    # and delegates file-level min/max + null-count pruning to `Arrow::DuckLake::FilePruner`.
    module FilePruner
      extend self

      def to_predicates(
        filters : Array(LogicalExpr),
        schema : Arrow::Schema,
      ) : Array(Arrow::DuckLake::FilePredicate)
        IOFormat::Parquet::RowGroupPruner.to_predicates(filters, schema)
      end

      def can_prune?(
        file : DataFileRecord,
        columns_by_name : Hash(String, ColumnRecord),
        stats_by_col_id : Hash(Int64, FileColumnStats),
        filters : Array(LogicalExpr),
        schema : Arrow::Schema,
      ) : Bool
        preds = to_predicates(filters, schema)
        return false if preds.empty?
        Arrow::DuckLake::FilePruner.can_prune?(file, columns_by_name, stats_by_col_id, preds)
      end

      def can_prune?(
        file : DataFileRecord,
        columns_by_name : Hash(String, ColumnRecord),
        stats_by_col_id : Hash(Int64, FileColumnStats),
        predicates : Enumerable(Arrow::DuckLake::FilePredicate),
      ) : Bool
        Arrow::DuckLake::FilePruner.can_prune?(file, columns_by_name, stats_by_col_id, predicates)
      end

      def prunable_filter?(expr : LogicalExpr) : Bool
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
    end

    private class DuckLakeRecordBatchStream < RecordBatchStream
      getter schema : Arrow::Schema

      @inner : Arrow::BatchStream
      @context : TaskContext
      @closed = false
      @watermark_sent = false

      def initialize(@inner : Arrow::BatchStream, @context : TaskContext)
        @schema = @inner.schema
      end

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

        unless @watermark_sent
          @watermark_sent = true
          return Watermark::MAX
        end

        close
        EndOfStream.new
      rescue ex
        close
        StreamError.new(ex)
      end

      def close : Nil
        return if @closed
        @closed = true
        @inner.close
      end
    end

    # Physical scan operator over a DuckLake `ScanPlan` with file-level min/max
    # pruning, Parquet row-group + Bloom pruning, column-ID schema evolution,
    # positional delete filtering, projection pushdown, and fetch limits.
    class DuckLakeScanExec < ExecutionPlan
      getter plan : Arrow::DuckLake::ScanPlan
      getter filters : Array(LogicalExpr)
      getter fetch : Int64?

      def initialize(
        @plan : Arrow::DuckLake::ScanPlan,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
      )
      end

      def store : IOStore::ObjectStore
        @plan.store
      end

      def table_name : String
        @plan.table_name
      end

      def snapshot_id : Int64
        @plan.snapshot_id
      end

      def full_schema : Arrow::Schema
        @plan.full_schema
      end

      def schema : Arrow::Schema
        @plan.schema
      end

      def active_files : Array(DataFileRecord)
        @plan.active_files
      end

      def pruned_files : Int32
        @plan.pruned_files
      end

      def projection : Array(Int32)?
        @plan.projection
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("DuckLakeScanExec only has 1 partition, got #{partition}") unless partition == 0

        stream = @plan.open_stream(pool: context.memory_pool)
        DuckLakeRecordBatchStream.new(stream, context)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["DuckLakeScanExec: #{@plan.table_name.inspect} snapshot=#{@plan.snapshot_id} files=#{@plan.active_files.size}"]
        parts << "pruned_files=#{@plan.pruned_files}" if @plan.pruned_files > 0
        if proj = @plan.projection
          parts << "projection=[#{proj.map { |i| @plan.full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end
    end

    # DuckLake `TableProvider` wrapping `Arrow::DuckLake::Table` with ACID
    # snapshot time-travel, column-ID schema evolution, projection pushdown,
    # min/max stats pruning, and limit pushdown.
    class DuckLakeTable
      include TableProvider

      getter inner : Arrow::DuckLake::Table

      def initialize(@inner : Arrow::DuckLake::Table)
      end

      def schema_name : String
        @inner.schema_name
      end

      def table_name : String
        @inner.table_name
      end

      def table_id : Int64
        @inner.table_id
      end

      def pinned_snapshot_id : Int64?
        @inner.pinned_snapshot_id
      end

      def effective_snapshot_id : Int64
        @inner.effective_snapshot_id
      end

      def columns : Array(ColumnRecord)
        @inner.columns
      end

      def schema : Arrow::Schema
        @inner.schema
      end

      def data_files : Array(DataFileRecord)
        @inner.data_files
      end

      def delete_files : Array(DeleteFileRecord)
        @inner.delete_files
      end

      def at_snapshot(snapshot_id : Int64) : DuckLakeTable
        DuckLakeTable.new(@inner.at_snapshot(snapshot_id))
      end

      def append_batches(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        @inner.append_batches(batches, pool: pool, options: options)
      end

      def overwrite_batches(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        @inner.overwrite_batches(batches, pool: pool, options: options)
      end

      def add_column(
        name : String,
        data_type : Arrow::DataType,
        nullable : Bool = true,
        initial_default : String? = nil,
      ) : Int64
        @inner.add_column(name, data_type, nullable: nullable, initial_default: initial_default)
      end

      def rename_column(old_name : String, new_name : String) : Int64
        @inner.rename_column(old_name, new_name)
      end

      def drop_column(column_name : String) : Int64
        @inner.drop_column(column_name)
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def statistics : Querious::TableStatistics?
        st = @inner.statistics
        Querious::TableStatistics.new(
          row_count: st.row_count,
          total_byte_size: st.total_byte_size,
        )
      end

      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |f|
          if FilePruner.prunable_filter?(f)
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
        preds = FilePruner.to_predicates(filters, schema)
        plan = @inner.scan_plan(projection: projection, predicates: preds, limit: fetch)
        DuckLakeScanExec.new(plan, filters, fetch)
      end
    end

    # Virtual SQL table exposing a DuckLake catalog metadata table
    # (`ducklake_snapshot`, `ducklake_schema`, `ducklake_table`, `ducklake_column`,
    # `ducklake_data_file`, `ducklake_delete_file`, `ducklake_file_column_stats`).
    class DuckLakeMetadataVirtualTable
      include TableProvider

      getter table_name : String
      getter schema : Arrow::Schema

      @catalog : Arrow::DuckLake::Catalog

      def initialize(@catalog : Arrow::DuckLake::Catalog, @table_name : String)
        @schema = Arrow::DuckLake::MetadataTables.schema_for(@table_name)
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        DuckLakeMetadataScanExec.new(@catalog, @table_name, @schema, projection, fetch)
      end
    end

    private class DuckLakeMetadataScanExec < ExecutionPlan
      getter table_name : String
      getter full_schema : Arrow::Schema
      getter schema : Arrow::Schema
      getter projection : Array(Int32)?
      getter fetch : Int64?

      @catalog : Arrow::DuckLake::Catalog

      def initialize(
        @catalog : Arrow::DuckLake::Catalog,
        @table_name : String,
        @full_schema : Arrow::Schema,
        @projection : Array(Int32)?,
        @fetch : Int64?,
      )
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("DuckLakeMetadataScanExec only has 1 partition, got #{partition}") unless partition == 0

        catalog = @catalog
        table_name = @table_name
        projection = @projection
        fetch = @fetch
        out_schema = @schema
        pool = context.memory_pool

        ChannelBatchStream.spawn(out_schema, context) do |sender|
          if batch = catalog.read_metadata_table(table_name, pool: pool)
            if proj = projection
              projected = batch.project(proj)
              batch.release
              batch = projected
            end
            if lim = fetch
              if lim <= 0_i64
                batch.release
                batch = nil
              elsif batch.row_count > lim
                sliced = batch.slice(0, lim.to_i32)
                batch.release
                batch = sliced
              end
            end
            if b = batch
              sender.send(b)
            end
          end
          sender.send(Watermark::MAX)
        end
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "DuckLakeMetadataScanExec: #{@table_name}")
      end
    end

    # `SchemaProvider` exposing the SQL-queryable `ducklake_meta` metadata tables.
    class DuckLakeMetadataSchemaProvider
      include SchemaProvider

      TABLE_NAMES = Arrow::DuckLake::MetadataTables::TABLE_NAMES

      def initialize(@catalog : Arrow::DuckLake::Catalog)
      end

      def table_names : Array(String)
        TABLE_NAMES.dup
      end

      def table?(name : String) : TableProvider?
        norm = name.downcase
        return nil unless TABLE_NAMES.includes?(norm)
        DuckLakeMetadataVirtualTable.new(@catalog, norm).as(TableProvider)
      end
    end

    # `SchemaProvider` projecting a DuckLake schema into Querious SQL.
    class DuckLakeSchemaProvider
      include SchemaProvider

      getter catalog : DuckLakeCatalog
      getter schema_name : String

      def initialize(@catalog : DuckLakeCatalog, @schema_name : String)
      end

      def table_names : Array(String)
        @catalog.table_names(@schema_name)
      end

      def table?(name : String) : TableProvider?
        @catalog.table?(@schema_name, name).try(&.as(TableProvider))
      end
    end

    # `CatalogProvider` wrapping `Arrow::DuckLake::Catalog` for transactional SQL
    # access, snapshot time-travel, column-ID schema evolution, and `ducklake_meta.*`
    # introspection tables.
    class DuckLakeCatalog
      include CatalogProvider

      METADATA_SCHEMA_NAME = "ducklake_meta"

      getter inner : Arrow::DuckLake::Catalog

      def initialize(@inner : Arrow::DuckLake::Catalog)
      end

      def initialize(
        data_store : IOStore::ObjectStore,
        data_prefix : String = "ducklake",
        metadata_store : MetadataStore = MemoryMetadataStore.new,
      )
        @inner = Arrow::DuckLake::Catalog.new(data_store, data_prefix, metadata_store)
      end

      def self.open(
        store : IOStore::ObjectStore,
        data_prefix : String = "ducklake",
        metadata_path : String? = nil,
      ) : DuckLakeCatalog
        new(Arrow::DuckLake::Catalog.open(store, data_prefix: data_prefix, metadata_path: metadata_path))
      end

      def data_store : IOStore::ObjectStore
        @inner.data_store
      end

      def data_prefix : String
        @inner.data_prefix
      end

      def metadata_store : MetadataStore
        @inner.metadata_store
      end

      def current_snapshot_id : Int64
        @inner.current_snapshot_id
      end

      def snapshots : Array(Snapshot)
        @inner.snapshots
      end

      def reload : Nil
        @inner.reload
      end

      def metadata_schema : DuckLakeMetadataSchemaProvider
        DuckLakeMetadataSchemaProvider.new(@inner)
      end

      def create_schema(name : String) : SchemaRecord
        @inner.create_schema(name)
      end

      def drop_schema(name : String, cascade : Bool = false) : Int64
        @inner.drop_schema(name, cascade: cascade)
      end

      def list_schemas(snapshot_id : Int64? = nil) : Array(SchemaRecord)
        @inner.list_schemas(snapshot_id)
      end

      def create_table(
        schema_name : String,
        table_name : String,
        schema : Arrow::Schema,
      ) : TableRecord
        @inner.create_table(schema_name, table_name, schema)
      end

      def drop_table(schema_name : String, table_name : String) : Int64
        @inner.drop_table(schema_name, table_name)
      end

      def list_tables(schema_name : String, snapshot_id : Int64? = nil) : Array(TableRecord)
        @inner.list_tables(schema_name, snapshot_id)
      end

      def table_names(schema_name : String, snapshot_id : Int64? = nil) : Array(String)
        @inner.table_names(schema_name, snapshot_id)
      end

      def append_batches(
        schema_name : String,
        table_name : String,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        @inner.append_batches(schema_name, table_name, batches, pool: pool, options: options)
      end

      def overwrite_batches(
        schema_name : String,
        table_name : String,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        @inner.overwrite_batches(schema_name, table_name, batches, pool: pool, options: options)
      end

      def delete_files(
        schema_name : String,
        table_name : String,
        file_ids : Array(Int64),
      ) : Int64
        @inner.delete_files(schema_name, table_name, file_ids)
      end

      def delete_files(
        schema_name : String,
        table_name : String,
        file_paths : Array(String),
      ) : Int64
        @inner.delete_files(schema_name, table_name, file_paths)
      end

      def add_delete_file(
        schema_name : String,
        table_name : String,
        data_file_id : Int64,
        path : String,
        delete_count : Int64,
        file_size_bytes : Int64,
      ) : Int64
        @inner.add_delete_file(schema_name, table_name, data_file_id, path, delete_count, file_size_bytes)
      end

      def write_delete_file(
        schema_name : String,
        table_name : String,
        data_file_id : Int64,
        positions : Array(Int64),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        @inner.write_delete_file(schema_name, table_name, data_file_id, positions, pool: pool, options: options)
      end

      def expire_snapshots(
        older_than_snapshot_id : Int64,
        delete_orphan_files : Bool = false,
      ) : Int32
        @inner.expire_snapshots(older_than_snapshot_id, delete_orphan_files: delete_orphan_files)
      end

      def add_column(
        schema_name : String,
        table_name : String,
        name : String,
        data_type : Arrow::DataType,
        nullable : Bool = true,
        initial_default : String? = nil,
      ) : Int64
        @inner.add_column(schema_name, table_name, name, data_type, nullable: nullable, initial_default: initial_default)
      end

      def add_column(
        schema_name : String,
        table_name : String,
        field : Arrow::Field,
        initial_default : String? = nil,
      ) : Int64
        @inner.add_column(schema_name, table_name, field, initial_default: initial_default)
      end

      def rename_column(
        schema_name : String,
        table_name : String,
        old_name : String,
        new_name : String,
      ) : Int64
        @inner.rename_column(schema_name, table_name, old_name, new_name)
      end

      def drop_column(
        schema_name : String,
        table_name : String,
        column_name : String,
      ) : Int64
        @inner.drop_column(schema_name, table_name, column_name)
      end

      def active_data_files(
        schema_name : String,
        table_name : String,
        snapshot_id : Int64? = nil,
      ) : Array(DataFileRecord)
        @inner.active_data_files(schema_name, table_name, snapshot_id: snapshot_id)
      end

      def active_delete_files(
        schema_name : String,
        table_name : String,
        snapshot_id : Int64? = nil,
      ) : Array(DeleteFileRecord)
        @inner.active_delete_files(schema_name, table_name, snapshot_id: snapshot_id)
      end

      def table?(schema_name : String, table_name : String) : DuckLakeTable?
        @inner.table?(schema_name, table_name).try { |t| DuckLakeTable.new(t) }
      end

      def table(schema_name : String, table_name : String) : DuckLakeTable
        DuckLakeTable.new(@inner.table(schema_name, table_name))
      end

      def table_at_snapshot(
        schema_name : String,
        table_name : String,
        snapshot_id : Int64,
      ) : DuckLakeTable
        DuckLakeTable.new(@inner.table_at_snapshot(schema_name, table_name, snapshot_id))
      end

      # `Querious::CatalogProvider` implementation
      def schema_names : Array(String)
        names = @inner.schema_names
        names << METADATA_SCHEMA_NAME unless names.includes?(METADATA_SCHEMA_NAME)
        names
      end

      def schema?(name : String) : SchemaProvider?
        return metadata_schema.as(SchemaProvider) if name == METADATA_SCHEMA_NAME
        @inner.schema?(name) ? DuckLakeSchemaProvider.new(self, name).as(SchemaProvider) : nil
      end
    end
  end

  module Catalogs
    alias DuckLakeCatalog = Querious::DuckLake::DuckLakeCatalog
    alias DuckLakeTable = Querious::DuckLake::DuckLakeTable
    alias DuckLakeScanExec = Querious::DuckLake::DuckLakeScanExec
    alias DuckLakeSchemaProvider = Querious::DuckLake::DuckLakeSchemaProvider
    alias DuckLakeMetadataSchemaProvider = Querious::DuckLake::DuckLakeMetadataSchemaProvider
    alias DuckLakeMetadataVirtualTable = Querious::DuckLake::DuckLakeMetadataVirtualTable
    alias DuckLakeSnapshot = Arrow::DuckLake::Snapshot
    alias DuckLakeSchemaRecord = Arrow::DuckLake::SchemaRecord
    alias DuckLakeTableRecord = Arrow::DuckLake::TableRecord
    alias DuckLakeColumnRecord = Arrow::DuckLake::ColumnRecord
    alias DuckLakeDataFileRecord = Arrow::DuckLake::DataFileRecord
    alias DuckLakeDeleteFileRecord = Arrow::DuckLake::DeleteFileRecord
    alias DuckLakeFileColumnStats = Arrow::DuckLake::FileColumnStats
    alias DuckLakeMetadataState = Arrow::DuckLake::MetadataState
    alias DuckLakeMetadataStore = Arrow::DuckLake::MetadataStore
    alias MemoryDuckLakeMetadataStore = Arrow::DuckLake::MemoryMetadataStore
    alias ObjectStoreDuckLakeMetadataStore = Arrow::DuckLake::ObjectStoreMetadataStore
    alias DuckLakeTypes = Arrow::DuckLake::Types
  end

  class Session
    # Opens an ObjectStore-backed `DuckLakeCatalog` at `uri` and registers it as
    # a named SQL catalog (`SELECT * FROM <name>.<schema>.<table>`).
    def register_ducklake(
      name : String,
      uri : String,
      metadata_path : String? = nil,
    ) : DuckLake::DuckLakeCatalog
      store, path = @object_stores.resolve(uri)
      cat = DuckLake::DuckLakeCatalog.open(store, data_prefix: path, metadata_path: metadata_path)
      register_catalog(name, cat)
      cat
    end

    # Registers an existing `DuckLakeCatalog` under `name`.
    def register_ducklake(
      name : String,
      catalog : DuckLake::DuckLakeCatalog,
    ) : DuckLake::DuckLakeCatalog
      register_catalog(name, catalog)
      catalog
    end
  end
end
