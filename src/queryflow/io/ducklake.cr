require "arrow-ducklake"
require "./object_store_compat"
require "./predicate_translator"
require "./parquet"
require "../catalog/table_provider"
require "../catalog/catalog"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module QueryFlow
  # DuckLake transactional catalog and table format integration for QueryFlow,
  # providing ACID snapshots, column-ID schema evolution, positional deletes,
  # file-level statistics pruning, and SQL-queryable `ducklake_meta.*` tables.
  #
  # ```
  # session = QueryFlow::Session.new
  # session.register_ducklake("lake", "file:///data/ducklake")
  # batches = session.collect(session.sql("SELECT * FROM lake.ducklake_meta.ducklake_snapshot"))
  # batches.each(&.release)
  # ```
  module DuckLake
    # Base error raised for DuckLake catalog and storage failures.
    alias DuckLakeError = Arrow::DuckLake::DuckLakeError
    # Error raised when a requested DuckLake schema, table, or snapshot does not exist.
    alias NotFoundError = Arrow::DuckLake::NotFoundError
    # Error raised when a concurrent DuckLake metadata transaction conflicts.
    alias ConflictError = Arrow::DuckLake::ConflictError
    # Error raised when attempting to create a DuckLake schema or table that already exists.
    alias AlreadyExistsError = Arrow::DuckLake::AlreadyExistsError
    # Type conversion helpers between DuckLake metadata type names and `Arrow::DataType`.
    alias Types = Arrow::DuckLake::Types
    # Snapshot metadata record representing an atomic point-in-time catalog version.
    alias Snapshot = Arrow::DuckLake::Snapshot
    # Metadata record describing a DuckLake schema and its snapshot lifecycle.
    alias SchemaRecord = Arrow::DuckLake::SchemaRecord
    # Metadata record describing a DuckLake table and its snapshot lifecycle.
    alias TableRecord = Arrow::DuckLake::TableRecord
    # Metadata record describing a table column with a stable column ID for schema evolution.
    alias ColumnRecord = Arrow::DuckLake::ColumnRecord
    # Metadata record tracking a Parquet data file registered in a DuckLake table.
    alias DataFileRecord = Arrow::DuckLake::DataFileRecord
    # Metadata record tracking a positional delete file associated with a data file.
    alias DeleteFileRecord = Arrow::DuckLake::DeleteFileRecord
    # Per-file column min/max, null-count, and distinct-count statistics record.
    alias FileColumnStats = Arrow::DuckLake::FileColumnStats
    # Complete serializable state of a DuckLake metadata catalog.
    alias MetadataState = Arrow::DuckLake::MetadataState
    # Abstract persistence backend storing transactional DuckLake metadata.
    alias MetadataStore = Arrow::DuckLake::MetadataStore
    # In-memory `MetadataStore` implementation for ephemeral or test DuckLake catalogs.
    alias MemoryMetadataStore = Arrow::DuckLake::MemoryMetadataStore
    # Object-store-backed `MetadataStore` persisting catalog metadata as JSON/Parquet files.
    alias ObjectStoreMetadataStore = Arrow::DuckLake::ObjectStoreMetadataStore
    # Registry and Arrow schema builders for virtual `ducklake_meta.*` introspection tables.
    alias MetadataTables = Arrow::DuckLake::MetadataTables
    # Utility collecting per-column min/max and null statistics while writing data files.
    alias StatsCollector = Arrow::DuckLake::StatsCollector
    # Column predicate evaluated against DuckLake file-level column statistics.
    alias FilePredicate = Arrow::DuckLake::FilePredicate
    # Aggregated table-level statistics for a single column.
    alias ColumnStatistics = Arrow::DuckLake::ColumnStatistics
    # Aggregated row-count and byte-size statistics for a DuckLake table.
    alias TableStatistics = Arrow::DuckLake::TableStatistics
    # Planned DuckLake scan containing pruned data files, delete files, and projection.
    alias ScanPlan = Arrow::DuckLake::ScanPlan
    # Streaming Parquet record batch iterator backing DuckLake scans.
    alias ScanStream = Arrow::Dataset::DirectParquetStream
    # Low-level `Arrow::DuckLake::Table` handle wrapped by `DuckLakeTable`.
    alias Table = Arrow::DuckLake::Table
    # Low-level `Arrow::DuckLake::Catalog` handle wrapped by `DuckLakeCatalog`.
    alias Catalog = Arrow::DuckLake::Catalog

    # Bridges `QueryFlow::LogicalExpr` predicates to unified `Arrow::Predicate`s
    # (`Arrow::DuckLake::FilePredicate`) and delegates file-level min/max +
    # null-count pruning to `Arrow::DuckLake::FilePruner`.
    #
    # ```
    # preds = QueryFlow::DuckLake::FilePruner.to_predicates(filters, schema)
    # skip = QueryFlow::DuckLake::FilePruner.can_prune?(file, cols_by_name, stats_by_id, preds)
    # ```
    module FilePruner
      extend self

      # Translates QueryFlow `LogicalExpr` filter expressions into DuckLake
      # `FilePredicate`s against `schema`.
      def to_predicates(
        filters : Enumerable(LogicalExpr),
        schema : Arrow::Schema,
      ) : Array(Arrow::DuckLake::FilePredicate)
        IOFormat::PredicateTranslator.to_predicates(filters, schema)
      end

      # Returns `true` if `file` can be provably skipped for `filters` using its
      # `columns_by_name` definitions and `stats_by_col_id` min/max statistics.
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

      # Returns `true` if `file` can be provably skipped for pre-translated `predicates`
      # using its `columns_by_name` definitions and `stats_by_col_id` statistics.
      def can_prune?(
        file : DataFileRecord,
        columns_by_name : Hash(String, ColumnRecord),
        stats_by_col_id : Hash(Int64, FileColumnStats),
        predicates : Enumerable(Arrow::DuckLake::FilePredicate),
      ) : Bool
        Arrow::DuckLake::FilePruner.can_prune?(file, columns_by_name, stats_by_col_id, predicates)
      end

      # Returns `true` if `expr` can be translated into a prunable file-level predicate.
      def prunable_filter?(expr : LogicalExpr) : Bool
        IOFormat::PredicateTranslator.prunable_filter?(expr)
      end
    end

    # Physical scan operator over a DuckLake `ScanPlan` with file-level min/max
    # pruning, Parquet row-group + Bloom pruning, column-ID schema evolution,
    # positional delete filtering, projection pushdown, and fetch limits.
    #
    # ```
    # exec = QueryFlow::DuckLake::DuckLakeScanExec.new(scan_plan, filters: filters, fetch: 100_i64)
    # stream = exec.execute(0, context)
    # ```
    class DuckLakeScanExec < ExecutionPlan
      # Underlying `Arrow::DuckLake::ScanPlan` holding pruned data and delete files.
      getter plan : Arrow::DuckLake::ScanPlan
      # Logical filter expressions pushed down for file and row-group pruning.
      getter filters : Array(LogicalExpr)
      # Optional maximum row limit pushed into the scan.
      getter fetch : Int64?

      # Creates a `DuckLakeScanExec` wrapping `plan` with optional `filters` and `fetch` limit.
      def initialize(
        @plan : Arrow::DuckLake::ScanPlan,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
      )
      end

      # Returns the backing `IOStore::ObjectStore` storing the table's Parquet files.
      def store : IOStore::ObjectStore
        @plan.store
      end

      # Returns the name of the DuckLake table being scanned.
      def table_name : String
        @plan.table_name
      end

      # Returns the snapshot ID pinned for this scan.
      def snapshot_id : Int64
        @plan.snapshot_id
      end

      # Returns the full unprojected Arrow schema of the table at `#snapshot_id`.
      def full_schema : Arrow::Schema
        @plan.full_schema
      end

      # Returns the projected output Arrow schema emitted by this scan operator.
      def schema : Arrow::Schema
        @plan.schema
      end

      # Returns the active `DataFileRecord` entries surviving file-level pruning.
      def active_files : Array(DataFileRecord)
        @plan.active_files
      end

      # Returns the number of data files skipped by min/max or null-count pruning.
      def pruned_files : Int32
        @plan.pruned_files
      end

      # Returns the optional projected column indices applied during scanning.
      def projection : Array(Int32)?
        @plan.projection
      end

      # Returns `Boundedness::Bounded`, as a DuckLake snapshot contains a finite set of files.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns an empty array because `DuckLakeScanExec` is a leaf scan operator.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes partition `0` of this scan and returns a `RecordBatchStream`
      # yielding projected, delete-filtered record batches.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("DuckLakeScanExec only has 1 partition, got #{partition}") unless partition == 0

        stream = @plan.open_stream(pool: context.memory_pool, cancellation: context.cancellation)
        IOFormat::ArrowBatchStreamAdapter.new(stream, context, bounded: true)
      end

      # Writes a human-readable summary of this scan operator to `io` at `indent`.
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
    #
    # ```
    # store = ObjectStore::MemoryObjectStore.new
    # catalog = QueryFlow::DuckLake::DuckLakeCatalog.new(store, "lake")
    # session.register_ducklake("lake", catalog)
    # ```
    class DuckLakeTable
      include TableProvider

      # Underlying `Arrow::DuckLake::Table` handle.
      getter inner : Arrow::DuckLake::Table

      # Wraps an existing `Arrow::DuckLake::Table` as a QueryFlow `TableProvider`.
      def initialize(@inner : Arrow::DuckLake::Table)
      end

      # Returns the name of the DuckLake schema containing this table.
      def schema_name : String
        @inner.schema_name
      end

      # Returns the name of this DuckLake table.
      def table_name : String
        @inner.table_name
      end

      # Returns the stable numeric catalog identifier of this table.
      def table_id : Int64
        @inner.table_id
      end

      # Returns the pinned snapshot ID if this table is a time-travel view, or `nil`
      # when tracking the latest catalog snapshot.
      def pinned_snapshot_id : Int64?
        @inner.pinned_snapshot_id
      end

      # Returns the snapshot ID that will be read by queries against this table
      # (either `#pinned_snapshot_id` or the catalog's current snapshot).
      def effective_snapshot_id : Int64
        @inner.effective_snapshot_id
      end

      # Returns the active `ColumnRecord` definitions for this table at `#effective_snapshot_id`.
      def columns : Array(ColumnRecord)
        @inner.columns
      end

      # Returns the Arrow schema of this table at `#effective_snapshot_id`.
      def schema : Arrow::Schema
        @inner.schema
      end

      # Returns the active `DataFileRecord` entries belonging to this table at `#effective_snapshot_id`.
      def data_files : Array(DataFileRecord)
        @inner.data_files
      end

      # Returns the active `DeleteFileRecord` entries belonging to this table at `#effective_snapshot_id`.
      def delete_files : Array(DeleteFileRecord)
        @inner.delete_files
      end

      # Returns a time-travel `DuckLakeTable` view pinned to `snapshot_id`.
      #
      # ```
      # historical = table.at_snapshot(1_i64)
      # session.register_table("events_v1", historical)
      # ```
      def at_snapshot(snapshot_id : Int64) : DuckLakeTable
        DuckLakeTable.new(@inner.at_snapshot(snapshot_id))
      end

      # Appends `batches` to the table in a new atomic snapshot and returns the new snapshot ID.
      #
      # ```
      # snap_id = table.append_batches([batch])
      # ```
      def append_batches(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        @inner.append_batches(batches, pool: pool, options: options)
      end

      # Atomically replaces all data files in the table with `batches` and returns
      # the newly created snapshot ID.
      def overwrite_batches(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        @inner.overwrite_batches(batches, pool: pool, options: options)
      end

      # Evolves the table schema by adding a new column `name` of `data_type`,
      # returning the new snapshot ID.
      #
      # ```
      # snap_id = table.add_column("region", Arrow::DataType.utf8_view, initial_default: "us")
      # ```
      def add_column(
        name : String,
        data_type : Arrow::DataType,
        nullable : Bool = true,
        initial_default : String? = nil,
      ) : Int64
        @inner.add_column(name, data_type, nullable: nullable, initial_default: initial_default)
      end

      # Renames `old_name` to `new_name` via column-ID metadata evolution and returns
      # the new snapshot ID.
      def rename_column(old_name : String, new_name : String) : Int64
        @inner.rename_column(old_name, new_name)
      end

      # Drops `column_name` from the table schema and returns the new snapshot ID.
      def drop_column(column_name : String) : Int64
        @inner.drop_column(column_name)
      end

      # Returns `Boundedness::Bounded` for DuckLake table scans.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns aggregate row-count and byte-size table statistics for query planning.
      def statistics : QueryFlow::TableStatistics?
        st = @inner.statistics
        QueryFlow::TableStatistics.new(
          row_count: st.row_count,
          total_byte_size: st.total_byte_size,
        )
      end

      # Reports `FilterPushdown::Inexact` for predicates usable in DuckLake file
      # pruning and `FilterPushdown::Unsupported` otherwise.
      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |f|
          if FilePruner.prunable_filter?(f)
            FilterPushdown::Inexact
          else
            FilterPushdown::Unsupported
          end
        end
      end

      # Builds a `DuckLakeScanExec` physical plan with optional `projection`,
      # pushed `filters`, and `fetch` row limit.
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
    #
    # ```
    # meta_table = QueryFlow::DuckLake::DuckLakeMetadataVirtualTable.new(catalog.inner, "ducklake_snapshot")
    # session.register_table("snapshots", meta_table)
    # ```
    class DuckLakeMetadataVirtualTable
      include TableProvider

      # Name of the DuckLake metadata table (e.g., `"ducklake_snapshot"`).
      getter table_name : String
      # Arrow schema of the metadata table rows.
      getter schema : Arrow::Schema

      @catalog : Arrow::DuckLake::Catalog

      # Creates a virtual metadata table bound to `catalog` for `table_name`.
      def initialize(@catalog : Arrow::DuckLake::Catalog, @table_name : String)
        @schema = Arrow::DuckLake::MetadataTables.schema_for(@table_name)
      end

      # Returns `Boundedness::Bounded`, as metadata tables contain a finite snapshot of rows.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Builds a physical execution plan scanning the metadata table with optional
      # `projection` and `fetch` row limit.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        DuckLakeMetadataScanExec.new(@catalog, @table_name, @schema, projection, fetch)
      end
    end

    # Physical execution plan that materializes a virtual `ducklake_meta.*` table batch.
    private class DuckLakeMetadataScanExec < ExecutionPlan
      # Name of the DuckLake metadata table being scanned.
      getter table_name : String
      # Full unprojected Arrow schema of the metadata table.
      getter full_schema : Arrow::Schema
      # Projected output Arrow schema emitted by this scan.
      getter schema : Arrow::Schema
      # Optional column index projection applied to the metadata batch.
      getter projection : Array(Int32)?
      # Optional maximum row count to emit.
      getter fetch : Int64?

      @catalog : Arrow::DuckLake::Catalog

      # Creates a metadata scan operator for `table_name` in `catalog`.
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

      # Returns `Boundedness::Bounded` because metadata tables are finite.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns an empty array because this is a leaf execution plan.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes partition `0` and streams the projected/limited metadata batch.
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

      # Writes a human-readable summary of this metadata scan operator to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "DuckLakeMetadataScanExec: #{@table_name}")
      end
    end

    # `SchemaProvider` exposing the SQL-queryable `ducklake_meta` metadata tables.
    class DuckLakeMetadataSchemaProvider
      include SchemaProvider

      # List of virtual metadata table names exposed under `ducklake_meta`.
      TABLE_NAMES = Arrow::DuckLake::MetadataTables::TABLE_NAMES

      # Creates a metadata schema provider backed by `catalog`.
      def initialize(@catalog : Arrow::DuckLake::Catalog)
      end

      # Returns the list of available DuckLake metadata table names.
      def table_names : Array(String)
        TABLE_NAMES.dup
      end

      # Resolves a virtual metadata table by case-insensitive `name`, or returns `nil`.
      def table?(name : String) : TableProvider?
        norm = name.downcase
        return nil unless TABLE_NAMES.includes?(norm)
        DuckLakeMetadataVirtualTable.new(@catalog, norm).as(TableProvider)
      end
    end

    # `SchemaProvider` projecting a DuckLake schema into QueryFlow SQL.
    class DuckLakeSchemaProvider
      include SchemaProvider

      # Parent `DuckLakeCatalog` owning this schema.
      getter catalog : DuckLakeCatalog
      # Name of the DuckLake schema projected into SQL.
      getter schema_name : String

      # Creates a schema provider for `schema_name` within `catalog`.
      def initialize(@catalog : DuckLakeCatalog, @schema_name : String)
      end

      # Returns the active table names within `#schema_name`.
      def table_names : Array(String)
        @catalog.table_names(@schema_name)
      end

      # Resolves `name` to a `DuckLakeTable` provider within `#schema_name`, or returns `nil`.
      def table?(name : String) : TableProvider?
        @catalog.table?(@schema_name, name).try(&.as(TableProvider))
      end
    end

    # `CatalogProvider` wrapping `Arrow::DuckLake::Catalog` for transactional SQL
    # access, snapshot time-travel, column-ID schema evolution, and `ducklake_meta.*`
    # introspection tables.
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_ducklake("lake", "file:///data/ducklake")
    # batches = session.collect(session.sql("SELECT * FROM lake.ducklake_meta.ducklake_snapshot"))
    # batches.each(&.release)
    # ```
    class DuckLakeCatalog
      include CatalogProvider

      # Reserved schema name exposing virtual DuckLake metadata introspection tables.
      METADATA_SCHEMA_NAME = "ducklake_meta"

      # Underlying `Arrow::DuckLake::Catalog` instance.
      getter inner : Arrow::DuckLake::Catalog

      # Wraps an existing `Arrow::DuckLake::Catalog` as a QueryFlow `CatalogProvider`.
      def initialize(@inner : Arrow::DuckLake::Catalog)
      end

      # Creates a new `DuckLakeCatalog` storing Parquet data files under `data_prefix`
      # on `data_store` and catalog metadata in `metadata_store`.
      #
      # ```
      # catalog = QueryFlow::DuckLake::DuckLakeCatalog.new(store, "warehouse")
      # catalog.create_schema("analytics")
      # ```
      def initialize(
        data_store : IOStore::ObjectStore,
        data_prefix : String = "ducklake",
        metadata_store : MetadataStore = MemoryMetadataStore.new,
      )
        @inner = Arrow::DuckLake::Catalog.new(data_store, data_prefix, metadata_store)
      end

      # Opens an ObjectStore-backed `DuckLakeCatalog` at `data_prefix` with an
      # optional custom `metadata_path`.
      #
      # ```
      # catalog = QueryFlow::DuckLake::DuckLakeCatalog.open(store, data_prefix: "warehouse")
      # ```
      def self.open(
        store : IOStore::ObjectStore,
        data_prefix : String = "ducklake",
        metadata_path : String? = nil,
      ) : DuckLakeCatalog
        new(Arrow::DuckLake::Catalog.open(store, data_prefix: data_prefix, metadata_path: metadata_path))
      end

      # Returns the backing `IOStore::ObjectStore` where table Parquet files are stored.
      def data_store : IOStore::ObjectStore
        @inner.data_store
      end

      # Returns the object-store key prefix under which data files are written.
      def data_prefix : String
        @inner.data_prefix
      end

      # Returns the `MetadataStore` managing transactional catalog state.
      def metadata_store : MetadataStore
        @inner.metadata_store
      end

      # Returns the catalog's latest committed snapshot ID.
      def current_snapshot_id : Int64
        @inner.current_snapshot_id
      end

      # Returns all recorded `Snapshot` entries in chronological order.
      def snapshots : Array(Snapshot)
        @inner.snapshots
      end

      # Reloads catalog metadata from `#metadata_store` to pick up external commits.
      def reload : Nil
        @inner.reload
      end

      # Returns a `DuckLakeMetadataSchemaProvider` for querying `ducklake_meta.*` tables.
      def metadata_schema : DuckLakeMetadataSchemaProvider
        DuckLakeMetadataSchemaProvider.new(@inner)
      end

      # Creates a new schema named `name` and returns its `SchemaRecord`.
      def create_schema(name : String) : SchemaRecord
        @inner.create_schema(name)
      end

      # Drops the schema named `name` (optionally cascading to all contained tables)
      # and returns the resulting snapshot ID.
      def drop_schema(name : String, cascade : Bool = false) : Int64
        @inner.drop_schema(name, cascade: cascade)
      end

      # Lists active `SchemaRecord`s at `snapshot_id` (or the current snapshot when `nil`).
      def list_schemas(snapshot_id : Int64? = nil) : Array(SchemaRecord)
        @inner.list_schemas(snapshot_id)
      end

      # Creates a new table `table_name` in `schema_name` with `schema` and returns
      # its `TableRecord`.
      #
      # ```
      # catalog.create_table("analytics", "events", arrow_schema)
      # ```
      def create_table(
        schema_name : String,
        table_name : String,
        schema : Arrow::Schema,
      ) : TableRecord
        @inner.create_table(schema_name, table_name, schema)
      end

      # Drops `table_name` from `schema_name` and returns the resulting snapshot ID.
      def drop_table(schema_name : String, table_name : String) : Int64
        @inner.drop_table(schema_name, table_name)
      end

      # Lists active `TableRecord`s in `schema_name` at `snapshot_id` (or current snapshot).
      def list_tables(schema_name : String, snapshot_id : Int64? = nil) : Array(TableRecord)
        @inner.list_tables(schema_name, snapshot_id)
      end

      # Returns active table names in `schema_name` at `snapshot_id` (or current snapshot).
      def table_names(schema_name : String, snapshot_id : Int64? = nil) : Array(String)
        @inner.table_names(schema_name, snapshot_id)
      end

      # Appends `batches` to `schema_name.table_name` in a new atomic snapshot and
      # returns the committed snapshot ID.
      #
      # ```
      # snap_id = catalog.append_batches("analytics", "events", [batch])
      # ```
      def append_batches(
        schema_name : String,
        table_name : String,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        @inner.append_batches(schema_name, table_name, batches, pool: pool, options: options)
      end

      # Atomically replaces all data files in `schema_name.table_name` with `batches`
      # and returns the committed snapshot ID.
      def overwrite_batches(
        schema_name : String,
        table_name : String,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : Int64
        @inner.overwrite_batches(schema_name, table_name, batches, pool: pool, options: options)
      end

      # Marks data files identified by numeric `file_ids` as deleted in a new snapshot
      # and returns the committed snapshot ID.
      def delete_files(
        schema_name : String,
        table_name : String,
        file_ids : Array(Int64),
      ) : Int64
        @inner.delete_files(schema_name, table_name, file_ids)
      end

      # Marks data files identified by `file_paths` as deleted in a new snapshot
      # and returns the committed snapshot ID.
      def delete_files(
        schema_name : String,
        table_name : String,
        file_paths : Array(String),
      ) : Int64
        @inner.delete_files(schema_name, table_name, file_paths)
      end

      # Registers an existing positional delete file at `path` targeting `data_file_id`
      # and returns the committed snapshot ID.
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

      # Writes a Parquet positional delete file for row `positions` in `data_file_id`
      # and commits it in a new snapshot, returning the snapshot ID.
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

      # Expires snapshots older than `older_than_snapshot_id` (optionally deleting
      # orphaned Parquet files) and returns the number of expired snapshots.
      def expire_snapshots(
        older_than_snapshot_id : Int64,
        delete_orphan_files : Bool = false,
      ) : Int32
        @inner.expire_snapshots(older_than_snapshot_id, delete_orphan_files: delete_orphan_files)
      end

      # Adds a new column `name` of `data_type` to `schema_name.table_name` and
      # returns the committed snapshot ID.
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

      # Adds a new column defined by `field` to `schema_name.table_name` and
      # returns the committed snapshot ID.
      def add_column(
        schema_name : String,
        table_name : String,
        field : Arrow::Field,
        initial_default : String? = nil,
      ) : Int64
        @inner.add_column(schema_name, table_name, field, initial_default: initial_default)
      end

      # Renames `old_name` to `new_name` in `schema_name.table_name` and returns
      # the committed snapshot ID.
      def rename_column(
        schema_name : String,
        table_name : String,
        old_name : String,
        new_name : String,
      ) : Int64
        @inner.rename_column(schema_name, table_name, old_name, new_name)
      end

      # Drops `column_name` from `schema_name.table_name` and returns the committed snapshot ID.
      def drop_column(
        schema_name : String,
        table_name : String,
        column_name : String,
      ) : Int64
        @inner.drop_column(schema_name, table_name, column_name)
      end

      # Returns active `DataFileRecord`s for `schema_name.table_name` at `snapshot_id`
      # (or the current snapshot when `nil`).
      def active_data_files(
        schema_name : String,
        table_name : String,
        snapshot_id : Int64? = nil,
      ) : Array(DataFileRecord)
        @inner.active_data_files(schema_name, table_name, snapshot_id: snapshot_id)
      end

      # Returns active `DeleteFileRecord`s for `schema_name.table_name` at `snapshot_id`
      # (or the current snapshot when `nil`).
      def active_delete_files(
        schema_name : String,
        table_name : String,
        snapshot_id : Int64? = nil,
      ) : Array(DeleteFileRecord)
        @inner.active_delete_files(schema_name, table_name, snapshot_id: snapshot_id)
      end

      # Returns a `DuckLakeTable` for `schema_name.table_name`, or `nil` if not found.
      def table?(schema_name : String, table_name : String) : DuckLakeTable?
        @inner.table?(schema_name, table_name).try { |t| DuckLakeTable.new(t) }
      end

      # Returns a `DuckLakeTable` for `schema_name.table_name`, raising `NotFoundError`
      # if the schema or table does not exist.
      def table(schema_name : String, table_name : String) : DuckLakeTable
        DuckLakeTable.new(@inner.table(schema_name, table_name))
      end

      # Returns a time-travel `DuckLakeTable` view of `schema_name.table_name` pinned
      # to `snapshot_id`.
      #
      # ```
      # old_events = catalog.table_at_snapshot("analytics", "events", 1_i64)
      # ```
      def table_at_snapshot(
        schema_name : String,
        table_name : String,
        snapshot_id : Int64,
      ) : DuckLakeTable
        DuckLakeTable.new(@inner.table_at_snapshot(schema_name, table_name, snapshot_id))
      end

      # Returns all SQL schema names in this catalog, including `METADATA_SCHEMA_NAME`.
      def schema_names : Array(String)
        names = @inner.schema_names
        names << METADATA_SCHEMA_NAME unless names.includes?(METADATA_SCHEMA_NAME)
        names
      end

      # Resolves `name` to a `SchemaProvider` (or `#metadata_schema` for
      # `METADATA_SCHEMA_NAME`), returning `nil` if the schema does not exist.
      def schema?(name : String) : SchemaProvider?
        return metadata_schema.as(SchemaProvider) if name == METADATA_SCHEMA_NAME
        @inner.schema?(name) ? DuckLakeSchemaProvider.new(self, name).as(SchemaProvider) : nil
      end
    end
  end

  # External SQL catalog implementations (such as DuckLake and Apache Iceberg REST
  # catalogs) registerable on a `QueryFlow::Session`.
  #
  # ```
  # session = QueryFlow::Session.new
  # catalog = QueryFlow::Catalogs::DuckLakeCatalog.new(store, "lake")
  # session.register_catalog("lake", catalog)
  # ```
  module Catalogs
    # Alias for `QueryFlow::DuckLake::DuckLakeCatalog`.
    alias DuckLakeCatalog = QueryFlow::DuckLake::DuckLakeCatalog
    # Alias for `QueryFlow::DuckLake::DuckLakeTable`.
    alias DuckLakeTable = QueryFlow::DuckLake::DuckLakeTable
    # Alias for `QueryFlow::DuckLake::DuckLakeScanExec`.
    alias DuckLakeScanExec = QueryFlow::DuckLake::DuckLakeScanExec
    # Alias for `QueryFlow::DuckLake::DuckLakeSchemaProvider`.
    alias DuckLakeSchemaProvider = QueryFlow::DuckLake::DuckLakeSchemaProvider
    # Alias for `QueryFlow::DuckLake::DuckLakeMetadataSchemaProvider`.
    alias DuckLakeMetadataSchemaProvider = QueryFlow::DuckLake::DuckLakeMetadataSchemaProvider
    # Alias for `QueryFlow::DuckLake::DuckLakeMetadataVirtualTable`.
    alias DuckLakeMetadataVirtualTable = QueryFlow::DuckLake::DuckLakeMetadataVirtualTable
    # Alias for `Arrow::DuckLake::Snapshot`.
    alias DuckLakeSnapshot = Arrow::DuckLake::Snapshot
    # Alias for `Arrow::DuckLake::SchemaRecord`.
    alias DuckLakeSchemaRecord = Arrow::DuckLake::SchemaRecord
    # Alias for `Arrow::DuckLake::TableRecord`.
    alias DuckLakeTableRecord = Arrow::DuckLake::TableRecord
    # Alias for `Arrow::DuckLake::ColumnRecord`.
    alias DuckLakeColumnRecord = Arrow::DuckLake::ColumnRecord
    # Alias for `Arrow::DuckLake::DataFileRecord`.
    alias DuckLakeDataFileRecord = Arrow::DuckLake::DataFileRecord
    # Alias for `Arrow::DuckLake::DeleteFileRecord`.
    alias DuckLakeDeleteFileRecord = Arrow::DuckLake::DeleteFileRecord
    # Alias for `Arrow::DuckLake::FileColumnStats`.
    alias DuckLakeFileColumnStats = Arrow::DuckLake::FileColumnStats
    # Alias for `Arrow::DuckLake::MetadataState`.
    alias DuckLakeMetadataState = Arrow::DuckLake::MetadataState
    # Alias for `Arrow::DuckLake::MetadataStore`.
    alias DuckLakeMetadataStore = Arrow::DuckLake::MetadataStore
    # Alias for `Arrow::DuckLake::MemoryMetadataStore`.
    alias MemoryDuckLakeMetadataStore = Arrow::DuckLake::MemoryMetadataStore
    # Alias for `Arrow::DuckLake::ObjectStoreMetadataStore`.
    alias ObjectStoreDuckLakeMetadataStore = Arrow::DuckLake::ObjectStoreMetadataStore
    # Alias for `Arrow::DuckLake::Types`.
    alias DuckLakeTypes = Arrow::DuckLake::Types
  end

  # Reopens `Session` to expose DuckLake catalog registration helpers.
  class Session
    # Opens an ObjectStore-backed `DuckLakeCatalog` at `uri` and registers it as
    # a named SQL catalog (`SELECT * FROM <name>.<schema>.<table>`).
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_ducklake("lake", "file:///data/ducklake")
    # batches = session.collect(session.sql("SELECT * FROM lake.analytics.events"))
    # batches.each(&.release)
    # ```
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
