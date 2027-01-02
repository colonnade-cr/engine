require "arrow-iceberg"
require "./object_store_compat"
require "./predicate_translator"
require "./parquet"
require "../catalog/table_provider"
require "../catalog/catalog"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module QueryFlow
  # Apache Iceberg v2 table format integration for QueryFlow, providing snapshot
  # time-travel, partition and min/max bounds pruning, position-delete filtering,
  # schema evolution, and Iceberg REST Catalog connectivity via `Arrow::Iceberg`.
  #
  # ```
  # session = QueryFlow::Session.new
  # session.register_iceberg("events", "file:///warehouse/events")
  # batches = session.collect(session.sql("SELECT COUNT(*) FROM events"))
  # batches.each(&.release)
  # ```
  module Iceberg
    # Base error raised for Apache Iceberg catalog or protocol failures.
    alias CatalogError = Arrow::Iceberg::CatalogError
    # Error raised when a requested Iceberg namespace, table, or snapshot does not exist.
    alias NotFoundError = Arrow::Iceberg::NotFoundError
    # Error raised when an Iceberg table commit requirement fails due to concurrent updates.
    alias ConflictError = Arrow::Iceberg::ConflictError
    # Error raised when creating an Iceberg namespace or table that already exists.
    alias AlreadyExistsError = Arrow::Iceberg::AlreadyExistsError
    # Error raised when authentication or authorization fails against an Iceberg REST server.
    alias AuthError = Arrow::Iceberg::AuthError
    # Typed scalar value used in Iceberg bounds, partition values, and predicates.
    alias ScalarValue = Arrow::Iceberg::ScalarValue
    # Field definition in an Iceberg schema, including stable numeric field ID.
    alias IcebergField = Arrow::Iceberg::IcebergField
    # Apache Iceberg schema representation with field-ID mapping to `Arrow::Schema`.
    alias IcebergSchema = Arrow::Iceberg::IcebergSchema
    # Partition transform applied to source columns (e.g., identity, bucket, truncate, date parts).
    alias PartitionTransform = Arrow::Iceberg::PartitionTransform
    # Single partition field mapping a source column ID through a `PartitionTransform`.
    alias PartitionField = Arrow::Iceberg::PartitionField
    # Alias for `Arrow::Iceberg::IcebergPartitionField`.
    alias IcebergPartitionField = Arrow::Iceberg::IcebergPartitionField
    # Partition specification grouping `PartitionField`s for an Iceberg table.
    alias IcebergPartitionSpec = Arrow::Iceberg::IcebergPartitionSpec
    # Alias for `Arrow::Iceberg::PartitionSpec`.
    alias PartitionSpec = Arrow::Iceberg::PartitionSpec
    # Binary encoder/decoder for Iceberg lower/upper column bound statistics.
    alias BoundsCodec = Arrow::Iceberg::BoundsCodec
    # Metadata entry describing an Iceberg Parquet data file or delete file.
    alias DataFile = Arrow::Iceberg::DataFile
    # Status of a manifest entry (`EXISTING`, `ADDED`, or `DELETED`).
    alias ManifestEntryStatus = Arrow::Iceberg::ManifestEntryStatus
    # Single file entry within an Iceberg manifest file.
    alias ManifestEntry = Arrow::Iceberg::ManifestEntry
    # Metadata pointer to an Iceberg Avro manifest file within a manifest list.
    alias ManifestFile = Arrow::Iceberg::ManifestFile
    # Collection of `ManifestFile` references belonging to an Iceberg snapshot.
    alias ManifestList = Arrow::Iceberg::ManifestList
    # Point-in-time Iceberg table snapshot referencing a manifest list and summary.
    alias IcebergSnapshot = Arrow::Iceberg::IcebergSnapshot
    # Alias for `Arrow::Iceberg::Snapshot`.
    alias Snapshot = Arrow::Iceberg::Snapshot
    # Root Iceberg v2 table metadata JSON document tracking schemas, specs, and snapshots.
    alias IcebergTableMetadata = Arrow::Iceberg::IcebergTableMetadata
    # Alias for `Arrow::Iceberg::TableMetadata`.
    alias TableMetadata = Arrow::Iceberg::TableMetadata
    # Comparison operator supported by Iceberg `FilePredicate`.
    alias PredicateOp = Arrow::Iceberg::PredicateOp
    # Column predicate evaluated against Iceberg partition values and column bounds.
    alias FilePredicate = Arrow::Iceberg::FilePredicate
    # Utility collecting per-column bounds and null counts while writing Iceberg data files.
    alias StatsCollector = Arrow::Iceberg::StatsCollector
    # Cached Parquet footer metadata for an Iceberg data file.
    alias CachedParquetMeta = Arrow::Iceberg::CachedParquetMeta
    # Cache storing parsed `CachedParquetMeta` across Iceberg table scans.
    alias ParquetMetaCache = Arrow::Iceberg::ParquetMetaCache
    # Planned Iceberg scan containing pruned data files, delete files, and schema projection.
    alias ScanPlan = Arrow::Iceberg::ScanPlan
    # Direct streaming batch iterator reading Iceberg Parquet data and delete files.
    alias DirectIcebergStream = Arrow::Iceberg::DirectIcebergStream
    # URL and JSON encoding helpers for the Iceberg REST Catalog protocol.
    alias RestEncoding = Arrow::Iceberg::RestEncoding
    # Configuration defaults and overrides returned by an Iceberg REST Catalog server.
    alias CatalogConfig = Arrow::Iceberg::CatalogConfig
    # OAuth2 bearer token returned by an Iceberg REST Catalog token endpoint.
    alias OAuthToken = Arrow::Iceberg::OAuthToken
    # Fully qualified `(namespace, name)` identifier for a table in a REST catalog.
    alias TableIdentifier = Arrow::Iceberg::TableIdentifier
    # Optimistic concurrency assertion checked during a REST catalog table commit.
    alias TableRequirement = Arrow::Iceberg::TableRequirement
    # Metadata mutation instruction submitted during a REST catalog table commit.
    alias TableUpdate = Arrow::Iceberg::TableUpdate
    # Response payload returned by REST catalog table load, create, and commit operations.
    alias LoadTableResponse = Arrow::Iceberg::LoadTableResponse
    # HTTP client implementing the Apache Iceberg REST Catalog OpenAPI specification.
    alias RestClient = Arrow::Iceberg::RestClient
    # Embedded HTTP server implementing the Apache Iceberg REST Catalog specification.
    alias RestServer = Arrow::Iceberg::RestServer

    # Bridges `QueryFlow::LogicalExpr` predicates to unified `Arrow::Predicate`s
    # (`Arrow::Iceberg::FilePredicate`) and delegates partition + min/max bounds
    # file pruning to `Arrow::Iceberg::FilePruner`.
    #
    # ```
    # preds = QueryFlow::Iceberg::FilePruner.to_predicates(filters, arrow_schema)
    # skip = QueryFlow::Iceberg::FilePruner.can_prune?(data_file, iceberg_schema, spec, preds)
    # ```
    module FilePruner
      extend self

      # Translates QueryFlow `LogicalExpr` filter expressions into Iceberg
      # `FilePredicate`s against `schema`.
      def to_predicates(
        filters : Enumerable(LogicalExpr),
        schema : Arrow::Schema,
      ) : Array(Arrow::Iceberg::FilePredicate)
        IOFormat::PredicateTranslator.to_predicates(filters, schema)
      end

      # Returns `true` if `data_file` can be provably skipped for `filters` using
      # its partition values and lower/upper column bounds.
      def can_prune?(
        data_file : DataFile,
        schema : IcebergSchema,
        partition_spec : IcebergPartitionSpec,
        filters : Enumerable(LogicalExpr),
      ) : Bool
        preds = to_predicates(filters, schema.to_arrow_schema)
        return false if preds.empty?
        Arrow::Iceberg::FilePruner.can_prune?(data_file, schema, partition_spec, preds)
      end

      # Returns `true` if `data_file` can be provably skipped for pre-translated
      # `predicates` using its partition values and column bounds.
      def can_prune?(
        data_file : DataFile,
        schema : IcebergSchema,
        partition_spec : IcebergPartitionSpec,
        predicates : Enumerable(Arrow::Iceberg::FilePredicate | Arrow::Parquet::RowGroupPredicate),
      ) : Bool
        Arrow::Iceberg::FilePruner.can_prune?(data_file, schema, partition_spec, predicates)
      end

      # Returns `true` if `expr` can be translated into a prunable file-level predicate.
      def prunable_filter?(expr : LogicalExpr) : Bool
        IOFormat::PredicateTranslator.prunable_filter?(expr)
      end
    end

    # Physical scan operator over an Apache Iceberg v2 `ScanPlan`, supporting
    # partition & min/max stats pruning, schema evolution null-fill, position-delete
    # filtering, projection pushdown, parallel decoding, and fetch limits.
    #
    # ```
    # exec = QueryFlow::Iceberg::IcebergScanExec.new(scan_plan, filters: filters, fetch: 100_i64)
    # stream = exec.execute(0, context)
    # ```
    class IcebergScanExec < ExecutionPlan
      # Underlying `Arrow::Iceberg::ScanPlan` holding active data files, delete files, and schema.
      getter plan : Arrow::Iceberg::ScanPlan
      # Logical filter expressions pushed down for manifest/file and row-group pruning.
      getter filters : Array(LogicalExpr)
      # Optional maximum row limit pushed into the scan.
      getter fetch : Int64?

      # Creates an `IcebergScanExec` wrapping `plan` with optional `filters` and `fetch` limit.
      def initialize(
        @plan : Arrow::Iceberg::ScanPlan,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
      )
      end

      # Returns the backing `IOStore::ObjectStore` storing the table's metadata and Parquet files.
      def store : IOStore::ObjectStore
        @plan.store
      end

      # Returns the root path of the Iceberg table on `#store`.
      def table_path : String
        @plan.table_path
      end

      # Returns the snapshot ID pinned for this scan, or `nil` for an empty table.
      def snapshot_id : Int64?
        @plan.snapshot_id
      end

      # Returns the full unprojected Arrow schema of the Iceberg table.
      def full_schema : Arrow::Schema
        @plan.full_schema
      end

      # Returns the projected output Arrow schema emitted by this scan operator.
      def schema : Arrow::Schema
        @plan.schema
      end

      # Returns the active `DataFile` entries surviving partition and bounds pruning.
      def active_files : Array(DataFile)
        @plan.active_files
      end

      # Returns the active position-delete `DataFile` entries applied during scanning.
      def delete_files : Array(DataFile)
        @plan.delete_files
      end

      # Returns the number of data files skipped by partition or column-bounds pruning.
      def pruned_files : Int32
        @plan.pruned_files
      end

      # Returns the optional projected column indices applied during scanning.
      def projection : Array(Int32)?
        @plan.projection
      end

      # Returns `Boundedness::Bounded`, as an Iceberg snapshot contains a finite set of files.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns an empty array because `IcebergScanExec` is a leaf scan operator.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes partition `0` of this scan and returns a `RecordBatchStream`
      # yielding projected, delete-filtered record batches.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        raise ArgumentError.new("IcebergScanExec only has 1 partition, got #{partition}") unless partition == 0

        stream = @plan.open_stream(pool: context.memory_pool, cancellation: context.cancellation)
        IOFormat::ArrowBatchStreamAdapter.new(stream, context, bounded: true)
      end

      # Writes a human-readable summary of this scan operator to `io` at `indent`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, @plan.describe.sub(/\AIcebergScan:/, "IcebergScanExec:"))
      end
    end

    # Apache Iceberg v2 `TableProvider` wrapping `Arrow::Iceberg::IcebergTable`
    # with projection pushdown, partition & min/max stats pruning, position deletes,
    # schema evolution, time-travel, and limit pushdown.
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_iceberg("events", "file:///warehouse/events")
    # batches = session.collect(session.sql("SELECT COUNT(*) FROM events"))
    # batches.each(&.release)
    # ```
    class IcebergTable
      include TableProvider

      # Underlying `Arrow::Iceberg::IcebergTable` handle.
      getter inner : Arrow::Iceberg::IcebergTable

      # Wraps an existing `Arrow::Iceberg::IcebergTable` as a QueryFlow `TableProvider`.
      def initialize(@inner : Arrow::Iceberg::IcebergTable)
      end

      # Opens an Iceberg v2 table at `table_path` on `store`, optionally pinned to
      # `snapshot_id` or `as_of_timestamp_ms` for time-travel queries.
      def initialize(
        store : IOStore::ObjectStore,
        table_path : String,
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      )
        @inner = Arrow::Iceberg::IcebergTable.new(
          store,
          table_path,
          snapshot_id: snapshot_id,
          as_of_timestamp_ms: as_of_timestamp_ms,
        )
      end

      # Creates a new Apache Iceberg v2 table at `table_path` on `store` with
      # `schema`, optional `partition_spec`, and table `properties`.
      #
      # ```
      # table = QueryFlow::Iceberg::IcebergTable.create(store, "warehouse/events", arrow_schema)
      # ```
      def self.create(
        store : IOStore::ObjectStore,
        table_path : String,
        schema : Arrow::Schema,
        partition_spec : IcebergPartitionSpec? = nil,
        properties : Hash(String, String) = {} of String => String,
      ) : IcebergTable
        new(Arrow::Iceberg::IcebergTable.create(
          store,
          table_path,
          schema,
          partition_spec: partition_spec,
          properties: properties,
        ))
      end

      # Opens an existing Apache Iceberg v2 table at `table_path` on `store`,
      # optionally pinned to `snapshot_id` or `as_of_timestamp_ms`.
      #
      # ```
      # table = QueryFlow::Iceberg::IcebergTable.open(store, "warehouse/events")
      # ```
      def self.open(
        store : IOStore::ObjectStore,
        table_path : String,
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      ) : IcebergTable
        new(Arrow::Iceberg::IcebergTable.open(
          store,
          table_path,
          snapshot_id: snapshot_id,
          as_of_timestamp_ms: as_of_timestamp_ms,
        ))
      end

      # Opens an Apache Iceberg v2 table directly from an explicit `metadata_path`
      # JSON file on `store`, optionally pinned to `snapshot_id` or `as_of_timestamp_ms`.
      def self.open_metadata(
        store : IOStore::ObjectStore,
        table_path : String,
        metadata_path : String,
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      ) : IcebergTable
        new(Arrow::Iceberg::IcebergTable.open_metadata(
          store,
          table_path,
          metadata_path,
          snapshot_id: snapshot_id,
          as_of_timestamp_ms: as_of_timestamp_ms,
        ))
      end

      # Returns the backing `IOStore::ObjectStore` storing the table files.
      def store : IOStore::ObjectStore
        @inner.store
      end

      # Returns the root path of the Iceberg table on `#store`.
      def table_path : String
        @inner.table_path
      end

      # Returns the currently loaded `IcebergTableMetadata`.
      def metadata : IcebergTableMetadata
        @inner.metadata
      end

      # Returns the pinned snapshot ID for time-travel views, or `nil` if unpinned.
      def pinned_snapshot_id : Int64?
        @inner.pinned_snapshot_id
      end

      # Returns the pinned epoch-millisecond timestamp for time-travel views, or `nil`.
      def pinned_as_of_timestamp_ms : Int64?
        @inner.pinned_as_of_timestamp_ms
      end

      # Returns a time-travel `IcebergTable` view pinned to `snapshot_id`.
      #
      # ```
      # snap_view = table.at_snapshot(table.snapshots.first.snapshot_id)
      # ```
      def at_snapshot(snapshot_id : Int64) : IcebergTable
        IcebergTable.new(@inner.at_snapshot(snapshot_id))
      end

      # Returns a time-travel `IcebergTable` view pinned to the latest snapshot
      # committed at or before `timestamp_ms` (Unix epoch milliseconds).
      #
      # ```
      # past_view = table.as_of(Time.utc(2025, 1, 1).to_unix_ms)
      # ```
      def as_of(timestamp_ms : Int64) : IcebergTable
        IcebergTable.new(@inner.as_of(timestamp_ms))
      end

      # Reloads table metadata from storage and returns the refreshed `IcebergTableMetadata`.
      def refresh : IcebergTableMetadata
        @inner.refresh
      end

      # Returns the current Arrow schema of the table.
      def schema : Arrow::Schema
        @inner.schema
      end

      # Returns the current native `IcebergSchema` with Iceberg field IDs.
      def iceberg_schema : IcebergSchema
        @inner.iceberg_schema
      end

      # Returns all `IcebergSnapshot` entries recorded in the table metadata.
      def snapshots : Array(IcebergSnapshot)
        @inner.snapshots
      end

      # Resolves a specific `IcebergSnapshot` by `snapshot_id` or `as_of_timestamp_ms`,
      # or returns the current snapshot when both are `nil`.
      def snapshot(
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      ) : IcebergSnapshot?
        @inner.snapshot(snapshot_id: snapshot_id, as_of_timestamp_ms: as_of_timestamp_ms)
      end

      # Appends `batches` as a new Parquet data file in an atomic Iceberg snapshot
      # and returns the resulting `IcebergSnapshot`.
      #
      # ```
      # snap = table.append([batch], partition_values: {"region" => "us"})
      # ```
      def append(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        partition_values : Hash(String, String) = {} of String => String,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : IcebergSnapshot
        @inner.append_snapshot(
          batches,
          pool: pool,
          partition_values: partition_values,
          timestamp_ms: timestamp_ms,
          options: options,
        )
      end

      # Commits a new snapshot removing data files matching `file_paths` and
      # returns the resulting `IcebergSnapshot`.
      def delete_files(
        file_paths : Array(String),
        timestamp_ms : Int64? = nil,
      ) : IcebergSnapshot
        @inner.delete_files(file_paths, timestamp_ms: timestamp_ms)
      end

      # Registers an existing position-delete `DataFile` in a new snapshot and
      # returns the resulting `IcebergSnapshot`.
      def add_delete_file(
        delete_file : DataFile,
        timestamp_ms : Int64? = nil,
      ) : IcebergSnapshot
        @inner.add_delete_file(delete_file, timestamp_ms: timestamp_ms)
      end

      # Writes a Parquet position-delete file mapping each data file path in
      # `deletes` to its deleted row positions, returning the committed `IcebergSnapshot`.
      #
      # ```
      # snap = table.write_position_deletes({data_file.file_path => [0_i64, 5_i64]})
      # ```
      def write_position_deletes(
        deletes : Hash(String, Array(Int64)),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : IcebergSnapshot
        @inner.write_position_deletes(deletes, pool: pool, timestamp_ms: timestamp_ms, options: options)
      end

      # Evolves the table schema to `new_schema` and returns the updated `IcebergTableMetadata`.
      def evolve_schema(new_schema : Arrow::Schema) : IcebergTableMetadata
        @inner.evolve_schema(new_schema)
      end

      # Appends a new column `name` of `data_type` to the table schema and returns
      # the updated `IcebergTableMetadata`.
      #
      # ```
      # table.add_column("country", Arrow::DataType.utf8_view, nullable: true)
      # ```
      def add_column(
        name : String,
        data_type : Arrow::DataType,
        nullable : Bool = true,
        doc : String? = nil,
      ) : IcebergTableMetadata
        @inner.add_column(name, data_type, nullable: nullable, doc: doc)
      end

      # Returns active `DataFile`s for the target snapshot (defaulting to current),
      # pruned using QueryFlow `LogicalExpr` `filters`.
      def active_files(
        snapshot_id : Int64? = nil,
        filters : Enumerable(LogicalExpr) = [] of LogicalExpr,
        as_of_timestamp_ms : Int64? = nil,
      ) : Array(DataFile)
        preds = FilePruner.to_predicates(filters, schema)
        @inner.active_files(
          snapshot_id: snapshot_id,
          predicates: preds,
          as_of_timestamp_ms: as_of_timestamp_ms,
        )
      end

      # Returns active `DataFile`s for the target snapshot pruned using pre-translated
      # `predicates`.
      def active_files(
        snapshot_id : Int64? = nil,
        *,
        predicates : Enumerable(FilePredicate | Arrow::Parquet::RowGroupPredicate),
        as_of_timestamp_ms : Int64? = nil,
      ) : Array(DataFile)
        @inner.active_files(
          snapshot_id: snapshot_id,
          predicates: predicates,
          as_of_timestamp_ms: as_of_timestamp_ms,
        )
      end

      # Returns active position-delete `DataFile`s for the target snapshot.
      def active_delete_files(
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      ) : Array(DataFile)
        @inner.active_delete_files(snapshot_id: snapshot_id, as_of_timestamp_ms: as_of_timestamp_ms)
      end

      # Returns `Boundedness::Bounded` for Iceberg table scans.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Reports `FilterPushdown::Inexact` for predicates usable in Iceberg partition
      # and bounds pruning, and `FilterPushdown::Unsupported` otherwise.
      def supports_filter_pushdown(filters : Array(LogicalExpr)) : Array(FilterPushdown)
        filters.map do |f|
          if FilePruner.prunable_filter?(f)
            FilterPushdown::Inexact
          else
            FilterPushdown::Unsupported
          end
        end
      end

      # Builds an `IcebergScanExec` physical plan with optional `projection`,
      # pushed `filters`, and `fetch` row limit.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        preds = FilePruner.to_predicates(filters, schema)
        plan = @inner.plan_scan(projection: projection, predicates: preds, limit: fetch)
        IcebergScanExec.new(plan, filters, fetch)
      end
    end
  end

  # Reopens `Catalogs` to expose Apache Iceberg REST Catalog client, server, and schema adapters.
  module Catalogs
    # Alias for `Arrow::Iceberg::CatalogError`.
    alias CatalogError = Arrow::Iceberg::CatalogError
    # Alias for `Arrow::Iceberg::NotFoundError`.
    alias CatalogNotFoundError = Arrow::Iceberg::NotFoundError
    # Alias for `Arrow::Iceberg::ConflictError`.
    alias CatalogConflictError = Arrow::Iceberg::ConflictError
    # Alias for `Arrow::Iceberg::AlreadyExistsError`.
    alias CatalogAlreadyExistsError = Arrow::Iceberg::AlreadyExistsError
    # Alias for `Arrow::Iceberg::AuthError`.
    alias CatalogAuthError = Arrow::Iceberg::AuthError

    # Alias for `Arrow::Iceberg::RestEncoding`.
    alias IcebergRestEncoding = Arrow::Iceberg::RestEncoding
    # Alias for `Arrow::Iceberg::CatalogConfig`.
    alias IcebergCatalogConfig = Arrow::Iceberg::CatalogConfig
    # Alias for `Arrow::Iceberg::OAuthToken`.
    alias IcebergOAuthToken = Arrow::Iceberg::OAuthToken
    # Alias for `Arrow::Iceberg::TableIdentifier`.
    alias IcebergTableIdentifier = Arrow::Iceberg::TableIdentifier
    # Alias for `Arrow::Iceberg::TableRequirement`.
    alias IcebergTableRequirement = Arrow::Iceberg::TableRequirement
    # Alias for `Arrow::Iceberg::TableUpdate`.
    alias IcebergTableUpdate = Arrow::Iceberg::TableUpdate
    # Alias for `Arrow::Iceberg::LoadTableResponse`.
    alias IcebergLoadTableResponse = Arrow::Iceberg::LoadTableResponse
    # Alias for `Arrow::Iceberg::RestServer`.
    alias IcebergRestServer = Arrow::Iceberg::RestServer
    # Alias for `Arrow::Iceberg::RestServer`.
    alias RestServer = Arrow::Iceberg::RestServer
    # Alias for `Arrow::Iceberg::RestClient`.
    alias RestClient = Arrow::Iceberg::RestClient

    # `SchemaProvider` projecting an Iceberg REST Catalog namespace into QueryFlow SQL.
    class IcebergRestSchemaProvider
      include SchemaProvider

      # Parent `IcebergRestCatalog` owning this namespace.
      getter catalog : IcebergRestCatalog
      # Multi-part namespace path projected into QueryFlow SQL.
      getter namespace : Array(String)

      # Creates a schema provider for `namespace` backed by `catalog`.
      def initialize(@catalog : IcebergRestCatalog, @namespace : Array(String))
      end

      # Returns the table names registered under `#namespace`.
      def table_names : Array(String)
        @catalog.list_tables(@namespace).map(&.name)
      end

      # Loads `name` from `#namespace` as an `IcebergTable`, returning `nil` if not found.
      def table?(name : String) : TableProvider?
        @catalog.load_table(@namespace, name).as(TableProvider)
      rescue Arrow::Iceberg::NotFoundError
        nil
      end
    end

    # `CatalogProvider` wrapping `Arrow::Iceberg::RestClient` for federated SQL
    # queries against Apache Iceberg REST Catalog servers (and `IcebergRestServer`).
    #
    # ```
    # catalog = QueryFlow::Catalogs::IcebergRestCatalog.new("http://127.0.0.1:8181")
    # session.register_catalog("iceberg", catalog)
    # batches = session.collect(session.sql("SELECT * FROM iceberg.analytics.events LIMIT 10"))
    # batches.each(&.release)
    # ```
    class IcebergRestCatalog
      include CatalogProvider

      # Underlying `Arrow::Iceberg::RestClient` communicating with the REST server.
      getter client : Arrow::Iceberg::RestClient

      # Wraps an existing `Arrow::Iceberg::RestClient` as a QueryFlow `CatalogProvider`.
      def initialize(@client : Arrow::Iceberg::RestClient)
      end

      # Connects to an Apache Iceberg REST Catalog server at `base_url` with optional
      # `warehouse`, `prefix`, bearer `token` or OAuth2 client credentials, object-store
      # registry, custom HTTP `headers`, and request `timeout`.
      #
      # ```
      # catalog = QueryFlow::Catalogs::IcebergRestCatalog.new(
      #   "http://127.0.0.1:8181",
      #   warehouse: "s3://my-bucket/warehouse",
      #   token: ENV["ICEBERG_TOKEN"]?,
      # )
      # ```
      def initialize(
        base_url : String,
        warehouse : String? = nil,
        prefix : String? = nil,
        token : String? = nil,
        oauth_credential : String? = nil,
        client_id : String? = nil,
        client_secret : String? = nil,
        oauth_scope : String = "catalog",
        oauth_endpoint : String? = nil,
        object_stores : IOStore::ObjectStoreRegistry = IOStore::ObjectStoreRegistry.new,
        default_store : IOStore::ObjectStore? = nil,
        auto_fetch_config : Bool = true,
        headers : Hash(String, String) = {} of String => String,
        timeout : Time::Span = 30.seconds,
      )
        @client = Arrow::Iceberg::RestClient.new(
          base_url: base_url,
          warehouse: warehouse,
          prefix: prefix,
          token: token,
          oauth_credential: oauth_credential,
          client_id: client_id,
          client_secret: client_secret,
          oauth_scope: oauth_scope,
          oauth_endpoint: oauth_endpoint,
          object_stores: object_stores,
          default_store: default_store,
          auto_fetch_config: auto_fetch_config,
          headers: headers,
          timeout: timeout,
        )
      end

      # Returns the base URL of the Iceberg REST Catalog server.
      def base_url : String
        @client.base_url
      end

      # Returns the configured warehouse identifier, if any.
      def warehouse : String?
        @client.warehouse
      end

      # Returns the resolved API route prefix reported by the server, if any.
      def prefix : String?
        @client.prefix
      end

      # Returns the cached `IcebergCatalogConfig` fetched from `/v1/config`, or `nil`.
      def config : IcebergCatalogConfig?
        @client.catalog_config
      end

      # Fetches and caches server configuration from `/v1/config`.
      def fetch_config : IcebergCatalogConfig
        @client.config
      end

      # Requests a fresh OAuth2 bearer token from the catalog's token endpoint.
      def authenticate! : IcebergOAuthToken
        @client.authenticate!
      end

      # Returns the currently cached `IcebergOAuthToken`, or `nil` if unauthenticated.
      def current_oauth_token : IcebergOAuthToken?
        @client.current_oauth_token
      end

      # Lists namespaces under `parent` (or top-level namespaces when `parent` is `nil`).
      def list_namespaces(parent : Array(String) | String | Nil = nil) : Array(Array(String))
        @client.list_namespaces(parent)
      end

      # Creates `namespace` with optional `properties` and returns the stored properties.
      def create_namespace(
        namespace : Array(String) | String,
        properties : Hash(String, String) = {} of String => String,
      ) : Hash(String, String)
        @client.create_namespace(namespace, properties)
      end

      # Loads the metadata properties map for `namespace`.
      def load_namespace_metadata(namespace : Array(String) | String) : Hash(String, String)
        @client.load_namespace_metadata(namespace)
      end

      # Returns `true` if `namespace` exists in the catalog.
      def namespace_exists?(namespace : Array(String) | String) : Bool
        @client.namespace_exists?(namespace)
      end

      # Drops an empty `namespace` from the catalog.
      def drop_namespace(namespace : Array(String) | String) : Nil
        @client.drop_namespace(namespace)
      end

      # Lists all `IcebergTableIdentifier`s registered in `namespace`.
      def list_tables(namespace : Array(String) | String) : Array(IcebergTableIdentifier)
        @client.list_table_identifiers(namespace)
      end

      # Returns `true` if table `name` exists inside `namespace`.
      def table_exists?(namespace : Array(String) | String, name : String) : Bool
        @client.table_exists?(namespace, name)
      end

      # Creates a new Iceberg table `name` in `namespace` with `schema` and optional
      # `location`, `partition_spec`, and `properties`.
      def create_table(
        namespace : Array(String) | String,
        name : String,
        schema : Arrow::Schema | Iceberg::IcebergSchema,
        location : String? = nil,
        partition_spec : Iceberg::IcebergPartitionSpec? = nil,
        properties : Hash(String, String) = {} of String => String,
      ) : IcebergLoadTableResponse
        @client.create_table(
          namespace,
          name,
          schema,
          location: location,
          partition_spec: partition_spec,
          properties: properties,
        )
      end

      # Fetches the raw `IcebergLoadTableResponse` metadata payload for `namespace.name`.
      def load_table_metadata(namespace : Array(String) | String, name : String) : IcebergLoadTableResponse
        @client.load_table(namespace, name)
      end

      # Loads `namespace.name` as a queryable `Iceberg::IcebergTable`, optionally
      # pinned to `snapshot_id` or `as_of_timestamp_ms` for time-travel reads.
      #
      # ```
      # events = catalog.load_table("analytics", "events")
      # ```
      def load_table(
        namespace : Array(String) | String,
        name : String,
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      ) : Iceberg::IcebergTable
        Iceberg::IcebergTable.new(@client.open_table(
          namespace,
          name,
          snapshot_id: snapshot_id,
          as_of_timestamp_ms: as_of_timestamp_ms,
        ))
      end

      # Atomically commits `updates` to `namespace.name` guarded by `requirements`,
      # returning the updated `IcebergLoadTableResponse`.
      def commit_table(
        namespace : Array(String) | String,
        name : String,
        requirements : Array(IcebergTableRequirement),
        updates : Array(IcebergTableUpdate),
      ) : IcebergLoadTableResponse
        @client.commit_table(namespace, name, requirements, updates)
      end

      # Writes `batches` to Parquet data files and commits them to `namespace.name`
      # via the REST catalog, returning the updated `IcebergLoadTableResponse`.
      def append_batches(
        namespace : Array(String) | String,
        name : String,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        partition_values : Hash(String, String) = {} of String => String,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : IcebergLoadTableResponse
        @client.append_batches(
          namespace,
          name,
          batches,
          pool: pool,
          partition_values: partition_values,
          timestamp_ms: timestamp_ms,
          options: options,
        )
      end

      # Drops table `name` from `namespace`, optionally requesting physical data file
      # deletion when `purge_requested` is `true`.
      def drop_table(
        namespace : Array(String) | String,
        name : String,
        purge_requested : Bool = false,
      ) : Nil
        @client.drop_table(namespace, name, purge_requested: purge_requested)
      end

      # Renames `source_namespace.source_name` to `dest_namespace.dest_name`.
      def rename_table(
        source_namespace : Array(String) | String,
        source_name : String,
        dest_namespace : Array(String) | String,
        dest_name : String,
      ) : Nil
        @client.rename_table(source_namespace, source_name, dest_namespace, dest_name)
      end

      # Returns all top-level namespace names exposed as SQL schemas in this catalog.
      def schema_names : Array(String)
        list_namespaces.map do |ns|
          ns.size == 1 ? ns[0] : ns.join(IcebergRestEncoding::NAMESPACE_SEPARATOR)
        end
      end

      # Resolves `name` to an `IcebergRestSchemaProvider`, or returns `nil` if the
      # namespace does not exist.
      def schema?(name : String) : SchemaProvider?
        ns = IcebergRestEncoding.normalize_namespace(name)
        return nil unless namespace_exists?(ns)
        IcebergRestSchemaProvider.new(self, ns)
      end
    end
  end

  # Reopens `Session` to expose Apache Iceberg registration and export helpers.
  class Session
    # Registers an Apache Iceberg v2 table at `uri` (optionally pinned to
    # `snapshot_id` or `as_of_timestamp_ms` for time-travel queries).
    #
    # ```
    # session = QueryFlow::Session.new
    # session.register_iceberg("events", "file:///warehouse/events")
    # ```
    def register_iceberg(
      name : String,
      uri : String,
      snapshot_id : Int64? = nil,
      as_of_timestamp_ms : Int64? = nil,
    ) : Iceberg::IcebergTable
      store, path = @object_stores.resolve(uri)
      tbl = Iceberg::IcebergTable.open(
        store,
        path,
        snapshot_id: snapshot_id,
        as_of_timestamp_ms: as_of_timestamp_ms,
      )
      register_table(name, tbl)
      tbl
    end

    # Materializes `plan` and writes it to an Apache Iceberg v2 table at `uri`
    # (creating the table if it does not yet exist, otherwise appending a new
    # snapshot), returning the number of rows written.
    #
    # ```
    # rows = session.write_iceberg(session.sql("SELECT * FROM source"), "file:///warehouse/events")
    # ```
    def write_iceberg(
      plan : LogicalPlan | LogicalPlanBuilder,
      uri : String,
      partition_spec : Arrow::Iceberg::IcebergPartitionSpec? = nil,
      partition_values : Hash(String, String) = {} of String => String,
      options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
    ) : Int64
      store, path = @object_stores.resolve(uri)
      stream = execute_stream(plan)
      batches = stream.collect_batches
      rows = batches.sum(&.row_count.to_i64)
      begin
        tbl = begin
          Iceberg::IcebergTable.open(store, path)
        rescue Arrow::Iceberg::NotFoundError | ::ObjectStore::NotFoundError | Arrow::Error
          Iceberg::IcebergTable.create(store, path, stream.schema, partition_spec: partition_spec)
        end
        tbl.append(batches, pool: memory_pool, partition_values: partition_values, options: options)
      ensure
        batches.each(&.release)
      end
      rows
    end
  end
end
