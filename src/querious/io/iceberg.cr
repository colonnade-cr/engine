require "arrow-iceberg"
require "./object_store_compat"
require "./parquet"
require "../catalog/table_provider"
require "../catalog/catalog"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module Querious
  module Iceberg
    alias CatalogError = Arrow::Iceberg::CatalogError
    alias NotFoundError = Arrow::Iceberg::NotFoundError
    alias ConflictError = Arrow::Iceberg::ConflictError
    alias AlreadyExistsError = Arrow::Iceberg::AlreadyExistsError
    alias AuthError = Arrow::Iceberg::AuthError
    alias ScalarValue = Arrow::Iceberg::ScalarValue
    alias IcebergField = Arrow::Iceberg::IcebergField
    alias IcebergSchema = Arrow::Iceberg::IcebergSchema
    alias PartitionTransform = Arrow::Iceberg::PartitionTransform
    alias PartitionField = Arrow::Iceberg::PartitionField
    alias IcebergPartitionField = Arrow::Iceberg::IcebergPartitionField
    alias IcebergPartitionSpec = Arrow::Iceberg::IcebergPartitionSpec
    alias PartitionSpec = Arrow::Iceberg::PartitionSpec
    alias BoundsCodec = Arrow::Iceberg::BoundsCodec
    alias DataFile = Arrow::Iceberg::DataFile
    alias ManifestEntryStatus = Arrow::Iceberg::ManifestEntryStatus
    alias ManifestEntry = Arrow::Iceberg::ManifestEntry
    alias ManifestFile = Arrow::Iceberg::ManifestFile
    alias ManifestList = Arrow::Iceberg::ManifestList
    alias IcebergSnapshot = Arrow::Iceberg::IcebergSnapshot
    alias Snapshot = Arrow::Iceberg::Snapshot
    alias IcebergTableMetadata = Arrow::Iceberg::IcebergTableMetadata
    alias TableMetadata = Arrow::Iceberg::TableMetadata
    alias PredicateOp = Arrow::Iceberg::PredicateOp
    alias FilePredicate = Arrow::Iceberg::FilePredicate
    alias StatsCollector = Arrow::Iceberg::StatsCollector
    alias CachedParquetMeta = Arrow::Iceberg::CachedParquetMeta
    alias ParquetMetaCache = Arrow::Iceberg::ParquetMetaCache
    alias ScanPlan = Arrow::Iceberg::ScanPlan
    alias DirectIcebergStream = Arrow::Iceberg::DirectIcebergStream
    alias RestEncoding = Arrow::Iceberg::RestEncoding
    alias CatalogConfig = Arrow::Iceberg::CatalogConfig
    alias OAuthToken = Arrow::Iceberg::OAuthToken
    alias TableIdentifier = Arrow::Iceberg::TableIdentifier
    alias TableRequirement = Arrow::Iceberg::TableRequirement
    alias TableUpdate = Arrow::Iceberg::TableUpdate
    alias LoadTableResponse = Arrow::Iceberg::LoadTableResponse
    alias RestClient = Arrow::Iceberg::RestClient
    alias RestServer = Arrow::Iceberg::RestServer

    # Bridges `Querious::LogicalExpr` predicates to pure `Arrow::Iceberg::FilePredicate`s
    # and delegates partition + min/max bounds file pruning to `Arrow::Iceberg::FilePruner`.
    module FilePruner
      extend self

      def to_predicates(
        filters : Enumerable(LogicalExpr),
        schema : Arrow::Schema,
      ) : Array(Arrow::Iceberg::FilePredicate)
        out = Array(Arrow::Iceberg::FilePredicate).new
        filters.each do |f|
          if pred = expr_to_predicate(f, schema)
            out << pred
          end
        end
        out
      end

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

      def can_prune?(
        data_file : DataFile,
        schema : IcebergSchema,
        partition_spec : IcebergPartitionSpec,
        predicates : Enumerable(Arrow::Iceberg::FilePredicate | Arrow::Parquet::RowGroupPredicate),
      ) : Bool
        Arrow::Iceberg::FilePruner.can_prune?(data_file, schema, partition_spec, predicates)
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

      private def expr_to_predicate(
        expr : LogicalExpr,
        schema : Arrow::Schema,
      ) : Arrow::Iceberg::FilePredicate?
        case expr
        when BinaryExpr
          if expr.op.and?
            lp = expr_to_predicate(expr.left, schema)
            rp = expr_to_predicate(expr.right, schema)
            return Arrow::Iceberg::FilePredicate.and(lp, rp) if lp && rp
            return lp || rp
          elsif expr.op.or?
            lp = expr_to_predicate(expr.left, schema)
            rp = expr_to_predicate(expr.right, schema)
            return Arrow::Iceberg::FilePredicate.or(lp, rp) if lp && rp
            return nil
          end
          return nil unless expr.op.comparison?

          col_name : String? = nil
          lit : Querious::ScalarValue? = nil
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
          sv = scalar_to_iceberg_value(lit, schema[col_idx].data_type)
          return nil if sv.nil?
          Arrow::Iceberg::FilePredicate.new(
            Arrow::Iceberg::FilePredicate::Kind::Compare,
            column: col_name,
            op: pred_op,
            value: sv,
          )
        when InListExpr
          return nil if expr.negated?
          col_expr = expr.expr.as?(ColumnExpr)
          return nil unless col_expr
          return nil if expr.list.empty?
          col_idx = schema.index_of?(col_expr.name)
          return nil unless col_idx
          dt = schema[col_idx].data_type

          vals = Array(Arrow::Iceberg::ScalarValue).new(expr.list.size)
          expr.list.each do |item|
            lit_expr = item.as?(LiteralExpr)
            return nil unless lit_expr
            next if lit_expr.value.null?
            sv = scalar_to_iceberg_value(lit_expr.value, dt)
            return nil if sv.nil?
            vals << sv
          end
          return nil if vals.empty?
          Arrow::Iceberg::FilePredicate.in_list(col_expr.name, vals)
        else
          nil
        end
      end

      private def to_predicate_op(op : BinaryOp) : Arrow::Iceberg::PredicateOp?
        case op
        when .eq?  then Arrow::Iceberg::PredicateOp::Eq
        when .neq? then Arrow::Iceberg::PredicateOp::Neq
        when .lt?  then Arrow::Iceberg::PredicateOp::Lt
        when .lte? then Arrow::Iceberg::PredicateOp::Lte
        when .gt?  then Arrow::Iceberg::PredicateOp::Gt
        when .gte? then Arrow::Iceberg::PredicateOp::Gte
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

      private def scalar_to_iceberg_value(
        lit : Querious::ScalarValue,
        dt : Arrow::DataType,
      ) : Arrow::Iceberg::ScalarValue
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

    private class IcebergRecordBatchStream < RecordBatchStream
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

    # Physical scan operator over an Apache Iceberg v2 `ScanPlan`, supporting
    # partition & min/max stats pruning, schema evolution null-fill, position-delete
    # filtering, projection pushdown, parallel decoding, and fetch limits.
    class IcebergScanExec < ExecutionPlan
      getter plan : Arrow::Iceberg::ScanPlan
      getter filters : Array(LogicalExpr)
      getter fetch : Int64?

      def initialize(
        @plan : Arrow::Iceberg::ScanPlan,
        @filters : Array(LogicalExpr) = [] of LogicalExpr,
        @fetch : Int64? = nil,
      )
      end

      def store : IOStore::ObjectStore
        @plan.store
      end

      def table_path : String
        @plan.table_path
      end

      def snapshot_id : Int64?
        @plan.snapshot_id
      end

      def full_schema : Arrow::Schema
        @plan.full_schema
      end

      def schema : Arrow::Schema
        @plan.schema
      end

      def active_files : Array(DataFile)
        @plan.active_files
      end

      def delete_files : Array(DataFile)
        @plan.delete_files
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
        raise ArgumentError.new("IcebergScanExec only has 1 partition, got #{partition}") unless partition == 0

        stream = @plan.open_stream(pool: context.memory_pool, cancellation: context.cancellation)
        IcebergRecordBatchStream.new(stream, context)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, @plan.describe.sub(/\AIcebergScan:/, "IcebergScanExec:"))
      end
    end

    # Apache Iceberg v2 `TableProvider` wrapping `Arrow::Iceberg::IcebergTable`
    # with projection pushdown, partition & min/max stats pruning, position deletes,
    # schema evolution, time-travel, and limit pushdown.
    class IcebergTable
      include TableProvider

      getter inner : Arrow::Iceberg::IcebergTable

      def initialize(@inner : Arrow::Iceberg::IcebergTable)
      end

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

      def store : IOStore::ObjectStore
        @inner.store
      end

      def table_path : String
        @inner.table_path
      end

      def metadata : IcebergTableMetadata
        @inner.metadata
      end

      def pinned_snapshot_id : Int64?
        @inner.pinned_snapshot_id
      end

      def pinned_as_of_timestamp_ms : Int64?
        @inner.pinned_as_of_timestamp_ms
      end

      def at_snapshot(snapshot_id : Int64) : IcebergTable
        IcebergTable.new(@inner.at_snapshot(snapshot_id))
      end

      def as_of(timestamp_ms : Int64) : IcebergTable
        IcebergTable.new(@inner.as_of(timestamp_ms))
      end

      def refresh : IcebergTableMetadata
        @inner.refresh
      end

      def schema : Arrow::Schema
        @inner.schema
      end

      def iceberg_schema : IcebergSchema
        @inner.iceberg_schema
      end

      def snapshots : Array(IcebergSnapshot)
        @inner.snapshots
      end

      def snapshot(
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      ) : IcebergSnapshot?
        @inner.snapshot(snapshot_id: snapshot_id, as_of_timestamp_ms: as_of_timestamp_ms)
      end

      def append(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        partition_values : Hash(String, String) = {} of String => String,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : IcebergSnapshot
        @inner.append(
          batches,
          pool: pool,
          partition_values: partition_values,
          timestamp_ms: timestamp_ms,
          options: options,
        )
      end

      def delete_files(
        file_paths : Array(String),
        timestamp_ms : Int64? = nil,
      ) : IcebergSnapshot
        @inner.delete_files(file_paths, timestamp_ms: timestamp_ms)
      end

      def add_delete_file(
        delete_file : DataFile,
        timestamp_ms : Int64? = nil,
      ) : IcebergSnapshot
        @inner.add_delete_file(delete_file, timestamp_ms: timestamp_ms)
      end

      def write_position_deletes(
        deletes : Hash(String, Array(Int64)),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        timestamp_ms : Int64? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
      ) : IcebergSnapshot
        @inner.write_position_deletes(deletes, pool: pool, timestamp_ms: timestamp_ms, options: options)
      end

      def evolve_schema(new_schema : Arrow::Schema) : IcebergTableMetadata
        @inner.evolve_schema(new_schema)
      end

      def add_column(
        name : String,
        data_type : Arrow::DataType,
        nullable : Bool = true,
        doc : String? = nil,
      ) : IcebergTableMetadata
        @inner.add_column(name, data_type, nullable: nullable, doc: doc)
      end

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

      def active_delete_files(
        snapshot_id : Int64? = nil,
        as_of_timestamp_ms : Int64? = nil,
      ) : Array(DataFile)
        @inner.active_delete_files(snapshot_id: snapshot_id, as_of_timestamp_ms: as_of_timestamp_ms)
      end

      def boundedness : Boundedness
        Boundedness::Bounded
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
        plan = @inner.plan_scan(projection: projection, predicates: preds, limit: fetch)
        IcebergScanExec.new(plan, filters, fetch)
      end
    end
  end

  module Catalogs
    alias CatalogError = Arrow::Iceberg::CatalogError
    alias CatalogNotFoundError = Arrow::Iceberg::NotFoundError
    alias CatalogConflictError = Arrow::Iceberg::ConflictError
    alias CatalogAlreadyExistsError = Arrow::Iceberg::AlreadyExistsError
    alias CatalogAuthError = Arrow::Iceberg::AuthError

    alias IcebergRestEncoding = Arrow::Iceberg::RestEncoding
    alias IcebergCatalogConfig = Arrow::Iceberg::CatalogConfig
    alias IcebergOAuthToken = Arrow::Iceberg::OAuthToken
    alias IcebergTableIdentifier = Arrow::Iceberg::TableIdentifier
    alias IcebergTableRequirement = Arrow::Iceberg::TableRequirement
    alias IcebergTableUpdate = Arrow::Iceberg::TableUpdate
    alias IcebergLoadTableResponse = Arrow::Iceberg::LoadTableResponse
    alias IcebergRestServer = Arrow::Iceberg::RestServer
    alias RestServer = Arrow::Iceberg::RestServer
    alias RestClient = Arrow::Iceberg::RestClient

    # `SchemaProvider` projecting an Iceberg REST Catalog namespace into Querious SQL.
    class IcebergRestSchemaProvider
      include SchemaProvider

      getter catalog : IcebergRestCatalog
      getter namespace : Array(String)

      def initialize(@catalog : IcebergRestCatalog, @namespace : Array(String))
      end

      def table_names : Array(String)
        @catalog.list_tables(@namespace).map(&.name)
      end

      def table?(name : String) : TableProvider?
        @catalog.load_table(@namespace, name).as(TableProvider)
      rescue Arrow::Iceberg::NotFoundError
        nil
      end
    end

    # `CatalogProvider` wrapping `Arrow::Iceberg::RestClient` for federated SQL
    # queries against Apache Iceberg REST Catalog servers (and `IcebergRestServer`).
    class IcebergRestCatalog
      include CatalogProvider

      getter client : Arrow::Iceberg::RestClient

      def initialize(@client : Arrow::Iceberg::RestClient)
      end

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

      def base_url : String
        @client.base_url
      end

      def warehouse : String?
        @client.warehouse
      end

      def prefix : String?
        @client.prefix
      end

      def config : IcebergCatalogConfig?
        @client.catalog_config
      end

      def fetch_config : IcebergCatalogConfig
        @client.config
      end

      def authenticate! : IcebergOAuthToken
        @client.authenticate!
      end

      def current_oauth_token : IcebergOAuthToken?
        @client.current_oauth_token
      end

      def list_namespaces(parent : Array(String) | String | Nil = nil) : Array(Array(String))
        @client.list_namespaces(parent)
      end

      def create_namespace(
        namespace : Array(String) | String,
        properties : Hash(String, String) = {} of String => String,
      ) : Hash(String, String)
        @client.create_namespace(namespace, properties)
      end

      def load_namespace_metadata(namespace : Array(String) | String) : Hash(String, String)
        @client.load_namespace_metadata(namespace)
      end

      def namespace_exists?(namespace : Array(String) | String) : Bool
        @client.namespace_exists?(namespace)
      end

      def drop_namespace(namespace : Array(String) | String) : Nil
        @client.drop_namespace(namespace)
      end

      def list_tables(namespace : Array(String) | String) : Array(IcebergTableIdentifier)
        @client.list_tables(namespace)
      end

      def table_exists?(namespace : Array(String) | String, name : String) : Bool
        @client.table_exists?(namespace, name)
      end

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

      def load_table_metadata(namespace : Array(String) | String, name : String) : IcebergLoadTableResponse
        @client.load_table(namespace, name)
      end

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

      def commit_table(
        namespace : Array(String) | String,
        name : String,
        requirements : Array(IcebergTableRequirement),
        updates : Array(IcebergTableUpdate),
      ) : IcebergLoadTableResponse
        @client.commit_table(namespace, name, requirements, updates)
      end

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

      def drop_table(
        namespace : Array(String) | String,
        name : String,
        purge_requested : Bool = false,
      ) : Nil
        @client.drop_table(namespace, name, purge_requested: purge_requested)
      end

      def rename_table(
        source_namespace : Array(String) | String,
        source_name : String,
        dest_namespace : Array(String) | String,
        dest_name : String,
      ) : Nil
        @client.rename_table(source_namespace, source_name, dest_namespace, dest_name)
      end

      # `Querious::CatalogProvider` implementation
      def schema_names : Array(String)
        list_namespaces.map do |ns|
          ns.size == 1 ? ns[0] : ns.join(IcebergRestEncoding::NAMESPACE_SEPARATOR)
        end
      end

      def schema?(name : String) : SchemaProvider?
        ns = IcebergRestEncoding.normalize_namespace(name)
        return nil unless namespace_exists?(ns)
        IcebergRestSchemaProvider.new(self, ns)
      end
    end
  end

  class Session
    # Registers an Apache Iceberg v2 table at `uri` (optionally pinned to
    # `snapshot_id` or `as_of_timestamp_ms` for time-travel queries).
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
