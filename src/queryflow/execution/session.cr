require "sync"
require "../expr/plan_builder"
require "../expr/udf"
require "../optimizer/rules"
require "../catalog/catalog"
require "../catalog/tables"
require "../catalog/information_schema"
require "../physical_plan/sources"
require "../physical_plan/operators"
require "../physical_plan/set_ops"
require "../physical_plan/unnest"
require "../physical_plan/hash_aggregate"
require "../physical_plan/distinct_aggregates"
require "../physical_plan/hash_join"
require "../physical_plan/symmetric_hash_join"
require "../physical_plan/sort"
require "../physical_plan/external_sort"
require "../physical_plan/window"
require "../physical_plan/repartition"
require "../physical_plan/values"
require "../physical_plan/advanced_operators"
require "../physical_optimizer/physical_optimizer"
require "../io/csv"
require "../io/ipc"
require "../sql/planner"
require "./dataframe"
require "./sql_param_cache"

module QueryFlow
  # Translates an optimized `LogicalPlan` into an executable `ExecutionPlan`.
  #
  # ```
  # planner = QueryFlow::PhysicalPlanner.new
  # phys_plan = planner.create_physical_plan(opt_plan, runtime_env, config)
  # ```
  class PhysicalPlanner
    # Selection-vector density threshold below which `FilterExec` compacts batches.
    getter compact_threshold : Float64

    # Creates a `PhysicalPlanner` with the given filter compaction threshold.
    def initialize(@compact_threshold : Float64 = 0.25)
    end

    # Lowers a `LogicalPlan` tree into a physical `ExecutionPlan` tree.
    def create_physical_plan(
      plan : LogicalPlan,
      runtime_env : RuntimeEnv? = nil,
      config : SessionConfig? = nil,
    ) : ExecutionPlan
      case plan
      when Plan::EmptyRelation
        if plan.produce_one_row?
          Physical::SingleRowExec.new(plan.schema)
        else
          Physical::EmptyExec.new(plan.schema)
        end
      when Plan::ExplainPlan
        Physical::ExplainExec.new(plan.schema, plan.rows)
      when Plan::TableScan
        exec = plan.provider.scan(plan.projection, plan.filters, plan.fetch)
        if exec.statistics.nil? && plan.filters.empty? && plan.fetch.nil? && (stats = plan.provider.statistics)
          exec.override_statistics = stats
        end
        exec
      when Plan::Values
        empty_schema = Arrow::Schema.new([] of Arrow::Field)
        phys_rows = plan.rows.map do |row|
          row.map { |e| PhysicalExprCompiler.compile(e, empty_schema) }
        end
        Physical::ValuesExec.new(plan.schema, phys_rows)
      when Plan::ScalarSubqueryCheck
        Physical::ScalarSubqueryCheckExec.new(create_physical_plan(plan.input, runtime_env, config))
      when Plan::RecursiveCte
        Physical::RecursiveCteExec.new(
          plan.name,
          create_physical_plan(plan.anchor, runtime_env, config),
          create_physical_plan(plan.recursive_term, runtime_env, config),
          plan.working_table,
          plan.distinct?,
          plan.max_iterations,
        )
      when Plan::Filter
        build_filter(plan, runtime_env, config)
      when Plan::Projection
        build_projection(plan, runtime_env, config)
      when Plan::Limit
        Physical::LimitExec.new(create_physical_plan(plan.input, runtime_env, config), plan.skip, plan.fetch)
      when Plan::WatermarkAssign
        build_watermark(plan, runtime_env, config)
      when Plan::Aggregate
        build_aggregate(plan, runtime_env, config)
      when Plan::Join
        build_join(plan, runtime_env, config)
      when Plan::CrossJoin
        left_exec = create_physical_plan(plan.left, runtime_env, config)
        right_exec = create_physical_plan(plan.right, runtime_env, config)
        Physical::CrossJoinExec.new(left_exec, right_exec, plan.schema)
      when Plan::Distinct
        build_distinct(plan, runtime_env, config)
      when Plan::SetOp
        left_exec = create_physical_plan(plan.left, runtime_env, config)
        right_exec = create_physical_plan(plan.right, runtime_env, config)
        Physical::SetOpExec.create(left_exec, right_exec, plan.kind, plan.schema, all: plan.all?)
      when Plan::Unnest
        input_exec = create_physical_plan(plan.input, runtime_env, config)
        col_idx = input_exec.schema.index_of(plan.column_name)
        Physical::UnnestExec.new(input_exec, col_idx, plan.output_name)
      when Plan::SharedCte
        input_exec = create_physical_plan(plan.input, runtime_env, config)
        Physical::SharedCteExec.new(plan.name, input_exec, plan.cte_id, plan.consumer_count)
      when Plan::Sort
        build_sort(plan, runtime_env, config)
      when Plan::Window
        build_window(plan, runtime_env, config)
      else
        raise UnsupportedError.new("PhysicalPlanner does not support #{plan.class}")
      end
    end

    # Lowers a `Plan::Filter` node into a `Physical::FilterExec`.
    private def build_filter(plan : Plan::Filter, runtime_env : RuntimeEnv?, config : SessionConfig?) : ExecutionPlan
      input_exec = create_physical_plan(plan.input, runtime_env, config)
      pred = PhysicalExprCompiler.compile(plan.predicate, input_exec.schema)
      Physical::FilterExec.new(input_exec, pred, @compact_threshold)
    end

    # Lowers a `Plan::Projection` node into a `Physical::ProjectionExec`.
    private def build_projection(plan : Plan::Projection, runtime_env : RuntimeEnv?, config : SessionConfig?) : ExecutionPlan
      input_exec = create_physical_plan(plan.input, runtime_env, config)
      in_schema = input_exec.schema
      exprs = Array(PhysicalExpr).new(plan.exprs.size)
      plan.exprs.each { |e| exprs << PhysicalExprCompiler.compile(e, in_schema) }
      Physical::ProjectionExec.new(input_exec, exprs, plan.schema)
    end

    # Lowers a `Plan::WatermarkAssign` node into a `Physical::WatermarkExec`.
    private def build_watermark(plan : Plan::WatermarkAssign, runtime_env : RuntimeEnv?, config : SessionConfig?) : ExecutionPlan
      input_exec = create_physical_plan(plan.input, runtime_env, config)
      col_idx = input_exec.schema.index_of(plan.column)
      Physical::WatermarkExec.new(input_exec, plan.column, col_idx, plan.max_out_of_orderness_ns)
    end

    # Lowers a `Plan::Distinct` node into a keyless `Physical::HashAggregateExec`.
    private def build_distinct(plan : Plan::Distinct, runtime_env : RuntimeEnv?, config : SessionConfig?) : ExecutionPlan
      input_exec = create_physical_plan(plan.input, runtime_env, config)
      in_schema = input_exec.schema
      group_exprs = Array(PhysicalExpr).new(in_schema.size) do |i|
        f = in_schema[i]
        PhysicalColumn.new(f.name, i, f.data_type, f.nullable?).as(PhysicalExpr)
      end
      Physical::HashAggregateExec.new(
        input_exec, group_exprs, [] of Physical::PhysicalAggregateSpec, plan.schema
      )
    end

    # Lowers a `Plan::Aggregate` node into a `Physical::HashAggregateExec` (with distinct-aggregate rewriting when applicable).
    private def build_aggregate(plan : Plan::Aggregate, runtime_env : RuntimeEnv?, config : SessionConfig?) : ExecutionPlan
      input_exec = create_physical_plan(plan.input, runtime_env, config)
      in_schema = input_exec.schema
      group_exprs = Array(PhysicalExpr).new(plan.group_exprs.size)
      plan.group_exprs.each do |g|
        group_exprs << PhysicalExprCompiler.compile(g, in_schema)
      end

      aggr_specs = Array(Physical::PhysicalAggregateSpec).new(plan.aggr_exprs.size)
      plan.aggr_exprs.each do |a|
        unwrapped = a.is_a?(AliasExpr) ? a.expr.as(AggregateExpr) : a.as(AggregateExpr)
        arg_phys = if e = unwrapped.expr
                     PhysicalExprCompiler.compile(e, in_schema)
                   else
                     nil
                   end
        second_phys = if se = unwrapped.second_expr
                        PhysicalExprCompiler.compile(se, in_schema)
                      else
                        nil
                      end
        filter_phys = if fe = unwrapped.filter
                        PhysicalExprCompiler.compile(fe, in_schema)
                      else
                        nil
                      end
        order_phys = Array({PhysicalExpr, Bool, Bool}).new(unwrapped.order_by.size)
        unwrapped.order_by.each do |oe, asc, nf|
          order_phys << {PhysicalExprCompiler.compile(oe, in_schema).as(PhysicalExpr), asc, nf}
        end
        aggr_specs << Physical::PhysicalAggregateSpec.new(
          unwrapped.func,
          arg_phys,
          a.output_name,
          quantile: unwrapped.quantile,
          delimiter: unwrapped.delimiter,
          second_arg_expr: second_phys,
          filter_expr: filter_phys,
          order_by: order_phys,
          udaf: unwrapped.udaf,
        )
      end
      if plan.window.nil? && plan.emit_mode.final? && (split = Physical::DistinctAggregates.rewrite(input_exec, group_exprs, aggr_specs))
        input_exec, group_exprs, aggr_specs = split
      end
      Physical::HashAggregateExec.new(
        input_exec, group_exprs, aggr_specs, plan.schema, plan.window, Physical::AggregateMode::Single, plan.emit_mode
      )
    end

    # Lowers a `Plan::Join` node into `SymmetricHashJoinExec`, `NestedLoopJoinExec`, or `HashJoinExec`.
    private def build_join(plan : Plan::Join, runtime_env : RuntimeEnv?, config : SessionConfig?) : ExecutionPlan
      left_exec = create_physical_plan(plan.left, runtime_env, config)
      right_exec = create_physical_plan(plan.right, runtime_env, config)
      left_keys = plan.on.map { |lk, _| left_exec.schema.index_of(lk) }
      right_keys = plan.on.map { |_, rk| right_exec.schema.index_of(rk) }

      if plan.interval || right_exec.boundedness.unbounded?
        unless plan.join_type.inner?
          raise UnsupportedError.new("SymmetricHashJoinExec currently supports Inner joins, got #{plan.join_type}")
        end
        Physical::SymmetricHashJoinExec.new(
          left_exec, right_exec, left_keys, right_keys, plan.schema, plan.interval
        )
      elsif plan.on.empty?
        filter_schema = plan.filter_schema
        predicate = plan.filter || LiteralExpr.new(ScalarValue.from(true))
        phys_pred = PhysicalExprCompiler.compile(predicate, filter_schema)
        Physical::NestedLoopJoinExec.new(
          left_exec, right_exec, phys_pred, plan.join_type, plan.schema, filter_schema
        )
      else
        unless plan.join_type.inner?
          return Physical::HashJoinExec.new(
            left_exec, right_exec, left_keys, right_keys, plan.join_type, plan.schema,
            filter: Physical::JoinFilter.for(plan, left_exec.schema, right_exec.schema)
          )
        end
        # Filtering the output instead lets inner joins use the fastest probe paths.
        hj = Physical::HashJoinExec.new(
          left_exec, right_exec, left_keys, right_keys, plan.join_type, plan.schema
        )
        if f = plan.filter
          phys_pred = PhysicalExprCompiler.compile(f, hj.schema)
          Physical::FilterExec.new(hj, phys_pred, @compact_threshold)
        else
          hj
        end
      end
    end

    # Lowers a `Plan::Sort` node into `ExternalSortExec` (when spill is configured) or in-memory `SortExec`.
    private def build_sort(plan : Plan::Sort, runtime_env : RuntimeEnv?, config : SessionConfig?) : ExecutionPlan
      input_exec = create_physical_plan(plan.input, runtime_env, config)
      in_schema = input_exec.schema
      sort_exprs = Array(Physical::PhysicalSortExpr).new(plan.exprs.size)
      plan.exprs.each do |se|
        sort_exprs << Physical::PhysicalSortExpr.new(
          PhysicalExprCompiler.compile(se.expr, in_schema),
          asc: se.asc?,
          nulls_first: se.nulls_first?
        )
      end

      dm = runtime_env.try(&.disk_manager)
      budget = config.try(&.spill_memory_budget) || runtime_env.try(&.spill_memory_budget)
      if dm && budget
        batch_sz = config.try(&.batch_size) || runtime_env.try(&.default_batch_size) || 8_192
        Physical::ExternalSortExec.new(input_exec, sort_exprs, dm, budget, batch_sz)
      else
        Physical::SortExec.new(input_exec, sort_exprs)
      end
    end

    # Lowers a `Plan::Window` node into a `Physical::WindowExec`.
    private def build_window(plan : Plan::Window, runtime_env : RuntimeEnv?, config : SessionConfig?) : ExecutionPlan
      input_exec = create_physical_plan(plan.input, runtime_env, config)
      in_schema = input_exec.schema
      specs = Array(Physical::PhysicalWindowSpec).new(plan.window_exprs.size)

      plan.window_exprs.each do |we|
        unwrapped = we.is_a?(AliasExpr) ? we.expr.as(WindowExpr) : we.as(WindowExpr)
        args = Array(PhysicalExpr).new(unwrapped.args.size)
        unwrapped.args.each { |a| args << PhysicalExprCompiler.compile(a, in_schema) }

        parts = Array(PhysicalExpr).new(unwrapped.partition_by.size)
        unwrapped.partition_by.each { |p| parts << PhysicalExprCompiler.compile(p, in_schema) }

        orders = unwrapped.order_by.map do |ob|
          Physical::PhysicalSortExpr.new(
            PhysicalExprCompiler.compile(ob.expr, in_schema),
            asc: ob.asc?,
            nulls_first: ob.nulls_first?
          )
        end

        specs << Physical::PhysicalWindowSpec.new(
          unwrapped.func,
          args,
          parts,
          orders,
          we.output_name,
          we.data_type(in_schema),
          frame: unwrapped.frame,
          udwf: unwrapped.udwf,
        )
      end

      Physical::WindowExec.new(input_exec, specs, plan.schema)
    end
  end

  # Primary entry point for registering catalogs, schemas, tables, streams,
  # UDFs, optimizing queries, and executing SQL or DataFrame plans.
  #
  # ```
  # require "queryflow-engine"
  #
  # pool = Arrow::MemoryPool.new
  # session = QueryFlow::Session.new(QueryFlow::RuntimeEnv.new(memory_pool: pool))
  #
  # schema = Arrow::Schema.new([
  #   Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
  #   Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
  # ])
  # batch = Arrow::RecordBatch.new(schema, [
  #   Arrow::Utf8ViewArray.from_values(["east", "west", "east"], pool: pool),
  #   Arrow::Float64Array.from_values([10.0, 25.0, 15.0], pool: pool),
  # ] of Arrow::ColumnArray)
  # session.register_batches("sales", schema, [batch])
  #
  # batches = session.collect(session.sql("SELECT region, SUM(amount) AS total FROM sales GROUP BY region"))
  # batches.each(&.release)
  # ```
  class Session
    # Runtime environment providing memory pool, disk manager, state store, and parallelism limits.
    getter runtime_env : RuntimeEnv

    # Logical query optimizer applied before physical planning.
    getter optimizer : LogicalOptimizer

    # Physical planner translating logical plans to physical operators.
    getter planner : PhysicalPlanner

    # Physical optimizer applying distribution, coalescing, and CBO rules.
    getter physical_optimizer : PhysicalOptimizer

    # Registry resolving URI schemes (`file://`, `mem://`, `s3://`, etc.) to `ObjectStore`s.
    getter object_stores : IOStore::ObjectStoreRegistry

    # Default catalog name used for unqualified 1-part and 2-part table references.
    getter default_catalog_name : String

    # Default schema name used for unqualified 1-part table references.
    getter default_schema_name : String

    # Handler signature for custom `CREATE EXTERNAL TABLE ... STORED AS <format>` loaders.
    alias ExternalFormatHandler = Proc(Session, String, String, Arrow::Schema?, Hash(String, String), TableProvider)

    # Handler signature for custom `COPY (...) TO '<uri>' (FORMAT <format>)` writers.
    alias CopyWriterHandler = Proc(Session, LogicalPlan, String, Hash(String, String), Int64)

    # Resolver callback for unmatched dotted compound identifiers (e.g. OpenTelemetry attributes).
    alias CompoundIdentResolver = Proc(Array(String), Arrow::Schema, LogicalExpr?)

    # Optional hook invoked by the SQL planner when a compound identifier (`a.b` / `a.b.c`)
    # does not match any table alias in scope or Struct column (e.g. OTel dotted attributes).
    property compound_ident_resolver : CompoundIdentResolver? = nil

    @mutex = Sync::RWLock.new
    @sql_plan_cache_mutex = Sync::RWLock.new
    @sql_plan_cache = Hash({String, SqlParser::SqlDialect}, LogicalPlan).new
    @param_plan_cache = Hash({String, SqlParser::SqlDialect}, SQLPlanParamCache::CachedParamPlan).new
    @param_plan_cache_hits = Atomic(Int64).new(0_i64)
    @dialect : SqlParser::SqlDialect
    @config : SessionConfig
    @catalogs : Hash(String, CatalogProvider)
    @udfs : Hash(String, ScalarUDF)
    @udafs : Hash(String, AggregateUDF)
    @udwfs : Hash(String, WindowUDF)
    @udtfs : Hash(String, TableFunction)
    @external_formats : Hash(String, ExternalFormatHandler)
    @copy_writers : Hash(String, CopyWriterHandler)
    @owned_cleanups = [] of Proc(Nil)
    @closed = false

    # Creates a new `Session` with an isolated default catalog (`queryflow.public`),
    # logical/physical optimizers, object-store registry, and SQL dialect.
    def initialize(
      @runtime_env : RuntimeEnv = RuntimeEnv.new,
      @optimizer : LogicalOptimizer = LogicalOptimizer.default,
      @planner : PhysicalPlanner = PhysicalPlanner.new,
      @physical_optimizer : PhysicalOptimizer = PhysicalOptimizer.default,
      @object_stores : IOStore::ObjectStoreRegistry = IOStore::ObjectStoreRegistry.new,
      @default_catalog_name : String = "queryflow",
      @default_schema_name : String = "public",
      @dialect : SqlParser::SqlDialect = SqlParser::StreamingDialect.new,
      @config : SessionConfig = SessionConfig.new,
    )
      @catalogs = {} of String => CatalogProvider
      @catalogs[@default_catalog_name] = MemoryCatalogProvider.new(@default_schema_name)
      @udfs = {} of String => ScalarUDF
      @udafs = {} of String => AggregateUDF
      @udwfs = {} of String => WindowUDF
      @udtfs = {} of String => TableFunction
      @external_formats = {} of String => ExternalFormatHandler
      @copy_writers = {} of String => CopyWriterHandler
      register_builtin_external_formats
      ensure_information_schema! if @config.information_schema?
    end

    # Opens a scoped `Session`, yields it to the block, and guarantees `#close`
    # when the block exits (releasing session-owned tables and trimming cached
    # `MemoryPool` slabs).
    #
    # ```
    # QueryFlow::Session.open do |session|
    #   session.register("sales", region: ["east", "west"], amount: [10.0, 25.0])
    #   session.each_batch("SELECT region, SUM(amount) FROM sales GROUP BY region") do |batch|
    #     puts batch.row_count
    #   end
    # end
    # ```
    def self.open(
      runtime_env : RuntimeEnv = RuntimeEnv.new,
      optimizer : LogicalOptimizer = LogicalOptimizer.default,
      planner : PhysicalPlanner = PhysicalPlanner.new,
      physical_optimizer : PhysicalOptimizer = PhysicalOptimizer.default,
      object_stores : IOStore::ObjectStoreRegistry = IOStore::ObjectStoreRegistry.new,
      default_catalog_name : String = "queryflow",
      default_schema_name : String = "public",
      dialect : SqlParser::SqlDialect = SqlParser::StreamingDialect.new,
      config : SessionConfig = SessionConfig.new,
      & : Session -> U
    ) : U forall U
      session = new(
        runtime_env: runtime_env,
        optimizer: optimizer,
        planner: planner,
        physical_optimizer: physical_optimizer,
        object_stores: object_stores,
        default_catalog_name: default_catalog_name,
        default_schema_name: default_schema_name,
        dialect: dialect,
        config: config,
      )
      begin
        yield session
      ensure
        session.close
      end
    end

    # Releases all tables/resources owned by this session (registered via `#register`,
    # `#register_batches`, or `#register_owned`) in reverse order and trims cached
    # slabs from `#memory_pool`. Idempotent.
    def close : Nil
      cleanups = @mutex.write do
        return if @closed
        @closed = true
        list = @owned_cleanups.dup
        @owned_cleanups.clear
        list
      end

      first_error : Exception? = nil
      while cleanup = cleanups.pop?
        begin
          cleanup.call
        rescue ex
          first_error ||= ex
        end
      end

      memory_pool.trim_cache
      raise first_error if first_error
    end

    # Returns `true` if `#close` has already been called on this session.
    def closed? : Bool
      @mutex.read { @closed }
    end

    # Registers the built-in CSV, IPC/Arrow, and NDJSON/JSON external table format handlers.
    private def register_builtin_external_formats : Nil
      register_external_format("CSV") do |sess, _name, uri, schema, opts|
        store, path = sess.object_stores.resolve(uri)
        has_header = opts["has_header"]?.try { |v| v.downcase != "false" }
        delim_str = opts["delimiter"]?
        delim = delim_str && !delim_str.empty? ? delim_str[0] : ','
        csv_opts = IOFormat::CsvOptions.new(
          delimiter: delim,
          has_header: has_header.nil? ? true : has_header,
        )
        IOFormat::CsvTable.new(store, path, schema, csv_opts)
      end

      ipc_handler = ->(sess : Session, _name : String, uri : String, _schema : Arrow::Schema?, _opts : Hash(String, String)) : TableProvider do
        store, path = sess.object_stores.resolve(uri)
        IOFormat::IpcTable.new(store, path)
      end
      @external_formats["IPC"] = ipc_handler
      @external_formats["ARROW"] = ipc_handler

      ndjson_handler = ->(sess : Session, _name : String, uri : String, schema : Arrow::Schema?, _opts : Hash(String, String)) : TableProvider do
        store, path = sess.object_stores.resolve(uri)
        NdjsonTable.new(store, path, schema)
      end
      @external_formats["NDJSON"] = ndjson_handler
      @external_formats["JSON"] = ndjson_handler
      @external_formats["JSONL"] = ndjson_handler
    end

    # Registers the built-in virtual `information_schema` schema on `#default_catalog`
    # if it is not already registered.
    def ensure_information_schema! : Nil
      cat = default_catalog
      unless cat.schema?("information_schema")
        cat.register_schema("information_schema", EngineInformationSchemaProvider.new(self))
      end
    end

    # Returns the `Arrow::MemoryPool` configured on `#runtime_env`.
    def memory_pool : Arrow::MemoryPool
      @runtime_env.memory_pool
    end

    # Returns the active SQL parser dialect used by `#sql` and `#execute_sql_stream`.
    def dialect : SqlParser::SqlDialect
      @mutex.read { @dialect }
    end

    # Updates the default SQL parser dialect for this session.
    def dialect=(value : SqlParser::SqlDialect) : SqlParser::SqlDialect
      @mutex.write { @dialect = value }
    end

    # Returns the current `SessionConfig` snapshot.
    def config : SessionConfig
      @mutex.read { @config }
    end

    # Clears both the exact SQL plan cache and the parameterized plan cache.
    def clear_sql_plan_cache : Nil
      @sql_plan_cache_mutex.write do
        @sql_plan_cache.clear
        @param_plan_cache.clear
      end
    end

    # Returns the cumulative number of tier-2 parameterized SQL plan cache hits.
    def param_plan_cache_hits : Int64
      @param_plan_cache_hits.get
    end

    # Returns the number of templates currently held in the tier-2 parameterized SQL plan cache.
    def param_plan_cache_size : Int32
      @sql_plan_cache_mutex.read { @param_plan_cache.size }
    end

    # Replaces the active `SessionConfig`, invalidating cached SQL plans and
    # ensuring `information_schema` is registered when enabled.
    def config=(value : SessionConfig) : SessionConfig
      @mutex.write { @config = value }
      clear_sql_plan_cache
      ensure_information_schema! if value.information_schema?
      value
    end

    # Returns the `CatalogProvider` registered under `#default_catalog_name`.
    def default_catalog : CatalogProvider
      @mutex.read { @catalogs[@default_catalog_name] }
    end

    # Lists all registered catalog names.
    def catalog_names : Array(String)
      @mutex.read { @catalogs.keys }
    end

    # Registers a `CatalogProvider` under `name` (queried as `name.schema.table`).
    def register_catalog(name : String, provider : CatalogProvider) : Nil
      @mutex.write { @catalogs[name] = provider }
      clear_sql_plan_cache
    end

    # Looks up a registered `CatalogProvider` by `name`, or returns `nil`.
    def catalog?(name : String) : CatalogProvider?
      @mutex.read { @catalogs[name]? }
    end

    # Registers a `SchemaProvider` inside `#default_catalog` under `name`.
    def register_schema(name : String, provider : SchemaProvider = MemorySchemaProvider.new) : SchemaProvider
      default_catalog.register_schema(name, provider)
      clear_sql_plan_cache
      provider
    end

    # Registers a `TableProvider` under a 1-, 2-, or 3-part `name`
    # (`table`, `schema.table`, or `catalog.schema.table`).
    def register_table(name : String, provider : TableProvider) : Nil
      ref = TableReference.parse(name)
      cat_name = ref.catalog || @default_catalog_name
      sch_name = ref.schema || @default_schema_name
      cat = catalog?(cat_name) || raise SchemaError.new("Catalog #{cat_name.inspect} not found")
      sch = cat.schema?(sch_name) || raise SchemaError.new("Schema #{sch_name.inspect} not found in catalog #{cat_name.inspect}")
      sch.register_table(ref.table, provider)
      clear_sql_plan_cache
    end

    # Deregisters a table by `name`, optionally releasing memory if it is a `MemoryTable`.
    def deregister_table(name : String, release_memory : Bool = false) : TableProvider?
      ref = TableReference.parse(name)
      cat_name = ref.catalog || @default_catalog_name
      sch_name = ref.schema || @default_schema_name
      cat = catalog?(cat_name) || return nil
      sch = cat.schema?(sch_name) || return nil
      removed = sch.deregister_table(ref.table)
      clear_sql_plan_cache
      if release_memory && removed.is_a?(MemoryTable)
        removed.release
      end
      removed
    end

    # Returns `true` if `ref` resolves to a registered `TableProvider`.
    def table_exists?(ref : TableReference) : Bool
      cat_name = ref.catalog || @default_catalog_name
      sch_name = ref.schema || @default_schema_name
      cat = catalog?(cat_name) || return false
      sch = cat.schema?(sch_name) || return false
      !sch.table?(ref.table).nil?
    end

    # Resolves `ref` to its registered `TableProvider`, raising `SchemaError` if missing.
    def resolve_table(ref : TableReference) : TableProvider
      cat_name = ref.catalog || @default_catalog_name
      sch_name = ref.schema || @default_schema_name
      cat = catalog?(cat_name) || raise SchemaError.new("Catalog #{cat_name.inspect} not found")
      sch = cat.schema?(sch_name) || raise SchemaError.new("Schema #{sch_name.inspect} not found in catalog #{cat_name.inspect}")
      (sch.table?(ref.table) || raise SchemaError.new("Table #{ref} not found")).as(TableProvider)
    end

    # Registers an in-memory `MemoryTable` populated with `batches` under `name`.
    # Registers `provider` under `name` AND transfers its cleanup lifetime to this
    # session so `#close` (or `Session.open` exit) releases/closes it automatically.
    def register_owned(name : String, provider : T) : T forall T
      register_table(name, provider)
      {% if T.has_method?(:release) %}
        @mutex.write { @owned_cleanups << -> { provider.release; nil } }
      {% elsif T.has_method?(:close) %}
        @mutex.write { @owned_cleanups << -> { provider.close; nil } }
      {% end %}
      provider
    end

    # Registers an in-memory table built directly from Crystal arrays (`Arrow::RecordBatch.from`)
    # using this session's `#memory_pool`, owned by the session and released on `#close`.
    def register(
      name : String,
      columns : NamedTuple,
      schema : Arrow::Schema? = nil,
    ) : MemoryTable
      batch = Arrow::RecordBatch.from(columns, pool: memory_pool, schema: schema)
      register_batches(name, batch.schema, [batch])
    end

    # Registers an in-memory table built from keyword-argument Crystal arrays using
    # this session's `#memory_pool`, owned by the session and released on `#close`.
    #
    # ```
    # session.register("sales", region: ["east", "west"], amount: [10.0, 25.0])
    # ```
    def register(
      name : String,
      schema : Arrow::Schema? = nil,
      **columns,
    ) : MemoryTable
      register(name, columns, schema: schema)
    end

    # Registers a `MemoryTable` backed by `batches` under `name`, owned by this session
    # and released on `#close`.
    def register_batches(
      name : String,
      schema : Arrow::Schema,
      batches : Array(Arrow::RecordBatch),
    ) : MemoryTable
      tbl = MemoryTable.new(schema, batches)
      register_owned(name, tbl)
    end

    # Registers an unbounded streaming `ChannelTable` fed by `channel` under `name`.
    def register_stream(
      name : String,
      schema : Arrow::Schema,
      channel : Channel(StreamMessage),
    ) : ChannelTable
      tbl = ChannelTable.new(schema, channel)
      register_table(name, tbl)
      tbl
    end

    # Registers an `ObjectStore` implementation for URI `scheme` (e.g. `"s3"`, `"mem"`).
    def register_object_store(scheme : String, store : IOStore::ObjectStore) : Nil
      @object_stores.register(scheme, store)
    end

    # Registers a CSV file at `uri` as a queryable table under `name`.
    def register_csv(
      name : String,
      uri : String,
      schema : Arrow::Schema? = nil,
      options : IOFormat::CsvOptions = IOFormat::CsvOptions.new,
    ) : IOFormat::CsvTable
      store, path = @object_stores.resolve(uri)
      tbl = IOFormat::CsvTable.new(store, path, schema, options)
      register_table(name, tbl)
      tbl
    end

    # Registers a QIPC binary file at `uri` as a queryable table under `name`.
    def register_ipc(name : String, uri : String) : IOFormat::IpcTable
      store, path = @object_stores.resolve(uri)
      tbl = IOFormat::IpcTable.new(store, path)
      register_table(name, tbl)
      tbl
    end

    # Registers an NDJSON / JSON Lines file at `uri` as a queryable table under `name`.
    def register_ndjson(name : String, uri : String, schema : Arrow::Schema? = nil) : NdjsonTable
      store, path = @object_stores.resolve(uri)
      tbl = NdjsonTable.new(store, path, schema)
      register_table(name, tbl)
      tbl
    end

    # Registers a handler for `CREATE EXTERNAL TABLE ... STORED AS <format>`.
    def register_external_format(format : String, &block : Session, String, String, Arrow::Schema?, Hash(String, String) -> TableProvider) : Nil
      @mutex.write { @external_formats[format.upcase] = block }
    end

    # Looks up the external format handler for `format`, if registered.
    def external_format_handler?(format : String) : ExternalFormatHandler?
      @mutex.read { @external_formats[format.upcase]? }
    end

    # Registers a writer handler for `COPY (<query>) TO '<uri>' (FORMAT <format>)`.
    def register_copy_writer(format : String, &block : Session, LogicalPlan, String, Hash(String, String) -> Int64) : Nil
      @mutex.write { @copy_writers[format.upcase] = block }
    end

    # Looks up the `COPY` writer handler for `format`, if registered.
    def copy_writer?(format : String) : CopyWriterHandler?
      @mutex.read { @copy_writers[format.upcase]? }
    end

    # Streams `plan` results to a CSV file at `uri` and returns the number of rows written.
    def write_csv(
      plan : LogicalPlan | LogicalPlanBuilder,
      uri : String,
      options : IOFormat::CsvOptions = IOFormat::CsvOptions.new,
    ) : Int64
      store, path = @object_stores.resolve(uri)
      rows = 0_i64
      store.open_write(path) do |io|
        rows = IOFormat::CsvWriter.write_stream(execute_stream(plan), io, options)
      end
      rows
    end

    # Streams `plan` results to a QIPC binary file at `uri` and returns the number of rows written.
    def write_ipc(plan : LogicalPlan | LogicalPlanBuilder, uri : String) : Int64
      store, path = @object_stores.resolve(uri)
      rows = 0_i64
      store.open_write(path) do |io|
        rows = IOFormat::IpcCodec.write_stream(execute_stream(plan), io, memory_pool)
      end
      rows
    end

    # Streams `plan` results to an NDJSON (JSON Lines) file at `uri` and returns the row count written.
    def write_ndjson(plan : LogicalPlan | LogicalPlanBuilder, uri : String) : Int64
      store, path = @object_stores.resolve(uri)
      rows = 0_i64
      store.open_write(path) do |io|
        stream = execute_stream(plan)
        begin
          sch = stream.schema
          loop do
            msg = stream.next_message
            case msg
            when EndOfStream
              break
            when Arrow::RecordBatch
              begin
                if sel = msg.selection
                  sel_ptr = sel.indices_ptr
                  sel.length.times do |k|
                    r = sel_ptr[k].to_i32
                    JSON.build(io) do |jb|
                      jb.object do
                        sch.fields.each_with_index do |f, c|
                          jb.field(f.name) { write_json_value(jb, msg[c], r) }
                        end
                      end
                    end
                    io << '\n'
                    rows += 1
                  end
                else
                  msg.physical_row_count.times do |r|
                    JSON.build(io) do |jb|
                      jb.object do
                        sch.fields.each_with_index do |f, c|
                          jb.field(f.name) { write_json_value(jb, msg[c], r) }
                        end
                      end
                    end
                    io << '\n'
                    rows += 1
                  end
                end
              ensure
                msg.release
              end
            end
          end
        ensure
          stream.close
        end
      end
      rows
    end

    # Registers a vectorized scalar `ScalarUDF` on this session.
    def register_udf(udf : ScalarUDF) : Nil
      @mutex.write { @udfs[udf.name.downcase] = udf }
      clear_sql_plan_cache
    end

    # Registers a block-backed vectorized scalar UDF with return type `returns`.
    #
    # ```
    # session.register_udf("inc", Arrow::DataType.int64) do |args, pool|
    #   src = args[0].as(Arrow::Int64Array)
    #   vals = Array(Int64?).new(src.length) { |i| src.null?(i) ? nil : src.raw_value(i) + 1 }
    #   Arrow::Int64Array.from_nullable(vals, pool: pool)
    # end
    # ```
    def register_udf(
      name : String,
      returns : Arrow::DataType,
      nullable : Bool = true,
      volatile : Bool = false,
      &block : Array(Arrow::ColumnArray), Arrow::MemoryPool -> Arrow::ColumnArray
    ) : ScalarUDF
      udf = BlockScalarUDF.new(name, returns, nullable, volatile, &block)
      register_udf(udf)
      udf
    end

    # Looks up a registered `ScalarUDF` by case-insensitive `name`, or returns `nil`.
    def udf?(name : String) : ScalarUDF?
      @mutex.read { @udfs[name.downcase]? }
    end

    # Returns the sorted list of registered scalar UDF names.
    def udf_names : Array(String)
      @mutex.read { @udfs.keys.sort }
    end

    # Registers a custom `AggregateUDF` (UDAF) on this session.
    def register_udaf(udaf : AggregateUDF) : Nil
      @mutex.write { @udafs[udaf.name.downcase] = udaf }
      clear_sql_plan_cache
    end

    # Registers a block-backed `AggregateUDF` returning `returns` using `factory` to build accumulators.
    def register_udaf(
      name : String,
      returns : Arrow::DataType,
      &factory : Arrow::MemoryPool -> GroupsAccumulator
    ) : AggregateUDF
      udaf = BlockAggregateUDF.new(name, returns) { |_arg_types, pool| factory.call(pool) }
      register_udaf(udaf)
      udaf
    end

    # Looks up a registered `AggregateUDF` by case-insensitive `name`, or returns `nil`.
    def udaf?(name : String) : AggregateUDF?
      @mutex.read { @udafs[name.downcase]? }
    end

    # Returns the sorted list of registered aggregate UDF names.
    def udaf_names : Array(String)
      @mutex.read { @udafs.keys.sort }
    end

    # Registers a custom `WindowUDF` (UDWF) on this session.
    def register_udwf(udwf : WindowUDF) : Nil
      @mutex.write { @udwfs[udwf.name.downcase] = udwf }
      clear_sql_plan_cache
    end

    # Registers a block-backed `WindowUDF` returning `returns` with partition `evaluator`.
    def register_udwf(
      name : String,
      returns : Arrow::DataType,
      &evaluator : Array(Arrow::ColumnArray), Array(Int32), Arrow::MemoryPool -> Arrow::ColumnArray
    ) : WindowUDF
      udwf = BlockWindowUDF.new(name, returns, &evaluator)
      register_udwf(udwf)
      udwf
    end

    # Looks up a registered `WindowUDF` by case-insensitive `name`, or returns `nil`.
    def udwf?(name : String) : WindowUDF?
      @mutex.read { @udwfs[name.downcase]? }
    end

    # Returns the sorted list of registered window UDF names.
    def udwf_names : Array(String)
      @mutex.read { @udwfs.keys.sort }
    end

    # Registers a custom `TableFunction` (UDTF) invocable in SQL `FROM` clauses.
    def register_udtf(udtf : TableFunction) : Nil
      @mutex.write { @udtfs[udtf.name.downcase] = udtf }
      clear_sql_plan_cache
    end

    # Registers a block-backed `TableFunction` under `name`.
    def register_udtf(
      name : String,
      &block : Array(ScalarValue), Arrow::MemoryPool -> TableProvider
    ) : TableFunction
      udtf = BlockTableFunction.new(name, &block)
      register_udtf(udtf)
      udtf
    end

    # Looks up a registered `TableFunction` by case-insensitive `name`, or returns `nil`.
    def udtf?(name : String) : TableFunction?
      @mutex.read { @udtfs[name.downcase]? }
    end

    # Returns the sorted list of registered table function names.
    def udtf_names : Array(String)
      @mutex.read { @udtfs.keys.sort }
    end

    # Starts a `LogicalPlanBuilder` scanning the registered table `name`.
    def table(name : String) : LogicalPlanBuilder
      ref = TableReference.parse(name)
      provider = resolve_table(ref)
      LogicalPlanBuilder.scan(ref.to_s, provider)
    end

    # Returns a fluent lazy `DataFrame` scanning the registered table `name`.
    def dataframe(name : String) : DataFrame
      DataFrame.new(self, table(name))
    end

    # Parses and plans a SQL query string into a `LogicalPlanBuilder`.
    #
    # ```
    # plan = session.sql("SELECT region, COUNT(*) AS cnt FROM sales GROUP BY region")
    # batches = session.collect(plan)
    # batches.each(&.release)
    # ```
    def sql(query : String, dialect : SqlParser::SqlDialect = self.dialect) : LogicalPlanBuilder
      stmt = SqlParser::Parser.parse(query, dialect)
      plan = SQL::SqlToRel.new(self).plan_statement(stmt)
      LogicalPlanBuilder.new(plan)
    end

    # Parses and plans a SQL query string into a fluent `DataFrame`.
    def sql_df(query : String, dialect : SqlParser::SqlDialect = self.dialect) : DataFrame
      DataFrame.new(self, sql(query, dialect))
    end

    # Runs the session's `LogicalOptimizer` rules over `plan`.
    def optimize(plan : LogicalPlan) : LogicalPlan
      @optimizer.optimize(plan)
    end

    # Builds and optimizes a `LogicalPlanBuilder`.
    def optimize(builder : LogicalPlanBuilder) : LogicalPlan
      optimize(builder.build)
    end

    # Optimizes `plan`, lowers it to a physical `ExecutionPlan`, and runs `PhysicalOptimizer`.
    def create_physical_plan(plan : LogicalPlan, target_partitions_override : Int32? = nil) : ExecutionPlan
      create_physical_plan_from_optimized(optimize(plan), target_partitions_override: target_partitions_override)
    end

    # Lowers an already-optimized `LogicalPlan` to a physical `ExecutionPlan` and runs `PhysicalOptimizer`.
    private def create_physical_plan_from_optimized(
      opt_plan : LogicalPlan,
      target_partitions_override : Int32? = nil,
    ) : ExecutionPlan
      cfg_snap = self.config
      raw_phys = @planner.create_physical_plan(opt_plan, @runtime_env, cfg_snap)
      target_parts = target_partitions_override || Math.max(@runtime_env.target_partitions, cfg_snap.target_partitions)
      cfg = PhysicalOptimizerConfig.new(
        target_partitions: target_parts,
        coalesce_batches: cfg_snap.coalesce_batches?,
        batch_size: cfg_snap.batch_size,
        spill: !@runtime_env.disk_manager.nil? && !(cfg_snap.spill_memory_budget || @runtime_env.spill_memory_budget).nil?,
      )
      @physical_optimizer.optimize(raw_phys, cfg)
    end

    # Parses, plans, optimizes (with two-tier bounded SQL-to-optimized-`LogicalPlan`
    # caching: tier-1 exact SQL match, tier-2 literal-normalized parameterized rebind
    # for simple read-only `SELECT` queries), and streams results.
    # Underlying `TableProvider`s are still snapshotted fresh on every execution.
    def execute_sql_stream(
      query : String,
      dialect : SqlParser::SqlDialect = self.dialect,
      cancellation : CancellationToken = CancellationToken.new,
    ) : RecordBatchStream
      key = {query, dialect}
      opt_plan = @sql_plan_cache_mutex.read { @sql_plan_cache[key]? }
      normalized : SQLPlanParamCache::NormalizedQuery? = nil

      unless opt_plan
        if norm = SQLPlanParamCache.normalize(query)
          normalized = norm
          cached = @sql_plan_cache_mutex.read { @param_plan_cache[{norm.normalized_sql, dialect}]? }
          if cached && (rebound = SQLPlanParamCache.rebind(cached, norm.params))
            @param_plan_cache_hits.add(1_i64)
            opt_plan = rebound
          end
        end
      end

      unless opt_plan
        stmt = SqlParser::Parser.parse(query, dialect)
        raw_plan = SQL::SqlToRel.new(self).plan_statement(stmt)
        opt_plan = optimize(raw_plan)
        if stmt.is_a?(SqlParser::QueryStatement)
          tmpl = if norm = normalized
                   SQLPlanParamCache.build_template(opt_plan, norm.params)
                 else
                   nil
                 end
          @sql_plan_cache_mutex.write do
            @sql_plan_cache.clear if @sql_plan_cache.size >= 256
            @sql_plan_cache[key] = opt_plan
            if tmpl && (norm = normalized)
              @param_plan_cache.clear if @param_plan_cache.size >= SQLPlanParamCache::MAX_ENTRIES
              @param_plan_cache[{norm.normalized_sql, dialect}] = tmpl
            end
          end
        end
      end
      execute_optimized_stream(opt_plan, cancellation)
    end

    # Builds, optimizes, and lowers `builder` into a physical `ExecutionPlan`.
    def create_physical_plan(builder : LogicalPlanBuilder) : ExecutionPlan
      create_physical_plan(builder.build)
    end

    # Lightweight zero-copy wrapper that decrements `RuntimeEnv#active_queries`
    # exactly once when the underlying query stream finishes or closes.
    private class ActiveQueryStream < RecordBatchStream
      @inner : RecordBatchStream
      @runtime_env : RuntimeEnv
      @released = Atomic(Bool).new(false)

      # Wraps `inner` so `runtime_env`'s active query counter is decremented on completion or close.
      def initialize(@inner : RecordBatchStream, @runtime_env : RuntimeEnv)
      end

      # Returns the output schema of the wrapped stream.
      def schema : Arrow::Schema
        @inner.schema
      end

      # Pulls the next `StreamMessage` from the wrapped stream, releasing the active-query slot on termination or error.
      def next_message : StreamMessage
        msg = @inner.next_message
        if msg.is_a?(EndOfStream) || msg.is_a?(StreamError)
          release_slot
        end
        msg
      rescue ex
        release_slot
        raise ex
      end

      # Releases the active-query slot and closes the wrapped stream.
      def close : Nil
        release_slot
        @inner.close
      end

      # Finalizer fallback ensuring the active-query slot is released if the stream is garbage-collected unclosed.
      def finalize : Nil
        release_slot
      end

      # Atomically decrements `RuntimeEnv#active_queries` at most once.
      private def release_slot : Nil
        unless @released.swap(true)
          @runtime_env.decrement_active_queries
        end
      end
    end

    # Optimizes and executes `plan`, returning a pull-based `RecordBatchStream`.
    #
    # ```
    # stream = session.execute_stream(session.sql("SELECT id FROM events"))
    # stream.each_batch do |batch|
    #   batch.release
    # end
    # ```
    def execute_stream(
      plan : LogicalPlan,
      cancellation : CancellationToken = CancellationToken.new,
    ) : RecordBatchStream
      execute_optimized_stream(optimize(plan), cancellation)
    end

    # Executes an already-optimized `LogicalPlan`, accounting for active-query concurrency and partition coalescing.
    private def execute_optimized_stream(
      opt_plan : LogicalPlan,
      cancellation : CancellationToken = CancellationToken.new,
    ) : RecordBatchStream
      cfg_snap = self.config
      base_parts = Math.max(@runtime_env.target_partitions, cfg_snap.target_partitions)
      @runtime_env.increment_active_queries
      begin
        eff_parts = @runtime_env.effective_target_partitions(base_parts)
        phys = create_physical_plan_from_optimized(opt_plan, target_partitions_override: eff_parts)
        if phys.output_partitions > 1
          phys = Physical::CoalescePartitionsExec.new(phys)
        end
        ctx = TaskContext.new(
          @runtime_env,
          cancellation,
          max_groups: cfg_snap.max_groups,
          query_timeout: cfg_snap.query_timeout,
          disk_manager: @runtime_env.disk_manager,
          spill_memory_budget: cfg_snap.spill_memory_budget || @runtime_env.spill_memory_budget,
          scan_bytes_limit: cfg_snap.scan_bytes_limit,
          memory_limit_bytes: cfg_snap.memory_limit_bytes,
          state_store: @runtime_env.state_store,
        )
        ActiveQueryStream.new(phys.execute(0, ctx), @runtime_env).as(RecordBatchStream)
      rescue ex
        @runtime_env.decrement_active_queries
        raise ex
      end
    end

    # Builds, optimizes, and executes `builder`, returning a pull-based `RecordBatchStream`.
    def execute_stream(
      builder : LogicalPlanBuilder,
      cancellation : CancellationToken = CancellationToken.new,
    ) : RecordBatchStream
      execute_stream(builder.build, cancellation)
    end

    # Executes `plan` to completion and returns all resulting `Arrow::RecordBatch`es.
    # Callers own the returned batches and must call `#release` on each batch.
    def collect(plan : LogicalPlan | LogicalPlanBuilder) : Array(Arrow::RecordBatch)
      execute_stream(plan).collect_batches
    end

    # Scoped block form of `#collect`: executes `plan`, yields all collected
    # `Arrow::RecordBatch`es to the block, and deterministically releases every
    # batch when the block exits.
    def collect(plan : LogicalPlan | LogicalPlanBuilder, & : Array(Arrow::RecordBatch) -> U) : U forall U
      execute_stream(plan).collect_batches { |batches| yield batches }
    end

    # Scoped block form of `#collect` for a SQL string: executes `sql`, yields all
    # collected `Arrow::RecordBatch`es, and deterministically releases them on exit.
    def collect(sql : String, & : Array(Arrow::RecordBatch) -> U) : U forall U
      execute_sql_stream(sql).collect_batches { |batches| yield batches }
    end

    # Opens a scoped `Arrow::BatchCursor` (`Iterator(Arrow::LeasedBatch)`) over `plan`.
    # Each batch is automatically released back to `#memory_pool` before the next batch
    # is pulled, and the stream is always closed on exit (normal, `break`, or exception).
    def with_batches(
      plan : LogicalPlan | LogicalPlanBuilder,
      cancellation : CancellationToken = CancellationToken.new,
      & : Arrow::BatchCursor -> U
    ) : U forall U
      execute_stream(plan, cancellation).with_batches { |cursor| yield cursor }
    end

    # Opens a scoped `Arrow::BatchCursor` (`Iterator(Arrow::LeasedBatch)`) over `sql`.
    def with_batches(
      sql : String,
      dialect : SqlParser::SqlDialect = self.dialect,
      cancellation : CancellationToken = CancellationToken.new,
      & : Arrow::BatchCursor -> U
    ) : U forall U
      execute_sql_stream(sql, dialect: dialect, cancellation: cancellation).with_batches { |cursor| yield cursor }
    end

    # Lazily streams `plan` as scoped `Arrow::LeasedBatch`es, releasing each batch
    # back to `#memory_pool` before pulling the next and closing the stream on exit.
    def each_batch(
      plan : LogicalPlan | LogicalPlanBuilder,
      cancellation : CancellationToken = CancellationToken.new,
      & : Arrow::LeasedBatch ->
    ) : Nil
      with_batches(plan, cancellation: cancellation) do |cursor|
        cursor.each { |lease| yield lease }
      end
    end

    # Lazily streams `sql` as scoped `Arrow::LeasedBatch`es, releasing each batch
    # back to `#memory_pool` before pulling the next and closing the stream on exit.
    def each_batch(
      sql : String,
      dialect : SqlParser::SqlDialect = self.dialect,
      cancellation : CancellationToken = CancellationToken.new,
      & : Arrow::LeasedBatch ->
    ) : Nil
      with_batches(sql, dialect: dialect, cancellation: cancellation) do |cursor|
        cursor.each { |lease| yield lease }
      end
    end

    # Extension hook overridden by `queryflow-metrics` to execute `EXPLAIN ANALYZE`.
    def run_explain_analyze(phys : ExecutionPlan) : String?
      nil
    end

    # Serializes the cell at physical row `r` of `col` into the JSON builder `jb`.
    private def write_json_value(jb : JSON::Builder, col : Arrow::ColumnArray, r : Int32) : Nil
      if col.is_a?(Arrow::ConstantArray)
        write_json_value(jb, col.value, 0)
        return
      end
      if col.is_a?(Arrow::NullColumnArray) || col.null?(r)
        jb.null
        return
      end
      case col
      when Arrow::BooleanArray    then jb.bool(col.raw_value(r))
      when Arrow::Int8Array       then jb.number(col.raw_value(r))
      when Arrow::Int16Array      then jb.number(col.raw_value(r))
      when Arrow::Int32Array      then jb.number(col.raw_value(r))
      when Arrow::Int64Array      then jb.number(col.raw_value(r))
      when Arrow::UInt8Array      then jb.number(col.raw_value(r))
      when Arrow::UInt16Array     then jb.number(col.raw_value(r))
      when Arrow::UInt32Array     then jb.number(col.raw_value(r))
      when Arrow::UInt64Array     then jb.number(col.raw_value(r))
      when Arrow::Float32Array    then jb.number(col.raw_value(r))
      when Arrow::Float64Array    then jb.number(col.raw_value(r))
      when Arrow::Utf8ViewArray   then jb.string(String.new(col.raw_bytes(r)))
      when Arrow::BinaryViewArray then jb.string(col.raw_bytes(r).hexstring)
      when Arrow::Decimal128Array then jb.string(col.raw_value(r).to_s)
      when Arrow::IntervalArray   then jb.string(col[r].to_s)
      when Arrow::DictionaryArray
        write_json_value(jb, col.values, col.keys.raw_value(r).to_i32)
      else
        jb.string(col.class.name)
      end
    end
  end
end
