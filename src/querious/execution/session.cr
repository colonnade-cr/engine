require "../expr/plan_builder"
require "../expr/udf"
require "../optimizer/rules"
require "../catalog/catalog"
require "../catalog/tables"
require "../physical_plan/sources"
require "../physical_plan/operators"
require "../physical_plan/set_ops"
require "../physical_plan/unnest"
require "../physical_plan/hash_aggregate"
require "../physical_plan/hash_join"
require "../physical_plan/symmetric_hash_join"
require "../physical_plan/sort"
require "../physical_plan/external_sort"
require "../physical_plan/window"
require "../physical_plan/repartition"
require "../physical_optimizer/physical_optimizer"
require "../io/csv"
require "../io/ipc"
require "../sql/planner"

module Querious
  # Translates an optimized `LogicalPlan` into an executable `ExecutionPlan`.
  class PhysicalPlanner
    getter compact_threshold : Float64

    def initialize(@compact_threshold : Float64 = 0.25)
    end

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
        if exec.statistics.nil? && (stats = plan.provider.statistics)
          exec.override_statistics = stats
        end
        exec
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

    private def build_filter(plan : Plan::Filter, runtime_env : RuntimeEnv?, config : SessionConfig?) : ExecutionPlan
      input_exec = create_physical_plan(plan.input, runtime_env, config)
      pred = PhysicalExprCompiler.compile(plan.predicate, input_exec.schema)
      Physical::FilterExec.new(input_exec, pred, @compact_threshold)
    end

    private def build_projection(plan : Plan::Projection, runtime_env : RuntimeEnv?, config : SessionConfig?) : ExecutionPlan
      input_exec = create_physical_plan(plan.input, runtime_env, config)
      in_schema = input_exec.schema
      exprs = Array(PhysicalExpr).new(plan.exprs.size)
      plan.exprs.each { |e| exprs << PhysicalExprCompiler.compile(e, in_schema) }
      Physical::ProjectionExec.new(input_exec, exprs, plan.schema)
    end

    private def build_watermark(plan : Plan::WatermarkAssign, runtime_env : RuntimeEnv?, config : SessionConfig?) : ExecutionPlan
      input_exec = create_physical_plan(plan.input, runtime_env, config)
      col_idx = input_exec.schema.index_of(plan.column)
      Physical::WatermarkExec.new(input_exec, plan.column, col_idx, plan.max_out_of_orderness_ns)
    end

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
        aggr_specs << Physical::PhysicalAggregateSpec.new(
          unwrapped.func, arg_phys, a.output_name, quantile: unwrapped.quantile, delimiter: unwrapped.delimiter
        )
      end
      Physical::HashAggregateExec.new(
        input_exec, group_exprs, aggr_specs, plan.schema, plan.window, Physical::AggregateMode::Single, plan.emit_mode
      )
    end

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
      else
        Physical::HashJoinExec.new(
          left_exec, right_exec, left_keys, right_keys, plan.join_type, plan.schema
        )
      end
    end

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
          frame: unwrapped.frame
        )
      end

      Physical::WindowExec.new(input_exec, specs, plan.schema)
    end
  end

  # Primary entry point for registering catalogs, schemas, tables, streams,
  # UDFs, optimizing queries, and executing SQL or DataFrame plans.
  class Session
    getter runtime_env : RuntimeEnv
    getter optimizer : LogicalOptimizer
    getter planner : PhysicalPlanner
    getter physical_optimizer : PhysicalOptimizer
    getter object_stores : IOStore::ObjectStoreRegistry
    getter default_catalog_name : String
    getter default_schema_name : String

    @mutex = Mutex.new
    @dialect : SQL::SqlDialect
    @config : SessionConfig
    @catalogs : Hash(String, CatalogProvider)
    @udfs : Hash(String, ScalarUDF)

    def initialize(
      @runtime_env : RuntimeEnv = RuntimeEnv.new,
      @optimizer : LogicalOptimizer = LogicalOptimizer.default,
      @planner : PhysicalPlanner = PhysicalPlanner.new,
      @physical_optimizer : PhysicalOptimizer = PhysicalOptimizer.default,
      @object_stores : IOStore::ObjectStoreRegistry = IOStore::ObjectStoreRegistry.new,
      @default_catalog_name : String = "querious",
      @default_schema_name : String = "public",
      @dialect : SQL::SqlDialect = SQL::StreamingDialect.new,
      @config : SessionConfig = SessionConfig.new,
    )
      @catalogs = {} of String => CatalogProvider
      @catalogs[@default_catalog_name] = MemoryCatalogProvider.new(@default_schema_name)
      @udfs = {} of String => ScalarUDF
    end

    def memory_pool : Columnar::MemoryPool
      @runtime_env.memory_pool
    end

    def dialect : SQL::SqlDialect
      @mutex.synchronize { @dialect }
    end

    def dialect=(value : SQL::SqlDialect) : SQL::SqlDialect
      @mutex.synchronize { @dialect = value }
    end

    def config : SessionConfig
      @mutex.synchronize { @config }
    end

    def config=(value : SessionConfig) : SessionConfig
      @mutex.synchronize { @config = value }
    end

    def default_catalog : CatalogProvider
      @mutex.synchronize { @catalogs[@default_catalog_name] }
    end

    def register_catalog(name : String, provider : CatalogProvider) : Nil
      @mutex.synchronize { @catalogs[name] = provider }
    end

    def catalog?(name : String) : CatalogProvider?
      @mutex.synchronize { @catalogs[name]? }
    end

    def register_schema(name : String, provider : SchemaProvider = MemorySchemaProvider.new) : SchemaProvider
      default_catalog.register_schema(name, provider)
      provider
    end

    def register_table(name : String, provider : TableProvider) : Nil
      ref = TableReference.parse(name)
      cat_name = ref.catalog || @default_catalog_name
      sch_name = ref.schema || @default_schema_name
      cat = catalog?(cat_name) || raise SchemaError.new("Catalog #{cat_name.inspect} not found")
      sch = cat.schema?(sch_name) || raise SchemaError.new("Schema #{sch_name.inspect} not found in catalog #{cat_name.inspect}")
      sch.register_table(ref.table, provider)
    end

    def resolve_table(ref : TableReference) : TableProvider
      cat_name = ref.catalog || @default_catalog_name
      sch_name = ref.schema || @default_schema_name
      cat = catalog?(cat_name) || raise SchemaError.new("Catalog #{cat_name.inspect} not found")
      sch = cat.schema?(sch_name) || raise SchemaError.new("Schema #{sch_name.inspect} not found in catalog #{cat_name.inspect}")
      sch.table?(ref.table) || raise SchemaError.new("Table #{ref} not found")
    end

    def register_batches(
      name : String,
      schema : Columnar::Schema,
      batches : Array(Columnar::RecordBatch),
    ) : MemoryTable
      tbl = MemoryTable.new(schema, batches)
      register_table(name, tbl)
      tbl
    end

    def register_stream(
      name : String,
      schema : Columnar::Schema,
      channel : Channel(StreamMessage),
    ) : ChannelTable
      tbl = ChannelTable.new(schema, channel)
      register_table(name, tbl)
      tbl
    end

    def register_object_store(scheme : String, store : IOStore::ObjectStore) : Nil
      @object_stores.register(scheme, store)
    end

    def register_csv(
      name : String,
      uri : String,
      schema : Columnar::Schema? = nil,
      options : IOFormat::CsvOptions = IOFormat::CsvOptions.new,
    ) : IOFormat::CsvTable
      store, path = @object_stores.resolve(uri)
      tbl = IOFormat::CsvTable.new(store, path, schema, options)
      register_table(name, tbl)
      tbl
    end

    def register_ipc(name : String, uri : String) : IOFormat::IpcTable
      store, path = @object_stores.resolve(uri)
      tbl = IOFormat::IpcTable.new(store, path)
      register_table(name, tbl)
      tbl
    end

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

    def write_ipc(plan : LogicalPlan | LogicalPlanBuilder, uri : String) : Int64
      store, path = @object_stores.resolve(uri)
      rows = 0_i64
      store.open_write(path) do |io|
        rows = IOFormat::IpcCodec.write_stream(execute_stream(plan), io, memory_pool)
      end
      rows
    end

    def register_udf(udf : ScalarUDF) : Nil
      @mutex.synchronize { @udfs[udf.name.downcase] = udf }
    end

    def register_udf(
      name : String,
      returns : Columnar::DataType,
      nullable : Bool = true,
      &block : Array(Columnar::ColumnArray), Columnar::MemoryPool -> Columnar::ColumnArray
    ) : ScalarUDF
      udf = BlockScalarUDF.new(name, returns, nullable, &block)
      register_udf(udf)
      udf
    end

    def udf?(name : String) : ScalarUDF?
      @mutex.synchronize { @udfs[name.downcase]? }
    end

    def table(name : String) : LogicalPlanBuilder
      ref = TableReference.parse(name)
      provider = resolve_table(ref)
      LogicalPlanBuilder.scan(ref.to_s, provider)
    end

    # Parses and plans a SQL query string into a `LogicalPlanBuilder`.
    def sql(query : String, dialect : SQL::SqlDialect = self.dialect) : LogicalPlanBuilder
      stmt = SQL::Parser.parse(query, dialect)
      plan = SQL::SqlToRel.new(self).plan_statement(stmt)
      LogicalPlanBuilder.new(plan)
    end

    def optimize(plan : LogicalPlan) : LogicalPlan
      @optimizer.optimize(plan)
    end

    def optimize(builder : LogicalPlanBuilder) : LogicalPlan
      optimize(builder.build)
    end

    def create_physical_plan(plan : LogicalPlan) : ExecutionPlan
      cfg_snap = self.config
      raw_phys = @planner.create_physical_plan(optimize(plan), @runtime_env, cfg_snap)
      target_parts = Math.max(@runtime_env.target_partitions, cfg_snap.target_partitions)
      cfg = PhysicalOptimizerConfig.new(target_partitions: target_parts)
      @physical_optimizer.optimize(raw_phys, cfg)
    end

    def create_physical_plan(builder : LogicalPlanBuilder) : ExecutionPlan
      create_physical_plan(builder.build)
    end

    def execute_stream(
      plan : LogicalPlan,
      cancellation : CancellationToken = CancellationToken.new,
    ) : RecordBatchStream
      cfg_snap = self.config
      phys = create_physical_plan(plan)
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
      )
      phys.execute(0, ctx)
    end

    def execute_stream(
      builder : LogicalPlanBuilder,
      cancellation : CancellationToken = CancellationToken.new,
    ) : RecordBatchStream
      execute_stream(builder.build, cancellation)
    end

    def collect(plan : LogicalPlan | LogicalPlanBuilder) : Array(Columnar::RecordBatch)
      execute_stream(plan).collect_batches
    end

    # Extension hook overridden by `querious-metrics` to execute `EXPLAIN ANALYZE`.
    def run_explain_analyze(phys : ExecutionPlan) : String?
      nil
    end
  end
end
