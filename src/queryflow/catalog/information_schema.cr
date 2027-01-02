require "json"
require "./catalog"
require "./tables"
require "../physical_plan/execution_plan"

module QueryFlow
  # Physical execution operators and plan nodes implementing `ExecutionPlan`.
  module Physical
    # Lightweight virtual table execution plan backed by a lazy batch producer
    # block (used by built-in `information_schema` tables with zero extra deps).
    #
    # ```
    # plan = QueryFlow::Physical::VirtualTableExec.new("virtual", schema) do |pool|
    #   Arrow::RecordBatch.new(schema, cols)
    # end
    # ```
    class VirtualTableExec < ExecutionPlan
      # Display name of the virtual table source.
      getter name : String

      # Projected output Arrow schema produced by this execution plan.
      getter schema : Arrow::Schema

      # Optional zero-based column indices projected from the full schema.
      getter projection : Array(Int32)?

      # Optional maximum row count to emit.
      getter fetch : Int64?

      @full_schema : Arrow::Schema
      @producer : Proc(Arrow::MemoryPool, Arrow::RecordBatch?)

      # Creates a virtual table plan whose batches are produced lazily on execution.
      def initialize(
        @name : String,
        full_schema : Arrow::Schema,
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
        &producer : Arrow::MemoryPool -> Arrow::RecordBatch?
      )
        @full_schema = full_schema
        @schema = @projection ? full_schema.project(@projection.not_nil!) : full_schema
        @producer = producer
      end

      # Returns `Boundedness::Bounded` because virtual tables emit a finite batch.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns an empty array because this is a leaf execution plan.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes the producer callback for `partition` using `context`'s memory pool.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        VirtualTableStream.new(@schema, @projection, @fetch, @producer, context.memory_pool)
      end

      # Writes a human-readable plan description to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "VirtualTableExec: #{@name}")
      end

      # Single-batch `RecordBatchStream` that lazily invokes the virtual table producer.
      private class VirtualTableStream < RecordBatchStream
        # Projected output schema of this stream.
        getter schema : Arrow::Schema
        @projection : Array(Int32)?
        @fetch : Int64?
        @producer : Proc(Arrow::MemoryPool, Arrow::RecordBatch?)
        @pool : Arrow::MemoryPool
        @state = 0

        # Creates a stream wrapping `producer` with optional `projection` and `fetch` limit.
        def initialize(@schema, @projection, @fetch, @producer, @pool)
        end

        # Emits the produced batch (if non-empty), followed by `Watermark::MAX` and `EndOfStream`.
        def next_message : StreamMessage
          case @state
          when 0
            @state = 1
            batch = @producer.call(@pool)
            if batch.nil? || batch.empty?
              batch.try(&.release)
              @state = 2
              return Watermark::MAX
            end
            if proj = @projection
              projected = batch.project(proj)
              batch.release
              batch = projected
            end
            if (f = @fetch) && batch.row_count.to_i64 > f
              sliced = batch.slice(0, f.to_i32)
              batch.release
              batch = sliced
            end
            batch
          when 1
            @state = 2
            Watermark::MAX
          else
            @state = 3
            EndOfStream.new
          end
        end

        # Marks the stream as finished so subsequent reads return `EndOfStream`.
        def close : Nil
          @state = 3
        end
      end
    end
  end

  # Logical view backed by a parsed SQL `Query` (re-planned dynamically against
  # the owning `Session` on each scan).
  #
  # ```
  # session.sql("CREATE VIEW active_users AS SELECT id, name FROM users WHERE active = true")
  # ```
  class ViewTable
    include TableProvider

    # Underlying parsed SQL query definition for the view.
    getter query : SqlParser::Query

    # Optional explicit column aliases applied over the query's output schema.
    getter column_aliases : Array(String)

    # Output Arrow schema resolved from the view query and column aliases.
    getter schema : Arrow::Schema
    @session : Session

    # Creates a view table bound to `session`, backed by `query` and optional `column_aliases`.
    def initialize(
      @session : Session,
      @query : SqlParser::Query,
      @column_aliases : Array(String) = [] of String,
    )
      plan = build_plan
      @schema = plan.schema
    end

    # Returns `Boundedness::Bounded` for SQL views.
    def boundedness : Boundedness
      Boundedness::Bounded
    end

    # Re-plans the view's SQL `query` against the owning session, applying `column_aliases`.
    def build_plan : LogicalPlan
      plan = SQL::SqlToRel.new(@session).plan_query(@query)
      unless @column_aliases.empty?
        unless @column_aliases.size == plan.schema.size
          raise SchemaError.new("View column alias count (#{@column_aliases.size}) does not match query columns (#{plan.schema.size})")
        end
        exprs = Array(LogicalExpr).new(plan.schema.size) do |i|
          ColumnExpr.new(plan.schema[i].name).alias(@column_aliases[i]).as(LogicalExpr)
        end
        plan = Plan::Projection.new(plan, exprs)
      end
      plan
    end

    # Scans the view by planning the underlying query with optional `projection` and `fetch`.
    def scan(
      projection : Array(Int32)?,
      filters : Array(LogicalExpr),
      fetch : Int64?,
    ) : ExecutionPlan
      plan = build_plan
      if proj = projection
        exprs = proj.map { |i| ColumnExpr.new(plan.schema[i].name).as(LogicalExpr) }
        plan = Plan::Projection.new(plan, exprs)
      end
      if f = fetch
        plan = Plan::Limit.new(plan, 0_i64, f)
      end
      @session.create_physical_plan(plan)
    end
  end

  # Simple NDJSON / JSON-lines `TableProvider` backed by `ObjectStore` for
  # `CREATE EXTERNAL TABLE ... STORED AS NDJSON LOCATION '...'`.
  #
  # ```
  # table = QueryFlow::NdjsonTable.new(store, "events.ndjson")
  # session.register_table("events", table)
  # ```
  class NdjsonTable
    include TableProvider

    # Arrow schema of the NDJSON table.
    getter schema : Arrow::Schema
    @store : IOStore::ObjectStore
    @path : String

    # Creates an NDJSON table reading from `path` in `store`, inferring `schema`
    # from the first non-empty JSON line when not explicitly provided.
    def initialize(@store : IOStore::ObjectStore, @path : String, schema : Arrow::Schema? = nil)
      @schema = schema || infer_schema
    end

    # Returns `Boundedness::Bounded` because NDJSON files are finite.
    def boundedness : Boundedness
      Boundedness::Bounded
    end

    # Builds a physical plan that lazily parses the NDJSON file into an Arrow batch.
    def scan(
      projection : Array(Int32)?,
      filters : Array(LogicalExpr),
      fetch : Int64?,
    ) : ExecutionPlan
      store = @store
      path = @path
      full_schema = @schema
      Physical::VirtualTableExec.new("ndjson:#{path}", full_schema, projection, fetch) do |pool|
        NdjsonTable.read_batch(store, path, full_schema, pool)
      end
    end

    # Infers an `Arrow::Schema` from the first non-empty JSON object line in `@path`.
    private def infer_schema : Arrow::Schema
      fields = [] of Arrow::Field
      @store.open_read(@path) do |io|
        while line = io.gets
          stripped = line.strip
          next if stripped.empty?
          obj = JSON.parse(stripped).as_h
          obj.each do |k, v|
            dt = case v.raw
                 when Bool    then Arrow::DataType.boolean
                 when Int64   then Arrow::DataType.int64
                 when Float64 then Arrow::DataType.float64
                 else              Arrow::DataType.utf8_view
                 end
            fields << Arrow::Field.new(k, dt, nullable: true)
          end
          break
        end
      end
      Arrow::Schema.new(fields)
    end

    # Reads all NDJSON lines at `path` in `store` into a single `Arrow::RecordBatch`
    # matching `schema`, or returns `nil` if the file contains no rows.
    def self.read_batch(
      store : IOStore::ObjectStore,
      path : String,
      schema : Arrow::Schema,
      pool : Arrow::MemoryPool,
    ) : Arrow::RecordBatch?
      rows = [] of Hash(String, JSON::Any)
      store.open_read(path) do |io|
        while line = io.gets
          stripped = line.strip
          next if stripped.empty?
          rows << JSON.parse(stripped).as_h
        end
      end
      return nil if rows.empty?

      cols = Array(Arrow::ColumnArray).new(schema.size)
      begin
        schema.fields.each do |field|
          cols << build_col(field, rows, pool)
        end
        Arrow::RecordBatch.new(schema, cols)
      rescue ex
        cols.each(&.release)
        raise ex
      end
    end

    # Builds a single typed `Arrow::ColumnArray` for `field` across parsed JSON `rows`.
    private def self.build_col(
      field : Arrow::Field,
      rows : Array(Hash(String, JSON::Any)),
      pool : Arrow::MemoryPool,
    ) : Arrow::ColumnArray
      name = field.name
      case field.data_type.kind
      when .int64?
        vals = rows.map { |r| v = r[name]?; v && !v.raw.nil? ? v.as_i64 : nil }
        Arrow::Int64Array.from_nullable(vals, pool: pool)
      when .int32?
        vals = rows.map { |r| v = r[name]?; v && !v.raw.nil? ? v.as_i64.to_i32 : nil }
        Arrow::Int32Array.from_nullable(vals, pool: pool)
      when .float64?
        vals = rows.map do |r|
          v = r[name]?
          if v && !v.raw.nil?
            raw = v.raw
            raw.is_a?(Int64) ? raw.to_f64 : v.as_f
          else
            nil
          end
        end
        Arrow::Float64Array.from_nullable(vals, pool: pool)
      when .boolean?
        vals = rows.map { |r| v = r[name]?; v && !v.raw.nil? ? v.as_bool : nil }
        Arrow::BooleanArray.from_nullable(vals, pool: pool)
      else
        vals = rows.map { |r| v = r[name]?; v && !v.raw.nil? ? (v.as_s? || v.to_s) : nil }
        Arrow::Utf8ViewArray.from_nullable(vals, pool: pool)
      end
    end
  end

  # Built-in `information_schema` provider exposing virtual
  # `information_schema.tables`, `information_schema.columns`, and
  # `information_schema.schemata` directly inside `queryflow-engine`.
  #
  # ```
  # df = session.sql("SELECT table_name, table_type FROM information_schema.tables")
  # ```
  class EngineInformationSchemaProvider
    include SchemaProvider

    @tables : Hash(String, TableProvider)

    # Creates an `information_schema` provider inspecting catalogs registered on `session`.
    def initialize(session : Session)
      @tables = {
        "tables"   => EngineInfoSchemaTablesTable.new(session).as(TableProvider),
        "columns"  => EngineInfoSchemaColumnsTable.new(session).as(TableProvider),
        "schemata" => EngineInfoSchemaSchemataTable.new(session).as(TableProvider),
      }
    end

    # Returns the list of built-in `information_schema` table names.
    def table_names : Array(String)
      @tables.keys
    end

    # Looks up a built-in `information_schema` table case-insensitively by `name`.
    def table?(name : String) : TableProvider?
      @tables[name.downcase]?
    end
  end

  # Virtual `information_schema.tables` provider listing all tables and views
  # registered in the session's default catalog.
  class EngineInfoSchemaTablesTable
    include TableProvider

    # Fixed Arrow schema for `information_schema.tables`.
    SCHEMA = Arrow::Schema.new([
      Arrow::Field.new("table_catalog", Arrow::DataType.utf8_view, nullable: false),
      Arrow::Field.new("table_schema", Arrow::DataType.utf8_view, nullable: false),
      Arrow::Field.new("table_name", Arrow::DataType.utf8_view, nullable: false),
      Arrow::Field.new("table_type", Arrow::DataType.utf8_view, nullable: false),
    ])

    @session : Session

    # Creates a virtual `information_schema.tables` table bound to `session`.
    def initialize(@session : Session)
    end

    # Returns the fixed `SCHEMA` for `information_schema.tables`.
    def schema : Arrow::Schema
      SCHEMA
    end

    # Builds a `Physical::VirtualTableExec` enumerating tables across all schemas.
    def scan(projection : Array(Int32)?, filters : Array(LogicalExpr), fetch : Int64?) : ExecutionPlan
      session = @session
      Physical::VirtualTableExec.new("information_schema.tables", SCHEMA, projection, fetch) do |pool|
        catalogs = [] of String
        schemas = [] of String
        names = [] of String
        types = [] of String

        cat_name = session.default_catalog_name
        cat = session.default_catalog
        cat.schema_names.sort.each do |sch_name|
          sch = cat.schema?(sch_name)
          next unless sch
          sch.table_names.sort.each do |tbl_name|
            tbl = sch.table?(tbl_name)
            next unless tbl
            catalogs << cat_name
            schemas << sch_name
            names << tbl_name
            types << if sch_name == "information_schema" || tbl.is_a?(ViewTable)
              "VIEW"
            else
              "BASE TABLE"
            end
          end
        end

        next nil if names.empty?
        cols = Array(Arrow::ColumnArray).new(4)
        begin
          cols << Arrow::Utf8ViewArray.from_values(catalogs, pool: pool)
          cols << Arrow::Utf8ViewArray.from_values(schemas, pool: pool)
          cols << Arrow::Utf8ViewArray.from_values(names, pool: pool)
          cols << Arrow::Utf8ViewArray.from_values(types, pool: pool)
          Arrow::RecordBatch.new(SCHEMA, cols)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end
    end
  end

  # Virtual `information_schema.columns` provider listing column metadata for
  # all tables and views registered in the session's default catalog.
  class EngineInfoSchemaColumnsTable
    include TableProvider

    # Fixed Arrow schema for `information_schema.columns`.
    SCHEMA = Arrow::Schema.new([
      Arrow::Field.new("table_catalog", Arrow::DataType.utf8_view, nullable: false),
      Arrow::Field.new("table_schema", Arrow::DataType.utf8_view, nullable: false),
      Arrow::Field.new("table_name", Arrow::DataType.utf8_view, nullable: false),
      Arrow::Field.new("column_name", Arrow::DataType.utf8_view, nullable: false),
      Arrow::Field.new("ordinal_position", Arrow::DataType.int32, nullable: false),
      Arrow::Field.new("is_nullable", Arrow::DataType.utf8_view, nullable: false),
      Arrow::Field.new("data_type", Arrow::DataType.utf8_view, nullable: false),
    ])

    @session : Session

    # Creates a virtual `information_schema.columns` table bound to `session`.
    def initialize(@session : Session)
    end

    # Returns the fixed `SCHEMA` for `information_schema.columns`.
    def schema : Arrow::Schema
      SCHEMA
    end

    # Builds a `Physical::VirtualTableExec` enumerating columns across all tables.
    def scan(projection : Array(Int32)?, filters : Array(LogicalExpr), fetch : Int64?) : ExecutionPlan
      session = @session
      Physical::VirtualTableExec.new("information_schema.columns", SCHEMA, projection, fetch) do |pool|
        catalogs = [] of String
        schemas = [] of String
        tables = [] of String
        col_names = [] of String
        ordinals = [] of Int32
        nullables = [] of String
        data_types = [] of String

        cat_name = session.default_catalog_name
        cat = session.default_catalog
        cat.schema_names.sort.each do |sch_name|
          sch = cat.schema?(sch_name)
          next unless sch
          sch.table_names.sort.each do |tbl_name|
            tbl = sch.table?(tbl_name)
            next unless tbl
            tbl.schema.fields.each_with_index do |field, idx|
              catalogs << cat_name
              schemas << sch_name
              tables << tbl_name
              col_names << field.name
              ordinals << (idx + 1).to_i32
              nullables << (field.nullable? ? "YES" : "NO")
              data_types << field.data_type.to_s
            end
          end
        end

        next nil if col_names.empty?
        cols = Array(Arrow::ColumnArray).new(7)
        begin
          cols << Arrow::Utf8ViewArray.from_values(catalogs, pool: pool)
          cols << Arrow::Utf8ViewArray.from_values(schemas, pool: pool)
          cols << Arrow::Utf8ViewArray.from_values(tables, pool: pool)
          cols << Arrow::Utf8ViewArray.from_values(col_names, pool: pool)
          cols << Arrow::Int32Array.from_values(ordinals, pool: pool)
          cols << Arrow::Utf8ViewArray.from_values(nullables, pool: pool)
          cols << Arrow::Utf8ViewArray.from_values(data_types, pool: pool)
          Arrow::RecordBatch.new(SCHEMA, cols)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end
    end
  end

  # Virtual `information_schema.schemata` provider listing all schemas
  # registered in the session's default catalog.
  class EngineInfoSchemaSchemataTable
    include TableProvider

    # Fixed Arrow schema for `information_schema.schemata`.
    SCHEMA = Arrow::Schema.new([
      Arrow::Field.new("catalog_name", Arrow::DataType.utf8_view, nullable: false),
      Arrow::Field.new("schema_name", Arrow::DataType.utf8_view, nullable: false),
    ])

    @session : Session

    # Creates a virtual `information_schema.schemata` table bound to `session`.
    def initialize(@session : Session)
    end

    # Returns the fixed `SCHEMA` for `information_schema.schemata`.
    def schema : Arrow::Schema
      SCHEMA
    end

    # Builds a `Physical::VirtualTableExec` enumerating all registered schema names.
    def scan(projection : Array(Int32)?, filters : Array(LogicalExpr), fetch : Int64?) : ExecutionPlan
      session = @session
      Physical::VirtualTableExec.new("information_schema.schemata", SCHEMA, projection, fetch) do |pool|
        cat_name = session.default_catalog_name
        sch_names = session.default_catalog.schema_names.sort
        next nil if sch_names.empty?
        cols = Array(Arrow::ColumnArray).new(2)
        begin
          cols << Arrow::Utf8ViewArray.from_values(Array(String).new(sch_names.size, cat_name), pool: pool)
          cols << Arrow::Utf8ViewArray.from_values(sch_names, pool: pool)
          Arrow::RecordBatch.new(SCHEMA, cols)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end
    end
  end
end
