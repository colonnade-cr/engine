require "json"
require "./catalog"
require "./tables"
require "../physical_plan/execution_plan"

module Querious
  module Physical
    # Lightweight virtual table execution plan backed by a lazy batch producer
    # block (used by built-in `information_schema` tables with zero extra deps).
    class VirtualTableExec < ExecutionPlan
      getter name : String
      getter schema : Columnar::Schema
      getter projection : Array(Int32)?
      getter fetch : Int64?

      @full_schema : Columnar::Schema
      @producer : Proc(Columnar::MemoryPool, Columnar::RecordBatch?)

      def initialize(
        @name : String,
        full_schema : Columnar::Schema,
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
        &producer : Columnar::MemoryPool -> Columnar::RecordBatch?
      )
        @full_schema = full_schema
        @schema = @projection ? full_schema.project(@projection.not_nil!) : full_schema
        @producer = producer
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        VirtualTableStream.new(@schema, @projection, @fetch, @producer, context.memory_pool)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "VirtualTableExec: #{@name}")
      end

      private class VirtualTableStream < RecordBatchStream
        getter schema : Columnar::Schema
        @projection : Array(Int32)?
        @fetch : Int64?
        @producer : Proc(Columnar::MemoryPool, Columnar::RecordBatch?)
        @pool : Columnar::MemoryPool
        @state = 0

        def initialize(@schema, @projection, @fetch, @producer, @pool)
        end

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

        def close : Nil
          @state = 3
        end
      end
    end
  end

  # Logical view backed by a parsed SQL `Query` (re-planned dynamically against
  # the owning `Session` on each scan).
  class ViewTable
    include TableProvider

    getter query : SQL::Query
    getter column_aliases : Array(String)
    getter schema : Columnar::Schema
    @session : Session

    def initialize(
      @session : Session,
      @query : SQL::Query,
      @column_aliases : Array(String) = [] of String,
    )
      plan = build_plan
      @schema = plan.schema
    end

    def boundedness : Boundedness
      Boundedness::Bounded
    end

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
  class NdjsonTable
    include TableProvider

    getter schema : Columnar::Schema
    @store : IOStore::ObjectStore
    @path : String

    def initialize(@store : IOStore::ObjectStore, @path : String, schema : Columnar::Schema? = nil)
      @schema = schema || infer_schema
    end

    def boundedness : Boundedness
      Boundedness::Bounded
    end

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

    private def infer_schema : Columnar::Schema
      fields = [] of Columnar::Field
      @store.open_read(@path) do |io|
        while line = io.gets
          stripped = line.strip
          next if stripped.empty?
          obj = JSON.parse(stripped).as_h
          obj.each do |k, v|
            dt = case v.raw
                 when Bool    then Columnar::DataType.boolean
                 when Int64   then Columnar::DataType.int64
                 when Float64 then Columnar::DataType.float64
                 else              Columnar::DataType.utf8_view
                 end
            fields << Columnar::Field.new(k, dt, nullable: true)
          end
          break
        end
      end
      Columnar::Schema.new(fields)
    end

    def self.read_batch(
      store : IOStore::ObjectStore,
      path : String,
      schema : Columnar::Schema,
      pool : Columnar::MemoryPool,
    ) : Columnar::RecordBatch?
      rows = [] of Hash(String, JSON::Any)
      store.open_read(path) do |io|
        while line = io.gets
          stripped = line.strip
          next if stripped.empty?
          rows << JSON.parse(stripped).as_h
        end
      end
      return nil if rows.empty?

      cols = Array(Columnar::ColumnArray).new(schema.size)
      begin
        schema.fields.each do |field|
          cols << build_col(field, rows, pool)
        end
        Columnar::RecordBatch.new(schema, cols)
      rescue ex
        cols.each(&.release)
        raise ex
      end
    end

    private def self.build_col(
      field : Columnar::Field,
      rows : Array(Hash(String, JSON::Any)),
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
      name = field.name
      case field.data_type.kind
      when .int64?
        vals = rows.map { |r| v = r[name]?; v && !v.raw.nil? ? v.as_i64 : nil }
        Columnar::Int64Array.from_nullable(vals, pool: pool)
      when .int32?
        vals = rows.map { |r| v = r[name]?; v && !v.raw.nil? ? v.as_i64.to_i32 : nil }
        Columnar::Int32Array.from_nullable(vals, pool: pool)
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
        Columnar::Float64Array.from_nullable(vals, pool: pool)
      when .boolean?
        vals = rows.map { |r| v = r[name]?; v && !v.raw.nil? ? v.as_bool : nil }
        Columnar::BooleanArray.from_nullable(vals, pool: pool)
      else
        vals = rows.map { |r| v = r[name]?; v && !v.raw.nil? ? (v.as_s? || v.to_s) : nil }
        Columnar::Utf8ViewArray.from_nullable(vals, pool: pool)
      end
    end
  end

  # Built-in `information_schema` provider exposing virtual
  # `information_schema.tables`, `information_schema.columns`, and
  # `information_schema.schemata` directly inside `querious-engine`.
  class EngineInformationSchemaProvider
    include SchemaProvider

    @tables : Hash(String, TableProvider)

    def initialize(session : Session)
      @tables = {
        "tables"   => EngineInfoSchemaTablesTable.new(session).as(TableProvider),
        "columns"  => EngineInfoSchemaColumnsTable.new(session).as(TableProvider),
        "schemata" => EngineInfoSchemaSchemataTable.new(session).as(TableProvider),
      }
    end

    def table_names : Array(String)
      @tables.keys
    end

    def table?(name : String) : TableProvider?
      @tables[name.downcase]?
    end
  end

  class EngineInfoSchemaTablesTable
    include TableProvider

    SCHEMA = Columnar::Schema.new([
      Columnar::Field.new("table_catalog", Columnar::DataType.utf8_view, nullable: false),
      Columnar::Field.new("table_schema", Columnar::DataType.utf8_view, nullable: false),
      Columnar::Field.new("table_name", Columnar::DataType.utf8_view, nullable: false),
      Columnar::Field.new("table_type", Columnar::DataType.utf8_view, nullable: false),
    ])

    @session : Session

    def initialize(@session : Session)
    end

    def schema : Columnar::Schema
      SCHEMA
    end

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
        cols = Array(Columnar::ColumnArray).new(4)
        begin
          cols << Columnar::Utf8ViewArray.from_values(catalogs, pool: pool)
          cols << Columnar::Utf8ViewArray.from_values(schemas, pool: pool)
          cols << Columnar::Utf8ViewArray.from_values(names, pool: pool)
          cols << Columnar::Utf8ViewArray.from_values(types, pool: pool)
          Columnar::RecordBatch.new(SCHEMA, cols)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end
    end
  end

  class EngineInfoSchemaColumnsTable
    include TableProvider

    SCHEMA = Columnar::Schema.new([
      Columnar::Field.new("table_catalog", Columnar::DataType.utf8_view, nullable: false),
      Columnar::Field.new("table_schema", Columnar::DataType.utf8_view, nullable: false),
      Columnar::Field.new("table_name", Columnar::DataType.utf8_view, nullable: false),
      Columnar::Field.new("column_name", Columnar::DataType.utf8_view, nullable: false),
      Columnar::Field.new("ordinal_position", Columnar::DataType.int32, nullable: false),
      Columnar::Field.new("is_nullable", Columnar::DataType.utf8_view, nullable: false),
      Columnar::Field.new("data_type", Columnar::DataType.utf8_view, nullable: false),
    ])

    @session : Session

    def initialize(@session : Session)
    end

    def schema : Columnar::Schema
      SCHEMA
    end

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
        cols = Array(Columnar::ColumnArray).new(7)
        begin
          cols << Columnar::Utf8ViewArray.from_values(catalogs, pool: pool)
          cols << Columnar::Utf8ViewArray.from_values(schemas, pool: pool)
          cols << Columnar::Utf8ViewArray.from_values(tables, pool: pool)
          cols << Columnar::Utf8ViewArray.from_values(col_names, pool: pool)
          cols << Columnar::Int32Array.from_values(ordinals, pool: pool)
          cols << Columnar::Utf8ViewArray.from_values(nullables, pool: pool)
          cols << Columnar::Utf8ViewArray.from_values(data_types, pool: pool)
          Columnar::RecordBatch.new(SCHEMA, cols)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end
    end
  end

  class EngineInfoSchemaSchemataTable
    include TableProvider

    SCHEMA = Columnar::Schema.new([
      Columnar::Field.new("catalog_name", Columnar::DataType.utf8_view, nullable: false),
      Columnar::Field.new("schema_name", Columnar::DataType.utf8_view, nullable: false),
    ])

    @session : Session

    def initialize(@session : Session)
    end

    def schema : Columnar::Schema
      SCHEMA
    end

    def scan(projection : Array(Int32)?, filters : Array(LogicalExpr), fetch : Int64?) : ExecutionPlan
      session = @session
      Physical::VirtualTableExec.new("information_schema.schemata", SCHEMA, projection, fetch) do |pool|
        cat_name = session.default_catalog_name
        sch_names = session.default_catalog.schema_names.sort
        next nil if sch_names.empty?
        cols = Array(Columnar::ColumnArray).new(2)
        begin
          cols << Columnar::Utf8ViewArray.from_values(Array(String).new(sch_names.size, cat_name), pool: pool)
          cols << Columnar::Utf8ViewArray.from_values(sch_names, pool: pool)
          Columnar::RecordBatch.new(SCHEMA, cols)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end
    end
  end
end
