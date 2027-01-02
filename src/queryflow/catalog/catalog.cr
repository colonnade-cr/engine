require "sync"
require "./table_provider"
require "queryflow-common"

module QueryFlow
  # A named collection of tables/streams (e.g., `public`, `analytics`).
  #
  # Implement this module to expose a dynamic or remote namespace of
  # `TableProvider`s under a `CatalogProvider`.
  #
  # ```
  # schema = QueryFlow::MemorySchemaProvider.new
  # session.register_schema("analytics", schema)
  # ```
  module SchemaProvider
    # Lists all table names available in this schema.
    abstract def table_names : Array(String)
    # Looks up a `TableProvider` by `name`, or returns `nil` if absent.
    abstract def table?(name : String) : TableProvider?

    # Dynamically registers `provider` under `name` (if supported).
    def register_table(name : String, provider : TableProvider) : Nil
      raise UnsupportedError.new("#{self.class} does not support dynamic table registration")
    end

    # Removes and returns the `TableProvider` registered under `name` (if supported).
    def deregister_table(name : String) : TableProvider?
      raise UnsupportedError.new("#{self.class} does not support table deregistration")
    end
  end

  # Thread-safe in-memory `SchemaProvider` backed by a hash table.
  class MemorySchemaProvider
    include SchemaProvider

    @mutex = Sync::RWLock.new
    @tables = {} of String => TableProvider

    # Returns all table names currently registered in this schema.
    def table_names : Array(String)
      @mutex.read { @tables.keys }
    end

    # Returns the `TableProvider` registered under `name`, or `nil` if absent.
    def table?(name : String) : TableProvider?
      @mutex.read { @tables[name]? }
    end

    # Registers or replaces `provider` under `name`.
    def register_table(name : String, provider : TableProvider) : Nil
      @mutex.write { @tables[name] = provider }
    end

    # Removes and returns the `TableProvider` registered under `name`, or `nil` if absent.
    def deregister_table(name : String) : TableProvider?
      @mutex.write { @tables.delete(name) }
    end
  end

  # A named collection of schemas (e.g., `queryflow`, `warehouse`).
  #
  # Register custom catalogs via `Session#register_catalog` to enable 3-part
  # SQL references (`SELECT * FROM warehouse.analytics.events`).
  #
  # ```
  # warehouse = QueryFlow::MemoryCatalogProvider.new(default_schema: "analytics")
  # session.register_catalog("warehouse", warehouse)
  # ```
  module CatalogProvider
    # Lists all schema names available in this catalog.
    abstract def schema_names : Array(String)
    # Looks up a `SchemaProvider` by `name`, or returns `nil` if absent.
    abstract def schema?(name : String) : SchemaProvider?

    # Dynamically registers a `SchemaProvider` under `name` (if supported).
    def register_schema(name : String, provider : SchemaProvider) : Nil
      raise UnsupportedError.new("#{self.class} does not support dynamic schema registration")
    end
  end

  # Thread-safe in-memory `CatalogProvider` initialized with a single default schema.
  #
  # ```
  # catalog = QueryFlow::MemoryCatalogProvider.new(default_schema: "analytics")
  # catalog.schema_names # => ["analytics"]
  # ```
  class MemoryCatalogProvider
    include CatalogProvider

    @mutex = Sync::RWLock.new
    @schemas = {} of String => SchemaProvider

    # Creates an in-memory catalog containing an empty `MemorySchemaProvider`
    # registered under `default_schema`.
    def initialize(default_schema : String = "public")
      @schemas[default_schema] = MemorySchemaProvider.new
    end

    # Returns all schema names currently registered in this catalog.
    def schema_names : Array(String)
      @mutex.read { @schemas.keys }
    end

    # Returns the `SchemaProvider` registered under `name`, or `nil` if absent.
    def schema?(name : String) : SchemaProvider?
      @mutex.read { @schemas[name]? }
    end

    # Registers or replaces `provider` under `name`.
    def register_schema(name : String, provider : SchemaProvider) : Nil
      @mutex.write { @schemas[name] = provider }
    end
  end
end
