require "./table_provider"
require "querious-columnar"

module Querious
  # A named collection of tables/streams (e.g., `public`, `analytics`).
  module SchemaProvider
    abstract def table_names : Array(String)
    abstract def table?(name : String) : TableProvider?

    def register_table(name : String, provider : TableProvider) : Nil
      raise UnsupportedError.new("#{self.class} does not support dynamic table registration")
    end

    def deregister_table(name : String) : TableProvider?
      raise UnsupportedError.new("#{self.class} does not support table deregistration")
    end
  end

  class MemorySchemaProvider
    include SchemaProvider

    @tables = {} of String => TableProvider

    def table_names : Array(String)
      @tables.keys
    end

    def table?(name : String) : TableProvider?
      @tables[name]?
    end

    def register_table(name : String, provider : TableProvider) : Nil
      @tables[name] = provider
    end

    def deregister_table(name : String) : TableProvider?
      @tables.delete(name)
    end
  end

  # A named collection of schemas (e.g., `querious`, `warehouse`).
  module CatalogProvider
    abstract def schema_names : Array(String)
    abstract def schema?(name : String) : SchemaProvider?

    def register_schema(name : String, provider : SchemaProvider) : Nil
      raise UnsupportedError.new("#{self.class} does not support dynamic schema registration")
    end
  end

  class MemoryCatalogProvider
    include CatalogProvider

    @schemas = {} of String => SchemaProvider

    def initialize(default_schema : String = "public")
      @schemas[default_schema] = MemorySchemaProvider.new
    end

    def schema_names : Array(String)
      @schemas.keys
    end

    def schema?(name : String) : SchemaProvider?
      @schemas[name]?
    end

    def register_schema(name : String, provider : SchemaProvider) : Nil
      @schemas[name] = provider
    end
  end
end
