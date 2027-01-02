require "arrow-avro"
require "./object_store_compat"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module QueryFlow
  # Apache Avro Object Container File (OCF) integration for QueryFlow.
  #
  # Re-exports `Arrow::Avro` schema, reader, writer, and error types alongside
  # `AvroTableProvider` and `AvroScanExec` for querying single `.avro` files or
  # multi-file directory prefixes with parallel partition scanning.
  #
  # ```
  # session = QueryFlow::Session.new
  # session.register_avro("users", "file:///data/users/")
  # batches = session.collect(session.sql("SELECT id, email FROM users LIMIT 50"))
  # batches.each(&.release)
  # ```
  module Avro
    # Alias for `Arrow::Avro::Error`, the base error raised by Avro operations.
    alias Error = Arrow::Avro::Error

    # Alias for `Arrow::Avro::SchemaError`, raised on invalid or missing Avro schemas.
    alias SchemaError = Arrow::Avro::SchemaError

    # Alias for `Arrow::Avro::CodecError`, raised on unsupported or corrupt OCF block compression.
    alias CodecError = Arrow::Avro::CodecError

    # Alias for `Arrow::Avro::ResolutionError`, raised when reader/writer schema resolution fails.
    alias ResolutionError = Arrow::Avro::ResolutionError

    # Alias for `Arrow::Avro::Schema`, representing a parsed Avro schema definition.
    alias Schema = Arrow::Avro::Schema

    # Alias for `Arrow::Avro::Field`, representing a record field in an Avro schema.
    alias Field = Arrow::Avro::Field

    # Alias for `Arrow::Avro::OcfCodec`, specifying OCF compression codecs (e.g., null, deflate, snappy, zstandard).
    alias OcfCodec = Arrow::Avro::OcfCodec

    # Alias for `Arrow::Avro::OcfReader`, reading raw blocks and metadata from an Avro OCF stream.
    alias OcfReader = Arrow::Avro::OcfReader

    # Alias for `Arrow::Avro::OcfWriter`, writing Avro OCF headers and compressed data blocks.
    alias OcfWriter = Arrow::Avro::OcfWriter

    # Alias for `Arrow::Avro::ArrowSchemaMapper`, converting between Avro and Arrow schemas.
    alias ArrowSchemaMapper = Arrow::Avro::ArrowSchemaMapper

    # Alias for `Arrow::Avro::AvroBatchReader`, decoding Avro OCF streams into `Arrow::RecordBatch`es.
    alias AvroBatchReader = Arrow::Avro::AvroBatchReader

    # Alias for `Arrow::Avro::AvroWriter`, encoding `Arrow::RecordBatch`es into an Avro OCF stream.
    alias AvroWriter = Arrow::Avro::AvroWriter

    # `QueryFlow::TableProvider` reading a single Avro OCF file OR a directory
    # prefix of `.avro` files from any `ObjectStore`, with projection pushdown,
    # limit (`fetch`) pushdown, and multi-file parallel scan partitioning.
    #
    # ```
    # store = ObjectStore::LocalObjectStore.new("/data")
    # table = QueryFlow::Avro::AvroTableProvider.new(store, "events.avro")
    # table.schema     # => Arrow::Schema
    # table.files.size # => 1
    # ```
    class AvroTableProvider
      include TableProvider

      # Returns the backing object store.
      getter store : ::ObjectStore

      # Returns the file path or directory prefix within `#store`.
      getter path : ::String

      # Returns the resolved sorted list of `.avro` file paths belonging to this table.
      getter files : ::Array(::String)

      # Returns the native Avro schema read from the OCF file header.
      getter avro_schema : Arrow::Avro::Schema

      # Returns the mapped `Arrow::Schema` exposed to the QueryFlow planner.
      getter schema : Arrow::Schema

      # Creates an `AvroTableProvider` for a single file or directory prefix `path`
      # in `store`, optionally reusing pre-resolved `files` and `avro_schema`.
      #
      # Raises `Arrow::Avro::SchemaError` if no `.avro` files exist at `path`.
      def initialize(
        @store : ::ObjectStore,
        @path : ::String,
        files : ::Array(::String)? = nil,
        avro_schema : Arrow::Avro::Schema? = nil,
      )
        @files = files || resolve_files(@store, @path)
        if @files.empty?
          raise Arrow::Avro::SchemaError.new("No Avro files found at #{@path.inspect}")
        end

        @avro_schema = avro_schema || read_header_schema(@store, @files[0])
        @schema = Arrow::Avro::ArrowSchemaMapper.to_arrow(@avro_schema)
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Builds an `AvroScanExec` physical plan with optional column `projection`
      # and `fetch` limit pushdown.
      def scan(
        projection : ::Array(Int32)?,
        filters : ::Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        AvroScanExec.new(@store, @path, @files, @schema, projection, fetch)
      end

      # Resolves `path` in `store` to a single file or a sorted list of `.avro` files under a directory prefix.
      private def resolve_files(store : ::ObjectStore, path : ::String) : ::Array(::String)
        if store.exists?(path)
          [path]
        else
          prefix = path.empty? || path.ends_with?('/') ? path : "#{path}/"
          listed = store.list(prefix).select { |k| k.ends_with?(".avro") }
          if listed.empty? && !path.ends_with?('/')
            listed = store.list(path).select { |k| k.ends_with?(".avro") }
          end
          listed.sort!
          listed
        end
      end

      # Reads and returns the native Avro schema from the OCF header of `file_path`.
      private def read_header_schema(store : ::ObjectStore, file_path : ::String) : Arrow::Avro::Schema
        store.open_read(file_path) do |io|
          Arrow::Avro::OcfReader.new(io).schema
        end
      end
    end

    # Physical scan operator for `AvroTableProvider` supporting projection
    # pushdown, limit (`fetch`) pushdown, and parallel multi-file partitioning.
    #
    # ```
    # exec = QueryFlow::Avro::AvroScanExec.new(
    #   store,
    #   "events/",
    #   files,
    #   table.schema,
    #   projection: [0, 1],
    #   partitions: 4,
    # )
    # ```
    class AvroScanExec < ExecutionPlan
      # Returns the backing object store.
      getter store : ::ObjectStore

      # Returns the logical source path or prefix.
      getter path : ::String

      # Returns the list of `.avro` files scanned across all partitions.
      getter files : ::Array(::String)

      # Returns the full unprojected `Arrow::Schema`.
      getter full_schema : Arrow::Schema

      # Returns the output `Arrow::Schema` after applying `#projection`.
      getter schema : Arrow::Schema

      # Returns the projected column indices, or `nil` when reading all columns.
      getter projection : ::Array(Int32)?

      # Returns the maximum number of rows to emit, or `nil` if unbounded.
      getter fetch : Int64?

      # Returns the number of parallel output partitions for this scan.
      getter partitions : Int32

      # Creates a new `AvroScanExec` over `files` in `store`.
      #
      # Raises `ArgumentError` if `partitions < 1`.
      def initialize(
        @store : ::ObjectStore,
        @path : ::String,
        @files : ::Array(::String),
        @full_schema : Arrow::Schema,
        @projection : ::Array(Int32)? = nil,
        @fetch : Int64? = nil,
        @partitions : Int32 = 1,
      )
        raise ArgumentError.new("AvroScanExec partitions must be >= 1, got #{@partitions}") if @partitions < 1
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns `Partitioning::Unknown` with `#partitions` parallel streams.
      def output_partitioning : Partitioning
        Partitioning::Unknown.new(@partitions)
      end

      # Scales this scan up to `target_partitions` (capped by `#files.size`) when
      # scanning multiple files without a `fetch` limit.
      def with_target_partitions(target_partitions : Int32) : ExecutionPlan
        if @partitions == 1 && @fetch.nil? && @files.size > 1 && target_partitions > 1
          eff = Math.min(target_partitions, @files.size)
          AvroScanExec.new(@store, @path, @files, @full_schema, @projection, @fetch, partitions: eff)
        else
          self
        end
      end

      # Returns an empty array because a scan operator is a leaf node.
      def children : ::Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes the assigned file slice for `partition` using `context`,
      # streaming `Arrow::RecordBatch`es and accounting scanned bytes.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if partition < 0 || partition >= @partitions
          raise ArgumentError.new("AvroScanExec partition #{partition} out of range 0...#{@partitions}")
        end

        part_files = if @partitions == 1
                       @files
                     else
                       total = @files.size
                       base = total // @partitions
                       rem = total % @partitions
                       start = partition * base + Math.min(partition, rem)
                       len = base + (partition < rem ? 1 : 0)
                       len > 0 ? @files[start, len] : [] of ::String
                     end

        store = @store
        projection = @projection
        fetch = @fetch
        out_schema = @schema
        pool = context.memory_pool

        ChannelBatchStream.spawn(out_schema, context) do |sender|
          emitted = 0_i64
          part_files.each do |file_path|
            break if sender.cancelled?
            break if fetch && emitted >= fetch

            remaining = fetch ? (fetch - emitted) : nil
            store.open_read(file_path) do |io|
              reader = Arrow::Avro::AvroBatchReader.new(io, pool: pool, projection: projection)
              reader.each_batch(fetch: remaining) do |batch|
                if sender.cancelled?
                  batch.release
                  break
                end
                begin
                  context.record_scan_bytes!(ColumnarSpillCodec.estimate_batch_bytes(batch))
                rescue ex
                  batch.release
                  raise ex
                end
                emitted += batch.row_count.to_i64
                unless sender.send(batch)
                  break
                end
                break if fetch && emitted >= fetch
              end
            end
          end
          sender.send(Watermark::MAX)
        end
      end

      # Writes a human-readable summary of this Avro scan operator to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["AvroScanExec: #{@path.inspect} files=#{@files.size}"]
        parts << "partitions=#{@partitions}" if @partitions > 1
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end
    end
  end

  # Reopens `Session` to expose Apache Avro registration and export helpers.
  class Session
    # Registers an Apache Avro OCF file or directory prefix at `uri` as a
    # queryable SQL table named `name`.
    #
    # ```
    # session = QueryFlow::Session.new
    # tbl = session.register_avro("events", "file:///data/events.avro")
    # batches = session.collect(session.sql("SELECT COUNT(*) FROM events"))
    # batches.each(&.release)
    # ```
    def register_avro(name : String, uri : String) : Avro::AvroTableProvider
      store, path = @object_stores.resolve(uri)
      tbl = Avro::AvroTableProvider.new(store, path)
      register_table(name, tbl)
      tbl
    end

    # Streams the results of `plan` into an Apache Avro OCF file at `uri` using
    # the specified `codec` and `block_rows` block size, returning total rows written.
    #
    # ```
    # session = QueryFlow::Session.new
    # rows = session.write_avro(
    #   session.sql("SELECT 1 AS id, 'ok' AS status"),
    #   "mem:///out.avro",
    #   codec: QueryFlow::Avro::OcfCodec::Deflate,
    # )
    # ```
    def write_avro(
      plan : LogicalPlan | LogicalPlanBuilder,
      uri : String,
      codec : Arrow::Avro::OcfCodec = Arrow::Avro::OcfCodec::Deflate,
      block_rows : Int32 = 4096,
    ) : Int64
      store, path = @object_stores.resolve(uri)
      stream = execute_stream(plan)
      rows = 0_i64
      store.open_write(path) do |io|
        writer = Arrow::Avro::AvroWriter.new(io, stream.schema, codec: codec, block_rows: block_rows)
        begin
          stream.each_batch do |batch|
            begin
              rows += writer.write_batch(batch)
            ensure
              batch.release
            end
          end
        ensure
          writer.close
        end
      end
      rows
    end
  end
end
