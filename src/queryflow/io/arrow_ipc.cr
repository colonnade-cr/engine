require "arrow-ipc"
require "./object_store_compat"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module QueryFlow
  # Apache Arrow IPC (Feather v2 File and Streaming) integration for QueryFlow.
  #
  # Re-exports core `Arrow::IPC` readers, writers, and metadata types alongside
  # `ArrowIpcTable` and `ArrowIpcScanExec` for querying and writing Arrow IPC
  # datasets through `QueryFlow::Session`.
  #
  # ```
  # session = QueryFlow::Session.new
  # session.register_arrow_ipc("events", "file:///data/events.arrow")
  # batches = session.collect(session.sql("SELECT id, kind FROM events LIMIT 100"))
  # batches.each(&.release)
  # ```
  module ArrowIpc
    # 6-byte magic header (`"ARROW1"`) identifying an Apache Arrow IPC File (Feather v2).
    FILE_MAGIC = Arrow::IPC::FILE_MAGIC

    # Alias for `Arrow::IPC::Footer`, representing the parsed footer metadata of an Arrow IPC file.
    alias Footer = Arrow::IPC::Footer

    # Alias for `Arrow::IPC::StreamWriter`, writing record batches in Arrow IPC streaming format.
    alias StreamWriter = Arrow::IPC::StreamWriter

    # Alias for `Arrow::IPC::StreamReader`, reading record batches from an Arrow IPC stream.
    alias StreamReader = Arrow::IPC::StreamReader

    # Alias for `Arrow::IPC::FileWriter`, writing record batches in Arrow IPC file (Feather v2) format.
    alias FileWriter = Arrow::IPC::FileWriter

    # Alias for `Arrow::IPC::FileReader`, reading random-access record batches from an Arrow IPC file.
    alias FileReader = Arrow::IPC::FileReader

    # `QueryFlow::TableProvider` reading an Apache Arrow IPC File (Feather v2) or
    # Arrow IPC Stream from any `ObjectStore` with projection and limit pushdown.
    #
    # ```
    # store = ObjectStore::LocalObjectStore.new("/data")
    # table = QueryFlow::ArrowIpc::ArrowIpcTable.new(store, "events.arrow")
    # table.file_format? # => true
    # table.schema       # => Arrow::Schema
    # ```
    class ArrowIpcTable
      include TableProvider

      # Returns the backing object store containing the Arrow IPC resource.
      getter store : IOStore::ObjectStore

      # Returns the object path within `#store`.
      getter path : String

      # Returns the Arrow schema extracted from the file footer or stream header.
      getter schema : Arrow::Schema

      # Returns `true` if the backing object uses Arrow IPC File (Feather v2) format,
      # or `false` if it is an Arrow IPC stream.
      getter? file_format : Bool

      # Returns the parsed IPC file footer when `#file_format?` is `true`, or `nil` for streams.
      getter footer : Footer?

      # Opens `path` in `store`, detects whether it is an Arrow IPC File or Stream,
      # and loads its schema (and footer for file format).
      def initialize(@store : IOStore::ObjectStore, @path : String)
        file_fmt = false
        parsed_footer : Footer? = nil
        parsed_schema : Arrow::Schema? = nil

        @store.open_read(@path) do |io|
          magic_buf = Bytes.new(6)
          n = io.read(magic_buf)
          if n == 6 && magic_buf == FILE_MAGIC
            file_fmt = true
            f = FileReader.read_footer(io)
            parsed_footer = f
            parsed_schema = f.schema
          else
            io.seek(0, IO::Seek::Set)
            parsed_schema = StreamReader.new(io).read_schema
          end
        end

        @file_format = file_fmt
        @footer = parsed_footer
        @schema = parsed_schema.not_nil!
      end

      # Returns `Boundedness::Bounded` because Arrow IPC sources have finite length.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Builds an `ArrowIpcScanExec` physical plan applying optional `projection`
      # and `fetch` limit pushdown.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        ArrowIpcScanExec.new(@store, @path, @schema, projection, fetch, @footer)
      end
    end

    # Physical scan operator for Arrow IPC File & Stream sources with
    # projection and limit (`fetch`) pushdown.
    #
    # ```
    # plan = QueryFlow::ArrowIpc::ArrowIpcScanExec.new(
    #   store,
    #   "events.arrow",
    #   table.schema,
    #   projection: [0, 2],
    #   fetch: 50_i64,
    #   footer: table.footer,
    # )
    # ```
    class ArrowIpcScanExec < ExecutionPlan
      # Returns the backing object store.
      getter store : IOStore::ObjectStore

      # Returns the object path within `#store`.
      getter path : String

      # Returns the unprojected Arrow schema of the underlying IPC source.
      getter full_schema : Arrow::Schema

      # Returns the output Arrow schema after applying `#projection`.
      getter schema : Arrow::Schema

      # Returns the projected column indices, or `nil` when reading all columns.
      getter projection : Array(Int32)?

      # Returns the maximum number of rows to emit, or `nil` if unbounded.
      getter fetch : Int64?

      # Returns the cached Arrow IPC file footer, or `nil` for streaming sources.
      getter footer : Footer?

      # Creates a new Arrow IPC physical scan operator for `path` in `store`.
      def initialize(
        @store : IOStore::ObjectStore,
        @path : String,
        @full_schema : Arrow::Schema,
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
        @footer : Footer? = nil,
      )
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

      # Returns an empty array because a scan operator is a leaf node.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes the scan for `partition` using `context`, streaming projected
      # and limit-bounded `Arrow::RecordBatch`es followed by `Watermark::MAX`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        pool = context.memory_pool
        store = @store
        path = @path
        proj = @projection
        fetch = @fetch
        footer = @footer
        out_schema = @schema

        ChannelBatchStream.spawn(out_schema, context) do |sender|
          emitted = 0_i64
          store.open_read(path) do |io|
            if f = footer
              f.record_batches.size.times do |idx|
                break if sender.cancelled?
                break if fetch && emitted >= fetch

                raw = FileReader.read_batch_at(io, f, idx, pool)
                batch = apply_projection_and_limit(raw, proj, fetch, emitted)
                emitted += batch.row_count
                break unless sender.send(batch)
              end
            else
              reader = StreamReader.new(io)
              reader.read_schema
              loop do
                break if sender.cancelled?
                break if fetch && emitted >= fetch

                raw = reader.read_batch(pool)
                break unless raw

                batch = apply_projection_and_limit(raw, proj, fetch, emitted)
                emitted += batch.row_count
                break unless sender.send(batch)
              end
            end
          end
          sender.send(Watermark::MAX)
        end
      end

      # Writes a human-readable single-line summary of this scan node to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        fmt = @footer ? "file" : "stream"
        parts = ["ArrowIpcScanExec(#{fmt}): #{@path.inspect}"]
        if f = @footer
          parts << "batches=#{f.record_batches.size}"
        end
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if lim = @fetch
          parts << "fetch=#{lim}"
        end
        write_line(io, indent, parts.join(' '))
      end

      # Applies optional column `proj` and remaining `fetch` row limit to `raw`, releasing intermediate batches.
      private def apply_projection_and_limit(
        raw : Arrow::RecordBatch,
        proj : Array(Int32)?,
        fetch : Int64?,
        emitted : Int64,
      ) : Arrow::RecordBatch
        batch = if proj
                  begin
                    projected = raw.project(proj)
                    raw.release
                    projected
                  rescue ex
                    raw.release
                    raise ex
                  end
                else
                  raw
                end

        if fetch
          rem = (fetch - emitted).to_i32
          if batch.row_count > rem
            begin
              sliced = batch.slice(0, rem)
              batch.release
              batch = sliced
            rescue ex
              batch.release
              raise ex
            end
          end
        end

        batch
      end
    end
  end

  # Reopens `Session` to expose Apache Arrow IPC registration and export helpers.
  class Session
    # Registers an Apache Arrow IPC File (Feather v2) or Stream at `uri` as a
    # queryable SQL table named `name`.
    #
    # ```
    # session = QueryFlow::Session.new
    # tbl = session.register_arrow_ipc("events", "file:///data/events.arrow")
    # batches = session.collect(session.sql("SELECT * FROM events LIMIT 10"))
    # batches.each(&.release)
    # ```
    def register_arrow_ipc(name : String, uri : String) : ArrowIpc::ArrowIpcTable
      store, path = @object_stores.resolve(uri)
      tbl = ArrowIpc::ArrowIpcTable.new(store, path)
      register_table(name, tbl)
      tbl
    end

    # Executes `plan` and writes its output stream to `uri` in Apache Arrow IPC
    # File format (`file_format: true`) or Streaming format (`file_format: false`),
    # returning the total number of rows written.
    #
    # ```
    # session = QueryFlow::Session.new
    # rows = session.write_arrow_ipc(session.sql("SELECT 1 AS id"), "mem:///out.arrow")
    # ```
    def write_arrow_ipc(
      plan : LogicalPlan | LogicalPlanBuilder,
      uri : String,
      file_format : Bool = true,
    ) : Int64
      store, path = @object_stores.resolve(uri)
      rows = 0_i64
      store.open_write(path) do |io|
        stream = execute_stream(plan)
        if file_format
          rows = Arrow::IPC::FileWriter.write_stream(stream, io, memory_pool)
        else
          rows = Arrow::IPC::StreamWriter.write_stream(stream, io, memory_pool)
        end
      end
      rows
    end
  end
end
