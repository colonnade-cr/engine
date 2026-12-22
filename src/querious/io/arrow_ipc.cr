require "arrow-ipc"
require "./object_store_compat"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module Querious
  module ArrowIpc
    FILE_MAGIC = Arrow::IPC::FILE_MAGIC

    alias Footer = Arrow::IPC::Footer
    alias StreamWriter = Arrow::IPC::StreamWriter
    alias StreamReader = Arrow::IPC::StreamReader
    alias FileWriter = Arrow::IPC::FileWriter
    alias FileReader = Arrow::IPC::FileReader

    # `Querious::TableProvider` reading an Apache Arrow IPC File (Feather v2) or
    # Arrow IPC Stream from any `ObjectStore` with projection and limit pushdown.
    class ArrowIpcTable
      include TableProvider

      getter store : IOStore::ObjectStore
      getter path : String
      getter schema : Arrow::Schema
      getter? file_format : Bool
      getter footer : Footer?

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

      def boundedness : Boundedness
        Boundedness::Bounded
      end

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
    class ArrowIpcScanExec < ExecutionPlan
      getter store : IOStore::ObjectStore
      getter path : String
      getter full_schema : Arrow::Schema
      getter schema : Arrow::Schema
      getter projection : Array(Int32)?
      getter fetch : Int64?
      getter footer : Footer?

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

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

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

  class Session
    def register_arrow_ipc(name : String, uri : String) : ArrowIpc::ArrowIpcTable
      store, path = @object_stores.resolve(uri)
      tbl = ArrowIpc::ArrowIpcTable.new(store, path)
      register_table(name, tbl)
      tbl
    end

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
