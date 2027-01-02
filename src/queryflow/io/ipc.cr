require "./object_store_compat"
require "../execution/disk_manager"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module QueryFlow
  # Reopens `IOFormat` to add the QIPC binary stream codec and scan operator.
  module IOFormat
    # Self-describing QueryFlow Columnar Binary IPC stream format (`QIPC`).
    # Losslessly serializes schema + off-GC `RecordBatch` streams directly to/from
    # any `IO` or `ObjectStore`.
    #
    # ```
    # io = IO::Memory.new
    # stream = session.execute_stream(session.sql("SELECT 1 AS id"))
    # rows = QueryFlow::IOFormat::IpcCodec.write_stream(stream, io, session.memory_pool)
    # io.rewind
    # schema = QueryFlow::IOFormat::IpcCodec.read_schema(io)
    # ```
    module IpcCodec
      extend self

      # 4-byte little-endian magic identifier (`"QIPC"`, `0x51495043`) starting every QIPC stream.
      FILE_MAGIC = 0x5149_5043_u32 # "QIPC"

      # Wire format version number for QIPC streams.
      VERSION = 1_u16

      # Writes the QIPC file header and serialized `schema` definition to `io`.
      def write_schema(io : IO, schema : Arrow::Schema) : Nil
        io.write_bytes(FILE_MAGIC, IO::ByteFormat::LittleEndian)
        io.write_bytes(VERSION, IO::ByteFormat::LittleEndian)
        io.write_bytes(schema.size.to_i32, IO::ByteFormat::LittleEndian)

        schema.fields.each do |field|
          name_bytes = field.name.to_slice
          io.write_bytes(name_bytes.size.to_i32, IO::ByteFormat::LittleEndian)
          io.write(name_bytes)
          io.write_byte(field.data_type.kind.value)
          io.write_byte(field.data_type.time_unit.try(&.value) || 255_u8)
          tz_bytes = (field.data_type.timezone || "").to_slice
          io.write_bytes(tz_bytes.size.to_i32, IO::ByteFormat::LittleEndian)
          io.write(tz_bytes) if tz_bytes.size > 0
          io.write_byte(field.nullable? ? 1_u8 : 0_u8)
        end
      end

      # Reads and validates the QIPC file header from `io`, returning the decoded `Arrow::Schema`.
      #
      # Raises `QueryFlow::Error` if the magic bytes or version do not match.
      def read_schema(io : IO) : Arrow::Schema
        magic = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
        raise Error.new("Invalid QIPC magic: 0x#{magic.to_s(16)}") unless magic == FILE_MAGIC
        ver = io.read_bytes(UInt16, IO::ByteFormat::LittleEndian)
        raise Error.new("Unsupported QIPC version: #{ver}") unless ver == VERSION

        field_count = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
        fields = Array(Arrow::Field).new(field_count) do
          name_len = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
          name_buf = Bytes.new(name_len)
          io.read_fully(name_buf)
          name = String.new(name_buf)

          kind = Arrow::TypeKind.from_value(io.read_byte.not_nil!)
          tu_raw = io.read_byte.not_nil!
          tu = tu_raw == 255_u8 ? nil : Arrow::TimeUnit.from_value(tu_raw)

          tz_len = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
          tz = if tz_len > 0
                 tz_buf = Bytes.new(tz_len)
                 io.read_fully(tz_buf)
                 String.new(tz_buf)
               else
                 nil
               end

          nullable = io.read_byte.not_nil! != 0_u8
          dt = Arrow::DataType.new(kind, tu, tz)
          Arrow::Field.new(name, dt, nullable: nullable)
        end

        Arrow::Schema.new(fields)
      end

      # Writes `stream`'s schema header followed by all non-empty batches into `io`
      # using `pool`, releasing each batch as it is written and returning total rows written.
      #
      # ```
      # io = IO::Memory.new
      # rows = QueryFlow::IOFormat::IpcCodec.write_stream(stream, io, session.memory_pool)
      # ```
      def write_stream(stream : RecordBatchStream, io : IO, pool : Arrow::MemoryPool) : Int64
        write_schema(io, stream.schema)
        rows = 0_i64
        stream.each_batch do |batch|
          begin
            unless batch.empty?
              ColumnarSpillCodec.write_batch(io, batch, pool)
              rows += batch.row_count
            end
          ensure
            batch.release
          end
        end
        rows
      end
    end

    # Streaming QIPC `TableProvider` with projection and limit pushdown.
    #
    # ```
    # store = ObjectStore::InMemoryObjectStore.new
    # table = QueryFlow::IOFormat::IpcTable.new(store, "events.qipc")
    # table.schema # => Arrow::Schema
    # ```
    class IpcTable
      include TableProvider

      # Returns the backing object store.
      getter store : IOStore::ObjectStore

      # Returns the QIPC object path within `#store`.
      getter path : String

      # Returns the `Arrow::Schema` read from the QIPC header.
      getter schema : Arrow::Schema

      # Opens `path` in `store` and reads its QIPC schema header.
      def initialize(@store : IOStore::ObjectStore, @path : String)
        @schema = @store.open_read(@path) { |io| IpcCodec.read_schema(io) }
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Builds an `IpcScanExec` physical plan applying optional `projection` and
      # `fetch` limit pushdown.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        IpcScanExec.new(@store, @path, @schema, projection, fetch)
      end
    end

    # Physical scan operator reading QIPC binary streams into `Arrow::RecordBatch`es
    # with column projection and `fetch` limit pushdown.
    #
    # ```
    # exec = QueryFlow::IOFormat::IpcScanExec.new(
    #   store,
    #   "events.qipc",
    #   table.schema,
    #   projection: [0],
    #   fetch: 100_i64,
    # )
    # ```
    class IpcScanExec < ExecutionPlan
      # Returns the backing object store.
      getter store : IOStore::ObjectStore

      # Returns the QIPC object path within `#store`.
      getter path : String

      # Returns the unprojected `Arrow::Schema` of the QIPC file.
      getter full_schema : Arrow::Schema

      # Returns the projected output `Arrow::Schema`.
      getter schema : Arrow::Schema

      # Returns the projected column indices, or `nil` when reading all columns.
      getter projection : Array(Int32)?

      # Returns the maximum number of rows to emit, or `nil` if unbounded.
      getter fetch : Int64?

      # Creates a new `IpcScanExec` for `path` in `store`.
      def initialize(
        @store : IOStore::ObjectStore,
        @path : String,
        @full_schema : Arrow::Schema,
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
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

      # Executes the QIPC scan for `partition` using `context`, streaming
      # projected and limit-bounded batches followed by `Watermark::MAX`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        pool = context.memory_pool
        store = @store
        path = @path
        full_schema = @full_schema
        proj = @projection
        fetch = @fetch
        out_schema = @schema

        ChannelBatchStream.spawn(out_schema, context) do |sender|
          emitted = 0_i64
          store.open_read(path) do |io|
            IpcCodec.read_schema(io) # advance past header
            loop do
              break if sender.cancelled?
              break if fetch && emitted >= fetch

              raw = ColumnarSpillCodec.read_batch(io, full_schema, pool)
              break unless raw

              batch = if proj
                        projected = raw.project(proj)
                        raw.release
                        projected
                      else
                        raw
                      end

              if fetch
                rem = (fetch - emitted).to_i32
                if batch.row_count > rem
                  sliced = batch.slice(0, rem)
                  batch.release
                  batch = sliced
                end
              end

              emitted += batch.row_count
              break unless sender.send(batch)
            end
          end
          sender.send(Watermark::MAX)
        end
      end

      # Writes a human-readable summary of this QIPC scan operator to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["IpcScanExec: #{@path.inspect}"]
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
end
