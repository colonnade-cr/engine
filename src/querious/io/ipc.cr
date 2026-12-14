require "querious-object-store"
require "../execution/disk_manager"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"
require "../physical_plan/channel_stream"

module Querious
  module IOFormat
    # Self-describing Querious Columnar Binary IPC stream format (`QIPC`).
    # Losslessly serializes schema + off-GC `RecordBatch` streams directly to/from
    # any `IO` or `ObjectStore`.
    module IpcCodec
      extend self

      FILE_MAGIC = 0x5149_5043_u32 # "QIPC"
      VERSION    =           1_u16

      def write_schema(io : IO, schema : Columnar::Schema) : Nil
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

      def read_schema(io : IO) : Columnar::Schema
        magic = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
        raise Error.new("Invalid QIPC magic: 0x#{magic.to_s(16)}") unless magic == FILE_MAGIC
        ver = io.read_bytes(UInt16, IO::ByteFormat::LittleEndian)
        raise Error.new("Unsupported QIPC version: #{ver}") unless ver == VERSION

        field_count = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
        fields = Array(Columnar::Field).new(field_count) do
          name_len = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
          name_buf = Bytes.new(name_len)
          io.read_fully(name_buf)
          name = String.new(name_buf)

          kind = Columnar::TypeKind.from_value(io.read_byte.not_nil!)
          tu_raw = io.read_byte.not_nil!
          tu = tu_raw == 255_u8 ? nil : Columnar::TimeUnit.from_value(tu_raw)

          tz_len = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
          tz = if tz_len > 0
                 tz_buf = Bytes.new(tz_len)
                 io.read_fully(tz_buf)
                 String.new(tz_buf)
               else
                 nil
               end

          nullable = io.read_byte.not_nil! != 0_u8
          dt = Columnar::DataType.new(kind, tu, tz)
          Columnar::Field.new(name, dt, nullable: nullable)
        end

        Columnar::Schema.new(fields)
      end

      def write_stream(stream : RecordBatchStream, io : IO, pool : Columnar::MemoryPool) : Int64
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
    class IpcTable
      include TableProvider

      getter store : IOStore::ObjectStore
      getter path : String
      getter schema : Columnar::Schema

      def initialize(@store : IOStore::ObjectStore, @path : String)
        @schema = @store.open_read(@path) { |io| IpcCodec.read_schema(io) }
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        IpcScanExec.new(@store, @path, @schema, projection, fetch)
      end
    end

    class IpcScanExec < ExecutionPlan
      getter store : IOStore::ObjectStore
      getter path : String
      getter full_schema : Columnar::Schema
      getter schema : Columnar::Schema
      getter projection : Array(Int32)?
      getter fetch : Int64?

      def initialize(
        @store : IOStore::ObjectStore,
        @path : String,
        @full_schema : Columnar::Schema,
        @projection : Array(Int32)? = nil,
        @fetch : Int64? = nil,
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
