require "file_utils"
require "querious-columnar"

module Querious
  # Fast binary columnar codec for spilling `RecordBatch`es to temporary disk
  # files and streaming them back directly into a `MemoryPool`.
  module ColumnarSpillCodec
    extend self

    MAGIC = 0x5153_504C_u32 # "QSPL"

    def write_batch(io : IO, raw_batch : Columnar::RecordBatch, pool : Columnar::MemoryPool) : Int64
      batch = raw_batch.filtered? ? Columnar::Kernels.compact(raw_batch, pool) : raw_batch.retain
      start_pos = io.pos
      begin
        io.write_bytes(MAGIC, IO::ByteFormat::LittleEndian)
        io.write_bytes(batch.row_count, IO::ByteFormat::LittleEndian)
        batch.columns.each do |col|
          write_column(io, col, batch.row_count)
        end
        (io.pos - start_pos).to_i64
      ensure
        batch.release
      end
    end

    def read_batch(
      io : IO,
      schema : Columnar::Schema,
      pool : Columnar::MemoryPool,
    ) : Columnar::RecordBatch?
      magic_bytes = uninitialized UInt8[4]
      n = io.read(magic_bytes.to_slice)
      return nil if n == 0
      raise Error.new("Truncated spill frame header") unless n == 4

      magic = IO::ByteFormat::LittleEndian.decode(UInt32, magic_bytes.to_slice)
      raise Error.new("Corrupt spill file magic: 0x#{magic.to_s(16)}") unless magic == MAGIC

      row_count = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
      cols = Array(Columnar::ColumnArray).new(schema.size)
      begin
        schema.fields.each do |field|
          cols << read_column(io, field.data_type, row_count, pool)
        end
        Columnar::RecordBatch.new(schema, cols, row_count, nil)
      rescue ex
        cols.each(&.release)
        raise ex
      end
    end

    private def write_validity(io : IO, validity : Columnar::ValidityBitmap?, row_count : Int32) : Nil
      if v = validity
        if v.null_count > 0
          io.write_byte(1_u8)
          words = Columnar::ValidityBitmap.words_for_bits(row_count)
          if v.bit_offset == 0
            io.write(Bytes.new(v.buffer.data_ptr, words * 8))
          else
            # Repack sliced bitmap starting at bit 0
            tmp = Bytes.new(words * 8, 0_u8)
            row_count.times do |i|
              tmp[i >> 3] |= (1_u8 << (i & 7)) if v.valid?(i)
            end
            io.write(tmp)
          end
          return
        end
      end
      io.write_byte(0_u8)
    end

    private def read_validity(io : IO, row_count : Int32, pool : Columnar::MemoryPool) : Columnar::ValidityBitmap?
      flag = io.read_byte || raise Error.new("Unexpected EOF reading validity flag")
      return nil if flag == 0_u8

      words = Columnar::ValidityBitmap.words_for_bits(row_count)
      byte_len = words * 8
      buf = Columnar::AlignedBuffer.allocate(byte_len, pool: pool, zero: true)
      begin
        io.read_fully(buf.to_slice) if byte_len > 0
        Columnar::ValidityBitmap.new(buf, 0, row_count)
      rescue ex
        buf.release
        raise ex
      end
    end

    private def write_column(io : IO, col : Columnar::ColumnArray, row_count : Int32) : Nil
      write_validity(io, col.validity, row_count)
      case col
      when Columnar::Int8Array    then write_primitive(io, col, row_count)
      when Columnar::Int16Array   then write_primitive(io, col, row_count)
      when Columnar::Int32Array   then write_primitive(io, col, row_count)
      when Columnar::Int64Array   then write_primitive(io, col, row_count)
      when Columnar::UInt8Array   then write_primitive(io, col, row_count)
      when Columnar::UInt16Array  then write_primitive(io, col, row_count)
      when Columnar::UInt32Array  then write_primitive(io, col, row_count)
      when Columnar::UInt64Array  then write_primitive(io, col, row_count)
      when Columnar::Float32Array then write_primitive(io, col, row_count)
      when Columnar::Float64Array then write_primitive(io, col, row_count)
      when Columnar::BooleanArray
        words = Columnar::ValidityBitmap.words_for_bits(row_count)
        if col.values.bit_offset == 0
          io.write(Bytes.new(col.values.buffer.data_ptr, words * 8))
        else
          tmp = Bytes.new(words * 8, 0_u8)
          row_count.times { |i| tmp[i >> 3] |= (1_u8 << (i & 7)) if col.values.valid?(i) }
          io.write(tmp)
        end
      when Columnar::Utf8ViewArray
        row_count.times do |i|
          if col.null?(i)
            io.write_bytes(0_i32, IO::ByteFormat::LittleEndian)
          else
            bytes = col.raw_bytes(i)
            io.write_bytes(bytes.size.to_i32, IO::ByteFormat::LittleEndian)
            io.write(bytes) if bytes.size > 0
          end
        end
      else
        raise UnsupportedError.new("ColumnarSpillCodec cannot write #{col.class}")
      end
    end

    private def write_primitive(io : IO, col : Columnar::PrimitiveArray(T), row_count : Int32) : Nil forall T
      byte_len = row_count * sizeof(T)
      io.write(Bytes.new(col.values.data_ptr, byte_len)) if byte_len > 0
    end

    private def read_column(
      io : IO,
      dt : Columnar::DataType,
      row_count : Int32,
      pool : Columnar::MemoryPool,
    ) : Columnar::ColumnArray
      validity = read_validity(io, row_count, pool)
      begin
        case dt.kind
        when .int8?  then read_primitive(io, Int8, dt, row_count, validity, pool)
        when .int16? then read_primitive(io, Int16, dt, row_count, validity, pool)
        when .int32?, .date32?
          read_primitive(io, Int32, dt, row_count, validity, pool)
        when .int64?, .timestamp?, .duration?
          read_primitive(io, Int64, dt, row_count, validity, pool)
        when .uint8?   then read_primitive(io, UInt8, dt, row_count, validity, pool)
        when .uint16?  then read_primitive(io, UInt16, dt, row_count, validity, pool)
        when .uint32?  then read_primitive(io, UInt32, dt, row_count, validity, pool)
        when .uint64?  then read_primitive(io, UInt64, dt, row_count, validity, pool)
        when .float32? then read_primitive(io, Float32, dt, row_count, validity, pool)
        when .float64? then read_primitive(io, Float64, dt, row_count, validity, pool)
        when .boolean?
          words = Columnar::ValidityBitmap.words_for_bits(row_count)
          buf = Columnar::AlignedBuffer.allocate(words * 8, pool: pool, zero: true)
          begin
            io.read_fully(buf.to_slice) if words > 0
            Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(buf, 0, row_count), validity, row_count)
          rescue ex
            buf.release
            raise ex
          end
        when .utf8_view?
          builder = Columnar::Utf8ViewArrayBuilder.new(row_count, pool: pool)
          begin
            row_count.times do |i|
              str_len = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
              if validity && validity.null?(i)
                builder.append_null
              else
                if str_len > 0
                  tmp = Bytes.new(str_len)
                  io.read_fully(tmp)
                  builder.append_bytes(tmp)
                else
                  builder.append_bytes(Bytes.empty)
                end
              end
            end
            validity.try(&.release)
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        else
          raise UnsupportedError.new("ColumnarSpillCodec cannot read #{dt}")
        end
      rescue ex
        validity.try(&.release)
        raise ex
      end
    end

    private def read_primitive(
      io : IO,
      type : T.class,
      dt : Columnar::DataType,
      row_count : Int32,
      validity : Columnar::ValidityBitmap?,
      pool : Columnar::MemoryPool,
    ) : Columnar::PrimitiveArray(T) forall T
      byte_len = row_count * sizeof(T)
      buf = Columnar::AlignedBuffer.allocate(byte_len, pool: pool, zero: false)
      begin
        io.read_fully(buf.to_slice) if byte_len > 0
        Columnar::PrimitiveArray(T).new(buf, row_count, validity, dt)
      rescue ex
        buf.release
        raise ex
      end
    end
  end

  struct SpillFile
    getter path : String
    getter bytes_written : Int64
    getter row_count : Int64

    def initialize(@path : String, @bytes_written : Int64, @row_count : Int64)
    end
  end

  # Manages temporary spill files on disk, executing blocking file I/O on a
  # dedicated `Fiber::ExecutionContext::Isolated` thread so parallel compute
  # workers never stall on disk writes or reads.
  class DiskManager
    getter base_dir : String

    @io_jobs : Channel(Proc(Nil))
    @io_context : Fiber::ExecutionContext::Isolated
    @next_id = Atomic(Int64).new(0_i64)
    @spilled_bytes = Atomic(Int64).new(0_i64)
    @spill_files_created = Atomic(Int64).new(0_i64)
    @active_spill_files = Atomic(Int64).new(0_i64)

    def initialize(base_dir : String? = nil)
      @base_dir = base_dir || File.join(Dir.tempdir, "querious-spill-#{Process.pid}-#{Random.rand(1_000_000)}")
      Dir.mkdir_p(@base_dir)
      jobs = Channel(Proc(Nil)).new(16)
      @io_jobs = jobs
      @io_context = Fiber::ExecutionContext::Isolated.new("querious-disk-io") do
        while (job = jobs.receive?)
          job.call
        end
      end
    end

    def spilled_bytes : Int64
      @spilled_bytes.get
    end

    def spill_files_created : Int64
      @spill_files_created.get
    end

    def active_spill_files : Int64
      @active_spill_files.get
    end

    # Spills one or more `RecordBatch`es to a new temporary file on the isolated I/O context.
    def spill_batches(
      batches : Array(Columnar::RecordBatch),
      pool : Columnar::MemoryPool,
    ) : SpillFile
      id = @next_id.add(1)
      path = File.join(@base_dir, "spill_#{id}.qbin")
      retained = batches.map(&.retain)

      result = run_on_io do
        written = 0_i64
        rows = 0_i64
        begin
          File.open(path, "wb") do |file|
            retained.each do |b|
              written += ColumnarSpillCodec.write_batch(file, b, pool)
              rows += b.row_count
            end
          end
        ensure
          retained.each(&.release)
        end
        SpillFile.new(path, written, rows)
      end

      @spilled_bytes.add(result.bytes_written)
      @spill_files_created.add(1_i64)
      @active_spill_files.add(1_i64)
      result
    end

    # Reads all batches back from a `SpillFile` on the isolated I/O context.
    def read_spill(
      spill : SpillFile,
      schema : Columnar::Schema,
      pool : Columnar::MemoryPool,
    ) : Array(Columnar::RecordBatch)
      run_on_io do
        out = [] of Columnar::RecordBatch
        begin
          File.open(spill.path, "rb") do |file|
            while (batch = ColumnarSpillCodec.read_batch(file, schema, pool))
              out << batch
            end
          end
          out
        rescue ex
          out.each(&.release)
          raise ex
        end
      end
    end

    def delete_spill(spill : SpillFile) : Nil
      run_on_io do
        if File.exists?(spill.path)
          File.delete(spill.path)
          @active_spill_files.sub(1_i64)
        end
        nil
      end
    end

    def cleanup : Nil
      run_on_io do
        FileUtils.rm_rf(@base_dir) if Dir.exists?(@base_dir)
        @active_spill_files.set(0_i64)
        nil
      end
      @io_jobs.close
    end

    private def run_on_io(&block : -> T) : T forall T
      ch = Channel(T | Exception).new(1)
      @io_jobs.send(-> do
        begin
          ch.send(block.call)
        rescue ex
          ch.send(ex)
        end
      end)
      res = ch.receive
      raise res if res.is_a?(Exception)
      res
    end
  end
end
