require "file_utils"
require "querious-columnar"

module Querious
  # Fast binary columnar codec for spilling `RecordBatch`es to temporary disk
  # files and streaming them back directly into a `MemoryPool`.
  module ColumnarSpillCodec
    extend self

    MAGIC = 0x5153_504C_u32 # "QSPL"

    # Accurate memory-size estimator for a `RecordBatch`, accounting for
    # actual string outline buffers, nested `ListArray` / `StructArray` / `DictionaryArray`,
    # and validity bitmaps.
    def estimate_batch_bytes(batch : Columnar::RecordBatch) : Int64
      total = 0_i64
      rows = batch.row_count
      batch.columns.each do |col|
        total += estimate_column_bytes(col, rows)
      end
      total
    end

    def estimate_column_bytes(col : Columnar::ColumnArray, rows : Int32) : Int64
      return 0_i64 if rows <= 0
      bytes = 0_i64
      bytes += Columnar::ValidityBitmap.words_for_bits(rows).to_i64 * 8 if col.validity
      case col
      when Columnar::ConstantArray
        bytes += estimate_column_bytes(col.value, 1)
      when Columnar::Utf8ViewArray
        bytes += rows.to_i64 * 16_i64
        # Account for actual string buffer bytes (sum of outline bytes or data buffers)
        if col.data_buffers.size > 0
          buf_total = 0_i64
          col.data_buffers.each { |b| buf_total += b.byte_length.to_i64 }
          # When batch is sliced, cap estimate to actual referenced outline bytes if smaller
          if rows < col.length
            str_bytes = 0_i64
            rows.times do |i|
              next if col.null?(i)
              sz = col.raw_bytes(i).size
              str_bytes += sz if sz > Columnar::StringView::INLINE_MAX_LEN
            end
            bytes += Math.min(buf_total, str_bytes)
          else
            bytes += buf_total
          end
        end
      when Columnar::BooleanArray
        bytes += Columnar::ValidityBitmap.words_for_bits(rows).to_i64 * 8
      when Columnar::ListArray
        bytes += (rows.to_i64 + 1_i64) * sizeof(Int32)
        bytes += estimate_column_bytes(col.values, col.values.length)
      when Columnar::StructArray
        col.children.each { |c| bytes += estimate_column_bytes(c, rows) }
      when Columnar::DictionaryArray
        bytes += rows.to_i64 * sizeof(Int32)
        bytes += estimate_column_bytes(col.values, col.values.length)
      else
        bw = col.data_type.primitive_byte_width || 8
        bytes += rows.to_i64 * bw
      end
      bytes
    end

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
      if col.is_a?(Columnar::ConstantArray)
        sel = Columnar::SelectionVector.from_indices(Array(UInt32).new(row_count, 0_u32))
        begin
          dense = Columnar::Kernels.take(col.value, sel)
          begin
            write_column(io, dense, row_count)
          ensure
            dense.release
          end
        ensure
          sel.release
        end
        return
      end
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
      when Columnar::BinaryViewArray
        row_count.times do |i|
          if col.null?(i)
            io.write_bytes(0_i32, IO::ByteFormat::LittleEndian)
          else
            bytes = col.raw_bytes(i)
            io.write_bytes(bytes.size.to_i32, IO::ByteFormat::LittleEndian)
            io.write(bytes) if bytes.size > 0
          end
        end
      when Columnar::Decimal128Array
        byte_len = row_count.to_i64 * Columnar::Decimal128Array::BYTE_WIDTH
        io.write(Bytes.new(col.values.data_ptr, byte_len)) if byte_len > 0
      when Columnar::IntervalArray
        byte_len = row_count.to_i64 * col.byte_width
        io.write(Bytes.new(col.values.data_ptr, byte_len)) if byte_len > 0
      when Columnar::NullColumnArray
        # No payload bytes needed for NullColumnArray
      when Columnar::MapArray
        total_entries = 0_i32
        row_count.times do |i|
          if col.null?(i)
            io.write_bytes(0_i32, IO::ByteFormat::LittleEndian)
          else
            s, e = col.entry_range(i)
            cnt = e - s
            io.write_bytes(cnt, IO::ByteFormat::LittleEndian)
            total_entries += cnt
          end
        end
        io.write_bytes(total_entries, IO::ByteFormat::LittleEndian)
        if total_entries > 0
          elem_indices = Array(UInt32).new(total_entries)
          row_count.times do |i|
            next if col.null?(i)
            s, e = col.entry_range(i)
            k = s
            while k < e
              elem_indices << k.to_u32
              k += 1
            end
          end
          sel = Columnar::SelectionVector.from_indices(elem_indices)
          begin
            flat_entries = Columnar::Kernels.take(col.entries, sel)
            begin
              write_column(io, flat_entries, total_entries)
            ensure
              flat_entries.release
            end
          ensure
            sel.release
          end
        end
      when Columnar::ListArray
        # Write per-row list lengths, then write flattened child values slice
        total_elems = 0_i32
        row_count.times do |i|
          if col.null?(i)
            io.write_bytes(0_i32, IO::ByteFormat::LittleEndian)
          else
            s, e = col.value_range(i)
            cnt = e - s
            io.write_bytes(cnt, IO::ByteFormat::LittleEndian)
            total_elems += cnt
          end
        end
        io.write_bytes(total_elems, IO::ByteFormat::LittleEndian)
        if total_elems > 0
          # Gather exact referenced child elements (respects non-zero list offsets / slicing)
          elem_indices = Array(UInt32).new(total_elems)
          row_count.times do |i|
            next if col.null?(i)
            s, e = col.value_range(i)
            k = s
            while k < e
              elem_indices << k.to_u32
              k += 1
            end
          end
          sel = Columnar::SelectionVector.from_indices(elem_indices)
          begin
            flat_vals = Columnar::Kernels.take(col.values, sel)
            begin
              write_column(io, flat_vals, total_elems)
            ensure
              flat_vals.release
            end
          ensure
            sel.release
          end
        end
      when Columnar::StructArray
        col.children.each do |child|
          write_column(io, child, row_count)
        end
      when Columnar::DictionaryArray
        write_column(io, col.keys, row_count)
        io.write_bytes(col.values.length, IO::ByteFormat::LittleEndian)
        write_column(io, col.values, col.values.length)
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
        when .binary_view?
          builder = Columnar::BinaryViewArrayBuilder.new(row_count, pool: pool)
          begin
            row_count.times do |i|
              str_len = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
              if validity && validity.null?(i)
                builder.append_null
              else
                if str_len > 0
                  tmp = Bytes.new(str_len)
                  io.read_fully(tmp)
                  builder.append(tmp)
                else
                  builder.append(Bytes.empty)
                end
              end
            end
            validity.try(&.release)
            builder.finish
          rescue ex
            builder.release
            raise ex
          end
        when .decimal128?
          byte_len = row_count.to_i64 * Columnar::Decimal128Array::BYTE_WIDTH
          buf = Columnar::AlignedBuffer.allocate(byte_len, pool: pool, zero: false)
          begin
            io.read_fully(buf.to_slice) if byte_len > 0
            Columnar::Decimal128Array.new(buf, row_count, validity, dt)
          rescue ex
            buf.release
            raise ex
          end
        when .interval?
          bw = dt.primitive_byte_width.not_nil!.to_i64
          byte_len = row_count.to_i64 * bw
          buf = Columnar::AlignedBuffer.allocate(byte_len, pool: pool, zero: false)
          begin
            io.read_fully(buf.to_slice) if byte_len > 0
            Columnar::IntervalArray.new(buf, row_count, validity, dt)
          rescue ex
            buf.release
            raise ex
          end
        when .null?
          validity.try(&.release)
          Columnar::NullColumnArray.new(row_count)
        when .map?
          offsets_buf = Columnar::AlignedBuffer.allocate((row_count.to_i64 + 1) * sizeof(Int32), pool: pool, zero: false)
          begin
            off_ptr = offsets_buf.as_ptr(Int32)
            cur = 0_i32
            off_ptr[0] = 0_i32
            row_count.times do |i|
              cnt = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
              cur += cnt
              off_ptr[i + 1] = cur
            end
            total_entries = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
            entry_dt = Columnar::DataType.struct_type([
              {dt.map_key_name, dt.map_key_type},
              {dt.map_value_name, dt.map_value_type},
            ])
            entries = if total_entries > 0
                        read_column(io, entry_dt, total_entries, pool).as(Columnar::StructArray)
                      else
                        ScalarValue.null(entry_dt).to_array(0, pool).as(Columnar::StructArray)
                      end
            begin
              Columnar::MapArray.new(offsets_buf, entries, row_count, validity, 0, dt)
            rescue ex
              entries.release
              raise ex
            end
          rescue ex
            offsets_buf.release
            raise ex
          end
        when .list?
          elem_dt = dt.list_element_type
          lb = Columnar::ListArrayBuilder.new(row_count, pool: pool)
          begin
            row_count.times do |i|
              cnt = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
              if validity && validity.null?(i)
                lb.append_null
              else
                lb.append_list(cnt)
              end
            end
            total_elems = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
            vals = if total_elems > 0
                     read_column(io, elem_dt, total_elems, pool)
                   else
                     empty_column_for(elem_dt, pool)
                   end
            validity.try(&.release)
            begin
              lb.finish(vals, dt)
            rescue ex
              vals.release
              raise ex
            end
          rescue ex
            lb.release
            raise ex
          end
        when .struct?
          sfields = dt.struct_fields
          names = sfields.map(&.[0])
          children = Array(Columnar::ColumnArray).new(sfields.size)
          begin
            sfields.each do |_, cdt|
              children << read_column(io, cdt, row_count, pool)
            end
            Columnar::StructArray.new(names, children, row_count, validity, dt)
          rescue ex
            children.each(&.release)
            raise ex
          end
        when .dictionary?
          keys = read_column(io, Columnar::DataType.int32, row_count, pool).as(Columnar::Int32Array)
          begin
            dict_len = io.read_bytes(Int32, IO::ByteFormat::LittleEndian)
            vals = read_column(io, dt.dict_value_type, dict_len, pool)
            begin
              Columnar::DictionaryArray.new(keys, vals, validity, dt)
            rescue ex
              vals.release
              raise ex
            end
          rescue ex
            keys.release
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

    private def empty_column_for(dt : Columnar::DataType, pool : Columnar::MemoryPool) : Columnar::ColumnArray
      case dt.kind
      when .int8?  then Columnar::Int8Array.from_values([] of Int8, pool: pool)
      when .int16? then Columnar::Int16Array.from_values([] of Int16, pool: pool)
      when .int32?, .date32?
        Columnar::Int32Array.from_values([] of Int32, pool: pool, data_type: dt)
      when .int64?, .timestamp?, .duration?
        Columnar::Int64Array.from_values([] of Int64, pool: pool, data_type: dt)
      when .uint8?     then Columnar::UInt8Array.from_values([] of UInt8, pool: pool)
      when .uint16?    then Columnar::UInt16Array.from_values([] of UInt16, pool: pool)
      when .uint32?    then Columnar::UInt32Array.from_values([] of UInt32, pool: pool)
      when .uint64?    then Columnar::UInt64Array.from_values([] of UInt64, pool: pool)
      when .float32?   then Columnar::Float32Array.from_values([] of Float32, pool: pool)
      when .float64?   then Columnar::Float64Array.from_values([] of Float64, pool: pool)
      when .boolean?   then Columnar::BooleanArray.from_values([] of Bool, pool: pool)
      when .utf8_view? then Columnar::Utf8ViewArray.from_values([] of String, pool: pool)
      else                  raise UnsupportedError.new("Cannot construct empty column for #{dt}")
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

  # Streaming incremental spill reader that reads one `RecordBatch` at a time
  # from a `SpillFile` on the `DiskManager`'s isolated I/O context without ever
  # loading the full spill file into RAM simultaneously.
  class SpillReader
    @disk : DiskManager
    @spill : SpillFile
    @schema : Columnar::Schema
    @pool : Columnar::MemoryPool
    @file : File? = nil
    @closed = false
    @eof = false

    def initialize(@disk : DiskManager, @spill : SpillFile, @schema : Columnar::Schema, @pool : Columnar::MemoryPool)
    end

    # Reads and returns the next `RecordBatch` from the spill file, or `nil` at EOF.
    def next_batch : Columnar::RecordBatch?
      return nil if @closed || @eof

      batch = @disk.run_on_io_internal do
        file = @file ||= File.open(@spill.path, "rb")
        ColumnarSpillCodec.read_batch(file, @schema, @pool)
      end

      if batch.nil?
        @eof = true
        close
      end
      batch
    end

    def close : Nil
      return if @closed
      @closed = true
      if f = @file
        @file = nil
        begin
          @disk.run_on_io_internal do
            f.close unless f.closed?
            nil
          end
        rescue Channel::ClosedError
          f.close unless f.closed?
        end
      end
    end
  end

  # Manages temporary spill files on disk, executing blocking file I/O across
  # a pool of dedicated `Fiber::ExecutionContext::Isolated` workers so parallel
  # compute workers never stall or serialize on disk writes and reads.
  class DiskManager
    getter base_dir : String
    getter io_workers : Int32

    @io_jobs : Channel(Proc(Nil))
    @io_contexts : Array(Fiber::ExecutionContext::Isolated)
    @closed = Atomic(Bool).new(false)
    @next_id = Atomic(Int64).new(0_i64)
    @spilled_bytes = Atomic(Int64).new(0_i64)
    @spill_files_created = Atomic(Int64).new(0_i64)
    @active_spill_files = Atomic(Int64).new(0_i64)

    def initialize(base_dir : String? = nil, @io_workers : Int32 = 4)
      raise ArgumentError.new("io_workers must be >= 1") if @io_workers < 1
      @base_dir = base_dir || File.join(Dir.tempdir, "querious-spill-#{Process.pid}-#{Random.rand(1_000_000)}")
      Dir.mkdir_p(@base_dir)
      jobs = Channel(Proc(Nil)).new(Math.max(16, @io_workers * 8))
      @io_jobs = jobs
      worker_count = {% if flag?(:execution_context) %}
                       @io_workers
                     {% else %}
                       1
                     {% end %}
      @io_contexts = Array(Fiber::ExecutionContext::Isolated).new(worker_count) do |idx|
        Fiber::ExecutionContext::Isolated.new("querious-disk-io-#{idx}") do
          while (job = jobs.receive?)
            job.call
          end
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

    # Opens a streaming `SpillReader` that reads one `RecordBatch` at a time from `spill`.
    def open_spill_reader(
      spill : SpillFile,
      schema : Columnar::Schema,
      pool : Columnar::MemoryPool,
    ) : SpillReader
      SpillReader.new(self, spill, schema, pool)
    end

    protected def run_on_io_internal(&block : -> T) : T forall T
      run_on_io(&block)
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
      return if @closed.swap(true)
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
