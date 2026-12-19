require "./object_store_compat"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"
require "querious-columnar"

module Querious
  module IOFormat
    struct CsvOptions
      getter? has_header : Bool
      getter delimiter : Char
      getter batch_size : Int32
      getter infer_rows : Int32

      def initialize(
        @has_header : Bool = true,
        @delimiter : Char = ',',
        @batch_size : Int32 = 8_192,
        @infer_rows : Int32 = 100,
      )
      end
    end

    # Minimal RFC-4180 CSV line splitter supporting quoted fields and `""` escapes.
    module CsvLineParser
      extend self

      def parse_line(line : String, delimiter : Char = ',') : Array(String)
        fields = [] of String
        buf = String::Builder.new
        in_quotes = false
        i = 0
        len = line.bytesize

        # Strip trailing \r if present
        len -= 1 if len > 0 && line.byte_at(len - 1) == '\r'.ord

        while i < len
          ch = line.byte_at(i).chr
          if in_quotes
            if ch == '"'
              if i + 1 < len && line.byte_at(i + 1) == '"'.ord
                buf << '"'
                i += 2
              else
                in_quotes = false
                i += 1
              end
            else
              buf << ch
              i += 1
            end
          else
            if ch == '"' && buf.empty?
              in_quotes = true
              i += 1
            elsif ch == delimiter
              fields << buf.to_s
              buf = String::Builder.new
              i += 1
            else
              buf << ch
              i += 1
            end
          end
        end
        fields << buf.to_s
        fields
      end

      def infer_schema(
        store : IOStore::ObjectStore,
        path : String,
        options : CsvOptions,
      ) : Columnar::Schema
        headers = [] of String
        sample_rows = [] of Array(String)

        store.open_read(path) do |io|
          first = io.gets
          return Columnar::Schema.new([] of Columnar::Field) unless first

          first_cells = parse_line(first, options.delimiter)
          if options.has_header?
            headers = first_cells
          else
            headers = Array(String).new(first_cells.size) { |idx| "col_#{idx}" }
            sample_rows << first_cells
          end

          while sample_rows.size < options.infer_rows
            line = io.gets
            break unless line
            next if line.strip.empty?
            sample_rows << parse_line(line, options.delimiter)
          end
        end

        fields = Array(Columnar::Field).new(headers.size) do |col_idx|
          dt = infer_column_type(sample_rows, col_idx)
          Columnar::Field.new(headers[col_idx], dt, nullable: true)
        end
        Columnar::Schema.new(fields)
      end

      private def infer_column_type(rows : Array(Array(String)), col_idx : Int32) : Columnar::DataType
        saw_value = false
        all_bool = true
        all_int = true
        all_float = true

        rows.each do |row|
          next if col_idx >= row.size
          cell = row[col_idx].strip
          next if cell.empty?
          saw_value = true

          low = cell.downcase
          all_bool = false unless low == "true" || low == "false"
          all_int = false unless cell.to_i64?
          all_float = false unless cell.to_f64?
        end

        # Default empty / all-null sample columns to Utf8View (never Null)
        return Columnar::DataType.utf8_view unless saw_value
        return Columnar::DataType.boolean if all_bool
        return Columnar::DataType.int64 if all_int
        return Columnar::DataType.float64 if all_float
        Columnar::DataType.utf8_view
      end
    end

    # Streaming CSV `TableProvider` supporting projection and limit pushdown.
    class CsvTable
      include TableProvider

      getter store : IOStore::ObjectStore
      getter path : String
      getter schema : Columnar::Schema
      getter options : CsvOptions

      def initialize(
        @store : IOStore::ObjectStore,
        @path : String,
        schema : Columnar::Schema? = nil,
        @options : CsvOptions = CsvOptions.new,
      )
        @schema = schema || CsvLineParser.infer_schema(@store, @path, @options)
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        CsvScanExec.new(@store, @path, @schema, @options, projection, fetch)
      end
    end

    class CsvScanExec < ExecutionPlan
      getter store : IOStore::ObjectStore
      getter path : String
      getter full_schema : Columnar::Schema
      getter schema : Columnar::Schema
      getter options : CsvOptions
      getter projection : Array(Int32)?
      getter fetch : Int64?

      def initialize(
        @store : IOStore::ObjectStore,
        @path : String,
        @full_schema : Columnar::Schema,
        @options : CsvOptions,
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
        col_indices = @projection || (0...@full_schema.size).to_a
        pool = context.memory_pool
        store = @store
        path = @path
        opts = @options
        out_schema = @schema
        fetch = @fetch

        ChannelBatchStream.spawn(out_schema, context) do |sender|
          emitted = 0_i64
          store.open_read(path) do |io|
            io.gets if opts.has_header?

            loop do
              break if sender.cancelled?
              break if fetch && emitted >= fetch

              max_rows = opts.batch_size
              if fetch
                rem = (fetch - emitted).to_i32
                max_rows = Math.min(max_rows, rem)
              end

              rows = Array(Array(String)).new(max_rows)
              while rows.size < max_rows
                line = io.gets
                break unless line
                next if line.strip.empty?
                rows << CsvLineParser.parse_line(line, opts.delimiter)
              end
              break if rows.empty?

              batch = build_batch(rows, col_indices, out_schema, pool)
              emitted += batch.row_count
              break unless sender.send(batch)
            end
          end
          sender.send(Watermark::MAX)
        end
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        parts = ["CsvScanExec: #{@path.inspect}"]
        if proj = @projection
          parts << "projection=[#{proj.map { |i| @full_schema[i].name }.join(", ")}]"
        end
        if f = @fetch
          parts << "fetch=#{f}"
        end
        write_line(io, indent, parts.join(' '))
      end

      private def build_batch(
        rows : Array(Array(String)),
        col_indices : Array(Int32),
        schema : Columnar::Schema,
        pool : Columnar::MemoryPool,
      ) : Columnar::RecordBatch
        row_count = rows.size
        cols = Array(Columnar::ColumnArray).new(schema.size)
        begin
          col_indices.each_with_index do |src_col, out_idx|
            dt = schema[out_idx].data_type
            cols << parse_column(rows, src_col, dt, row_count, pool)
          end
          Columnar::RecordBatch.new(schema, cols, row_count, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      private def parse_column(
        rows : Array(Array(String)),
        src_col : Int32,
        dt : Columnar::DataType,
        row_count : Int32,
        pool : Columnar::MemoryPool,
      ) : Columnar::ColumnArray
        case dt.kind
        when .int64?, .timestamp?, .duration?
          b = Columnar::PrimitiveArrayBuilder(Int64).new(row_count, pool: pool, data_type: dt)
          begin
            rows.each do |r|
              cell = src_col < r.size ? r[src_col].strip : ""
              if cell.empty?
                b.append_null
              else
                b.append(cell.to_i64)
              end
            end
            b.finish
          rescue ex
            b.release
            raise ex
          end
        when .int32?
          b = Columnar::PrimitiveArrayBuilder(Int32).new(row_count, pool: pool, data_type: dt)
          begin
            rows.each do |r|
              cell = src_col < r.size ? r[src_col].strip : ""
              cell.empty? ? b.append_null : b.append(cell.to_i32)
            end
            b.finish
          rescue ex
            b.release
            raise ex
          end
        when .float64?
          b = Columnar::PrimitiveArrayBuilder(Float64).new(row_count, pool: pool, data_type: dt)
          begin
            rows.each do |r|
              cell = src_col < r.size ? r[src_col].strip : ""
              cell.empty? ? b.append_null : b.append(cell.to_f64)
            end
            b.finish
          rescue ex
            b.release
            raise ex
          end
        when .boolean?
          vals = Array(Bool?).new(row_count) do |i|
            r = rows[i]
            cell = src_col < r.size ? r[src_col].strip.downcase : ""
            if cell.empty?
              nil
            elsif cell == "true"
              true
            elsif cell == "false"
              false
            else
              raise CastError.new("Invalid boolean CSV value #{cell.inspect}")
            end
          end
          Columnar::BooleanArray.from_nullable(vals, pool: pool)
        when .utf8_view?
          b = Columnar::Utf8ViewArrayBuilder.new(row_count, pool: pool)
          begin
            rows.each do |r|
              cell = src_col < r.size ? r[src_col] : ""
              cell.empty? ? b.append_null : b.append(cell)
            end
            b.finish
          rescue ex
            b.release
            raise ex
          end
        else
          raise UnsupportedError.new("CSV reader does not support #{dt}")
        end
      end
    end

    # Streams any `RecordBatchStream` out to RFC-4180 CSV, releasing each batch immediately.
    module CsvWriter
      extend self

      def write_stream(
        stream : RecordBatchStream,
        io : IO,
        options : CsvOptions = CsvOptions.new,
      ) : Int64
        delim = options.delimiter
        if options.has_header?
          stream.schema.fields.each_with_index do |f, i|
            io << delim if i > 0
            write_cell(io, f.name, delim)
          end
          io << '\n'
        end

        written_rows = 0_i64
        stream.each_batch do |batch|
          begin
            if sel = batch.selection
              sel_ptr = sel.indices_ptr
              sel.length.times do |k|
                write_row(io, batch, sel_ptr[k].to_i32, delim)
                written_rows += 1
              end
            else
              batch.physical_row_count.times do |r|
                write_row(io, batch, r, delim)
                written_rows += 1
              end
            end
          ensure
            batch.release
          end
        end
        written_rows
      end

      private def write_row(io : IO, batch : Columnar::RecordBatch, r : Int32, delim : Char) : Nil
        batch.columns.each_with_index do |col, c_idx|
          io << delim if c_idx > 0
          next if col.null?(r)
          case col
          when Columnar::Int64Array   then io << col.raw_value(r)
          when Columnar::Int32Array   then io << col.raw_value(r)
          when Columnar::Float64Array then io << col.raw_value(r)
          when Columnar::Float32Array then io << col.raw_value(r)
          when Columnar::BooleanArray then io << col.raw_value(r)
          when Columnar::Utf8ViewArray
            write_cell(io, String.new(col.raw_bytes(r)), delim)
          else
            raise UnsupportedError.new("CsvWriter does not support #{col.class}")
          end
        end
        io << '\n'
      end

      private def write_cell(io : IO, text : String, delim : Char) : Nil
        if text.includes?(delim) || text.includes?('"') || text.includes?('\n') || text.includes?('\r')
          io << '"'
          text.each_char do |ch|
            io << '"' if ch == '"'
            io << ch
          end
          io << '"'
        else
          io << text
        end
      end
    end
  end
end
