require "./object_store_compat"
require "../catalog/table_provider"
require "../physical_plan/execution_plan"
require "queryflow-common"

module QueryFlow
  # Built-in columnar and text file format integrations for QueryFlow, including
  # CSV, QIPC, Parquet, predicate translation, and Arrow stream adapters.
  #
  # ```
  # opts = QueryFlow::IOFormat::CsvOptions.new(has_header: true, delimiter: ',')
  # session = QueryFlow::Session.new
  # session.register_csv("sales", "file:///data/sales.csv", options: opts)
  # ```
  module IOFormat
    # Configuration options for reading and writing RFC-4180 CSV files.
    #
    # ```
    # opts = QueryFlow::IOFormat::CsvOptions.new(
    #   has_header: true,
    #   delimiter: '\t',
    #   batch_size: 4_096,
    #   infer_rows: 200,
    # )
    # ```
    struct CsvOptions
      # Returns `true` if the first row contains column header names.
      getter? has_header : Bool

      # Returns the single-character field delimiter (defaults to `','`).
      getter delimiter : Char

      # Returns the target number of rows per output `Arrow::RecordBatch`.
      getter batch_size : Int32

      # Returns the maximum number of data rows sampled during schema inference.
      getter infer_rows : Int32

      # Creates a new `CsvOptions` configuration.
      def initialize(
        @has_header : Bool = true,
        @delimiter : Char = ',',
        @batch_size : Int32 = 8_192,
        @infer_rows : Int32 = 100,
      )
      end
    end

    # Minimal RFC-4180 CSV line splitter supporting quoted fields and `""` escapes.
    #
    # ```
    # cells = QueryFlow::IOFormat::CsvLineParser.parse_line(%(1,"hello, world",true))
    # cells # => ["1", "hello, world", "true"]
    # ```
    module CsvLineParser
      extend self

      # Splits a single CSV `line` into unescaped field strings using `delimiter`,
      # stripping any trailing `\r` and unescaping `""` inside quoted cells.
      #
      # ```
      # QueryFlow::IOFormat::CsvLineParser.parse_line(%(a,"b""c",d))
      # # => ["a", "b\"c", "d"]
      # ```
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

      # Infers an `Arrow::Schema` from up to `options.infer_rows` rows of the CSV
      # file at `path` in `store`, widening columns across `Boolean`, `Int64`,
      # `Float64`, and `Utf8View`.
      def infer_schema(
        store : IOStore::ObjectStore,
        path : String,
        options : CsvOptions,
      ) : Arrow::Schema
        headers = [] of String
        sample_rows = [] of Array(String)

        store.open_read(path) do |io|
          first = io.gets
          return Arrow::Schema.new([] of Arrow::Field) unless first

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

        fields = Array(Arrow::Field).new(headers.size) do |col_idx|
          dt = infer_column_type(sample_rows, col_idx)
          Arrow::Field.new(headers[col_idx], dt, nullable: true)
        end
        Arrow::Schema.new(fields)
      end

      # Infers the narrowest compatible `Arrow::DataType` for column `col_idx` across sampled `rows`.
      private def infer_column_type(rows : Array(Array(String)), col_idx : Int32) : Arrow::DataType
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
        return Arrow::DataType.utf8_view unless saw_value
        return Arrow::DataType.boolean if all_bool
        return Arrow::DataType.int64 if all_int
        return Arrow::DataType.float64 if all_float
        Arrow::DataType.utf8_view
      end
    end

    # Streaming CSV `TableProvider` supporting projection and limit pushdown.
    #
    # ```
    # store = ObjectStore::LocalObjectStore.new("/data")
    # table = QueryFlow::IOFormat::CsvTable.new(store, "sales.csv")
    # table.schema # => inferred Arrow::Schema
    # ```
    class CsvTable
      include TableProvider

      # Returns the backing object store.
      getter store : IOStore::ObjectStore

      # Returns the CSV file path within `#store`.
      getter path : String

      # Returns the explicit or inferred `Arrow::Schema` for this CSV file.
      getter schema : Arrow::Schema

      # Returns the `CsvOptions` used to parse the CSV file.
      getter options : CsvOptions

      # Creates a `CsvTable` for `path` in `store`. When `schema` is `nil`,
      # infers the schema via `CsvLineParser.infer_schema`.
      def initialize(
        @store : IOStore::ObjectStore,
        @path : String,
        schema : Arrow::Schema? = nil,
        @options : CsvOptions = CsvOptions.new,
      )
        @schema = schema || CsvLineParser.infer_schema(@store, @path, @options)
      end

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Builds a `CsvScanExec` physical plan applying optional `projection` and
      # `fetch` limit pushdown.
      def scan(
        projection : Array(Int32)?,
        filters : Array(LogicalExpr),
        fetch : Int64?,
      ) : ExecutionPlan
        CsvScanExec.new(@store, @path, @schema, @options, projection, fetch)
      end
    end

    # Physical scan operator that streams RFC-4180 CSV rows into `Arrow::RecordBatch`es
    # with column projection and `fetch` limit pushdown.
    #
    # ```
    # exec = QueryFlow::IOFormat::CsvScanExec.new(
    #   store,
    #   "sales.csv",
    #   table.schema,
    #   QueryFlow::IOFormat::CsvOptions.new,
    #   projection: [0, 2],
    #   fetch: 1_000_i64,
    # )
    # ```
    class CsvScanExec < ExecutionPlan
      # Returns the backing object store.
      getter store : IOStore::ObjectStore

      # Returns the CSV file path within `#store`.
      getter path : String

      # Returns the unprojected `Arrow::Schema` of the CSV file.
      getter full_schema : Arrow::Schema

      # Returns the projected output `Arrow::Schema`.
      getter schema : Arrow::Schema

      # Returns the `CsvOptions` governing parsing and batch sizing.
      getter options : CsvOptions

      # Returns the projected column indices, or `nil` when reading all columns.
      getter projection : Array(Int32)?

      # Returns the maximum number of rows to emit, or `nil` if unbounded.
      getter fetch : Int64?

      # Creates a new `CsvScanExec` for `path` in `store`.
      def initialize(
        @store : IOStore::ObjectStore,
        @path : String,
        @full_schema : Arrow::Schema,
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

      # Returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns an empty array because a scan operator is a leaf node.
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Executes the CSV scan for `partition` using `context`, emitting batches
      # of up to `options.batch_size` rows followed by `Watermark::MAX`.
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

      # Writes a human-readable summary of this CSV scan operator to `io`.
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

      # Converts parsed CSV `rows` into an `Arrow::RecordBatch` for the selected `col_indices`.
      private def build_batch(
        rows : Array(Array(String)),
        col_indices : Array(Int32),
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool,
      ) : Arrow::RecordBatch
        row_count = rows.size
        cols = Array(Arrow::ColumnArray).new(schema.size)
        begin
          col_indices.each_with_index do |src_col, out_idx|
            dt = schema[out_idx].data_type
            cols << parse_column(rows, src_col, dt, row_count, pool)
          end
          Arrow::RecordBatch.new(schema, cols, row_count, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      # Parses string cells from column `src_col` of `rows` into a typed `Arrow::ColumnArray`.
      private def parse_column(
        rows : Array(Array(String)),
        src_col : Int32,
        dt : Arrow::DataType,
        row_count : Int32,
        pool : Arrow::MemoryPool,
      ) : Arrow::ColumnArray
        case dt.kind
        when .int64?, .timestamp?, .duration?
          b = Arrow::PrimitiveArrayBuilder(Int64).new(row_count, pool: pool, data_type: dt)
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
          b = Arrow::PrimitiveArrayBuilder(Int32).new(row_count, pool: pool, data_type: dt)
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
          b = Arrow::PrimitiveArrayBuilder(Float64).new(row_count, pool: pool, data_type: dt)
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
          Arrow::BooleanArray.from_nullable(vals, pool: pool)
        when .utf8_view?
          b = Arrow::Utf8ViewArrayBuilder.new(row_count, pool: pool)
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
    #
    # ```
    # io = IO::Memory.new
    # stream = session.execute_stream(session.sql("SELECT 1 AS a, 'x' AS b"))
    # rows = QueryFlow::IOFormat::CsvWriter.write_stream(stream, io)
    # ```
    module CsvWriter
      extend self

      # Consumes `stream`, formats each row as RFC-4180 CSV into `io` according
      # to `options`, releases each batch after writing, and returns total rows written.
      #
      # ```
      # io = IO::Memory.new
      # opts = QueryFlow::IOFormat::CsvOptions.new(has_header: true, delimiter: ',')
      # rows = QueryFlow::IOFormat::CsvWriter.write_stream(stream, io, opts)
      # ```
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

      # Formats and writes physical row `r` of `batch` to `io` using `delim`.
      private def write_row(io : IO, batch : Arrow::RecordBatch, r : Int32, delim : Char) : Nil
        batch.columns.each_with_index do |col, c_idx|
          io << delim if c_idx > 0
          next if col.null?(r)
          case col
          when Arrow::Int64Array   then io << col.raw_value(r)
          when Arrow::Int32Array   then io << col.raw_value(r)
          when Arrow::Float64Array then io << col.raw_value(r)
          when Arrow::Float32Array then io << col.raw_value(r)
          when Arrow::BooleanArray then io << col.raw_value(r)
          when Arrow::Utf8ViewArray
            write_cell(io, String.new(col.raw_bytes(r)), delim)
          else
            raise UnsupportedError.new("CsvWriter does not support #{col.class}")
          end
        end
        io << '\n'
      end

      # Writes a single CSV cell `text` to `io`, quoting and escaping quotes per RFC-4180 when required.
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
