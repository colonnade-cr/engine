require "queryflow-common"
require "../execution/session"

module QueryFlow
  # Runtime type-mapping and typed row-streaming support backing `QueryFlow.define_schema`
  # and `Session#stream_typed`.
  module Typed
    # Maps `Int8` to `Arrow::DataType.int8`.
    def self.data_type_for(type : Int8.class) : Arrow::DataType
      Arrow::DataType.int8
    end

    # Maps `Int16` to `Arrow::DataType.int16`.
    def self.data_type_for(type : Int16.class) : Arrow::DataType
      Arrow::DataType.int16
    end

    # Maps `Int32` to `Arrow::DataType.int32`.
    def self.data_type_for(type : Int32.class) : Arrow::DataType
      Arrow::DataType.int32
    end

    # Maps `Int64` to `Arrow::DataType.int64`.
    def self.data_type_for(type : Int64.class) : Arrow::DataType
      Arrow::DataType.int64
    end

    # Maps `UInt8` to `Arrow::DataType.uint8`.
    def self.data_type_for(type : UInt8.class) : Arrow::DataType
      Arrow::DataType.uint8
    end

    # Maps `UInt16` to `Arrow::DataType.uint16`.
    def self.data_type_for(type : UInt16.class) : Arrow::DataType
      Arrow::DataType.uint16
    end

    # Maps `UInt32` to `Arrow::DataType.uint32`.
    def self.data_type_for(type : UInt32.class) : Arrow::DataType
      Arrow::DataType.uint32
    end

    # Maps `UInt64` to `Arrow::DataType.uint64`.
    def self.data_type_for(type : UInt64.class) : Arrow::DataType
      Arrow::DataType.uint64
    end

    # Maps `Float32` to `Arrow::DataType.float32`.
    def self.data_type_for(type : Float32.class) : Arrow::DataType
      Arrow::DataType.float32
    end

    # Maps `Float64` to `Arrow::DataType.float64`.
    def self.data_type_for(type : Float64.class) : Arrow::DataType
      Arrow::DataType.float64
    end

    # Maps `Bool` to `Arrow::DataType.boolean`.
    def self.data_type_for(type : Bool.class) : Arrow::DataType
      Arrow::DataType.boolean
    end

    # Maps `String` to `Arrow::DataType.utf8_view`.
    def self.data_type_for(type : String.class) : Arrow::DataType
      Arrow::DataType.utf8_view
    end

    # Checks whether an actual columnar `DataType` can be extracted into `expected`.
    # Allows `Timestamp` / `Duration` columns to bind to `Int64` fields cleanly.
    def self.compatible_type?(actual : Arrow::DataType, expected : Arrow::DataType) : Bool
      return true if actual == expected
      return true if expected.kind.int64? && (actual.kind.timestamp? || actual.kind.duration?)
      false
    end

    # Extracts a nullable `Int64` value at `row` from `col`.
    @[AlwaysInline]
    def self.read_cell(col : Arrow::ColumnArray, row : Int32, type : Int64.class) : Int64?
      col.as(Arrow::Int64Array)[row]
    end

    # Extracts a nullable `Int32` value at `row` from `col`.
    @[AlwaysInline]
    def self.read_cell(col : Arrow::ColumnArray, row : Int32, type : Int32.class) : Int32?
      col.as(Arrow::Int32Array)[row]
    end

    # Extracts a nullable `Int16` value at `row` from `col`.
    @[AlwaysInline]
    def self.read_cell(col : Arrow::ColumnArray, row : Int32, type : Int16.class) : Int16?
      col.as(Arrow::Int16Array)[row]
    end

    # Extracts a nullable `Int8` value at `row` from `col`.
    @[AlwaysInline]
    def self.read_cell(col : Arrow::ColumnArray, row : Int32, type : Int8.class) : Int8?
      col.as(Arrow::Int8Array)[row]
    end

    # Extracts a nullable `UInt64` value at `row` from `col`.
    @[AlwaysInline]
    def self.read_cell(col : Arrow::ColumnArray, row : Int32, type : UInt64.class) : UInt64?
      col.as(Arrow::UInt64Array)[row]
    end

    # Extracts a nullable `UInt32` value at `row` from `col`.
    @[AlwaysInline]
    def self.read_cell(col : Arrow::ColumnArray, row : Int32, type : UInt32.class) : UInt32?
      col.as(Arrow::UInt32Array)[row]
    end

    # Extracts a nullable `UInt16` value at `row` from `col`.
    @[AlwaysInline]
    def self.read_cell(col : Arrow::ColumnArray, row : Int32, type : UInt16.class) : UInt16?
      col.as(Arrow::UInt16Array)[row]
    end

    # Extracts a nullable `UInt8` value at `row` from `col`.
    @[AlwaysInline]
    def self.read_cell(col : Arrow::ColumnArray, row : Int32, type : UInt8.class) : UInt8?
      col.as(Arrow::UInt8Array)[row]
    end

    # Extracts a nullable `Float64` value at `row` from `col`.
    @[AlwaysInline]
    def self.read_cell(col : Arrow::ColumnArray, row : Int32, type : Float64.class) : Float64?
      col.as(Arrow::Float64Array)[row]
    end

    # Extracts a nullable `Float32` value at `row` from `col`.
    @[AlwaysInline]
    def self.read_cell(col : Arrow::ColumnArray, row : Int32, type : Float32.class) : Float32?
      col.as(Arrow::Float32Array)[row]
    end

    # Extracts a nullable `Bool` value at `row` from `col`.
    @[AlwaysInline]
    def self.read_cell(col : Arrow::ColumnArray, row : Int32, type : Bool.class) : Bool?
      col.as(Arrow::BooleanArray)[row]
    end

    # Extracts a nullable `String` value at `row` from `col`.
    @[AlwaysInline]
    def self.read_cell(col : Arrow::ColumnArray, row : Int32, type : String.class) : String?
      col.as(Arrow::Utf8ViewArray)[row]
    end

    # Streams compile-time typed `S::Row` structs from any `RecordBatchStream`,
    # validating column types once up front and releasing each `RecordBatch`
    # immediately after its rows are yielded.
    class TypedRowStream(S, R)
      include Enumerable(R)

      @stream : RecordBatchStream
      @indices : Array(Int32)

      # Creates a `TypedRowStream` binding `S`'s columns against `stream.schema`.
      def initialize(@stream : RecordBatchStream)
        @indices = S.bind_indices(@stream.schema)
      end

      # Yields each typed `R` row across all batches in the stream, releasing each batch afterward.
      def each(&) : Nil
        @stream.each_batch do |batch|
          begin
            S.each_row(batch, @indices) { |row| yield row }
          ensure
            batch.release
          end
        end
      end

      # Closes the underlying `RecordBatchStream`.
      def close : Nil
        @stream.close
      end
    end
  end

  # Defines a compile-time typed schema and nominal `Row` struct for zero-boilerplate,
  # type-safe consumption of QueryFlow streams.
  #
  # ```
  # QueryFlow.define_schema RegionSummary,
  #   region: String,
  #   total: Float64,
  #   cnt: Int64
  #
  # session.stream_typed(RegionSummary, plan).each do |row|
  #   puts "#{row.region}: #{row.total} (#{row.cnt})"
  # end
  # ```
  macro define_schema(name, **fields)
    # Compile-time typed schema namespace generated by `QueryFlow.define_schema`.
    module {{name}}
      # Immutable typed row struct corresponding to `{{name}}`.
      struct Row
        {% for field_name, field_type in fields %}
          # Value of the `{{field_name.id}}` column, or `nil` when SQL NULL.
          getter {{field_name.id}} : {{field_type}}?
        {% end %}

        # Creates a typed `Row` with the given nullable column values.
        def initialize(
          {% for field_name, field_type in fields %}
            @{{field_name.id}} : {{field_type}}?,
          {% end %}
        )
        end

        # Returns `true` if all field values equal those of `other`.
        def ==(other : Row) : Bool
          true {% for field_name, _ in fields %} && @{{field_name.id}} == other.{{field_name.id}} {% end %}
        end
      end

      # Returns the `Arrow::Schema` corresponding to this typed schema definition.
      def self.schema : Arrow::Schema
        Arrow::Schema.new([
          {% for field_name, field_type in fields %}
            Arrow::Field.new(
              {{field_name.stringify}},
              QueryFlow::Typed.data_type_for({{field_type}}),
              nullable: true
            ),
          {% end %}
        ])
      end

      # Resolves and validates column indices in `actual` against this typed schema.
      def self.bind_indices(actual : Arrow::Schema) : Array(Int32)
        indices = Array(Int32).new({{fields.size}}, 0)
        {% idx = 0 %}
        {% for field_name, field_type in fields %}
          col_idx = actual.index_of({{field_name.stringify}})
          expected_dt = QueryFlow::Typed.data_type_for({{field_type}})
          actual_dt = actual[col_idx].data_type
          unless QueryFlow::Typed.compatible_type?(actual_dt, expected_dt)
            raise QueryFlow::TypeError.new(
              "Typed schema {{name}} expected column {{field_name.id}} to be #{expected_dt}, got #{actual_dt}"
            )
          end
          indices[{{idx}}] = col_idx
          {% idx = idx + 1 %}
        {% end %}
        indices
      end

      # Yields each row of `batch` as a typed `Row` struct using pre-bound column `indices`.
      def self.each_row(
        batch : Arrow::RecordBatch,
        indices : Array(Int32),
        &
      ) : Nil
        if sel = batch.selection
          sel_ptr = sel.indices_ptr
          sel.length.times do |k|
            r = sel_ptr[k].to_i32
            yield Row.new(
              {% idx = 0 %}
              {% for field_name, field_type in fields %}
                QueryFlow::Typed.read_cell(batch[indices[{{idx}}]], r, {{field_type}}),
                {% idx = idx + 1 %}
              {% end %}
            )
          end
        else
          batch.physical_row_count.times do |r|
            yield Row.new(
              {% idx = 0 %}
              {% for field_name, field_type in fields %}
                QueryFlow::Typed.read_cell(batch[indices[{{idx}}]], r, {{field_type}}),
                {% idx = idx + 1 %}
              {% end %}
            )
          end
        end
      end
    end
  end

  # Reopens `Session` to expose compile-time typed row streaming.
  class Session
    # Executes `plan` and wraps the resulting `RecordBatchStream` in a
    # compile-time typed `TypedRowStream` yielding `schema_type::Row` structs.
    def stream_typed(
      schema_type : S.class,
      plan : LogicalPlan | LogicalPlanBuilder,
      cancellation : CancellationToken = CancellationToken.new,
    ) forall S
      stream = execute_stream(plan, cancellation)
      begin
        Typed::TypedRowStream(S, S::Row).new(stream)
      rescue ex
        stream.close
        raise ex
      end
    end
  end
end
