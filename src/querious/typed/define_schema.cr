require "querious-columnar"
require "../execution/session"

module Querious
  module Typed
    # Maps Crystal scalar types to Querious `Columnar::DataType`.
    def self.data_type_for(type : Int8.class) : Columnar::DataType
      Columnar::DataType.int8
    end

    def self.data_type_for(type : Int16.class) : Columnar::DataType
      Columnar::DataType.int16
    end

    def self.data_type_for(type : Int32.class) : Columnar::DataType
      Columnar::DataType.int32
    end

    def self.data_type_for(type : Int64.class) : Columnar::DataType
      Columnar::DataType.int64
    end

    def self.data_type_for(type : UInt8.class) : Columnar::DataType
      Columnar::DataType.uint8
    end

    def self.data_type_for(type : UInt16.class) : Columnar::DataType
      Columnar::DataType.uint16
    end

    def self.data_type_for(type : UInt32.class) : Columnar::DataType
      Columnar::DataType.uint32
    end

    def self.data_type_for(type : UInt64.class) : Columnar::DataType
      Columnar::DataType.uint64
    end

    def self.data_type_for(type : Float32.class) : Columnar::DataType
      Columnar::DataType.float32
    end

    def self.data_type_for(type : Float64.class) : Columnar::DataType
      Columnar::DataType.float64
    end

    def self.data_type_for(type : Bool.class) : Columnar::DataType
      Columnar::DataType.boolean
    end

    def self.data_type_for(type : String.class) : Columnar::DataType
      Columnar::DataType.utf8_view
    end

    # Checks whether an actual columnar `DataType` can be extracted into `expected`.
    # Allows `Timestamp` / `Duration` columns to bind to `Int64` fields cleanly.
    def self.compatible_type?(actual : Columnar::DataType, expected : Columnar::DataType) : Bool
      return true if actual == expected
      return true if expected.kind.int64? && (actual.kind.timestamp? || actual.kind.duration?)
      false
    end

    @[AlwaysInline]
    def self.read_cell(col : Columnar::ColumnArray, row : Int32, type : Int64.class) : Int64?
      col.as(Columnar::Int64Array)[row]
    end

    @[AlwaysInline]
    def self.read_cell(col : Columnar::ColumnArray, row : Int32, type : Int32.class) : Int32?
      col.as(Columnar::Int32Array)[row]
    end

    @[AlwaysInline]
    def self.read_cell(col : Columnar::ColumnArray, row : Int32, type : Int16.class) : Int16?
      col.as(Columnar::Int16Array)[row]
    end

    @[AlwaysInline]
    def self.read_cell(col : Columnar::ColumnArray, row : Int32, type : Int8.class) : Int8?
      col.as(Columnar::Int8Array)[row]
    end

    @[AlwaysInline]
    def self.read_cell(col : Columnar::ColumnArray, row : Int32, type : UInt64.class) : UInt64?
      col.as(Columnar::UInt64Array)[row]
    end

    @[AlwaysInline]
    def self.read_cell(col : Columnar::ColumnArray, row : Int32, type : UInt32.class) : UInt32?
      col.as(Columnar::UInt32Array)[row]
    end

    @[AlwaysInline]
    def self.read_cell(col : Columnar::ColumnArray, row : Int32, type : UInt16.class) : UInt16?
      col.as(Columnar::UInt16Array)[row]
    end

    @[AlwaysInline]
    def self.read_cell(col : Columnar::ColumnArray, row : Int32, type : UInt8.class) : UInt8?
      col.as(Columnar::UInt8Array)[row]
    end

    @[AlwaysInline]
    def self.read_cell(col : Columnar::ColumnArray, row : Int32, type : Float64.class) : Float64?
      col.as(Columnar::Float64Array)[row]
    end

    @[AlwaysInline]
    def self.read_cell(col : Columnar::ColumnArray, row : Int32, type : Float32.class) : Float32?
      col.as(Columnar::Float32Array)[row]
    end

    @[AlwaysInline]
    def self.read_cell(col : Columnar::ColumnArray, row : Int32, type : Bool.class) : Bool?
      col.as(Columnar::BooleanArray)[row]
    end

    @[AlwaysInline]
    def self.read_cell(col : Columnar::ColumnArray, row : Int32, type : String.class) : String?
      col.as(Columnar::Utf8ViewArray)[row]
    end

    # Streams compile-time typed `S::Row` structs from any `RecordBatchStream`,
    # validating column types once up front and releasing each `RecordBatch`
    # immediately after its rows are yielded.
    class TypedRowStream(S, R)
      include Enumerable(R)

      @stream : RecordBatchStream
      @indices : Array(Int32)

      def initialize(@stream : RecordBatchStream)
        @indices = S.bind_indices(@stream.schema)
      end

      def each(&) : Nil
        @stream.each_batch do |batch|
          begin
            S.each_row(batch, @indices) { |row| yield row }
          ensure
            batch.release
          end
        end
      end

      def close : Nil
        @stream.close
      end
    end
  end

  # Defines a compile-time typed schema and nominal `Row` struct for zero-boilerplate,
  # type-safe consumption of Querious streams.
  #
  # Example:
  # ```
  # Querious.define_schema RegionSummary,
  #   region: String,
  #   total: Float64,
  #   cnt: Int64
  # ```
  macro define_schema(name, **fields)
    module {{name}}
      struct Row
        {% for field_name, field_type in fields %}
          getter {{field_name.id}} : {{field_type}}?
        {% end %}

        def initialize(
          {% for field_name, field_type in fields %}
            @{{field_name.id}} : {{field_type}}?,
          {% end %}
        )
        end

        def ==(other : Row) : Bool
          true {% for field_name, _ in fields %} && @{{field_name.id}} == other.{{field_name.id}} {% end %}
        end
      end

      def self.schema : Querious::Columnar::Schema
        Querious::Columnar::Schema.new([
          {% for field_name, field_type in fields %}
            Querious::Columnar::Field.new(
              {{field_name.stringify}},
              Querious::Typed.data_type_for({{field_type}}),
              nullable: true
            ),
          {% end %}
        ])
      end

      def self.bind_indices(actual : Querious::Columnar::Schema) : Array(Int32)
        indices = Array(Int32).new({{fields.size}}, 0)
        {% idx = 0 %}
        {% for field_name, field_type in fields %}
          col_idx = actual.index_of({{field_name.stringify}})
          expected_dt = Querious::Typed.data_type_for({{field_type}})
          actual_dt = actual[col_idx].data_type
          unless Querious::Typed.compatible_type?(actual_dt, expected_dt)
            raise Querious::TypeError.new(
              "Typed schema {{name}} expected column {{field_name.id}} to be #{expected_dt}, got #{actual_dt}"
            )
          end
          indices[{{idx}}] = col_idx
          {% idx = idx + 1 %}
        {% end %}
        indices
      end

      def self.each_row(
        batch : Querious::Columnar::RecordBatch,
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
                Querious::Typed.read_cell(batch[indices[{{idx}}]], r, {{field_type}}),
                {% idx = idx + 1 %}
              {% end %}
            )
          end
        else
          batch.physical_row_count.times do |r|
            yield Row.new(
              {% idx = 0 %}
              {% for field_name, field_type in fields %}
                Querious::Typed.read_cell(batch[indices[{{idx}}]], r, {{field_type}}),
                {% idx = idx + 1 %}
              {% end %}
            )
          end
        end
      end
    end
  end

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
