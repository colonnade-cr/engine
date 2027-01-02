require "./table_provider"
require "../physical_plan/sources"

module QueryFlow
  # Bounded in-memory `TableProvider` backed by a list of `RecordBatch`es.
  #
  # ```
  # table = QueryFlow::MemoryTable.new(schema, [batch])
  # session.register_table("orders", table)
  # ```
  class MemoryTable
    include TableProvider

    # Arrow schema of this in-memory table.
    getter schema : Arrow::Schema

    # Backing Arrow record batches stored in memory.
    getter batches : Array(Arrow::RecordBatch)

    @cached_stats : TableStatistics? = nil

    # Creates an in-memory table with `schema`, initial `batches`, and optional precomputed `stats`.
    def initialize(
      @schema : Arrow::Schema,
      @batches : Array(Arrow::RecordBatch),
      stats : TableStatistics? = nil,
    )
      @cached_stats = stats
    end

    # Returns `Boundedness::Bounded` because in-memory tables hold a finite set of batches.
    def boundedness : Boundedness
      Boundedness::Bounded
    end

    # Returns cached table-level row count and byte-size statistics, computing them lazily on first access.
    def statistics : TableStatistics?
      @cached_stats ||= compute_statistics
    end

    # Builds a `Physical::MemorySourceExec` scanning the in-memory batches.
    def scan(
      projection : Array(Int32)?,
      filters : Array(LogicalExpr),
      fetch : Int64?,
    ) : ExecutionPlan
      Physical::MemorySourceExec.new(@schema, @batches.dup, projection, fetch, table_statistics: statistics)
    end

    # Appends `new_batches` to this table (aligning schemas as needed) and returns inserted row count.
    def insert_batches(
      new_batches : Array(Arrow::RecordBatch),
      pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
    ) : Int64
      inserted = 0_i64
      new_batches.each do |b|
        next if b.empty?
        aligned = if SchemaEvolution.needs_alignment?(b.schema, @schema)
                    SchemaEvolution.align_batch(b, @schema, pool)
                  else
                    b.retain
                  end
        @batches << aligned
        inserted += aligned.row_count.to_i64
      end
      @cached_stats = nil
      inserted
    end

    # Releases all retained `RecordBatch`es and clears the table.
    def release : Nil
      @batches.each(&.release)
      @batches.clear
    end

    # Computes table-level row count and estimated byte size across all stored batches.
    private def compute_statistics : TableStatistics
      total_rows = 0_i64
      total_bytes = 0_i64
      @batches.each do |b|
        total_rows += b.row_count.to_i64
        total_bytes += ColumnarSpillCodec.estimate_batch_bytes(b)
      end

      TableStatistics.new(
        row_count: total_rows,
        total_byte_size: total_bytes,
      )
    end

    # Computes full per-column min/max/null/distinct statistics on demand.
    def compute_column_statistics : TableStatistics
      total_rows = 0_i64
      total_bytes = 0_i64
      @batches.each do |b|
        total_rows += b.row_count.to_i64
        total_bytes += ColumnarSpillCodec.estimate_batch_bytes(b)
      end

      col_stats = {} of String => ColumnStatistics
      @schema.fields.each_with_index do |field, col_idx|
        nulls = 0_i64
        min_v : ScalarValue? = nil
        max_v : ScalarValue? = nil
        distinct_set = Set(String).new
        track_distinct = total_rows <= 10_000_i64

        @batches.each do |b|
          col = b[col_idx]
          sel = b.selection
          b.row_count.times do |r|
            pr = sel ? sel[r].to_i32 : r
            if col.null?(pr)
              nulls += 1_i64
              next
            end
            case col
            when Arrow::Int64Array
              v = col.raw_value(pr)
              distinct_set << v.to_s if track_distinct
              if min_v.nil? || v < min_v.value.as(Int64)
                min_v = ScalarValue.new(field.data_type, v)
              end
              if max_v.nil? || v > max_v.value.as(Int64)
                max_v = ScalarValue.new(field.data_type, v)
              end
            when Arrow::Int32Array
              v = col.raw_value(pr)
              distinct_set << v.to_s if track_distinct
              if min_v.nil? || v < min_v.value.as(Int32)
                min_v = ScalarValue.new(field.data_type, v)
              end
              if max_v.nil? || v > max_v.value.as(Int32)
                max_v = ScalarValue.new(field.data_type, v)
              end
            when Arrow::Float64Array
              v = col.raw_value(pr)
              next if v.nan?
              distinct_set << v.to_s if track_distinct
              if min_v.nil? || v < min_v.value.as(Float64)
                min_v = ScalarValue.from(v)
              end
              if max_v.nil? || v > max_v.value.as(Float64)
                max_v = ScalarValue.from(v)
              end
            when Arrow::Float32Array
              v = col.raw_value(pr)
              next if v.nan?
              distinct_set << v.to_s if track_distinct
              if min_v.nil? || v < min_v.value.as(Float32)
                min_v = ScalarValue.from(v)
              end
              if max_v.nil? || v > max_v.value.as(Float32)
                max_v = ScalarValue.from(v)
              end
            when Arrow::Utf8ViewArray
              s = String.new(col.raw_bytes(pr))
              distinct_set << s if track_distinct
              if min_v.nil? || s < min_v.value.as(String)
                min_v = ScalarValue.from(s)
              end
              if max_v.nil? || s > max_v.value.as(String)
                max_v = ScalarValue.from(s)
              end
            when Arrow::BooleanArray
              v = col.raw_value(pr)
              distinct_set << (v ? "t" : "f") if track_distinct
            end
          end
        end

        col_stats[field.name] = ColumnStatistics.new(
          min_value: min_v,
          max_value: max_v,
          null_count: nulls,
          distinct_count: track_distinct ? distinct_set.size.to_i64 : nil,
        )
      end

      TableStatistics.new(
        row_count: total_rows,
        total_byte_size: total_bytes,
        column_statistics: col_stats,
      )
    end
  end

  # Unbounded streaming `TableProvider` backed by a live `Channel(StreamMessage)`.
  #
  # ```
  # ch = Channel(QueryFlow::StreamMessage).new(16)
  # session.register_table("events", QueryFlow::ChannelTable.new(schema, ch))
  # ```
  class ChannelTable
    include TableProvider

    # Arrow schema of batches emitted on `channel`.
    getter schema : Arrow::Schema

    # Channel supplying live `StreamMessage` items to physical stream scans.
    getter channel : Channel(StreamMessage)

    # Creates an unbounded channel-backed table for `schema` and `channel`.
    def initialize(@schema : Arrow::Schema, @channel : Channel(StreamMessage))
    end

    # Returns `Boundedness::Unbounded` because channel streams produce continuous data.
    def boundedness : Boundedness
      Boundedness::Unbounded
    end

    # Builds a `Physical::ChannelSourceExec` consuming from `channel`.
    def scan(
      projection : Array(Int32)?,
      filters : Array(LogicalExpr),
      fetch : Int64?,
    ) : ExecutionPlan
      Physical::ChannelSourceExec.new(@schema, @channel, projection, fetch)
    end
  end
end
