require "./execution_plan"
require "../expr/logical_plan"
require "querious-columnar"

module Querious
  module Physical
    # Concatenates rows from `left` and `right` (`UNION ALL` when `all: true`,
    # deduplicated `UNION` when `all: false`).
    class UnionExec < ExecutionPlan
      getter left : ExecutionPlan
      getter right : ExecutionPlan
      getter? all : Bool
      getter schema : Columnar::Schema
      getter? preserve_dictionary : Bool

      def initialize(
        @left : ExecutionPlan,
        @right : ExecutionPlan,
        @schema : Columnar::Schema,
        @all : Bool = false,
        @preserve_dictionary : Bool = false,
      )
      end

      def boundedness : Boundedness
        (@left.boundedness.unbounded? || @right.boundedness.unbounded?) ? Boundedness::Unbounded : Boundedness::Bounded
      end

      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new, Distribution::SinglePartition.new] of Distribution
      end

      def children : Array(ExecutionPlan)
        [@left, @right] of ExecutionPlan
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        UnionExec.new(children[0], children[1], @schema, @all, @preserve_dictionary)
      end

      def with_preserve_dictionary(enabled : Bool = true) : ExecutionPlan
        return self unless @all
        new_left = @left.with_preserve_dictionary(enabled)
        new_right = @right.with_preserve_dictionary(enabled)
        if @preserve_dictionary == enabled && new_left.same?(@left) && new_right.same?(@right)
          return self
        end
        UnionExec.new(new_left, new_right, @schema, @all, enabled)
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        UnionStream.new(
          @left.execute(partition, context),
          @right.execute(partition, context),
          @schema,
          @all,
          context.memory_pool,
          context.cancellation,
          @preserve_dictionary
        )
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, @all ? "UnionExec(ALL)" : "UnionExec(DISTINCT)")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end

      private class UnionStream < RecordBatchStream
        getter schema : Columnar::Schema
        @left : RecordBatchStream
        @right : RecordBatchStream
        @all : Bool
        @pool : Columnar::MemoryPool
        @cancellation : CancellationToken
        @preserve_dictionary : Bool
        @phase = 0 # 0=left, 1=right, 2=done
        @seen : Columnar::FlatGroupTable? = nil
        @closed = false

        def initialize(@left, @right, @schema, @all, @pool, @cancellation, @preserve_dictionary = false)
          @seen = @all ? nil : Columnar::FlatGroupTable.new(64, pool: @pool)
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed || @phase == 2
          @cancellation.check!

          loop do
            @cancellation.check!
            stream = @phase == 0 ? @left : @right
            msg = stream.next_message
            case msg
            when EndOfStream
              if @phase == 0
                @phase = 1
                next
              else
                @phase = 2
                release_seen
                return EndOfStream.new
              end
            when Watermark
              next # emit only at very end or skip intermediate
            when Columnar::RecordBatch
              begin
                next if msg.empty?
                coerced = SetOpHelper.coerce_batch(msg, @schema, @pool, preserve_dictionary: @preserve_dictionary && @all)
                if tbl = @seen
                  begin
                    deduped = SetOpHelper.dedup_batch(coerced, tbl, @pool)
                    return deduped if deduped
                  ensure
                    coerced.release
                  end
                else
                  return coerced
                end
              ensure
                msg.release
              end
            else
              return msg
            end
          end
        end

        def close : Nil
          return if @closed
          @closed = true
          release_seen
          @left.close
          @right.close
        end

        private def release_seen : Nil
          @seen.try(&.release)
          @seen = nil
        end
      end
    end

    # Hash-based `INTERSECT` / `INTERSECT ALL` execution operator.
    class IntersectExec < ExecutionPlan
      getter left : ExecutionPlan
      getter right : ExecutionPlan
      getter? all : Bool
      getter schema : Columnar::Schema
      getter? preserve_dictionary : Bool

      def initialize(
        @left : ExecutionPlan,
        @right : ExecutionPlan,
        @schema : Columnar::Schema,
        @all : Bool = false,
        @preserve_dictionary : Bool = false,
      )
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new, Distribution::SinglePartition.new] of Distribution
      end

      def children : Array(ExecutionPlan)
        [@left, @right] of ExecutionPlan
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        IntersectExec.new(children[0], children[1], @schema, @all)
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        IntersectStream.new(
          @left.execute(partition, context),
          @right.execute(partition, context),
          @schema,
          @all,
          context.memory_pool,
          context.cancellation
        )
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, @all ? "IntersectExec(ALL)" : "IntersectExec(DISTINCT)")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end

      private class IntersectStream < RecordBatchStream
        getter schema : Columnar::Schema
        @left : RecordBatchStream
        @right : RecordBatchStream
        @all : Bool
        @pool : Columnar::MemoryPool
        @cancellation : CancellationToken
        @built = false
        @right_tbl : Columnar::FlatGroupTable? = nil
        @right_counts = [] of Int64
        @emitted_tbl : Columnar::FlatGroupTable? = nil
        @closed = false
        @done = false

        def initialize(@left, @right, @schema, @all, @pool, @cancellation)
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed || @done
          @cancellation.check!
          build_right unless @built

          loop do
            @cancellation.check!
            msg = @left.next_message
            case msg
            when EndOfStream
              @done = true
              release_state
              return EndOfStream.new
            when Watermark
              next
            when Columnar::RecordBatch
              begin
                next if msg.empty?
                coerced = SetOpHelper.coerce_batch(msg, @schema, @pool)
                begin
                  if result = filter_intersect(coerced)
                    return result
                  end
                ensure
                  coerced.release
                end
              ensure
                msg.release
              end
            else
              return msg
            end
          end
        end

        def close : Nil
          return if @closed
          @closed = true
          release_state
          @left.close
          @right.close
        end

        private def build_right : Nil
          @built = true
          tbl = Columnar::FlatGroupTable.new(64, pool: @pool)
          @right_tbl = tbl
          @emitted_tbl = Columnar::FlatGroupTable.new(64, pool: @pool) unless @all

          @right.each_batch do |b|
            @cancellation.check!
            begin
              next if b.empty?
              coerced = SetOpHelper.coerce_batch(b, @schema, @pool)
              begin
                encoded = Columnar::RowEncoder.encode(coerced.columns, coerced.row_count, @pool)
                begin
                  coerced.row_count.times do |r|
                    ptr = encoded.row_ptr(r)
                    len = encoded.row_len(r)
                    h = Columnar::RowEncoder.hash_bytes(ptr, len)
                    gid, inserted = tbl.find_or_insert(ptr, len, h)
                    if inserted
                      @right_counts << 1_i64
                    else
                      @right_counts[gid] += 1_i64
                    end
                  end
                ensure
                  encoded.release
                end
              ensure
                coerced.release
              end
            ensure
              b.release
            end
          end
        end

        private def filter_intersect(batch : Columnar::RecordBatch) : Columnar::RecordBatch?
          rtbl = @right_tbl
          return nil if rtbl.nil? || rtbl.empty?

          encoded = Columnar::RowEncoder.encode(batch.columns, batch.row_count, @pool)
          keep = [] of UInt32
          begin
            batch.row_count.times do |r|
              ptr = encoded.row_ptr(r)
              len = encoded.row_len(r)
              h = Columnar::RowEncoder.hash_bytes(ptr, len)
              if gid = rtbl.find(ptr, len, h)
                if @all
                  if @right_counts[gid] > 0_i64
                    @right_counts[gid] -= 1_i64
                    keep << r.to_u32
                  end
                else
                  if etbl = @emitted_tbl
                    _, inserted = etbl.find_or_insert(ptr, len, h)
                    keep << r.to_u32 if inserted
                  end
                end
              end
            end
          ensure
            encoded.release
          end

          return nil if keep.empty?
          sel = Columnar::SelectionVector.from_indices(keep, pool: @pool)
          begin
            cols = batch.columns.map { |c| Columnar::Kernels.take(c, sel, @pool) }
            Columnar::RecordBatch.new(@schema, cols, keep.size, nil)
          ensure
            sel.release
          end
        end

        private def release_state : Nil
          @right_tbl.try(&.release)
          @right_tbl = nil
          @emitted_tbl.try(&.release)
          @emitted_tbl = nil
        end
      end
    end

    # Hash-based `EXCEPT` / `EXCEPT ALL` execution operator.
    class ExceptExec < ExecutionPlan
      getter left : ExecutionPlan
      getter right : ExecutionPlan
      getter? all : Bool
      getter schema : Columnar::Schema
      getter? preserve_dictionary : Bool

      def initialize(
        @left : ExecutionPlan,
        @right : ExecutionPlan,
        @schema : Columnar::Schema,
        @all : Bool = false,
        @preserve_dictionary : Bool = false,
      )
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new, Distribution::SinglePartition.new] of Distribution
      end

      def children : Array(ExecutionPlan)
        [@left, @right] of ExecutionPlan
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        ExceptExec.new(children[0], children[1], @schema, @all)
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        ExceptStream.new(
          @left.execute(partition, context),
          @right.execute(partition, context),
          @schema,
          @all,
          context.memory_pool,
          context.cancellation
        )
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, @all ? "ExceptExec(ALL)" : "ExceptExec(DISTINCT)")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end

      private class ExceptStream < RecordBatchStream
        getter schema : Columnar::Schema
        @left : RecordBatchStream
        @right : RecordBatchStream
        @all : Bool
        @pool : Columnar::MemoryPool
        @cancellation : CancellationToken
        @built = false
        @right_tbl : Columnar::FlatGroupTable? = nil
        @right_counts = [] of Int64
        @emitted_tbl : Columnar::FlatGroupTable? = nil
        @closed = false
        @done = false

        def initialize(@left, @right, @schema, @all, @pool, @cancellation)
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed || @done
          @cancellation.check!
          build_right unless @built

          loop do
            @cancellation.check!
            msg = @left.next_message
            case msg
            when EndOfStream
              @done = true
              release_state
              return EndOfStream.new
            when Watermark
              next
            when Columnar::RecordBatch
              begin
                next if msg.empty?
                coerced = SetOpHelper.coerce_batch(msg, @schema, @pool)
                begin
                  if result = filter_except(coerced)
                    return result
                  end
                ensure
                  coerced.release
                end
              ensure
                msg.release
              end
            else
              return msg
            end
          end
        end

        def close : Nil
          return if @closed
          @closed = true
          release_state
          @left.close
          @right.close
        end

        private def build_right : Nil
          @built = true
          tbl = Columnar::FlatGroupTable.new(64, pool: @pool)
          @right_tbl = tbl
          @emitted_tbl = Columnar::FlatGroupTable.new(64, pool: @pool) unless @all

          @right.each_batch do |b|
            @cancellation.check!
            begin
              next if b.empty?
              coerced = SetOpHelper.coerce_batch(b, @schema, @pool)
              begin
                encoded = Columnar::RowEncoder.encode(coerced.columns, coerced.row_count, @pool)
                begin
                  coerced.row_count.times do |r|
                    ptr = encoded.row_ptr(r)
                    len = encoded.row_len(r)
                    h = Columnar::RowEncoder.hash_bytes(ptr, len)
                    gid, inserted = tbl.find_or_insert(ptr, len, h)
                    if inserted
                      @right_counts << 1_i64
                    else
                      @right_counts[gid] += 1_i64
                    end
                  end
                ensure
                  encoded.release
                end
              ensure
                coerced.release
              end
            ensure
              b.release
            end
          end
        end

        private def filter_except(batch : Columnar::RecordBatch) : Columnar::RecordBatch?
          rtbl = @right_tbl
          encoded = Columnar::RowEncoder.encode(batch.columns, batch.row_count, @pool)
          keep = [] of UInt32
          begin
            batch.row_count.times do |r|
              ptr = encoded.row_ptr(r)
              len = encoded.row_len(r)
              h = Columnar::RowEncoder.hash_bytes(ptr, len)
              if rtbl && (gid = rtbl.find(ptr, len, h))
                if @all && @right_counts[gid] > 0_i64
                  @right_counts[gid] -= 1_i64
                  next
                elsif !@all
                  next
                end
              end
              if @all
                keep << r.to_u32
              elsif etbl = @emitted_tbl
                _, inserted = etbl.find_or_insert(ptr, len, h)
                keep << r.to_u32 if inserted
              end
            end
          ensure
            encoded.release
          end

          return nil if keep.empty?
          sel = Columnar::SelectionVector.from_indices(keep, pool: @pool)
          begin
            cols = batch.columns.map { |c| Columnar::Kernels.take(c, sel, @pool) }
            Columnar::RecordBatch.new(@schema, cols, keep.size, nil)
          ensure
            sel.release
          end
        end

        private def release_state : Nil
          @right_tbl.try(&.release)
          @right_tbl = nil
          @emitted_tbl.try(&.release)
          @emitted_tbl = nil
        end
      end
    end

    # Factory facade for physical set operations.
    module SetOpExec
      def self.create(
        left : ExecutionPlan,
        right : ExecutionPlan,
        kind : SQL::SetOpKind,
        schema : Columnar::Schema,
        all : Bool = false,
      ) : ExecutionPlan
        case kind
        when .union?     then UnionExec.new(left, right, schema, all: all)
        when .intersect? then IntersectExec.new(left, right, schema, all: all)
        when .except?    then ExceptExec.new(left, right, schema, all: all)
        else                  raise UnsupportedError.new("Unsupported SetOpKind #{kind}")
        end
      end
    end

    # Shared helpers for set operation type coercion and deduplication.
    private module SetOpHelper
      def self.coerce_batch(
        raw : Columnar::RecordBatch,
        target_schema : Columnar::Schema,
        pool : Columnar::MemoryPool,
        preserve_dictionary : Bool = false,
      ) : Columnar::RecordBatch
        dense = raw.filtered? ? Columnar::Kernels.compact(raw, pool) : raw.retain
        begin
          cols = Array(Columnar::ColumnArray).new(target_schema.size)
          begin
            target_schema.fields.each_with_index do |field, i|
              col = dense[i]
              if col.data_type == field.data_type ||
                 (preserve_dictionary && col.is_a?(Columnar::DictionaryArray) && col.data_type.dict_value_type == field.data_type)
                cols << col.retain
              else
                cast_expr = PhysicalCast.new(
                  PhysicalColumn.new(dense.schema[i].name, i, col.data_type, dense.schema[i].nullable?),
                  field.data_type,
                  strict: true
                )
                cols << cast_expr.evaluate(dense, pool)
              end
            end
            out_schema = preserve_dictionary ? ExecutionPlan.schema_for_columns(target_schema, cols) : target_schema
            Columnar::RecordBatch.new(out_schema, cols, dense.row_count, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        ensure
          dense.release
        end
      end

      def self.dedup_batch(
        batch : Columnar::RecordBatch,
        tbl : Columnar::FlatGroupTable,
        pool : Columnar::MemoryPool,
      ) : Columnar::RecordBatch?
        encoded = Columnar::RowEncoder.encode(batch.columns, batch.row_count, pool)
        keep = [] of UInt32
        begin
          batch.row_count.times do |r|
            ptr = encoded.row_ptr(r)
            len = encoded.row_len(r)
            h = Columnar::RowEncoder.hash_bytes(ptr, len)
            _, inserted = tbl.find_or_insert(ptr, len, h)
            keep << r.to_u32 if inserted
          end
        ensure
          encoded.release
        end

        return nil if keep.empty?
        return batch.retain if keep.size == batch.row_count
        sel = Columnar::SelectionVector.from_indices(keep, pool: pool)
        begin
          cols = batch.columns.map { |c| Columnar::Kernels.take(c, sel, pool) }
          Columnar::RecordBatch.new(batch.schema, cols, keep.size, nil)
        ensure
          sel.release
        end
      end
    end

    # Cartesian product (`CROSS JOIN`) physical operator.
    # Materializes the right side and streams the left side.
    class CrossJoinExec < ExecutionPlan
      getter left : ExecutionPlan
      getter right : ExecutionPlan
      getter schema : Columnar::Schema

      def initialize(@left : ExecutionPlan, @right : ExecutionPlan, @schema : Columnar::Schema)
      end

      def boundedness : Boundedness
        @left.boundedness
      end

      def estimated_row_count : Int64?
        l = @left.estimated_row_count
        r = @right.estimated_row_count
        (l && r) ? (l &* r) : nil
      end

      def required_input_distribution : Array(Distribution)
        [Distribution::Unspecified.new, Distribution::SinglePartition.new] of Distribution
      end

      def children : Array(ExecutionPlan)
        [@left, @right] of ExecutionPlan
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        CrossJoinExec.new(children[0], children[1], @schema)
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        CrossJoinStream.new(
          @left.execute(partition, context),
          @right.execute(0, context),
          @schema,
          context.memory_pool,
          context.cancellation
        )
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "CrossJoinExec")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end

      private class CrossJoinStream < RecordBatchStream
        getter schema : Columnar::Schema
        @left : RecordBatchStream
        @right : RecordBatchStream
        @pool : Columnar::MemoryPool
        @cancellation : CancellationToken
        @right_batch : Columnar::RecordBatch? = nil
        @built = false
        @closed = false

        def initialize(@left, @right, @schema, @pool, @cancellation)
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed
          @cancellation.check!
          build_right unless @built

          loop do
            @cancellation.check!
            msg = @left.next_message
            case msg
            when EndOfStream
              release_right
              return msg
            when Columnar::RecordBatch
              begin
                next if msg.empty?
                rb = @right_batch
                next if rb.nil? || rb.empty?
                return cross_batch(msg, rb)
              ensure
                msg.release
              end
            else
              return msg
            end
          end
        end

        def close : Nil
          return if @closed
          @closed = true
          release_right
          @left.close
          @right.close
        end

        private def build_right : Nil
          @built = true
          chunks = [] of Columnar::RecordBatch
          begin
            @right.each_batch do |b|
              @cancellation.check!
              if b.empty?
                b.release
              else
                chunks << b
              end
            end
            unless chunks.empty?
              @right_batch = chunks.size == 1 && !chunks[0].filtered? ? chunks[0].retain : Columnar::Kernels.concat_batches(chunks, @right.schema, @pool)
            end
          ensure
            chunks.each(&.release)
          end
        end

        private def cross_batch(raw_left : Columnar::RecordBatch, right : Columnar::RecordBatch) : Columnar::RecordBatch
          left = raw_left.filtered? ? Columnar::Kernels.compact(raw_left, @pool) : raw_left.retain
          begin
            ln = left.row_count
            rn = right.row_count
            out_n = ln * rn
            l_idx = Array(UInt32).new(out_n)
            r_idx = Array(UInt32).new(out_n)
            ln.times do |li|
              rn.times do |ri|
                l_idx << li.to_u32
                r_idx << ri.to_u32
              end
            end
            lsel = Columnar::SelectionVector.from_indices(l_idx, pool: @pool)
            rsel = Columnar::SelectionVector.from_indices(r_idx, pool: @pool)
            cols = Array(Columnar::ColumnArray).new(@schema.size)
            begin
              left.columns.each { |c| cols << Columnar::Kernels.take(c, lsel, @pool) }
              right.columns.each { |c| cols << Columnar::Kernels.take(c, rsel, @pool) }
              Columnar::RecordBatch.new(@schema, cols, out_n, nil)
            rescue ex
              cols.each(&.release)
              raise ex
            ensure
              lsel.release
              rsel.release
            end
          ensure
            left.release
          end
        end

        private def release_right : Nil
          @right_batch.try(&.release)
          @right_batch = nil
        end
      end
    end

    # Materializes a shared CTE once per query execution (`TaskContext`) and
    # replays retained batches to every consumer referencing the same `cte_id`,
    # freeing all cached batches deterministically when the last consumer closes.
    class SharedCteExec < ExecutionPlan
      private class CacheEntry
        getter batches : Array(Columnar::RecordBatch)
        property remaining_consumers : Int32

        def initialize(@batches : Array(Columnar::RecordBatch), @remaining_consumers : Int32)
        end

        def release_all : Nil
          @batches.each(&.release)
          @batches.clear
        end
      end

      @@cache_mutex = Mutex.new
      @@cache = {} of {UInt64, UInt64} => CacheEntry

      getter name : String
      getter input : ExecutionPlan
      getter cte_id : UInt64
      getter consumer_count : Int32

      def initialize(@name : String, @input : ExecutionPlan, @cte_id : UInt64, @consumer_count : Int32 = 2)
      end

      def schema : Columnar::Schema
        @input.schema
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def estimated_row_count : Int64?
        @input.estimated_row_count
      end

      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new] of Distribution
      end

      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        SharedCteExec.new(@name, children[0], @cte_id, @consumer_count)
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        cache_key = {context.object_id, @cte_id}
        batches = @@cache_mutex.synchronize do
          if entry = @@cache[cache_key]?
            entry.batches.map(&.retain)
          else
            nil
          end
        end

        unless batches
          materialized = [] of Columnar::RecordBatch
          stream = @input.execute(0, context)
          begin
            stream.each_batch do |b|
              context.check_cancelled!
              if b.empty?
                b.release
              else
                materialized << b
              end
            end
          rescue ex
            materialized.each(&.release)
            raise ex
          end

          batches = @@cache_mutex.synchronize do
            if existing = @@cache[cache_key]?
              materialized.each(&.release)
              existing.batches.map(&.retain)
            else
              if @consumer_count > 1
                @@cache[cache_key] = CacheEntry.new(materialized, @consumer_count)
                materialized.map(&.retain)
              else
                materialized
              end
            end
          end
        end

        SharedCteStream.new(@input.schema, batches, cache_key, @consumer_count > 1, context.cancellation)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "SharedCteExec: #{@name} (id=#{@cte_id}, refs=#{@consumer_count})")
        @input.describe(io, indent + 1)
      end

      protected def self.release_consumer(cache_key : {UInt64, UInt64}) : Nil
        @@cache_mutex.synchronize do
          if entry = @@cache[cache_key]?
            entry.remaining_consumers -= 1
            if entry.remaining_consumers <= 0
              entry.release_all
              @@cache.delete(cache_key)
            end
          end
        end
      end

      private class SharedCteStream < RecordBatchStream
        getter schema : Columnar::Schema
        @batches : Array(Columnar::RecordBatch)
        @cache_key : {UInt64, UInt64}
        @cached : Bool
        @cancellation : CancellationToken
        @index = 0
        @wm_sent = false
        @closed = false

        def initialize(@schema, @batches, @cache_key, @cached, @cancellation)
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed
          @cancellation.check!

          if @index < @batches.size
            b = @batches[@index]
            @index += 1
            return b
          end

          unless @wm_sent
            @wm_sent = true
            return Watermark::MAX
          end

          close
          EndOfStream.new
        end

        def close : Nil
          return if @closed
          @closed = true
          while @index < @batches.size
            @batches[@index].release
            @index += 1
          end
          SharedCteExec.release_consumer(@cache_key) if @cached
        end
      end
    end
  end
end
