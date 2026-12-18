require "../expr/logical_plan"
require "../physical_expr/physical_expr"
require "./execution_plan"
require "querious-columnar"

module Querious
  struct SortExpr
    getter expr : LogicalExpr
    getter? asc : Bool
    getter? nulls_first : Bool

    def initialize(@expr : LogicalExpr, @asc : Bool = true, @nulls_first : Bool = false)
    end

    def to_s(io : IO) : Nil
      @expr.to_s(io)
      io << (@asc ? " ASC" : " DESC")
      io << (@nulls_first ? " NULLS FIRST" : " NULLS LAST")
    end
  end

  module Plan
    class Sort < LogicalPlan
      getter input : LogicalPlan
      getter exprs : Array(SortExpr)

      def initialize(@input : LogicalPlan, @exprs : Array(SortExpr))
        raise ArgumentError.new("Sort requires at least one sort expression") if @exprs.empty?
      end

      def schema : Columnar::Schema
        @input.schema
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Sort.new(children[0], @exprs)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "Sort: #{@exprs.map(&.to_s).join(", ")}")
        @input.describe(io, indent + 1)
      end
    end

    # Emits a single statically defined string-table (used by `EXPLAIN`).
    class ExplainPlan < LogicalPlan
      getter rows : Array({String, String})
      getter schema : Columnar::Schema

      def initialize(@rows : Array({String, String}))
        @schema = Columnar::Schema.new([
          Columnar::Field.new("plan_type", Columnar::DataType.utf8_view, nullable: false),
          Columnar::Field.new("plan", Columnar::DataType.utf8_view, nullable: false),
        ])
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def children : Array(LogicalPlan)
        [] of LogicalPlan
      end

      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        self
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "ExplainPlan")
      end
    end
  end

  module Physical
    struct PhysicalSortExpr
      getter expr : PhysicalExpr
      getter? asc : Bool
      getter? nulls_first : Bool

      def initialize(@expr : PhysicalExpr, @asc : Bool = true, @nulls_first : Bool = false)
      end

      def to_s(io : IO) : Nil
        @expr.to_s(io)
        io << (@asc ? " ASC" : " DESC")
      end
    end

    # Bounded columnar sort operator (evaluates sort keys, sorts UInt32 row
    # indices respecting ASC/DESC and NULLS FIRST/LAST, then gathers via `take`).
    # When `fetch` is set (Top-K pushdown from `LimitExec`), uses streaming
    # bounded per-batch Top-K heap selection (`O(N log K)` with `O(K)` memory)
    # instead of materializing and sorting the entire input.
    class SortExec < ExecutionPlan
      getter input : ExecutionPlan
      getter exprs : Array(PhysicalSortExpr)
      getter fetch : Int64?

      def initialize(@input : ExecutionPlan, @exprs : Array(PhysicalSortExpr), @fetch : Int64? = nil)
      end

      def schema : Columnar::Schema
        @input.schema
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new] of Distribution
      end

      def output_ordering : Array(PhysicalSortExpr)?
        @exprs
      end

      def estimated_row_count : Int64?
        in_est = @input.estimated_row_count
        if f = @fetch
          in_est ? Math.min(in_est, f) : f
        else
          in_est
        end
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        SortExec.new(children[0], @exprs, @fetch)
      end

      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if @input.boundedness.unbounded?
          raise UnsupportedError.new("Cannot execute blocking SortExec on an unbounded stream")
        end
        SortStream.new(@input.execute(partition, context), @exprs, @fetch, context.memory_pool, context.cancellation)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        suffix = @fetch ? " fetch=#{@fetch}" : ""
        write_line(io, indent, "SortExec: #{@exprs.map(&.to_s).join(", ")}#{suffix}")
        @input.describe(io, indent + 1)
      end

      private class SortStream < RecordBatchStream
        @input : RecordBatchStream
        @exprs : Array(PhysicalSortExpr)
        @fetch : Int64?
        @pool : Columnar::MemoryPool
        @cancellation : CancellationToken
        @ready = Deque(StreamMessage).new
        @finished = false
        @closed = false

        def initialize(@input, @exprs, @fetch, @pool, @cancellation = CancellationToken.new)
        end

        def schema : Columnar::Schema
          @input.schema
        end

        def next_message : StreamMessage
          return @ready.shift unless @ready.empty?
          return EndOfStream.new if @closed || @finished
          @cancellation.check!

          if f = @fetch
            sort_top_k(f)
          else
            sort_all
          end
          @ready.empty? ? EndOfStream.new : @ready.shift
        end

        def close : Nil
          return if @closed
          @closed = true
          until @ready.empty?
            msg = @ready.shift
            msg.release if msg.is_a?(Columnar::RecordBatch)
          end
          @input.close
        end

        private def sort_top_k(fetch_limit : Int64) : Nil
          if fetch_limit <= 0_i64
            @input.close
            @finished = true
            @ready << Watermark::MAX
            @ready << EndOfStream.new
            return
          end

          k = Math.min(fetch_limit, Int32::MAX.to_i64).to_i32
          candidates = [] of Columnar::RecordBatch
          candidate_rows = 0
          merge_threshold = Math.max(k * 4, 4_096)

          begin
            @input.each_batch do |b|
              @cancellation.check!
              if b.empty?
                b.release
                next
              end
              begin
                reduced = reduce_batch_top_k(b, k)
                candidates << reduced
                candidate_rows += reduced.row_count
              ensure
                b.release
              end

              if candidate_rows >= merge_threshold && candidates.size > 1
                merged = merge_top_k_candidates(candidates, k)
                candidates.each(&.release)
                candidates.clear
                candidates << merged
                candidate_rows = merged.row_count
              end
            end

            unless candidates.empty?
              final_batch = merge_top_k_candidates(candidates, k)
              @ready << final_batch
            end
          ensure
            candidates.each(&.release)
          end

          @finished = true
          @ready << Watermark::MAX
          @ready << EndOfStream.new
        end

        # Extracts at most the top `k` rows from a single batch (avoiding compaction of
        # discarded rows on filtered batches by mapping logical indices through `selection`).
        private def reduce_batch_top_k(batch : Columnar::RecordBatch, k : Int32) : Columnar::RecordBatch
          rc = batch.row_count
          if rc <= k
            return batch.filtered? ? Columnar::Kernels.compact(batch, @pool) : batch.retain
          end

          key_cols = evaluate_keys(batch)
          begin
            top_logical = select_top_k_indices(key_cols, rc, k)
            sel = if bsel = batch.selection
                    phys = Array(UInt32).new(top_logical.size) { |i| bsel[top_logical[i].to_i32] }
                    Columnar::SelectionVector.from_indices(phys, pool: @pool)
                  else
                    Columnar::SelectionVector.from_indices(top_logical, pool: @pool)
                  end
            begin
              cols = batch.columns.map { |c| Columnar::Kernels.take(c, sel, @pool) }
              Columnar::RecordBatch.new(batch.schema, cols, top_logical.size, nil)
            ensure
              sel.release
            end
          ensure
            key_cols.each(&.release)
          end
        end

        private def merge_top_k_candidates(candidates : Array(Columnar::RecordBatch), k : Int32) : Columnar::RecordBatch
          dense = if candidates.size == 1
                    candidates[0].retain
                  else
                    Columnar::Kernels.concat_batches(candidates, @input.schema, @pool)
                  end
          begin
            rc = dense.row_count
            key_cols = evaluate_keys(dense)
            begin
              indices = if rc > k
                          select_top_k_indices(key_cols, rc, k)
                        else
                          Array(UInt32).new(rc) { |i| i.to_u32 }
                        end
              indices.sort! { |a, b| compare_rows(key_cols, a.to_i32, b.to_i32) }
              sel = Columnar::SelectionVector.from_indices(indices, pool: @pool)
              begin
                sorted_cols = dense.columns.map { |c| Columnar::Kernels.take(c, sel, @pool) }
                Columnar::RecordBatch.new(dense.schema, sorted_cols, indices.size, nil)
              ensure
                sel.release
              end
            ensure
              key_cols.each(&.release)
            end
          ensure
            dense.release
          end
        end

        private def evaluate_keys(batch : Columnar::RecordBatch) : Array(Columnar::ColumnArray)
          key_cols = Array(Columnar::ColumnArray).new(@exprs.size)
          begin
            @exprs.each do |se|
              raw = se.expr.evaluate(batch, @pool)
              if raw.is_a?(Columnar::ConstantArray)
                begin
                  key_cols << Querious.materialize_if_constant(raw, @pool)
                ensure
                  raw.release
                end
              else
                key_cols << raw
              end
            end
            key_cols
          rescue ex
            key_cols.each(&.release)
            raise ex
          end
        end

        # Bounded max-heap (root = worst of top `k`) in O(N log K) with typed fast paths
        # for single non-null primitive sort keys (2-instruction fast reject per row).
        private def select_top_k_indices(key_cols : Array(Columnar::ColumnArray), rc : Int32, k : Int32) : Array(UInt32)
          if @exprs.size == 1
            col = key_cols[0]
            if col.null_count == 0
              asc = @exprs[0].asc?
              case col
              when Columnar::Int64Array   then return top_k_prim(col.values_ptr, rc, k, asc)
              when Columnar::UInt64Array  then return top_k_prim(col.values_ptr, rc, k, asc)
              when Columnar::Int32Array   then return top_k_prim(col.values_ptr, rc, k, asc)
              when Columnar::UInt32Array  then return top_k_prim(col.values_ptr, rc, k, asc)
              end
            end
          end

          heap = Array(UInt32).new(k) { |i| i.to_u32 }
          # Build max-heap (worst element at index 0: compare_rows(parent, child) >= 0)
          ((k // 2) - 1).downto(0) { |i| sift_down_generic(heap, k, i, key_cols) }

          i = k
          while i < rc
            if compare_rows(key_cols, i, heap[0].to_i32) < 0
              heap[0] = i.to_u32
              sift_down_generic(heap, k, 0, key_cols)
            end
            i += 1
          end
          heap
        end

        private def top_k_prim(ptr : Pointer(T), rc : Int32, k : Int32, asc : Bool) : Array(UInt32) forall T
          heap_idx = Array(UInt32).new(k) { |i| i.to_u32 }
          heap_val = Array(T).new(k) { |i| ptr[i] }
          h_idx = heap_idx.to_unsafe
          h_val = heap_val.to_unsafe

          if asc
            # Want k SMALLEST -> max-heap (root = LARGEST among top k)
            ((k // 2) - 1).downto(0) { |i| sift_down_max(h_val, h_idx, k, i) }
            worst = h_val[0]
            i = k
            while i < rc
              v = ptr[i]
              if v < worst
                h_val[0] = v
                h_idx[0] = i.to_u32
                sift_down_max(h_val, h_idx, k, 0)
                worst = h_val[0]
              end
              i += 1
            end
          else
            # Want k LARGEST -> min-heap (root = SMALLEST among top k)
            ((k // 2) - 1).downto(0) { |i| sift_down_min(h_val, h_idx, k, i) }
            worst = h_val[0]
            i = k
            while i < rc
              v = ptr[i]
              if v > worst
                h_val[0] = v
                h_idx[0] = i.to_u32
                sift_down_min(h_val, h_idx, k, 0)
                worst = h_val[0]
              end
              i += 1
            end
          end
          heap_idx
        end

        @[AlwaysInline]
        private def sift_down_max(vals : Pointer(T), idxs : Pointer(UInt32), size : Int32, start : Int32) : Nil forall T
          pos = start
          v = vals[pos]
          id = idxs[pos]
          loop do
            left = (pos << 1) + 1
            break if left >= size
            best = left
            right = left + 1
            if right < size && vals[right] > vals[left]
              best = right
            end
            break unless vals[best] > v
            vals[pos] = vals[best]
            idxs[pos] = idxs[best]
            pos = best
          end
          vals[pos] = v
          idxs[pos] = id
        end

        @[AlwaysInline]
        private def sift_down_min(vals : Pointer(T), idxs : Pointer(UInt32), size : Int32, start : Int32) : Nil forall T
          pos = start
          v = vals[pos]
          id = idxs[pos]
          loop do
            left = (pos << 1) + 1
            break if left >= size
            best = left
            right = left + 1
            if right < size && vals[right] < vals[left]
              best = right
            end
            break unless vals[best] < v
            vals[pos] = vals[best]
            idxs[pos] = idxs[best]
            pos = best
          end
          vals[pos] = v
          idxs[pos] = id
        end

        private def sift_down_generic(heap : Array(UInt32), size : Int32, start : Int32, key_cols : Array(Columnar::ColumnArray)) : Nil
          pos = start
          item = heap[pos]
          loop do
            left = (pos << 1) + 1
            break if left >= size
            worst = left
            right = left + 1
            if right < size && compare_rows(key_cols, heap[right].to_i32, heap[left].to_i32) > 0
              worst = right
            end
            break unless compare_rows(key_cols, heap[worst].to_i32, item.to_i32) > 0
            heap[pos] = heap[worst]
            pos = worst
          end
          heap[pos] = item
        end

        private def sort_all : Nil
          chunks = [] of Columnar::RecordBatch
          begin
            @input.each_batch do |b|
              @cancellation.check!
              if b.empty?
                b.release
              else
                chunks << b
              end
            end

            unless chunks.empty?
              @cancellation.check!
              dense = Columnar::Kernels.concat_batches(chunks, @input.schema, @pool)
              begin
                key_cols = evaluate_keys(dense)
                begin
                  indices = Array(UInt32).new(dense.row_count) { |i| i.to_u32 }
                  indices.sort! do |a, b|
                    compare_rows(key_cols, a.to_i32, b.to_i32)
                  end

                  sel = Columnar::SelectionVector.from_indices(indices, pool: @pool)
                  begin
                    sorted_cols = dense.columns.map { |c| Columnar::Kernels.take(c, sel, @pool) }
                    @ready << Columnar::RecordBatch.new(dense.schema, sorted_cols, dense.row_count, nil)
                  ensure
                    sel.release
                  end
                ensure
                  key_cols.each(&.release)
                end
              ensure
                dense.release
              end
            end
          ensure
            chunks.each(&.release)
          end

          @finished = true
          @ready << Watermark::MAX
          @ready << EndOfStream.new
        end

        private def compare_rows(key_cols : Array(Columnar::ColumnArray), a : Int32, b : Int32) : Int32
          @exprs.each_with_index do |se, k|
            col = key_cols[k]
            an = col.null?(a)
            bn = col.null?(b)
            if an || bn
              next if an && bn
              return an ? (se.nulls_first? ? -1 : 1) : (se.nulls_first? ? 1 : -1)
            end

            cmp = compare_non_null(col, a, b)
            next if cmp == 0
            return se.asc? ? cmp : -cmp
          end
          a <=> b
        end

        @[AlwaysInline]
        private def compare_non_null(col : Columnar::ColumnArray, a : Int32, b : Int32) : Int32
          case col
          when Columnar::Int64Array   then col.raw_value(a) <=> col.raw_value(b)
          when Columnar::Int32Array   then col.raw_value(a) <=> col.raw_value(b)
          when Columnar::Int16Array   then col.raw_value(a) <=> col.raw_value(b)
          when Columnar::Int8Array    then col.raw_value(a) <=> col.raw_value(b)
          when Columnar::UInt64Array  then col.raw_value(a) <=> col.raw_value(b)
          when Columnar::UInt32Array  then col.raw_value(a) <=> col.raw_value(b)
          when Columnar::UInt16Array  then col.raw_value(a) <=> col.raw_value(b)
          when Columnar::UInt8Array   then col.raw_value(a) <=> col.raw_value(b)
          when Columnar::Float64Array then compare_float(col.raw_value(a), col.raw_value(b))
          when Columnar::Float32Array then compare_float(col.raw_value(a), col.raw_value(b))
          when Columnar::BooleanArray then (col.raw_value(a) ? 1 : 0) <=> (col.raw_value(b) ? 1 : 0)
          when Columnar::Utf8ViewArray
            ba = col.raw_bytes(a)
            bb = col.raw_bytes(b)
            min_len = Math.min(ba.size, bb.size)
            if min_len > 0
              c = Columnar::AlignedLibC.memcmp(ba.to_unsafe.as(Void*), bb.to_unsafe.as(Void*), min_len.to_u64)
              return c if c != 0
            end
            ba.size <=> bb.size
          when Columnar::BinaryViewArray
            ba = col.raw_bytes(a)
            bb = col.raw_bytes(b)
            min_len = Math.min(ba.size, bb.size)
            if min_len > 0
              c = Columnar::AlignedLibC.memcmp(ba.to_unsafe.as(Void*), bb.to_unsafe.as(Void*), min_len.to_u64)
              return c if c != 0
            end
            ba.size <=> bb.size
          when Columnar::Decimal128Array
            col.raw_value(a) <=> col.raw_value(b)
          when Columnar::IntervalArray
            col[a].not_nil! <=> col[b].not_nil!
          when Columnar::DictionaryArray
            compare_non_null(col.values, col.key_at(a), col.key_at(b))
          when Columnar::NullColumnArray
            0
          else
            raise UnsupportedError.new("SortExec cannot compare #{col.class}")
          end
        end

        @[AlwaysInline]
        private def compare_float(a : Float64 | Float32, b : Float64 | Float32) : Int32
          if a.nan? || b.nan?
            return 0 if a.nan? && b.nan?
            return a.nan? ? 1 : -1
          end
          a < b ? -1 : (a > b ? 1 : 0)
        end
      end
    end

    # Allocates and emits an `EXPLAIN` result batch directly from `context.memory_pool`.
    class ExplainExec < ExecutionPlan
      getter schema : Columnar::Schema
      getter rows : Array({String, String})

      def initialize(@schema : Columnar::Schema, @rows : Array({String, String}))
      end

      def boundedness : Boundedness
        Boundedness::Bounded
      end

      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        ExplainStream.new(@schema, @rows, context.memory_pool)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "ExplainExec")
      end

      private class ExplainStream < RecordBatchStream
        getter schema : Columnar::Schema
        @rows : Array({String, String})
        @pool : Columnar::MemoryPool
        @state = 0

        def initialize(@schema, @rows, @pool)
        end

        def next_message : StreamMessage
          case @state
          when 0
            @state = 1
            types = Columnar::Utf8ViewArray.from_values(@rows.map(&.[0]), pool: @pool)
            plans = Columnar::Utf8ViewArray.from_values(@rows.map(&.[1]), pool: @pool)
            Columnar::RecordBatch.new(@schema, [types, plans] of Columnar::ColumnArray)
          when 1
            @state = 2
            Watermark::MAX
          else
            @state = 3
            EndOfStream.new
          end
        end

        def close : Nil
          @state = 3
        end
      end
    end
  end
end
