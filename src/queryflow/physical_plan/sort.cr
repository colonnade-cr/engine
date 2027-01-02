require "../expr/logical_plan"
require "../physical_expr/physical_expr"
require "./execution_plan"
require "./row_sorter"
require "queryflow-common"

module QueryFlow
  # Logical `ORDER BY` key expression with direction and null ordering.
  #
  # ```
  # expr = QueryFlow::SortExpr.new(QueryFlow::ColumnExpr.new("score"), asc: false, nulls_first: false)
  # expr.to_s # => "score DESC NULLS LAST"
  # ```
  struct SortExpr
    # Logical expression whose evaluated values determine sort order.
    getter expr : LogicalExpr

    # Returns `true` for ascending order (`ASC`), `false` for descending (`DESC`).
    getter? asc : Bool

    # Returns `true` if `NULL` values sort before non-null values (`NULLS FIRST`).
    getter? nulls_first : Bool

    # Creates a logical sort expression over `expr`.
    def initialize(@expr : LogicalExpr, @asc : Bool = true, @nulls_first : Bool = false)
    end

    # Formats this sort expression in SQL syntax (e.g. `col DESC NULLS LAST`).
    def to_s(io : IO) : Nil
      @expr.to_s(io)
      io << (@asc ? " ASC" : " DESC")
      io << (@nulls_first ? " NULLS FIRST" : " NULLS LAST")
    end
  end

  module Plan
    # Logical `ORDER BY` plan node sorting rows from `input` by `exprs`.
    #
    # ```
    # sort = QueryFlow::Plan::Sort.new(
    #   input_plan,
    #   [QueryFlow::SortExpr.new(QueryFlow::ColumnExpr.new("id"), asc: true)],
    # )
    # ```
    class Sort < LogicalPlan
      # Child logical plan producing the rows to sort.
      getter input : LogicalPlan

      # Non-empty list of logical sort key expressions.
      getter exprs : Array(SortExpr)

      # Creates a logical `Sort` plan node.
      #
      # Raises `ArgumentError` if `exprs` is empty.
      def initialize(@input : LogicalPlan, @exprs : Array(SortExpr))
        raise ArgumentError.new("Sort requires at least one sort expression") if @exprs.empty?
      end

      # Returns the output schema, matching `input.schema`.
      def schema : Arrow::Schema
        @input.schema
      end

      # Returns the stream boundedness inherited from `input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Returns the single-element child array containing `input`.
      def children : Array(LogicalPlan)
        [@input] of LogicalPlan
      end

      # Rebuilds this `Sort` node with a replacement child logical plan.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        Sort.new(children[0], @exprs)
      end

      # Writes a human-readable logical plan description to `io` at `indent`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "Sort: #{@exprs.map(&.to_s).join(", ")}")
        @input.describe(io, indent + 1)
      end
    end

    # Emits a single statically defined string-table (used by `EXPLAIN`).
    #
    # ```
    # explain = QueryFlow::Plan::ExplainPlan.new([
    #   {"logical_plan", "TableScan: users"},
    #   {"physical_plan", "MemoryTableExec: rows=10"},
    # ])
    # ```
    class ExplainPlan < LogicalPlan
      # Ordered `{plan_type, plan}` rows to emit.
      getter rows : Array({String, String})

      # Fixed two-column output schema (`plan_type`, `plan`).
      getter schema : Arrow::Schema

      # Creates an `ExplainPlan` with the given `{plan_type, plan}` description rows.
      def initialize(@rows : Array({String, String}))
        @schema = Arrow::Schema.new([
          Arrow::Field.new("plan_type", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("plan", Arrow::DataType.utf8_view, nullable: false),
        ])
      end

      # Always returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns an empty child array (leaf logical plan node).
      def children : Array(LogicalPlan)
        [] of LogicalPlan
      end

      # Returns `self`, as `ExplainPlan` has no child nodes.
      def with_new_children(children : Array(LogicalPlan)) : LogicalPlan
        self
      end

      # Writes a human-readable description of this plan node to `io`.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "ExplainPlan")
      end
    end
  end

  module Physical
    # Compiled physical sort key expression pairing a `PhysicalExpr` with sort
    # direction and null-ordering flags.
    #
    # ```
    # col = QueryFlow::PhysicalColumn.new("price", 2, Arrow::DataType.float64, true)
    # key = QueryFlow::Physical::PhysicalSortExpr.new(col, asc: false, nulls_first: false)
    # key.to_s # => "price@2 DESC"
    # ```
    struct PhysicalSortExpr
      # Compiled expression evaluated to produce the sort key column.
      getter expr : PhysicalExpr

      # Returns `true` for ascending order (`ASC`), `false` for descending (`DESC`).
      getter? asc : Bool

      # Returns `true` if `NULL` values sort before non-null values (`NULLS FIRST`).
      getter? nulls_first : Bool

      # Creates a compiled physical sort expression over `expr`.
      def initialize(@expr : PhysicalExpr, @asc : Bool = true, @nulls_first : Bool = false)
      end

      # Formats this physical sort expression with its direction (`ASC` or `DESC`).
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
    #
    # ```
    # key = QueryFlow::PhysicalColumn.new("score", 1, Arrow::DataType.float64, false)
    # sort_expr = QueryFlow::Physical::PhysicalSortExpr.new(key, asc: false)
    # top10 = QueryFlow::Physical::SortExec.new(input_plan, [sort_expr], fetch: 10_i64)
    # stream = top10.execute(0, QueryFlow::TaskContext.new)
    # ```
    class SortExec < ExecutionPlan
      # Upstream physical plan providing the bounded input stream to sort.
      getter input : ExecutionPlan

      # Ordered list of compiled sort key expressions.
      getter exprs : Array(PhysicalSortExpr)

      # Optional Top-K row limit pushed down from `LimitExec`.
      getter fetch : Int64?

      # Creates an in-memory sort (or streaming Top-K when `fetch` is non-nil)
      # physical operator over `input`.
      def initialize(@input : ExecutionPlan, @exprs : Array(PhysicalSortExpr), @fetch : Int64? = nil)
      end

      # Returns the output schema, matching `input.schema`.
      def schema : Arrow::Schema
        @input.schema
      end

      # Returns the stream boundedness inherited from `input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Requires a single input partition so rows can be globally sorted.
      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new] of Distribution
      end

      # Returns the guaranteed output sort ordering (`exprs`).
      def output_ordering : Array(PhysicalSortExpr)?
        @exprs
      end

      # Returns the domain of the same column of the input.
      def column_domain(index : Int32) : ColumnDomain?
        @input.column_domain(index)
      end

      # Estimates the output row count, clamped to `fetch` when Top-K is enabled.
      def estimated_row_count : Int64?
        in_est = @input.estimated_row_count
        if f = @fetch
          in_est ? Math.min(in_est, f) : f
        else
          in_est
        end
      end

      # Rebuilds this sort operator with a replacement child plan while
      # preserving `exprs` and `fetch`.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        SortExec.new(children[0], @exprs, @fetch)
      end

      # Returns the single-element child array containing `input`.
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Executes the sort (or Top-K selection) for `partition` using `context`.
      #
      # Raises `UnsupportedError` if `input` is unbounded.
      #
      # ```
      # stream = sort_exec.execute(0, context)
      # batches = stream.collect_batches
      # batches.each(&.release)
      # ```
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if @input.boundedness.unbounded?
          raise UnsupportedError.new("Cannot execute blocking SortExec on an unbounded stream")
        end
        SortStream.new(@input.execute(partition, context), @exprs, @fetch, context.memory_pool, context.cancellation)
      end

      # Writes a human-readable plan description to `io` at the given `indent` depth.
      def describe(io : IO, indent : Int32 = 0) : Nil
        suffix = @fetch ? " fetch=#{@fetch}" : ""
        write_line(io, indent, "SortExec: #{@exprs.map(&.to_s).join(", ")}#{suffix}")
        @input.describe(io, indent + 1)
      end

      # Stream that consumes all input batches, performs full sorting or streaming
      # Top-K selection, and emits the ordered `RecordBatch` followed by `Watermark::MAX` and `EndOfStream`.
      private class SortStream < RecordBatchStream
        @input : RecordBatchStream
        @exprs : Array(PhysicalSortExpr)
        @fetch : Int64?
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @ready = Deque(StreamMessage).new
        @finished = false
        @closed = false

        # Creates a `SortStream` sorting `input` by `exprs` with optional `fetch` Top-K limit.
        def initialize(@input, @exprs, @fetch, @pool, @cancellation = CancellationToken.new)
        end

        # Returns the output Arrow schema inherited from `@input`.
        def schema : Arrow::Schema
          @input.schema
        end

        # Triggers sorting (or Top-K selection) on first pull and drains queued messages thereafter.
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

        # Closes the stream, releasing any buffered `RecordBatch` instances and closing `@input`.
        def close : Nil
          return if @closed
          @closed = true
          until @ready.empty?
            msg = @ready.shift
            msg.release if msg.is_a?(Arrow::RecordBatch)
          end
          @input.close
        end

        # Streams batches from `@input`, retaining only the top `fetch_limit` candidates
        # per batch and merging periodically to keep memory bounded to `O(K)`.
        private def sort_top_k(fetch_limit : Int64) : Nil
          if fetch_limit <= 0_i64
            @input.close
            @finished = true
            @ready << Watermark::MAX
            @ready << EndOfStream.new
            return
          end

          k = Math.min(fetch_limit, Int32::MAX.to_i64).to_i32
          candidates = [] of Arrow::RecordBatch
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
        private def reduce_batch_top_k(batch : Arrow::RecordBatch, k : Int32) : Arrow::RecordBatch
          rc = batch.row_count
          if rc <= k
            return batch.filtered? ? Arrow::Kernels.compact(batch, @pool) : batch.retain
          end

          key_cols = evaluate_keys(batch)
          begin
            top_logical = select_top_k_indices(key_cols, rc, k)
            sel = if bsel = batch.selection
                    phys = Array(UInt32).new(top_logical.size) { |i| bsel[top_logical[i].to_i32] }
                    Arrow::SelectionVector.from_indices(phys, pool: @pool)
                  else
                    Arrow::SelectionVector.from_indices(top_logical, pool: @pool)
                  end
            begin
              cols = batch.columns.map { |c| Arrow::Kernels.take(c, sel, @pool) }
              Arrow::RecordBatch.new(batch.schema, cols, top_logical.size, nil)
            ensure
              sel.release
            end
          ensure
            key_cols.each(&.release)
          end
        end

        # Concatenates `candidates`, sorts them, and returns a single batch of at most `k` rows.
        private def merge_top_k_candidates(candidates : Array(Arrow::RecordBatch), k : Int32) : Arrow::RecordBatch
          dense = if candidates.size == 1
                    candidates[0].retain
                  else
                    Arrow::Kernels.concat_batches(candidates, @input.schema, @pool)
                  end
          begin
            rc = dense.row_count
            key_cols = evaluate_keys(dense)
            begin
              sel = sorted_rows(key_cols, rc, Math.min(rc, k))
              begin
                sorted_cols = dense.columns.map { |c| Arrow::Kernels.take(c, sel, @pool) }
                Arrow::RecordBatch.new(dense.schema, sorted_cols, sel.length, nil)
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

        # Evaluates all `@exprs` against `batch`, materializing any constant columns.
        private def evaluate_keys(batch : Arrow::RecordBatch) : Array(Arrow::ColumnArray)
          key_cols = Array(Arrow::ColumnArray).new(@exprs.size)
          begin
            @exprs.each do |se|
              raw = se.expr.evaluate(batch, @pool)
              if raw.is_a?(Arrow::ConstantArray)
                begin
                  key_cols << QueryFlow.materialize_if_constant(raw, @pool)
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
        # for 1-key and 2-key non-null primitive sort keys (1-compare fast reject per row).
        private def select_top_k_indices(key_cols : Array(Arrow::ColumnArray), rc : Int32, k : Int32) : Array(UInt32)
          if @exprs.size == 1
            col = key_cols[0]
            if col.null_count == 0
              asc = @exprs[0].asc?
              case col
              when Arrow::Int64Array   then return top_k_prim(col.values_ptr, rc, k, asc)
              when Arrow::UInt64Array  then return top_k_prim(col.values_ptr, rc, k, asc)
              when Arrow::Int32Array   then return top_k_prim(col.values_ptr, rc, k, asc)
              when Arrow::UInt32Array  then return top_k_prim(col.values_ptr, rc, k, asc)
              when Arrow::Float64Array then return top_k_float64(col.values_ptr, rc, k, asc)
              when Arrow::Float32Array then return top_k_float32(col.values_ptr, rc, k, asc)
              end
            end
          elsif @exprs.size == 2
            c0 = key_cols[0]
            c1 = key_cols[1]
            if c0.null_count == 0 && c1.null_count == 0
              if fast = try_top_k_pair(c0, c1, rc, k, @exprs[0].asc?, @exprs[1].asc?)
                return fast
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

        # Typed primitive Top-K heap selector for non-null integer columns.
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

        # Typed Top-K heap selector for non-null `Float64` columns using order-preserving sortable keys.
        private def top_k_float64(ptr : Pointer(Float64), rc : Int32, k : Int32, asc : Bool) : Array(UInt32)
          heap_idx = Array(UInt32).new(k) { |i| i.to_u32 }
          heap_key = Array(UInt64).new(k) { |i| float64_to_sortable_u64(ptr[i], asc) }
          h_idx = heap_idx.to_unsafe
          h_key = heap_key.to_unsafe

          # Sortable key is ALWAYS ascending (smaller = better), so max-heap holds worst at root
          ((k // 2) - 1).downto(0) { |i| sift_down_max(h_key, h_idx, k, i) }
          worst_k = h_key[0]
          worst_f = ptr[h_idx[0]]
          i = k
          if asc
            while i < rc
              v = ptr[i]
              if v > worst_f
                i += 1
                next
              end
              kv = float64_to_sortable_u64(v, true)
              if kv < worst_k
                h_key[0] = kv
                h_idx[0] = i.to_u32
                sift_down_max(h_key, h_idx, k, 0)
                worst_k = h_key[0]
                worst_f = ptr[h_idx[0]]
              end
              i += 1
            end
          else
            while i < rc
              v = ptr[i]
              if v < worst_f
                i += 1
                next
              end
              kv = float64_to_sortable_u64(v, false)
              if kv < worst_k
                h_key[0] = kv
                h_idx[0] = i.to_u32
                sift_down_max(h_key, h_idx, k, 0)
                worst_k = h_key[0]
                worst_f = ptr[h_idx[0]]
              end
              i += 1
            end
          end
          heap_idx
        end

        # Typed Top-K heap selector for non-null `Float32` columns using order-preserving sortable keys.
        private def top_k_float32(ptr : Pointer(Float32), rc : Int32, k : Int32, asc : Bool) : Array(UInt32)
          heap_idx = Array(UInt32).new(k) { |i| i.to_u32 }
          heap_key = Array(UInt32).new(k) { |i| float32_to_sortable_u32(ptr[i], asc) }
          h_idx = heap_idx.to_unsafe
          h_key = heap_key.to_unsafe

          ((k // 2) - 1).downto(0) { |i| sift_down_max(h_key, h_idx, k, i) }
          worst_k = h_key[0]
          worst_f = ptr[h_idx[0]]
          i = k
          if asc
            while i < rc
              v = ptr[i]
              if v > worst_f
                i += 1
                next
              end
              kv = float32_to_sortable_u32(v, true)
              if kv < worst_k
                h_key[0] = kv
                h_idx[0] = i.to_u32
                sift_down_max(h_key, h_idx, k, 0)
                worst_k = h_key[0]
                worst_f = ptr[h_idx[0]]
              end
              i += 1
            end
          else
            while i < rc
              v = ptr[i]
              if v < worst_f
                i += 1
                next
              end
              kv = float32_to_sortable_u32(v, false)
              if kv < worst_k
                h_key[0] = kv
                h_idx[0] = i.to_u32
                sift_down_max(h_key, h_idx, k, 0)
                worst_k = h_key[0]
                worst_f = ptr[h_idx[0]]
              end
              i += 1
            end
          end
          heap_idx
        end

        # Dispatches to a specialized 2-key primitive Top-K heap selector when `c0` and `c1`
        # are a supported `Int64`/`Float64` combination, or returns `nil` to fall back.
        private def try_top_k_pair(
          c0 : Arrow::ColumnArray,
          c1 : Arrow::ColumnArray,
          rc : Int32,
          k : Int32,
          asc0 : Bool,
          asc1 : Bool,
        ) : Array(UInt32)?
          case c0
          when Arrow::Float64Array
            case c1
            when Arrow::Int64Array
              top_k_pair_f64_i64(c0.values_ptr, c1.values_ptr, rc, k, asc0, asc1)
            when Arrow::Float64Array
              top_k_pair_f64_f64(c0.values_ptr, c1.values_ptr, rc, k, asc0, asc1)
            else
              nil
            end
          when Arrow::Int64Array
            case c1
            when Arrow::Int64Array
              top_k_pair_i64_i64(c0.values_ptr, c1.values_ptr, rc, k, asc0, asc1)
            when Arrow::Float64Array
              top_k_pair_i64_f64(c0.values_ptr, c1.values_ptr, rc, k, asc0, asc1)
            else
              nil
            end
          else
            nil
          end
        end

        # Maps a signed `Int64` to an unsigned `UInt64` preserving ascending or descending sort order.
        @[AlwaysInline]
        private def int64_to_sortable_u64(v : Int64, asc : Bool) : UInt64
          u = v.to_u64! ^ 0x8000_0000_0000_0000_u64
          asc ? u : ~u
        end

        # Specialized 2-key Top-K heap selector for `(Float64, Int64)` non-null sort keys.
        private def top_k_pair_f64_i64(
          p0 : Pointer(Float64),
          p1 : Pointer(Int64),
          rc : Int32,
          k : Int32,
          asc0 : Bool,
          asc1 : Bool,
        ) : Array(UInt32)
          heap_idx = Array(UInt32).new(k) { |i| i.to_u32 }
          heap_k0 = Array(UInt64).new(k) { |i| float64_to_sortable_u64(p0[i], asc0) }
          heap_k1 = Array(UInt64).new(k) { |i| int64_to_sortable_u64(p1[i], asc1) }
          h_idx = heap_idx.to_unsafe
          hk0 = heap_k0.to_unsafe
          hk1 = heap_k1.to_unsafe

          ((k // 2) - 1).downto(0) { |i| sift_down_pair_max(hk0, hk1, h_idx, k, i) }
          worst_k0 = hk0[0]
          worst_k1 = hk1[0]
          worst_f = p0[h_idx[0]]
          i = k
          if asc0
            while i < rc
              v0 = p0[i]
              if v0 > worst_f
                i += 1
                next
              end
              k0 = float64_to_sortable_u64(v0, true)
              if k0 <= worst_k0
                k1 = int64_to_sortable_u64(p1[i], asc1)
                if k0 < worst_k0 || k1 < worst_k1
                  hk0[0] = k0
                  hk1[0] = k1
                  h_idx[0] = i.to_u32
                  sift_down_pair_max(hk0, hk1, h_idx, k, 0)
                  worst_k0 = hk0[0]
                  worst_k1 = hk1[0]
                  worst_f = p0[h_idx[0]]
                end
              end
              i += 1
            end
          else
            while i < rc
              v0 = p0[i]
              if v0 < worst_f
                i += 1
                next
              end
              k0 = float64_to_sortable_u64(v0, false)
              if k0 <= worst_k0
                k1 = int64_to_sortable_u64(p1[i], asc1)
                if k0 < worst_k0 || k1 < worst_k1
                  hk0[0] = k0
                  hk1[0] = k1
                  h_idx[0] = i.to_u32
                  sift_down_pair_max(hk0, hk1, h_idx, k, 0)
                  worst_k0 = hk0[0]
                  worst_k1 = hk1[0]
                  worst_f = p0[h_idx[0]]
                end
              end
              i += 1
            end
          end
          heap_idx
        end

        # Specialized 2-key Top-K heap selector for `(Float64, Float64)` non-null sort keys.
        private def top_k_pair_f64_f64(
          p0 : Pointer(Float64),
          p1 : Pointer(Float64),
          rc : Int32,
          k : Int32,
          asc0 : Bool,
          asc1 : Bool,
        ) : Array(UInt32)
          heap_idx = Array(UInt32).new(k) { |i| i.to_u32 }
          heap_k0 = Array(UInt64).new(k) { |i| float64_to_sortable_u64(p0[i], asc0) }
          heap_k1 = Array(UInt64).new(k) { |i| float64_to_sortable_u64(p1[i], asc1) }
          h_idx = heap_idx.to_unsafe
          hk0 = heap_k0.to_unsafe
          hk1 = heap_k1.to_unsafe

          ((k // 2) - 1).downto(0) { |i| sift_down_pair_max(hk0, hk1, h_idx, k, i) }
          worst_k0 = hk0[0]
          worst_k1 = hk1[0]
          worst_f = p0[h_idx[0]]
          i = k
          while i < rc
            v0 = p0[i]
            if asc0 ? (v0 > worst_f) : (v0 < worst_f)
              i += 1
              next
            end
            k0 = float64_to_sortable_u64(v0, asc0)
            if k0 <= worst_k0
              k1 = float64_to_sortable_u64(p1[i], asc1)
              if k0 < worst_k0 || k1 < worst_k1
                hk0[0] = k0
                hk1[0] = k1
                h_idx[0] = i.to_u32
                sift_down_pair_max(hk0, hk1, h_idx, k, 0)
                worst_k0 = hk0[0]
                worst_k1 = hk1[0]
                worst_f = p0[h_idx[0]]
              end
            end
            i += 1
          end
          heap_idx
        end

        # Specialized 2-key Top-K heap selector for `(Int64, Int64)` non-null sort keys.
        private def top_k_pair_i64_i64(
          p0 : Pointer(Int64),
          p1 : Pointer(Int64),
          rc : Int32,
          k : Int32,
          asc0 : Bool,
          asc1 : Bool,
        ) : Array(UInt32)
          heap_idx = Array(UInt32).new(k) { |i| i.to_u32 }
          heap_k0 = Array(UInt64).new(k) { |i| int64_to_sortable_u64(p0[i], asc0) }
          heap_k1 = Array(UInt64).new(k) { |i| int64_to_sortable_u64(p1[i], asc1) }
          h_idx = heap_idx.to_unsafe
          hk0 = heap_k0.to_unsafe
          hk1 = heap_k1.to_unsafe

          ((k // 2) - 1).downto(0) { |i| sift_down_pair_max(hk0, hk1, h_idx, k, i) }
          worst_k0 = hk0[0]
          worst_k1 = hk1[0]
          worst_i0 = p0[h_idx[0]]
          i = k
          while i < rc
            v0 = p0[i]
            if asc0 ? (v0 > worst_i0) : (v0 < worst_i0)
              i += 1
              next
            end
            k0 = int64_to_sortable_u64(v0, asc0)
            if k0 <= worst_k0
              k1 = int64_to_sortable_u64(p1[i], asc1)
              if k0 < worst_k0 || k1 < worst_k1
                hk0[0] = k0
                hk1[0] = k1
                h_idx[0] = i.to_u32
                sift_down_pair_max(hk0, hk1, h_idx, k, 0)
                worst_k0 = hk0[0]
                worst_k1 = hk1[0]
                worst_i0 = p0[h_idx[0]]
              end
            end
            i += 1
          end
          heap_idx
        end

        # Specialized 2-key Top-K heap selector for `(Int64, Float64)` non-null sort keys.
        private def top_k_pair_i64_f64(
          p0 : Pointer(Int64),
          p1 : Pointer(Float64),
          rc : Int32,
          k : Int32,
          asc0 : Bool,
          asc1 : Bool,
        ) : Array(UInt32)
          heap_idx = Array(UInt32).new(k) { |i| i.to_u32 }
          heap_k0 = Array(UInt64).new(k) { |i| int64_to_sortable_u64(p0[i], asc0) }
          heap_k1 = Array(UInt64).new(k) { |i| float64_to_sortable_u64(p1[i], asc1) }
          h_idx = heap_idx.to_unsafe
          hk0 = heap_k0.to_unsafe
          hk1 = heap_k1.to_unsafe

          ((k // 2) - 1).downto(0) { |i| sift_down_pair_max(hk0, hk1, h_idx, k, i) }
          worst_k0 = hk0[0]
          worst_k1 = hk1[0]
          worst_i0 = p0[h_idx[0]]
          i = k
          while i < rc
            v0 = p0[i]
            if asc0 ? (v0 > worst_i0) : (v0 < worst_i0)
              i += 1
              next
            end
            k0 = int64_to_sortable_u64(v0, asc0)
            if k0 <= worst_k0
              k1 = float64_to_sortable_u64(p1[i], asc1)
              if k0 < worst_k0 || k1 < worst_k1
                hk0[0] = k0
                hk1[0] = k1
                h_idx[0] = i.to_u32
                sift_down_pair_max(hk0, hk1, h_idx, k, 0)
                worst_k0 = hk0[0]
                worst_k1 = hk1[0]
                worst_i0 = p0[h_idx[0]]
              end
            end
            i += 1
          end
          heap_idx
        end

        # Restores the max-heap invariant on a 2-key `(k0s, k1s)` heap starting at `start`.
        @[AlwaysInline]
        private def sift_down_pair_max(
          k0s : Pointer(UInt64),
          k1s : Pointer(UInt64),
          idxs : Pointer(UInt32),
          size : Int32,
          start : Int32,
        ) : Nil
          pos = start
          v0 = k0s[pos]
          v1 = k1s[pos]
          id = idxs[pos]
          loop do
            left = (pos << 1) + 1
            break if left >= size
            best = left
            right = left + 1
            if right < size
              r0 = k0s[right]
              l0 = k0s[left]
              if r0 > l0 || (r0 == l0 && k1s[right] > k1s[left])
                best = right
              end
            end
            b0 = k0s[best]
            break unless b0 > v0 || (b0 == v0 && k1s[best] > v1)
            k0s[pos] = b0
            k1s[pos] = k1s[best]
            idxs[pos] = idxs[best]
            pos = best
          end
          k0s[pos] = v0
          k1s[pos] = v1
          idxs[pos] = id
        end

        # Restores the max-heap invariant on `(vals, idxs)` starting at `start`.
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

        # Restores the min-heap invariant on `(vals, idxs)` starting at `start`.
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

        # Restores the max-heap invariant on `heap` using generic multi-column row comparison.
        private def sift_down_generic(heap : Array(UInt32), size : Int32, start : Int32, key_cols : Array(Arrow::ColumnArray)) : Nil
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

        # Materializes all input batches, sorts every row by `@exprs`, and queues the sorted batch.
        private def sort_all : Nil
          chunks = [] of Arrow::RecordBatch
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
              dense = Arrow::Kernels.concat_batches(chunks, @input.schema, @pool)
              begin
                key_cols = evaluate_keys(dense)
                begin
                  rc = dense.row_count
                  sel = sorted_rows(key_cols, rc)
                  begin
                    sorted_cols = dense.columns.map { |c| Arrow::Kernels.take(c, sel, @pool) }
                    @ready << Arrow::RecordBatch.new(dense.schema, sorted_cols, rc, nil)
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

        # Minimum row count required to engage the off-GC single-key LSD radix sort fast path.
        RADIX_SORT_THRESHOLD = 256

        # Off-GC 8-bit LSD Radix Sort for single numeric/timestamp/float sort keys
        # (`Int32`, `UInt32`, `Int64`, `UInt64`, `Timestamp`, `Duration`, `Date32`,
        # `Float32`, `Float64`). Uses `AlignedBuffer` scratch from `@pool` with
        # single-pass fused histograms, O(1) pass-skipping when all keys share a
        # byte, order-preserving IEEE-754 float bit-flipping (`-0.0 == +0.0`,
        # all `NaN`s equal and ordered > `+Inf` in ASC), and exact `ASC`/`DESC` +
        # `NULLS FIRST`/`NULLS LAST` + stable row-index tie-breaking parity.
        private def try_radix_sort_single_key(
          col : Arrow::ColumnArray,
          rc : Int32,
          se : PhysicalSortExpr,
        ) : Arrow::SelectionVector?
          asc = se.asc?
          nulls_first = se.nulls_first?
          case col
          when Arrow::Int32Array
            radix_sort_32(col, rc, asc, nulls_first) { |v| u = v.to_u32! ^ 0x8000_0000_u32; asc ? u : ~u }
          when Arrow::UInt32Array
            radix_sort_32(col, rc, asc, nulls_first) { |v| asc ? v : ~v }
          when Arrow::Float32Array
            radix_sort_32(col, rc, asc, nulls_first) { |v| float32_to_sortable_u32(v, asc) }
          when Arrow::Int64Array
            radix_sort_64(col, rc, asc, nulls_first) { |v| u = v.to_u64! ^ 0x8000_0000_0000_0000_u64; asc ? u : ~u }
          when Arrow::UInt64Array
            radix_sort_64(col, rc, asc, nulls_first) { |v| asc ? v : ~v }
          when Arrow::Float64Array
            radix_sort_64(col, rc, asc, nulls_first) { |v| float64_to_sortable_u64(v, asc) }
          else
            nil
          end
        end

        # Maps an IEEE-754 `Float32` to a `UInt32` preserving total sort order (with `-0.0 == +0.0` and `NaN` last in ASC).
        @[AlwaysInline]
        private def float32_to_sortable_u32(v : Float32, asc : Bool) : UInt32
          u = if v.nan?
                0xFFFF_FFFF_u32
              elsif v == 0.0_f32
                0x8000_0000_u32
              else
                bits = v.unsafe_as(UInt32)
                mask = (bits >> 31) == 1_u32 ? 0xFFFF_FFFF_u32 : 0x8000_0000_u32
                bits ^ mask
              end
          asc ? u : ~u
        end

        # Maps an IEEE-754 `Float64` to a `UInt64` preserving total sort order (with `-0.0 == +0.0` and `NaN` last in ASC).
        @[AlwaysInline]
        private def float64_to_sortable_u64(v : Float64, asc : Bool) : UInt64
          u = if v.nan?
                0xFFFF_FFFF_FFFF_FFFF_u64
              elsif v == 0.0_f64
                0x8000_0000_0000_0000_u64
              else
                bits = v.unsafe_as(UInt64)
                mask = (bits >> 63) == 1_u64 ? 0xFFFF_FFFF_FFFF_FFFF_u64 : 0x8000_0000_0000_0000_u64
                bits ^ mask
              end
          asc ? u : ~u
        end

        # Performs an off-GC 4-pass 8-bit LSD radix sort over a 32-bit primitive column,
        # returning a `SelectionVector` of sorted row indices.
        private def radix_sort_32(
          col : Arrow::PrimitiveArray(T),
          rc : Int32,
          asc : Bool,
          nulls_first : Bool,
          &to_key : T -> UInt32
        ) : Arrow::SelectionVector forall T
          vptr = col.values_ptr
          null_cnt = col.null_count
          non_null_n = rc - null_cnt

          if null_cnt == rc
            all_null_buf = Arrow::AlignedBuffer.allocate(rc.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
            op = all_null_buf.as_ptr(UInt32)
            i = 0
            while i < rc
              op[i] = i.to_u32
              i += 1
            end
            return Arrow::SelectionVector.new(all_null_buf, rc)
          end

          hist = StaticArray(UInt32, 1024).new(0_u32)
          hptr = hist.to_unsafe

          out_buf : Arrow::AlignedBuffer? = nil
          keys_a : Arrow::AlignedBuffer? = nil
          keys_b : Arrow::AlignedBuffer? = nil
          idx_a : Arrow::AlignedBuffer? = nil
          idx_b : Arrow::AlignedBuffer? = nil
          final_buf : Arrow::AlignedBuffer? = nil

          begin
            if null_cnt > 0
              ob = Arrow::AlignedBuffer.allocate(rc.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
              out_buf = ob
              ka = Arrow::AlignedBuffer.allocate(non_null_n.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
              keys_a = ka
              kb = Arrow::AlignedBuffer.allocate(non_null_n.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
              keys_b = kb
              ia = Arrow::AlignedBuffer.allocate(non_null_n.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
              idx_a = ia
              ib = Arrow::AlignedBuffer.allocate(non_null_n.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
              idx_b = ib

              op = ob.as_ptr(UInt32)
              kap = ka.as_ptr(UInt32)
              iap = ia.as_ptr(UInt32)
              valid = col.validity.not_nil!
              null_pos = nulls_first ? 0 : non_null_n
              nn_pos = 0
              r = 0
              while r < rc
                if valid.valid?(r)
                  k = yield vptr[r]
                  kap[nn_pos] = k
                  iap[nn_pos] = r.to_u32
                  hptr[(k & 0xFF_u32).to_i32] += 1_u32
                  hptr[256 + ((k >> 8) & 0xFF_u32).to_i32] += 1_u32
                  hptr[512 + ((k >> 16) & 0xFF_u32).to_i32] += 1_u32
                  hptr[768 + ((k >> 24) & 0xFF_u32).to_i32] += 1_u32
                  nn_pos += 1
                else
                  op[null_pos] = r.to_u32
                  null_pos += 1
                end
                r += 1
              end

              sorted_idx_ptr = run_lsd_passes_32(ka, kb, ia, ib, non_null_n, hptr)
              dest_off = nulls_first ? null_cnt : 0
              Arrow::AlignedLibC.memcpy(
                (op + dest_off).as(Void*),
                sorted_idx_ptr.as(Void*),
                (non_null_n.to_i64 * sizeof(UInt32)).to_u64
              )
              final_buf = ob
              out_buf = nil
              return Arrow::SelectionVector.new(final_buf.not_nil!, rc)
            else
              ka = Arrow::AlignedBuffer.allocate(rc.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
              keys_a = ka
              kb = Arrow::AlignedBuffer.allocate(rc.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
              keys_b = kb
              ia = Arrow::AlignedBuffer.allocate(rc.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
              idx_a = ia
              ib = Arrow::AlignedBuffer.allocate(rc.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
              idx_b = ib

              kap = ka.as_ptr(UInt32)
              iap = ia.as_ptr(UInt32)
              r = 0
              while r < rc
                k = yield vptr[r]
                kap[r] = k
                iap[r] = r.to_u32
                hptr[(k & 0xFF_u32).to_i32] += 1_u32
                hptr[256 + ((k >> 8) & 0xFF_u32).to_i32] += 1_u32
                hptr[512 + ((k >> 16) & 0xFF_u32).to_i32] += 1_u32
                hptr[768 + ((k >> 24) & 0xFF_u32).to_i32] += 1_u32
                r += 1
              end

              sorted_idx_ptr = run_lsd_passes_32(ka, kb, ia, ib, rc, hptr)
              if sorted_idx_ptr == ia.as_ptr(UInt32)
                final_buf = ia
                idx_a = nil
              else
                final_buf = ib
                idx_b = nil
              end
              return Arrow::SelectionVector.new(final_buf.not_nil!, rc)
            end
          rescue ex
            final_buf.try(&.release)
            raise ex
          ensure
            out_buf.try(&.release)
            keys_a.try(&.release)
            keys_b.try(&.release)
            idx_a.try(&.release)
            idx_b.try(&.release)
          end
        end

        # Executes the non-uniform 8-bit LSD radix passes on 32-bit keys and returns the final sorted index pointer.
        private def run_lsd_passes_32(
          ka : Arrow::AlignedBuffer,
          kb : Arrow::AlignedBuffer,
          ia : Arrow::AlignedBuffer,
          ib : Arrow::AlignedBuffer,
          n : Int32,
          hptr : Pointer(UInt32),
        ) : Pointer(UInt32)
          src_k = ka.as_ptr(UInt32)
          dst_k = kb.as_ptr(UInt32)
          src_i = ia.as_ptr(UInt32)
          dst_i = ib.as_ptr(UInt32)
          n_u32 = n.to_u32
          first_k = src_k[0]

          # Identify active (non-uniform) passes so the last active pass skips writing dst_k
          last_active = -1
          p = 0
          while p < 4
            b0 = ((first_k >> (p * 8)) & 0xFF_u32).to_i32
            last_active = p unless hptr[p * 256 + b0] == n_u32
            p += 1
          end
          return src_i if last_active < 0

          p = 0
          while p <= last_active
            shift = p * 8
            counts = hptr + (p * 256)
            b0 = ((first_k >> shift) & 0xFF_u32).to_i32
            if counts[b0] == n_u32
              p += 1
              next
            end

            sum = 0_u32
            c = 0
            while c < 256
              cnt = counts[c]
              counts[c] = sum
              sum += cnt
              c += 1
            end

            if p == last_active
              i = 0
              while i < n
                b = ((src_k[i] >> shift) & 0xFF_u32).to_i32
                pos = counts[b]
                counts[b] = pos + 1_u32
                dst_i[pos] = src_i[i]
                i += 1
              end
            else
              i = 0
              while i < n
                k = src_k[i]
                b = ((k >> shift) & 0xFF_u32).to_i32
                pos = counts[b]
                counts[b] = pos + 1_u32
                dst_k[pos] = k
                dst_i[pos] = src_i[i]
                i += 1
              end
            end

            src_k, dst_k = dst_k, src_k
            src_i, dst_i = dst_i, src_i
            p += 1
          end

          src_i
        end

        # Performs an off-GC 8-pass 8-bit LSD radix sort over a 64-bit primitive column,
        # returning a `SelectionVector` of sorted row indices.
        private def radix_sort_64(
          col : Arrow::PrimitiveArray(T),
          rc : Int32,
          asc : Bool,
          nulls_first : Bool,
          &to_key : T -> UInt64
        ) : Arrow::SelectionVector forall T
          vptr = col.values_ptr
          null_cnt = col.null_count
          non_null_n = rc - null_cnt

          if null_cnt == rc
            all_null_buf = Arrow::AlignedBuffer.allocate(rc.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
            op = all_null_buf.as_ptr(UInt32)
            i = 0
            while i < rc
              op[i] = i.to_u32
              i += 1
            end
            return Arrow::SelectionVector.new(all_null_buf, rc)
          end

          hist = StaticArray(UInt32, 2048).new(0_u32)
          hptr = hist.to_unsafe

          out_buf : Arrow::AlignedBuffer? = nil
          keys_a : Arrow::AlignedBuffer? = nil
          keys_b : Arrow::AlignedBuffer? = nil
          idx_a : Arrow::AlignedBuffer? = nil
          idx_b : Arrow::AlignedBuffer? = nil
          final_buf : Arrow::AlignedBuffer? = nil

          begin
            if null_cnt > 0
              ob = Arrow::AlignedBuffer.allocate(rc.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
              out_buf = ob
              ka = Arrow::AlignedBuffer.allocate(non_null_n.to_i64 * sizeof(UInt64), pool: @pool, zero: false)
              keys_a = ka
              kb = Arrow::AlignedBuffer.allocate(non_null_n.to_i64 * sizeof(UInt64), pool: @pool, zero: false)
              keys_b = kb
              ia = Arrow::AlignedBuffer.allocate(non_null_n.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
              idx_a = ia
              ib = Arrow::AlignedBuffer.allocate(non_null_n.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
              idx_b = ib

              op = ob.as_ptr(UInt32)
              kap = ka.as_ptr(UInt64)
              iap = ia.as_ptr(UInt32)
              valid = col.validity.not_nil!
              null_pos = nulls_first ? 0 : non_null_n
              nn_pos = 0
              r = 0
              while r < rc
                if valid.valid?(r)
                  k = yield vptr[r]
                  kap[nn_pos] = k
                  iap[nn_pos] = r.to_u32
                  hptr[(k & 0xFF_u64).to_i32] += 1_u32
                  hptr[256 + ((k >> 8) & 0xFF_u64).to_i32] += 1_u32
                  hptr[512 + ((k >> 16) & 0xFF_u64).to_i32] += 1_u32
                  hptr[768 + ((k >> 24) & 0xFF_u64).to_i32] += 1_u32
                  hptr[1024 + ((k >> 32) & 0xFF_u64).to_i32] += 1_u32
                  hptr[1280 + ((k >> 40) & 0xFF_u64).to_i32] += 1_u32
                  hptr[1536 + ((k >> 48) & 0xFF_u64).to_i32] += 1_u32
                  hptr[1792 + ((k >> 56) & 0xFF_u64).to_i32] += 1_u32
                  nn_pos += 1
                else
                  op[null_pos] = r.to_u32
                  null_pos += 1
                end
                r += 1
              end

              sorted_idx_ptr = run_lsd_passes_64(ka, kb, ia, ib, non_null_n, hptr)
              dest_off = nulls_first ? null_cnt : 0
              Arrow::AlignedLibC.memcpy(
                (op + dest_off).as(Void*),
                sorted_idx_ptr.as(Void*),
                (non_null_n.to_i64 * sizeof(UInt32)).to_u64
              )
              final_buf = ob
              out_buf = nil
              return Arrow::SelectionVector.new(final_buf.not_nil!, rc)
            else
              ka = Arrow::AlignedBuffer.allocate(rc.to_i64 * sizeof(UInt64), pool: @pool, zero: false)
              keys_a = ka
              kb = Arrow::AlignedBuffer.allocate(rc.to_i64 * sizeof(UInt64), pool: @pool, zero: false)
              keys_b = kb
              ia = Arrow::AlignedBuffer.allocate(rc.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
              idx_a = ia
              ib = Arrow::AlignedBuffer.allocate(rc.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
              idx_b = ib

              kap = ka.as_ptr(UInt64)
              iap = ia.as_ptr(UInt32)
              r = 0
              while r < rc
                k = yield vptr[r]
                kap[r] = k
                iap[r] = r.to_u32
                hptr[(k & 0xFF_u64).to_i32] += 1_u32
                hptr[256 + ((k >> 8) & 0xFF_u64).to_i32] += 1_u32
                hptr[512 + ((k >> 16) & 0xFF_u64).to_i32] += 1_u32
                hptr[768 + ((k >> 24) & 0xFF_u64).to_i32] += 1_u32
                hptr[1024 + ((k >> 32) & 0xFF_u64).to_i32] += 1_u32
                hptr[1280 + ((k >> 40) & 0xFF_u64).to_i32] += 1_u32
                hptr[1536 + ((k >> 48) & 0xFF_u64).to_i32] += 1_u32
                hptr[1792 + ((k >> 56) & 0xFF_u64).to_i32] += 1_u32
                r += 1
              end

              sorted_idx_ptr = run_lsd_passes_64(ka, kb, ia, ib, rc, hptr)
              if sorted_idx_ptr == ia.as_ptr(UInt32)
                final_buf = ia
                idx_a = nil
              else
                final_buf = ib
                idx_b = nil
              end
              return Arrow::SelectionVector.new(final_buf.not_nil!, rc)
            end
          rescue ex
            final_buf.try(&.release)
            raise ex
          ensure
            out_buf.try(&.release)
            keys_a.try(&.release)
            keys_b.try(&.release)
            idx_a.try(&.release)
            idx_b.try(&.release)
          end
        end

        # Executes the non-uniform 8-bit LSD radix passes on 64-bit keys and returns the final sorted index pointer.
        private def run_lsd_passes_64(
          ka : Arrow::AlignedBuffer,
          kb : Arrow::AlignedBuffer,
          ia : Arrow::AlignedBuffer,
          ib : Arrow::AlignedBuffer,
          n : Int32,
          hptr : Pointer(UInt32),
        ) : Pointer(UInt32)
          src_k = ka.as_ptr(UInt64)
          dst_k = kb.as_ptr(UInt64)
          src_i = ia.as_ptr(UInt32)
          dst_i = ib.as_ptr(UInt32)
          n_u32 = n.to_u32
          first_k = src_k[0]

          last_active = -1
          p = 0
          while p < 8
            b0 = ((first_k >> (p * 8)) & 0xFF_u64).to_i32
            last_active = p unless hptr[p * 256 + b0] == n_u32
            p += 1
          end
          return src_i if last_active < 0

          p = 0
          while p <= last_active
            shift = p * 8
            counts = hptr + (p * 256)
            b0 = ((first_k >> shift) & 0xFF_u64).to_i32
            if counts[b0] == n_u32
              p += 1
              next
            end

            sum = 0_u32
            c = 0
            while c < 256
              cnt = counts[c]
              counts[c] = sum
              sum += cnt
              c += 1
            end

            if p == last_active
              i = 0
              while i < n
                b = ((src_k[i] >> shift) & 0xFF_u64).to_i32
                pos = counts[b]
                counts[b] = pos + 1_u32
                dst_i[pos] = src_i[i]
                i += 1
              end
            else
              i = 0
              while i < n
                k = src_k[i]
                b = ((k >> shift) & 0xFF_u64).to_i32
                pos = counts[b]
                counts[b] = pos + 1_u32
                dst_k[pos] = k
                dst_i[pos] = src_i[i]
                i += 1
              end
            end

            src_k, dst_k = dst_k, src_k
            src_i, dst_i = dst_i, src_i
            p += 1
          end

          src_i
        end

        # Compares two rows, of which the first one sorts first if they are equal.
        private def compare_rows(key_cols : Array(Arrow::ColumnArray), a : Int32, b : Int32) : Int32
          result = RowSorter.compare(key_cols, @exprs, a, b)
          result == 0 ? a <=> b : result
        end

        # Returns the numbers of the first `limit` of `rc` rows in order.
        private def sorted_rows(key_cols : Array(Arrow::ColumnArray), rc : Int32, limit : Int32 = rc) : Arrow::SelectionVector
          if limit == rc && rc >= RADIX_SORT_THRESHOLD && @exprs.size == 1 && (rows = try_radix_sort_single_key(key_cols[0], rc, @exprs[0]))
            return rows
          end
          # Selecting rows first only pays off if that leaves few to sort.
          chosen = select_top_k_indices(key_cols, rc, limit).sort! if limit < rc // 8
          count = chosen ? limit : rc
          buffer = Arrow::AlignedBuffer.allocate(count.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
          begin
            rows = buffer.as_ptr(UInt32)
            if chosen
              rows.copy_from(chosen.to_unsafe, count)
            else
              count.times { |i| rows[i] = i.to_u32! }
            end
            RowSorter.open(key_cols, @exprs, @pool, &.sort(rows, count))
            Arrow::SelectionVector.new(buffer, limit)
          rescue ex
            buffer.release
            raise ex
          end
        end
      end
    end

    # Allocates and emits an `EXPLAIN` result batch directly from `context.memory_pool`.
    #
    # ```
    # schema = Arrow::Schema.new([
    #   Arrow::Field.new("plan_type", Arrow::DataType.utf8_view, nullable: false),
    #   Arrow::Field.new("plan", Arrow::DataType.utf8_view, nullable: false),
    # ])
    # exec = QueryFlow::Physical::ExplainExec.new(schema, [{"physical_plan", "SortExec: id@0 ASC"}])
    # stream = exec.execute(0, QueryFlow::TaskContext.new)
    # ```
    class ExplainExec < ExecutionPlan
      # Output schema with `plan_type` and `plan` string columns.
      getter schema : Arrow::Schema

      # Static `{plan_type, plan}` rows materialized on execution.
      getter rows : Array({String, String})

      # Creates a physical `EXPLAIN` leaf operator emitting `rows` under `schema`.
      def initialize(@schema : Arrow::Schema, @rows : Array({String, String}))
      end

      # Always returns `Boundedness::Bounded`.
      def boundedness : Boundedness
        Boundedness::Bounded
      end

      # Returns an empty child array (leaf execution plan node).
      def children : Array(ExecutionPlan)
        [] of ExecutionPlan
      end

      # Returns a stream that emits a single `RecordBatch` containing `rows`,
      # followed by `Watermark::MAX` and `EndOfStream`.
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        ExplainStream.new(@schema, @rows, context.memory_pool)
      end

      # Writes a human-readable plan description to `io` at the given `indent` depth.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "ExplainExec")
      end

      # Stream that materializes the static `EXPLAIN` rows into a single `RecordBatch`,
      # followed by `Watermark::MAX` and `EndOfStream`.
      private class ExplainStream < RecordBatchStream
        # Output Arrow schema with `plan_type` and `plan` columns.
        getter schema : Arrow::Schema
        @rows : Array({String, String})
        @pool : Arrow::MemoryPool
        @state = 0

        # Creates an `ExplainStream` emitting `rows` under `schema` using `pool`.
        def initialize(@schema, @rows, @pool)
        end

        # Emits the `EXPLAIN` `RecordBatch`, then `Watermark::MAX`, then `EndOfStream`.
        def next_message : StreamMessage
          case @state
          when 0
            @state = 1
            types = Arrow::Utf8ViewArray.from_values(@rows.map(&.[0]), pool: @pool)
            plans = Arrow::Utf8ViewArray.from_values(@rows.map(&.[1]), pool: @pool)
            Arrow::RecordBatch.new(@schema, [types, plans] of Arrow::ColumnArray)
          when 1
            @state = 2
            Watermark::MAX
          else
            @state = 3
            EndOfStream.new
          end
        end

        # Marks the stream closed so subsequent `#next_message` calls return `EndOfStream`.
        def close : Nil
          @state = 3
        end
      end
    end
  end
end
