require "./sort"
require "../execution/disk_manager"

module QueryFlow
  module Physical
    # Spillable External Merge Sort operator.
    #
    # Buffers incoming batches up to `memory_budget_bytes`. Whenever the budget
    # is exceeded, sorts the buffered run in memory, spills it to disk via
    # `DiskManager` (running blocking I/O on `Fiber::ExecutionContext::Isolated`),
    # and immediately frees the in-memory off-GC buffers back to `MemoryPool`.
    #
    # At `EndOfStream`, performs a k-way merge across all spilled sorted runs
    # plus any final in-memory run, emitting dense batches of `output_batch_size`
    # rows and cleaning up all spill files on completion or early close.
    #
    # ```
    # disk = QueryFlow::DiskManager.new
    # key = QueryFlow::PhysicalColumn.new("ts", 0, Arrow::DataType.int64, false)
    # sort_expr = QueryFlow::Physical::PhysicalSortExpr.new(key, asc: true)
    # plan = QueryFlow::Physical::ExternalSortExec.new(
    #   input_plan,
    #   [sort_expr],
    #   disk,
    #   memory_budget_bytes: 32_i64 * 1024 * 1024,
    # )
    # stream = plan.execute(0, QueryFlow::TaskContext.new)
    # ```
    class ExternalSortExec < ExecutionPlan
      # Upstream physical plan providing the bounded input stream to sort.
      getter input : ExecutionPlan

      # Ordered list of sort key expressions, directions, and null placements.
      getter exprs : Array(PhysicalSortExpr)

      # Disk manager responsible for writing, reading, and deleting spill files.
      getter disk_manager : DiskManager

      # Maximum estimated buffered byte size in memory before spilling a sorted run.
      getter memory_budget_bytes : Int64

      # Target maximum number of rows per output `Arrow::RecordBatch`.
      getter output_batch_size : Int32

      # Creates a spillable external merge sort operator over `input`.
      #
      # Buffered runs are sorted and spilled through `disk_manager` whenever
      # their estimated size reaches `memory_budget_bytes`. During k-way merge,
      # output batches contain up to `output_batch_size` rows.
      def initialize(
        @input : ExecutionPlan,
        @exprs : Array(PhysicalSortExpr),
        @disk_manager : DiskManager,
        @memory_budget_bytes : Int64 = 64_i64 * 1024 * 1024,
        @output_batch_size : Int32 = 8_192,
      )
      end

      # Returns the output schema, which matches the upstream `input` schema.
      def schema : Arrow::Schema
        @input.schema
      end

      # Returns the stream boundedness inherited from `input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Requires a single input partition so rows can be globally ordered.
      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new] of Distribution
      end

      # Returns the guaranteed output sort ordering (`exprs`).
      def output_ordering : Array(PhysicalSortExpr)?
        @exprs
      end

      # Returns the single-element child array containing `input`.
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Rebuilds this operator with a replacement input plan while preserving
      # sort expressions, disk manager, memory budget, and batch size.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        ExternalSortExec.new(children[0], @exprs, @disk_manager, @memory_budget_bytes, @output_batch_size)
      end

      # Executes the external merge sort for `partition` using `context`.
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
          raise UnsupportedError.new("ExternalSortExec cannot run over an unbounded stream")
        end
        ExternalSortStream.new(
          @input.execute(partition, context),
          @exprs,
          @disk_manager,
          @memory_budget_bytes,
          @output_batch_size,
          context.memory_pool,
          context.cancellation
        )
      end

      # Writes a human-readable plan description to `io` at the given `indent` depth.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "ExternalSortExec: #{@exprs.map(&.to_s).join(", ")} budget=#{@memory_budget_bytes}B")
        @input.describe(io, indent + 1)
      end

      # Cursor over a single sorted run (either in-memory or backed by a streaming
      # `SpillReader`), holding one loaded batch and its evaluated sort keys at a time.
      private class RunCursor
        # Currently loaded sorted `RecordBatch` for this run.
        getter batch : Arrow::RecordBatch

        # Evaluated sort key arrays corresponding to `#batch`.
        getter key_cols : Array(Arrow::ColumnArray)

        # Current row index within `#batch`.
        property pos : Int32 = 0

        @reader : SpillReader?
        @eof : Bool

        # Creates a `RunCursor` starting at row `0` of `batch` with `key_cols`
        # and an optional `reader` for subsequent spilled batches.
        def initialize(
          @batch : Arrow::RecordBatch,
          @key_cols : Array(Arrow::ColumnArray),
          @reader : SpillReader? = nil,
        )
          @eof = @reader.nil?
        end

        # Returns `true` if `#pos` has reached or passed the end of `#batch`.
        def batch_exhausted? : Bool
          @pos >= @batch.row_count
        end

        # Returns `true` if the underlying `SpillReader` may still yield more batches.
        def has_more_batches? : Bool
          !@eof
        end

        # Returns `true` when both the current batch and any underlying spill reader are exhausted.
        def exhausted? : Bool
          batch_exhausted? && @eof
        end

        # Loads the next batch from the streaming `SpillReader` when the current
        # batch is exhausted. Returns `true` if a new batch was loaded, `false` if EOF.
        def advance_batch!(&eval_keys : Arrow::RecordBatch -> Array(Arrow::ColumnArray)) : Bool
          return false unless batch_exhausted?
          reader = @reader
          return false unless reader

          @key_cols.each(&.release)
          @key_cols.clear
          @batch.release

          while (nxt = reader.next_batch)
            if nxt.empty?
              nxt.release
              next
            end
            begin
              keys = yield nxt
              @batch = nxt
              @key_cols = keys
              @pos = 0
              return true
            rescue ex
              nxt.release
              raise ex
            end
          end

          @eof = true
          reader.close
          @reader = nil
          false
        end

        # Releases key columns, the current batch (if not already released), and any open spill reader.
        def release : Nil
          @key_cols.each(&.release)
          @key_cols.clear
          @batch.release unless @eof && @pos >= @batch.row_count && @reader.nil? && @key_cols.empty? && released_batch?
          @reader.try(&.close)
          @reader = nil
        end

        @batch_released = false

        # Returns `true` if `#batch` has already been released.
        private def released_batch? : Bool
          @batch_released
        end

        # Unconditionally releases `#key_cols`, `#batch` (once), and closes any `SpillReader`.
        def release_all : Nil
          @key_cols.each(&.release)
          @key_cols.clear
          unless @batch_released
            @batch.release
            @batch_released = true
          end
          @reader.try(&.close)
          @reader = nil
          @eof = true
        end

        # Advances this cursor to the next non-empty batch from its `SpillReader`,
        # releasing the previous batch once and re-evaluating sort keys via `eval_keys`.
        def advance_stream!(&eval_keys : Arrow::RecordBatch -> Array(Arrow::ColumnArray)) : Bool
          return false unless batch_exhausted?
          reader = @reader
          return false unless reader

          @key_cols.each(&.release)
          @key_cols.clear
          unless @batch_released
            @batch.release
            @batch_released = true
          end

          while (nxt = reader.next_batch)
            if nxt.empty?
              nxt.release
              next
            end
            begin
              keys = yield nxt
              @batch = nxt
              @batch_released = false
              @key_cols = keys
              @pos = 0
              return true
            rescue ex
              nxt.release
              raise ex
            end
          end

          @eof = true
          reader.close
          @reader = nil
          false
        end
      end

      # Pull-based stream implementing spillable external merge sort with bounded
      # memory buffering and streaming k-way merge across spilled runs.
      private class ExternalSortStream < RecordBatchStream
        @input : RecordBatchStream
        @exprs : Array(PhysicalSortExpr)
        @disk : DiskManager
        @budget : Int64
        @out_batch_size : Int32
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken

        @spills = [] of SpillFile
        @runs = [] of RunCursor
        @prepared = false
        @finished = false
        @closed = false
        @wm_sent = false

        # Creates an `ExternalSortStream` sorting `input` by `exprs` under memory `budget`.
        def initialize(@input, @exprs, @disk, @budget, @out_batch_size, @pool, @cancellation = CancellationToken.new)
        end

        # Returns the output `Arrow::Schema` inherited from the upstream stream.
        def schema : Arrow::Schema
          @input.schema
        end

        # Pulls the next sorted `RecordBatch`, preparing runs on first pull and
        # merging active runs into chunks of up to `@out_batch_size` rows.
        def next_message : StreamMessage
          return EndOfStream.new if @closed || @finished
          @cancellation.check!

          prepare_runs unless @prepared

          if @runs.empty?
            unless @wm_sent
              @wm_sent = true
              return Watermark::MAX
            end
            @finished = true
            cleanup_resources
            return EndOfStream.new
          end

          # Fast path: single active run -> emit chunks zero-copy via slice and advance streaming reader
          if @runs.size == 1
            cur = @runs[0]
            remaining = cur.batch.row_count - cur.pos
            take_n = Math.min(remaining, @out_batch_size)
            chunk = cur.batch.slice(cur.pos, take_n)
            cur.pos += take_n
            if cur.batch_exhausted?
              unless cur.advance_stream! { |b| eval_sort_keys(b) }
                cur.release_all
                @runs.clear
              end
            end
            return chunk
          end

          # K-way streaming merge across active runs into an output batch of up to `@out_batch_size` rows
          emit_merged_chunk
        end

        # Releases all active run cursors, deletes temporary spill files, and closes upstream.
        def close : Nil
          return if @closed
          @closed = true
          cleanup_resources
          @input.close
        end

        # Consumes the entire upstream stream, sorting and spilling runs whenever
        # buffered bytes reach `@budget`, then opens streaming `SpillReader` cursors.
        private def prepare_runs : Nil
          @prepared = true
          buffered = [] of Arrow::RecordBatch
          buffered_bytes = 0_i64

          begin
            @input.each_batch do |b|
              @cancellation.check!
              if b.empty?
                b.release
                next
              end
              buffered << b
              buffered_bytes += estimate_batch_bytes(b)

              if buffered_bytes >= @budget
                sorted = sort_chunks(buffered)
                buffered.each(&.release)
                buffered.clear
                buffered_bytes = 0_i64
                begin
                  @spills << spill_in_chunks(sorted)
                ensure
                  sorted.release
                end
              end
            end

            # Handle final in-memory run
            unless buffered.empty?
              @cancellation.check!
              sorted = sort_chunks(buffered)
              buffered.each(&.release)
              buffered.clear
              @runs << build_cursor(sorted, nil)
            end

            # Open streaming SpillReaders for each spilled sorted run (1 batch in RAM per spill file!)
            @spills.each do |sf|
              @cancellation.check!
              reader = @disk.open_spill_reader(sf, @input.schema, @pool)
              loaded = false
              begin
                while (first_batch = reader.next_batch)
                  if first_batch.empty?
                    first_batch.release
                    next
                  end
                  @runs << build_cursor(first_batch, reader)
                  loaded = true
                  break
                end
              rescue ex
                reader.close
                raise ex
              end
              reader.close unless loaded
            end
          rescue ex
            buffered.each(&.release)
            cleanup_resources
            raise ex
          end
        end

        # Slices `sorted` into `@out_batch_size`-row chunks and writes them to a `SpillFile`.
        private def spill_in_chunks(sorted : Arrow::RecordBatch) : SpillFile
          total = sorted.row_count
          if total <= @out_batch_size
            return @disk.spill_batches([sorted], @pool)
          end
          chunks = [] of Arrow::RecordBatch
          begin
            off = 0
            while off < total
              len = Math.min(@out_batch_size, total - off)
              chunks << sorted.slice(off, len)
              off += len
            end
            @disk.spill_batches(chunks, @pool)
          ensure
            chunks.each(&.release)
          end
        end

        # Performs one k-way min-heap merge step across active runs, emitting up
        # to `@out_batch_size` sorted rows and refilling any exhausted cursors.
        private def emit_merged_chunk : Arrow::RecordBatch
          @cancellation.check!
          # Binary min-heap over active run indices for O(N log K) k-way merge.
          # Stops early if a cursor's current batch runs out and still has more spilled
          # batches so picks remain valid against currently loaded batches.
          heap = Array(Int32).new(@runs.size)
          @runs.each_with_index do |cur, idx|
            heap << idx unless cur.batch_exhausted?
          end
          build_min_heap(heap)

          picks = Array({Int32, Int32}).new(@out_batch_size) # {run_idx, row_idx}
          while picks.size < @out_batch_size && !heap.empty?
            best_run = heap[0]
            chosen = @runs[best_run]
            picks << {best_run, chosen.pos}
            chosen.pos += 1
            if chosen.batch_exhausted?
              break if chosen.has_more_batches?
              last = heap.pop
              unless heap.empty?
                heap[0] = last
                sift_down_runs(heap, 0)
              end
            else
              sift_down_runs(heap, 0)
            end
          end

          # Build output columns by gathering from each picked {run_idx, row_idx}
          cols = materialize_picked_rows(picks)

          # Advance any cursor whose current batch was consumed; release fully exhausted runs
          @runs.reject! do |cur|
            if cur.batch_exhausted?
              if cur.advance_stream! { |b| eval_sort_keys(b) }
                false
              else
                cur.release_all
                true
              end
            else
              false
            end
          end

          Arrow::RecordBatch.new(@input.schema, cols, picks.size, nil)
        end

        # Builds a binary min-heap in-place over active run indices in `heap`.
        private def build_min_heap(heap : Array(Int32)) : Nil
          return if heap.size <= 1
          ((heap.size // 2) - 1).downto(0) { |i| sift_down_runs(heap, i) }
        end

        # Restores the min-heap invariant in `heap` starting from index `start`.
        private def sift_down_runs(heap : Array(Int32), start : Int32) : Nil
          size = heap.size
          pos = start
          item = heap[pos]
          loop do
            left = (pos << 1) + 1
            break if left >= size
            smallest = left
            right = left + 1
            if right < size && compare_cursors(@runs[heap[right]], @runs[heap[left]]) < 0
              smallest = right
            end
            break unless compare_cursors(@runs[heap[smallest]], @runs[item]) < 0
            heap[pos] = heap[smallest]
            pos = smallest
          end
          heap[pos] = item
        end

        # Materializes all output columns for the selected `{run_idx, row_idx}` `picks`.
        private def materialize_picked_rows(picks : Array({Int32, Int32})) : Array(Arrow::ColumnArray)
          out_len = picks.size
          cols = Array(Arrow::ColumnArray).new(@input.schema.size)
          begin
            @input.schema.fields.each_with_index do |field, col_idx|
              cols << gather_column_across_runs(field.data_type, col_idx, picks, out_len)
            end
            cols
          rescue ex
            cols.each(&.release)
            raise ex
          end
        end

        # Gathers a single column of type `dt` at `col_idx` across active runs
        # according to `picks`.
        private def gather_column_across_runs(
          dt : Arrow::DataType,
          col_idx : Int32,
          picks : Array({Int32, Int32}),
          out_len : Int32,
        ) : Arrow::ColumnArray
          case dt.kind
          when .int8?
            gather_prim(Int8, dt, col_idx, picks, out_len)
          when .int16?
            gather_prim(Int16, dt, col_idx, picks, out_len)
          when .int32?, .date32?
            gather_prim(Int32, dt, col_idx, picks, out_len)
          when .int64?, .timestamp?, .duration?
            gather_prim(Int64, dt, col_idx, picks, out_len)
          when .uint8?
            gather_prim(UInt8, dt, col_idx, picks, out_len)
          when .uint16?
            gather_prim(UInt16, dt, col_idx, picks, out_len)
          when .uint32?
            gather_prim(UInt32, dt, col_idx, picks, out_len)
          when .uint64?
            gather_prim(UInt64, dt, col_idx, picks, out_len)
          when .float64?
            gather_prim(Float64, dt, col_idx, picks, out_len)
          when .float32?
            gather_prim(Float32, dt, col_idx, picks, out_len)
          when .utf8_view?
            builder = Arrow::Utf8ViewArrayBuilder.new(out_len, pool: @pool)
            begin
              picks.each do |run_idx, row_idx|
                src = @runs[run_idx].batch[col_idx].as(Arrow::Utf8ViewArray)
                if src.null?(row_idx)
                  builder.append_null
                else
                  builder.append_bytes(src.raw_bytes(row_idx))
                end
              end
              builder.finish
            rescue ex
              builder.release
              raise ex
            end
          when .boolean?
            words = Arrow::ValidityBitmap.words_for_bits(out_len)
            val_buf = Arrow::AlignedBuffer.allocate(words * 8, pool: @pool, zero: true)
            val_ptr = val_buf.data_ptr
            vb = Arrow::ValidityBitmapBuilder.new(out_len, pool: @pool)
            picks.each_with_index do |pair, i|
              src = @runs[pair[0]].batch[col_idx].as(Arrow::BooleanArray)
              if src.null?(pair[1])
                vb.append(false)
              else
                val_ptr[i >> 3] |= (1_u8 << (i & 7)) if src.raw_value(pair[1])
                vb.append(true)
              end
            end
            Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, out_len), vb.finish, out_len)
          when .binary_view?
            builder = Arrow::BinaryViewArrayBuilder.new(out_len, pool: @pool)
            begin
              picks.each do |run_idx, row_idx|
                src = @runs[run_idx].batch[col_idx].as(Arrow::BinaryViewArray)
                if src.null?(row_idx)
                  builder.append_null
                else
                  builder.append(src.raw_bytes(row_idx))
                end
              end
              builder.finish
            rescue ex
              builder.release
              raise ex
            end
          when .decimal128?
            builder = Arrow::Decimal128ArrayBuilder.new(dt, out_len, pool: @pool)
            begin
              picks.each do |run_idx, row_idx|
                src = @runs[run_idx].batch[col_idx].as(Arrow::Decimal128Array)
                if src.null?(row_idx)
                  builder.append_null
                else
                  builder.append(src.raw_value(row_idx))
                end
              end
              builder.finish
            rescue ex
              builder.release
              raise ex
            end
          when .interval?
            unit = dt.interval_unit || Arrow::IntervalUnit::MonthDayNano
            builder = Arrow::IntervalArrayBuilder.new(unit, out_len, pool: @pool)
            begin
              picks.each do |run_idx, row_idx|
                src = @runs[run_idx].batch[col_idx].as(Arrow::IntervalArray)
                if v = src[row_idx]
                  builder.append(v)
                else
                  builder.append_null
                end
              end
              builder.finish
            rescue ex
              builder.release
              raise ex
            end
          when .null?
            Arrow::NullColumnArray.new(out_len)
          when .list?, .struct?, .map?, .dictionary?
            # Gather arbitrary nested/dictionary columns via concat_arrays + take (zero custom duplication)
            run_offsets = Array(Int32).new(@runs.size)
            acc_off = 0
            col_slices = Array(Arrow::ColumnArray).new(@runs.size)
            @runs.each do |cur|
              run_offsets << acc_off
              c = cur.batch[col_idx]
              col_slices << c
              acc_off += c.length
            end
            merged = Arrow::Kernels.concat_arrays(col_slices, @pool)
            begin
              sel_indices = Array(UInt32).new(out_len) do |i|
                r_idx, row_idx = picks[i]
                (run_offsets[r_idx] + row_idx).to_u32
              end
              sel = Arrow::SelectionVector.from_indices(sel_indices, pool: @pool)
              begin
                Arrow::Kernels.take(merged, sel, @pool)
              ensure
                sel.release
              end
            ensure
              merged.release
            end
          else
            raise UnsupportedError.new("ExternalSortExec merge does not support #{dt}")
          end
        end

        # Gathers a fixed-width primitive column of element type `T` across active
        # runs according to `picks`.
        private def gather_prim(
          type : T.class,
          dt : Arrow::DataType,
          col_idx : Int32,
          picks : Array({Int32, Int32}),
          out_len : Int32,
        ) : Arrow::PrimitiveArray(T) forall T
          buf = Arrow::AlignedBuffer.allocate(out_len * sizeof(T), pool: @pool, zero: true)
          out_ptr = buf.as_ptr(T)
          vb = Arrow::ValidityBitmapBuilder.new(out_len, pool: @pool)
          picks.each_with_index do |pair, i|
            src = @runs[pair[0]].batch[col_idx].as(Arrow::PrimitiveArray(T))
            if src.null?(pair[1])
              vb.append(false)
            else
              out_ptr[i] = src.raw_value(pair[1])
              vb.append(true)
            end
          end
          Arrow::PrimitiveArray(T).new(buf, out_len, vb.finish, dt)
        end

        # Concatenates `chunks` into a dense batch and sorts its rows by `@exprs`.
        private def sort_chunks(chunks : Array(Arrow::RecordBatch)) : Arrow::RecordBatch
          dense = Arrow::Kernels.concat_batches(chunks, @input.schema, @pool)
          begin
            key_cols = eval_sort_keys(dense)
            begin
              indices = Array(UInt32).new(dense.row_count) { |i| i.to_u32 }
              indices.sort! { |a, b| compare_key_cols(key_cols, a.to_i32, key_cols, b.to_i32) }
              sel = Arrow::SelectionVector.from_indices(indices, pool: @pool)
              begin
                sorted_cols = dense.columns.map { |c| Arrow::Kernels.take(c, sel, @pool) }
                Arrow::RecordBatch.new(dense.schema, sorted_cols, dense.row_count, nil)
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

        # Evaluates sort keys on `batch` and wraps it in a `RunCursor`.
        private def build_cursor(batch : Arrow::RecordBatch, reader : SpillReader? = nil) : RunCursor
          keys = eval_sort_keys(batch)
          RunCursor.new(batch, keys, reader)
        end

        # Evaluates all sort expressions in `@exprs` against `batch`, materializing constants.
        private def eval_sort_keys(batch : Arrow::RecordBatch) : Array(Arrow::ColumnArray)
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

        # Compares the current rows of `a` and `b` according to `@exprs`.
        private def compare_cursors(a : RunCursor, b : RunCursor) : Int32
          compare_key_cols(a.key_cols, a.pos, b.key_cols, b.pos)
        end

        # Compares row `row_a` in `cols_a` against row `row_b` in `cols_b` using
        # `@exprs` directions and null ordering.
        private def compare_key_cols(
          cols_a : Array(Arrow::ColumnArray),
          row_a : Int32,
          cols_b : Array(Arrow::ColumnArray),
          row_b : Int32,
        ) : Int32
          @exprs.each_with_index do |se, k|
            ca = cols_a[k]
            cb = cols_b[k]
            an = ca.null?(row_a)
            bn = cb.null?(row_b)
            if an || bn
              next if an && bn
              return an ? (se.nulls_first? ? -1 : 1) : (se.nulls_first? ? 1 : -1)
            end

            cmp = compare_cells(ca, row_a, cb, row_b)
            next if cmp == 0
            return se.asc? ? cmp : -cmp
          end
          0
        end

        # Compares two non-null cells at `(ca, ra)` and `(cb, rb)`.
        @[AlwaysInline]
        private def compare_cells(ca : Arrow::ColumnArray, ra : Int32, cb : Arrow::ColumnArray, rb : Int32) : Int32
          case ca
          when Arrow::Int8Array    then ca.raw_value(ra) <=> cb.as(Arrow::Int8Array).raw_value(rb)
          when Arrow::Int16Array   then ca.raw_value(ra) <=> cb.as(Arrow::Int16Array).raw_value(rb)
          when Arrow::Int32Array   then ca.raw_value(ra) <=> cb.as(Arrow::Int32Array).raw_value(rb)
          when Arrow::Int64Array   then ca.raw_value(ra) <=> cb.as(Arrow::Int64Array).raw_value(rb)
          when Arrow::UInt8Array   then ca.raw_value(ra) <=> cb.as(Arrow::UInt8Array).raw_value(rb)
          when Arrow::UInt16Array  then ca.raw_value(ra) <=> cb.as(Arrow::UInt16Array).raw_value(rb)
          when Arrow::UInt32Array  then ca.raw_value(ra) <=> cb.as(Arrow::UInt32Array).raw_value(rb)
          when Arrow::UInt64Array  then ca.raw_value(ra) <=> cb.as(Arrow::UInt64Array).raw_value(rb)
          when Arrow::Float64Array then compare_float(ca.raw_value(ra), cb.as(Arrow::Float64Array).raw_value(rb))
          when Arrow::Float32Array then compare_float(ca.raw_value(ra), cb.as(Arrow::Float32Array).raw_value(rb))
          when Arrow::BooleanArray then (ca.raw_value(ra) ? 1 : 0) <=> (cb.as(Arrow::BooleanArray).raw_value(rb) ? 1 : 0)
          when Arrow::Utf8ViewArray
            ba = ca.raw_bytes(ra)
            bb = cb.as(Arrow::Utf8ViewArray).raw_bytes(rb)
            min_len = Math.min(ba.size, bb.size)
            if min_len > 0
              c = Arrow::AlignedLibC.memcmp(ba.to_unsafe.as(Void*), bb.to_unsafe.as(Void*), min_len.to_u64)
              return c if c != 0
            end
            ba.size <=> bb.size
          when Arrow::BinaryViewArray
            ba = ca.raw_bytes(ra)
            bb = cb.as(Arrow::BinaryViewArray).raw_bytes(rb)
            min_len = Math.min(ba.size, bb.size)
            if min_len > 0
              c = Arrow::AlignedLibC.memcmp(ba.to_unsafe.as(Void*), bb.to_unsafe.as(Void*), min_len.to_u64)
              return c if c != 0
            end
            ba.size <=> bb.size
          when Arrow::Decimal128Array
            ca.raw_value(ra) <=> cb.as(Arrow::Decimal128Array).raw_value(rb)
          when Arrow::IntervalArray
            va = ca[ra].not_nil!
            vb = cb.as(Arrow::IntervalArray)[rb].not_nil!
            va <=> vb
          when Arrow::DictionaryArray
            compare_cells(ca.values, ca.key_at(ra), cb.as(Arrow::DictionaryArray).values, cb.as(Arrow::DictionaryArray).key_at(rb))
          when Arrow::NullColumnArray
            0
          else
            raise UnsupportedError.new("ExternalSortExec cannot compare #{ca.class}")
          end
        end

        # Total-order comparison for floating-point values, sorting `NaN` last.
        @[AlwaysInline]
        private def compare_float(a : Float64 | Float32, b : Float64 | Float32) : Int32
          if a.nan? || b.nan?
            return 0 if a.nan? && b.nan?
            return a.nan? ? 1 : -1
          end
          a < b ? -1 : (a > b ? 1 : 0)
        end

        # Estimates the in-memory byte size of `batch` for spill budget accounting.
        private def estimate_batch_bytes(batch : Arrow::RecordBatch) : Int64
          ColumnarSpillCodec.estimate_batch_bytes(batch)
        end

        # Releases all run cursors and deletes every temporary spill file from disk.
        private def cleanup_resources : Nil
          @runs.each(&.release_all)
          @runs.clear
          @spills.each { |sf| @disk.delete_spill(sf) }
          @spills.clear
        end
      end
    end
  end
end
