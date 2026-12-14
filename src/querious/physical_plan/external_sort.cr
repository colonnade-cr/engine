require "./sort"
require "../execution/disk_manager"

module Querious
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
    class ExternalSortExec < ExecutionPlan
      getter input : ExecutionPlan
      getter exprs : Array(PhysicalSortExpr)
      getter disk_manager : DiskManager
      getter memory_budget_bytes : Int64
      getter output_batch_size : Int32

      def initialize(
        @input : ExecutionPlan,
        @exprs : Array(PhysicalSortExpr),
        @disk_manager : DiskManager,
        @memory_budget_bytes : Int64 = 64_i64 * 1024 * 1024,
        @output_batch_size : Int32 = 8_192,
      )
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

      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        ExternalSortExec.new(children[0], @exprs, @disk_manager, @memory_budget_bytes, @output_batch_size)
      end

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
          context.memory_pool
        )
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "ExternalSortExec: #{@exprs.map(&.to_s).join(", ")} budget=#{@memory_budget_bytes}B")
        @input.describe(io, indent + 1)
      end

      private class RunCursor
        getter batch : Columnar::RecordBatch
        getter key_cols : Array(Columnar::ColumnArray)
        property pos : Int32 = 0

        def initialize(@batch : Columnar::RecordBatch, @key_cols : Array(Columnar::ColumnArray))
        end

        def exhausted? : Bool
          @pos >= @batch.row_count
        end

        def release : Nil
          @key_cols.each(&.release)
          @batch.release
        end
      end

      private class ExternalSortStream < RecordBatchStream
        @input : RecordBatchStream
        @exprs : Array(PhysicalSortExpr)
        @disk : DiskManager
        @budget : Int64
        @out_batch_size : Int32
        @pool : Columnar::MemoryPool

        @spills = [] of SpillFile
        @runs = [] of RunCursor
        @prepared = false
        @finished = false
        @closed = false
        @wm_sent = false

        def initialize(@input, @exprs, @disk, @budget, @out_batch_size, @pool)
        end

        def schema : Columnar::Schema
          @input.schema
        end

        def next_message : StreamMessage
          return EndOfStream.new if @closed || @finished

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

          # Fast path: single in-memory sorted run -> emit chunks zero-copy via slice
          if @runs.size == 1
            cur = @runs[0]
            remaining = cur.batch.row_count - cur.pos
            take_n = Math.min(remaining, @out_batch_size)
            chunk = cur.batch.slice(cur.pos, take_n)
            cur.pos += take_n
            if cur.exhausted?
              cur.release
              @runs.clear
            end
            return chunk
          end

          # K-way merge across sorted runs into an output batch of up to `@out_batch_size` rows
          emit_merged_chunk
        end

        def close : Nil
          return if @closed
          @closed = true
          cleanup_resources
          @input.close
        end

        private def prepare_runs : Nil
          @prepared = true
          buffered = [] of Columnar::RecordBatch
          buffered_bytes = 0_i64

          begin
            @input.each_batch do |b|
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
                  @spills << @disk.spill_batches([sorted], @pool)
                ensure
                  sorted.release
                end
              end
            end

            # Handle final in-memory run
            unless buffered.empty?
              sorted = sort_chunks(buffered)
              buffered.each(&.release)
              buffered.clear
              @runs << build_cursor(sorted)
            end

            # Reload spilled sorted runs for k-way merge
            @spills.each do |sf|
              loaded = @disk.read_spill(sf, @input.schema, @pool)
              begin
                unless loaded.empty?
                  merged = loaded.size == 1 ? loaded[0].retain : Columnar::Kernels.concat_batches(loaded, @input.schema, @pool)
                  @runs << build_cursor(merged)
                end
              ensure
                loaded.each(&.release)
              end
            end
          rescue ex
            buffered.each(&.release)
            cleanup_resources
            raise ex
          end
        end

        private def emit_merged_chunk : Columnar::RecordBatch
          # Pick up to `@out_batch_size` smallest rows across all active runs
          picks = Array({Int32, Int32}).new(@out_batch_size) # {run_idx, row_idx}
          while picks.size < @out_batch_size
            best_run = -1
            @runs.each_with_index do |cur, idx|
              next if cur.exhausted?
              if best_run == -1 || compare_cursors(cur, @runs[best_run]) < 0
                best_run = idx
              end
            end
            break if best_run == -1
            chosen = @runs[best_run]
            picks << {best_run, chosen.pos}
            chosen.pos += 1
          end

          # Remove exhausted runs immediately
          # Build output columns by gathering from each picked {run_idx, row_idx}
          cols = materialize_picked_rows(picks)

          # Release runs that are now completely exhausted
          @runs.reject! do |cur|
            if cur.exhausted?
              cur.release
              true
            else
              false
            end
          end

          Columnar::RecordBatch.new(@input.schema, cols, picks.size, nil)
        end

        private def materialize_picked_rows(picks : Array({Int32, Int32})) : Array(Columnar::ColumnArray)
          out_len = picks.size
          cols = Array(Columnar::ColumnArray).new(@input.schema.size)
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

        private def gather_column_across_runs(
          dt : Columnar::DataType,
          col_idx : Int32,
          picks : Array({Int32, Int32}),
          out_len : Int32,
        ) : Columnar::ColumnArray
          case dt.kind
          when .int64?, .timestamp?, .duration?
            gather_prim(Int64, dt, col_idx, picks, out_len)
          when .int32?, .date32?
            gather_prim(Int32, dt, col_idx, picks, out_len)
          when .float64?
            gather_prim(Float64, dt, col_idx, picks, out_len)
          when .float32?
            gather_prim(Float32, dt, col_idx, picks, out_len)
          when .utf8_view?
            builder = Columnar::Utf8ViewArrayBuilder.new(out_len, pool: @pool)
            begin
              picks.each do |run_idx, row_idx|
                src = @runs[run_idx].batch[col_idx].as(Columnar::Utf8ViewArray)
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
            words = Columnar::ValidityBitmap.words_for_bits(out_len)
            val_buf = Columnar::AlignedBuffer.allocate(words * 8, pool: @pool, zero: true)
            val_ptr = val_buf.data_ptr
            vb = Columnar::ValidityBitmapBuilder.new(out_len, pool: @pool)
            picks.each_with_index do |pair, i|
              src = @runs[pair[0]].batch[col_idx].as(Columnar::BooleanArray)
              if src.null?(pair[1])
                vb.append(false)
              else
                val_ptr[i >> 3] |= (1_u8 << (i & 7)) if src.raw_value(pair[1])
                vb.append(true)
              end
            end
            Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, out_len), vb.finish, out_len)
          else
            raise UnsupportedError.new("ExternalSortExec merge does not support #{dt}")
          end
        end

        private def gather_prim(
          type : T.class,
          dt : Columnar::DataType,
          col_idx : Int32,
          picks : Array({Int32, Int32}),
          out_len : Int32,
        ) : Columnar::PrimitiveArray(T) forall T
          buf = Columnar::AlignedBuffer.allocate(out_len * sizeof(T), pool: @pool, zero: true)
          out_ptr = buf.as_ptr(T)
          vb = Columnar::ValidityBitmapBuilder.new(out_len, pool: @pool)
          picks.each_with_index do |pair, i|
            src = @runs[pair[0]].batch[col_idx].as(Columnar::PrimitiveArray(T))
            if src.null?(pair[1])
              vb.append(false)
            else
              out_ptr[i] = src.raw_value(pair[1])
              vb.append(true)
            end
          end
          Columnar::PrimitiveArray(T).new(buf, out_len, vb.finish, dt)
        end

        private def sort_chunks(chunks : Array(Columnar::RecordBatch)) : Columnar::RecordBatch
          dense = Columnar::Kernels.concat_batches(chunks, @input.schema, @pool)
          begin
            key_cols = eval_sort_keys(dense)
            begin
              indices = Array(UInt32).new(dense.row_count) { |i| i.to_u32 }
              indices.sort! { |a, b| compare_key_cols(key_cols, a.to_i32, key_cols, b.to_i32) }
              sel = Columnar::SelectionVector.from_indices(indices, pool: @pool)
              begin
                sorted_cols = dense.columns.map { |c| Columnar::Kernels.take(c, sel, @pool) }
                Columnar::RecordBatch.new(dense.schema, sorted_cols, dense.row_count, nil)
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

        private def build_cursor(batch : Columnar::RecordBatch) : RunCursor
          keys = eval_sort_keys(batch)
          RunCursor.new(batch, keys)
        end

        private def eval_sort_keys(batch : Columnar::RecordBatch) : Array(Columnar::ColumnArray)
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

        private def compare_cursors(a : RunCursor, b : RunCursor) : Int32
          compare_key_cols(a.key_cols, a.pos, b.key_cols, b.pos)
        end

        private def compare_key_cols(
          cols_a : Array(Columnar::ColumnArray),
          row_a : Int32,
          cols_b : Array(Columnar::ColumnArray),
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

        @[AlwaysInline]
        private def compare_cells(ca : Columnar::ColumnArray, ra : Int32, cb : Columnar::ColumnArray, rb : Int32) : Int32
          case ca
          when Columnar::Int64Array   then ca.raw_value(ra) <=> cb.as(Columnar::Int64Array).raw_value(rb)
          when Columnar::Int32Array   then ca.raw_value(ra) <=> cb.as(Columnar::Int32Array).raw_value(rb)
          when Columnar::Float64Array then compare_float(ca.raw_value(ra), cb.as(Columnar::Float64Array).raw_value(rb))
          when Columnar::Float32Array then compare_float(ca.raw_value(ra), cb.as(Columnar::Float32Array).raw_value(rb))
          when Columnar::BooleanArray then (ca.raw_value(ra) ? 1 : 0) <=> (cb.as(Columnar::BooleanArray).raw_value(rb) ? 1 : 0)
          when Columnar::Utf8ViewArray
            ba = ca.raw_bytes(ra)
            bb = cb.as(Columnar::Utf8ViewArray).raw_bytes(rb)
            min_len = Math.min(ba.size, bb.size)
            if min_len > 0
              c = Columnar::AlignedLibC.memcmp(ba.to_unsafe.as(Void*), bb.to_unsafe.as(Void*), min_len.to_u64)
              return c if c != 0
            end
            ba.size <=> bb.size
          else
            raise UnsupportedError.new("ExternalSortExec cannot compare #{ca.class}")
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

        private def estimate_batch_bytes(batch : Columnar::RecordBatch) : Int64
          total = 0_i64
          batch.columns.each do |c|
            if bw = c.data_type.primitive_byte_width
              total += batch.row_count.to_i64 * bw
            else
              total += batch.row_count.to_i64 * 16
            end
          end
          total
        end

        private def cleanup_resources : Nil
          @runs.each(&.release)
          @runs.clear
          @spills.each { |sf| @disk.delete_spill(sf) }
          @spills.clear
        end
      end
    end
  end
end
