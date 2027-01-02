require "./execution_plan"
require "./sort"
require "./row_partitions"
require "../expr/window_expr"
require "queryflow-common"

module QueryFlow
  module Physical
    # Compiled specification for a single SQL window function evaluated by
    # `WindowExec`.
    #
    # ```
    # dept = QueryFlow::PhysicalColumn.new("dept", 0, Arrow::DataType.utf8_view, false)
    # salary = QueryFlow::PhysicalColumn.new("salary", 1, Arrow::DataType.float64, false)
    # spec = QueryFlow::Physical::PhysicalWindowSpec.new(
    #   func: QueryFlow::WindowFunc::RowNumber,
    #   args: [] of QueryFlow::PhysicalExpr,
    #   partition_by: [dept] of QueryFlow::PhysicalExpr,
    #   order_by: [QueryFlow::Physical::PhysicalSortExpr.new(salary, asc: false)],
    #   output_name: "rn",
    #   output_type: Arrow::DataType.int64,
    # )
    # ```
    struct PhysicalWindowSpec
      # Window function kind (ranking, navigation, aggregate-over-window, or `WindowFunc::Udf`).
      getter func : WindowFunc

      # Compiled argument expressions passed to the window function.
      getter args : Array(PhysicalExpr)

      # Compiled `PARTITION BY` expressions grouping rows into independent partitions.
      getter partition_by : Array(PhysicalExpr)

      # Compiled `ORDER BY` sort expressions ordering rows within each partition.
      getter order_by : Array(PhysicalSortExpr)

      # Output column name appended to the `WindowExec` output schema.
      getter output_name : String

      # Resolved Arrow output data type for this window column.
      getter output_type : Arrow::DataType

      # Optional SQL window frame clause (`ROWS` / `RANGE` bounds).
      getter frame : SqlParser::SqlWindowFrame?

      # Optional user-defined window function implementation when `func` is `WindowFunc::Udf`.
      getter udwf : WindowUDF?

      # Creates a compiled physical window specification.
      def initialize(
        @func : WindowFunc,
        @args : Array(PhysicalExpr),
        @partition_by : Array(PhysicalExpr),
        @order_by : Array(PhysicalSortExpr),
        @output_name : String,
        @output_type : Arrow::DataType,
        @frame : SqlParser::SqlWindowFrame? = nil,
        @udwf : WindowUDF? = nil,
      )
        if @func.avg? && @args[0].data_type.decimal128?
          @args = [PhysicalCast.new(@args[0], Arrow::DataType.float64)] of PhysicalExpr
        end
      end
    end

    # Evaluates SQL `OVER (PARTITION BY ... ORDER BY ...)` window functions,
    # supporting multiple independent window specs in a single query without
    # disturbing row alignment.
    #
    # ```
    # out_schema = Arrow::Schema.new(
    #   input_plan.schema.fields + [Arrow::Field.new("rn", Arrow::DataType.int64, nullable: false)]
    # )
    # window_exec = QueryFlow::Physical::WindowExec.new(input_plan, [spec], out_schema)
    # stream = window_exec.execute(0, QueryFlow::TaskContext.new)
    # ```
    class WindowExec < ExecutionPlan
      # Upstream physical plan producing the bounded input batches.
      getter input : ExecutionPlan

      # Compiled window function specifications appended to each input row.
      getter specs : Array(PhysicalWindowSpec)

      # Output Arrow schema consisting of `input.schema` fields followed by each window column.
      getter schema : Arrow::Schema

      # Creates a physical window operator computing `specs` over `input`.
      def initialize(
        @input : ExecutionPlan,
        @specs : Array(PhysicalWindowSpec),
        @schema : Arrow::Schema,
      )
      end

      # Returns the stream boundedness inherited from `input`.
      def boundedness : Boundedness
        @input.boundedness
      end

      # Requires rows of the same `PARTITION BY` keys to be in the same input
      # partition, or a single one if there are no keys common to all `specs`.
      def required_input_distribution : Array(Distribution)
        keys = shared_partition_keys
        [keys ? Distribution::HashPartitioned.new(keys) : Distribution::SinglePartition.new] of Distribution
      end

      # Returns the partitioning of `input`, which every partition of is computed on its own.
      def output_partitioning : Partitioning
        @input.output_partitioning
      end

      # Returns the columns that every window is partitioned by, if any.
      private def shared_partition_keys : Array(PhysicalExpr)?
        shared = @specs.map(&.partition_by.compact_map(&.as?(PhysicalColumn))).reduce do |keys, others|
          keys.select { |key| others.any? { |other| other.index == key.index } }
        end
        shared.map(&.as(PhysicalExpr)) unless shared.empty?
      end

      # Returns the single-element child array containing `input`.
      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      # Rebuilds this window operator with a replacement child plan while
      # preserving `specs` and `schema`.
      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        WindowExec.new(children[0], @specs, @schema)
      end

      # Executes all window specifications over `partition` under `context`.
      #
      # Raises `UnsupportedError` if `input` is unbounded.
      #
      # ```
      # stream = window_exec.execute(0, context)
      # batches = stream.collect_batches
      # batches.each(&.release)
      # ```
      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if @input.boundedness.unbounded?
          raise UnsupportedError.new("WindowExec requires a bounded input stream")
        end
        WindowStream.new(@input.execute(partition, context), @specs, @schema, context.memory_pool, context.cancellation)
      end

      # Writes a human-readable plan description to `io` at the given `indent` depth.
      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "WindowExec: #{@specs.map(&.output_name).join(", ")}")
        @input.describe(io, indent + 1)
      end

      # Stream that buffers all bounded input batches, evaluates each `PhysicalWindowSpec`
      # over its partitions, and emits the augmented `RecordBatch` followed by `Watermark::MAX` and `EndOfStream`.
      private class WindowStream < RecordBatchStream
        # Output Arrow schema consisting of input fields followed by window output columns.
        getter schema : Arrow::Schema

        @input : RecordBatchStream
        @specs : Array(PhysicalWindowSpec)
        @pool : Arrow::MemoryPool
        @cancellation : CancellationToken
        @ready = Deque(StreamMessage).new
        @finished = false
        @closed = false

        # Creates a `WindowStream` evaluating `specs` over `input` into `schema`.
        def initialize(@input, @specs, @schema, @pool, @cancellation = CancellationToken.new)
        end

        # Computes all window columns on first pull and drains queued messages thereafter.
        def next_message : StreamMessage
          return @ready.shift unless @ready.empty?
          return EndOfStream.new if @closed || @finished
          @cancellation.check!

          compute_all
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

        # Concatenates all non-empty input batches, evaluates every window spec with partition caching,
        # and queues the resulting `RecordBatch`, `Watermark::MAX`, and `EndOfStream`.
        private def compute_all : Nil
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
                out_cols = dense.columns.map(&.retain)
                # Count how many specs share each column-only partition_by key so we
                # can build partitions once and avoid unnecessary copies.
                part_cache = Hash(Array(Int32), RowPartitions).new
                part_uses = Hash(Array(Int32), Int32).new(0)
                @specs.each do |spec|
                  if pk = partition_col_key(spec.partition_by)
                    part_uses[pk] += 1
                  end
                end
                begin
                  @specs.each do |spec|
                    @cancellation.check!
                    pk = partition_col_key(spec.partition_by)
                    partitions = if pk
                                   cached = part_cache[pk]?
                                   unless cached
                                     cached = build_partitions(dense, spec.partition_by)
                                     part_cache[pk] = cached
                                   end
                                   rem = part_uses[pk] - 1
                                   part_uses[pk] = rem
                                   if !spec.order_by.empty? && rem > 0
                                     # Another spec will still use these unsorted partitions; dup rows
                                     cached.dup
                                   else
                                     cached
                                   end
                                 else
                                   build_partitions(dense, spec.partition_by)
                                 end
                    out_cols << eval_window(dense, spec, partitions)
                  end
                  @ready << Arrow::RecordBatch.new(@schema, out_cols, dense.row_count, nil)
                rescue ex
                  out_cols.each(&.release)
                  raise ex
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

        # Extracts column indices if all `part_exprs` are simple `PhysicalColumn` references,
        # enabling partition reuse across multiple window specs; returns `nil` otherwise.
        private def partition_col_key(part_exprs : Array(PhysicalExpr)) : Array(Int32)?
          key = Array(Int32).new(part_exprs.size)
          part_exprs.each do |pe|
            return nil unless pe.is_a?(PhysicalColumn)
            key << pe.index
          end
          key
        end

        # Evaluates `ORDER BY` and argument expressions for `spec`, sorts rows within `partitions`,
        # and delegates to `#eval_function` to compute the output column.
        private def eval_window(
          batch : Arrow::RecordBatch,
          spec : PhysicalWindowSpec,
          partitions : RowPartitions,
        ) : Arrow::ColumnArray
          n = batch.row_count

          order_cols = Array(Arrow::ColumnArray).new(spec.order_by.size)
          arg_cols = Array(Arrow::ColumnArray).new(spec.args.size)
          begin
            spec.order_by.each do |ob|
              raw = ob.expr.evaluate(batch, @pool)
              dense_col = QueryFlow.materialize_if_constant(raw, @pool)
              raw.release unless dense_col.same?(raw)
              order_cols << dense_col
            end

            spec.args.each do |arg|
              raw = arg.evaluate(batch, @pool)
              dense_col = QueryFlow.materialize_if_constant(raw, @pool)
              raw.release unless dense_col.same?(raw)
              arg_cols << dense_col
            end

            # Sort rows within each partition if ORDER BY is specified
            unless spec.order_by.empty?
              sort_partitions!(partitions, order_cols, spec.order_by)
            end

            eval_function(spec, partitions, order_cols, arg_cols, n)
          ensure
            order_cols.each(&.release)
            arg_cols.each(&.release)
          end
        end

        # Sorts row indices in place within each partition according to `order_by`.
        private def sort_partitions!(
          partitions : RowPartitions,
          order_cols : Array(Arrow::ColumnArray),
          order_by : Array(PhysicalSortExpr),
        ) : Nil
          if order_by.size == 1 && sort_partitions_single_numeric!(partitions, order_cols[0], order_by[0])
            return
          end
          RowSorter.open(order_cols, order_by, @pool) do |sorter|
            partitions.each { |rows| sorter.sort(rows.to_unsafe.as(Pointer(UInt32)), rows.size) }
          end
        end

        # Attempts a fast single-key numeric radix sort across all partitions; returns `false` if unsupported.
        private def sort_partitions_single_numeric!(
          partitions : RowPartitions,
          col : Arrow::ColumnArray,
          se : PhysicalSortExpr,
        ) : Bool
          asc = se.asc?
          nulls_first = se.nulls_first?
          case col
          when Arrow::Float64Array
            radix_sort_partitions_64(partitions, col, asc, nulls_first) { |v| float64_to_sortable_u64(v, asc) }
            true
          when Arrow::Int64Array
            radix_sort_partitions_64(partitions, col, asc, nulls_first) { |v| u = v.to_u64! ^ 0x8000_0000_0000_0000_u64; asc ? u : ~u }
            true
          when Arrow::UInt64Array
            radix_sort_partitions_64(partitions, col, asc, nulls_first) { |v| asc ? v : ~v }
            true
          when Arrow::Float32Array
            radix_sort_partitions_32(partitions, col, asc, nulls_first) { |v| float32_to_sortable_u32(v, asc) }
            true
          when Arrow::Int32Array
            radix_sort_partitions_32(partitions, col, asc, nulls_first) { |v| u = v.to_u32! ^ 0x8000_0000_u32; asc ? u : ~u }
            true
          when Arrow::UInt32Array
            radix_sort_partitions_32(partitions, col, asc, nulls_first) { |v| asc ? v : ~v }
            true
          else
            false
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

        # Sorts each partition in place using insertion sort (for small partitions) or
        # off-GC 8-bit LSD radix sort over 64-bit sortable keys derived from `col`.
        private def radix_sort_partitions_64(
          partitions : RowPartitions,
          col : Arrow::PrimitiveArray(T),
          asc : Bool,
          nulls_first : Bool,
          &to_key : T -> UInt64
        ) : Nil forall T
          max_m = 0
          partitions.each { |r| max_m = r.size if r.size > max_m }
          return if max_m <= 1

          vptr = col.values_ptr
          valid = col.validity
          has_nulls = !valid.nil? && col.null_count > 0

          ka_buf : Arrow::AlignedBuffer? = nil
          kb_buf : Arrow::AlignedBuffer? = nil
          ia_buf : Arrow::AlignedBuffer? = nil
          ib_buf : Arrow::AlignedBuffer? = nil
          null_buf : Arrow::AlignedBuffer? = nil
          hist = StaticArray(UInt32, 2048).new(0_u32)
          hptr = hist.to_unsafe

          begin
            ka_buf = Arrow::AlignedBuffer.allocate(max_m.to_i64 * sizeof(UInt64), pool: @pool, zero: false)
            kb_buf = Arrow::AlignedBuffer.allocate(max_m.to_i64 * sizeof(UInt64), pool: @pool, zero: false)
            ia_buf = Arrow::AlignedBuffer.allocate(max_m.to_i64 * sizeof(Int32), pool: @pool, zero: false)
            ib_buf = Arrow::AlignedBuffer.allocate(max_m.to_i64 * sizeof(Int32), pool: @pool, zero: false)
            if has_nulls
              null_buf = Arrow::AlignedBuffer.allocate(max_m.to_i64 * sizeof(Int32), pool: @pool, zero: false)
            end

            ka_init = ka_buf.as_ptr(UInt64)
            kb_init = kb_buf.as_ptr(UInt64)
            ia_init = ia_buf.as_ptr(Int32)
            ib_init = ib_buf.as_ptr(Int32)
            nptr = null_buf ? null_buf.as_ptr(Int32) : Pointer(Int32).null

            partitions.each do |rows|
              m = rows.size
              next if m <= 1
              rptr = rows.to_unsafe

              if m < 64
                # Small partition: fast insertion sort on packed keys
                ka = ka_init
                ia = ia_init
                nn = 0
                nc = 0
                if has_nulls
                  vbm = valid.not_nil!
                  i = 0
                  while i < m
                    r = rptr[i]
                    if vbm.null?(r)
                      nptr[nc] = r
                      nc += 1
                    else
                      ka[nn] = yield vptr[r]
                      ia[nn] = r
                      nn += 1
                    end
                    i += 1
                  end
                else
                  i = 0
                  while i < m
                    r = rptr[i]
                    ka[i] = yield vptr[r]
                    ia[i] = r
                    i += 1
                  end
                  nn = m
                end
                j = 1
                while j < nn
                  kv = ka[j]
                  rv = ia[j]
                  p = j - 1
                  while p >= 0 && ka[p] > kv
                    ka[p + 1] = ka[p]
                    ia[p + 1] = ia[p]
                    p -= 1
                  end
                  ka[p + 1] = kv
                  ia[p + 1] = rv
                  j += 1
                end
                if nc == 0
                  Arrow::AlignedLibC.memcpy(rptr.as(Void*), ia.as(Void*), (nn.to_i64 * sizeof(Int32)).to_u64)
                elsif nulls_first
                  Arrow::AlignedLibC.memcpy(rptr.as(Void*), nptr.as(Void*), (nc.to_i64 * sizeof(Int32)).to_u64)
                  Arrow::AlignedLibC.memcpy((rptr + nc).as(Void*), ia.as(Void*), (nn.to_i64 * sizeof(Int32)).to_u64) if nn > 0
                else
                  Arrow::AlignedLibC.memcpy(rptr.as(Void*), ia.as(Void*), (nn.to_i64 * sizeof(Int32)).to_u64) if nn > 0
                  Arrow::AlignedLibC.memcpy((rptr + nn).as(Void*), nptr.as(Void*), (nc.to_i64 * sizeof(Int32)).to_u64)
                end
                next
              end

              Arrow::AlignedLibC.memset(hptr.as(Void*), 0, (2048 * sizeof(UInt32)).to_u64)
              ka = ka_init
              kb = kb_init
              ia = ia_init
              ib = ib_init
              nn = 0
              nc = 0

              if has_nulls
                vbm = valid.not_nil!
                i = 0
                while i < m
                  r = rptr[i]
                  if vbm.null?(r)
                    nptr[nc] = r
                    nc += 1
                  else
                    k = yield vptr[r]
                    ka[nn] = k
                    ia[nn] = r
                    hptr[(k & 0xFF_u64).to_i32] += 1_u32
                    hptr[256 + ((k >> 8) & 0xFF_u64).to_i32] += 1_u32
                    hptr[512 + ((k >> 16) & 0xFF_u64).to_i32] += 1_u32
                    hptr[768 + ((k >> 24) & 0xFF_u64).to_i32] += 1_u32
                    hptr[1024 + ((k >> 32) & 0xFF_u64).to_i32] += 1_u32
                    hptr[1280 + ((k >> 40) & 0xFF_u64).to_i32] += 1_u32
                    hptr[1536 + ((k >> 48) & 0xFF_u64).to_i32] += 1_u32
                    hptr[1792 + ((k >> 56) & 0xFF_u64).to_i32] += 1_u32
                    nn += 1
                  end
                  i += 1
                end
              else
                i = 0
                while i < m
                  r = rptr[i]
                  k = yield vptr[r]
                  ka[i] = k
                  ia[i] = r
                  hptr[(k & 0xFF_u64).to_i32] += 1_u32
                  hptr[256 + ((k >> 8) & 0xFF_u64).to_i32] += 1_u32
                  hptr[512 + ((k >> 16) & 0xFF_u64).to_i32] += 1_u32
                  hptr[768 + ((k >> 24) & 0xFF_u64).to_i32] += 1_u32
                  hptr[1024 + ((k >> 32) & 0xFF_u64).to_i32] += 1_u32
                  hptr[1280 + ((k >> 40) & 0xFF_u64).to_i32] += 1_u32
                  hptr[1536 + ((k >> 48) & 0xFF_u64).to_i32] += 1_u32
                  hptr[1792 + ((k >> 56) & 0xFF_u64).to_i32] += 1_u32
                  i += 1
                end
                nn = m
              end

              if nn > 1
                nn_u32 = nn.to_u32
                pass = 0
                while pass < 8
                  shift = pass * 8
                  base = hptr + (pass * 256)
                  first_byte = ((ka[0] >> shift) & 0xFF_u64).to_i32
                  if base[first_byte] == nn_u32
                    pass += 1
                    next
                  end
                  sum = 0_u32
                  b = 0
                  while b < 256
                    c = base[b]
                    base[b] = sum
                    sum += c
                    b += 1
                  end
                  i = 0
                  while i < nn
                    k = ka[i]
                    bucket = ((k >> shift) & 0xFF_u64).to_i32
                    pos = base[bucket]
                    base[bucket] = pos + 1_u32
                    kb[pos] = k
                    ib[pos] = ia[i]
                    i += 1
                  end
                  ka, kb = kb, ka
                  ia, ib = ib, ia
                  pass += 1
                end
              end

              if nc == 0
                Arrow::AlignedLibC.memcpy(rptr.as(Void*), ia.as(Void*), (nn.to_i64 * sizeof(Int32)).to_u64)
              elsif nulls_first
                Arrow::AlignedLibC.memcpy(rptr.as(Void*), nptr.as(Void*), (nc.to_i64 * sizeof(Int32)).to_u64)
                Arrow::AlignedLibC.memcpy((rptr + nc).as(Void*), ia.as(Void*), (nn.to_i64 * sizeof(Int32)).to_u64) if nn > 0
              else
                Arrow::AlignedLibC.memcpy(rptr.as(Void*), ia.as(Void*), (nn.to_i64 * sizeof(Int32)).to_u64) if nn > 0
                Arrow::AlignedLibC.memcpy((rptr + nn).as(Void*), nptr.as(Void*), (nc.to_i64 * sizeof(Int32)).to_u64)
              end
            end
          ensure
            ka_buf.try(&.release)
            kb_buf.try(&.release)
            ia_buf.try(&.release)
            ib_buf.try(&.release)
            null_buf.try(&.release)
          end
        end

        # Sorts each partition in place using off-GC 4-pass 8-bit LSD radix sort
        # over 32-bit sortable keys derived from `col`.
        private def radix_sort_partitions_32(
          partitions : RowPartitions,
          col : Arrow::PrimitiveArray(T),
          asc : Bool,
          nulls_first : Bool,
          &to_key : T -> UInt32
        ) : Nil forall T
          max_m = 0
          partitions.each { |r| max_m = r.size if r.size > max_m }
          return if max_m <= 1

          vptr = col.values_ptr
          valid = col.validity
          has_nulls = !valid.nil? && col.null_count > 0

          ka_buf : Arrow::AlignedBuffer? = nil
          kb_buf : Arrow::AlignedBuffer? = nil
          ia_buf : Arrow::AlignedBuffer? = nil
          ib_buf : Arrow::AlignedBuffer? = nil
          null_buf : Arrow::AlignedBuffer? = nil
          hist = StaticArray(UInt32, 1024).new(0_u32)
          hptr = hist.to_unsafe

          begin
            ka_buf = Arrow::AlignedBuffer.allocate(max_m.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
            kb_buf = Arrow::AlignedBuffer.allocate(max_m.to_i64 * sizeof(UInt32), pool: @pool, zero: false)
            ia_buf = Arrow::AlignedBuffer.allocate(max_m.to_i64 * sizeof(Int32), pool: @pool, zero: false)
            ib_buf = Arrow::AlignedBuffer.allocate(max_m.to_i64 * sizeof(Int32), pool: @pool, zero: false)
            if has_nulls
              null_buf = Arrow::AlignedBuffer.allocate(max_m.to_i64 * sizeof(Int32), pool: @pool, zero: false)
            end

            ka_init = ka_buf.as_ptr(UInt32)
            kb_init = kb_buf.as_ptr(UInt32)
            ia_init = ia_buf.as_ptr(Int32)
            ib_init = ib_buf.as_ptr(Int32)
            nptr = null_buf ? null_buf.as_ptr(Int32) : Pointer(Int32).null

            partitions.each do |rows|
              m = rows.size
              next if m <= 1
              rptr = rows.to_unsafe
              Arrow::AlignedLibC.memset(hptr.as(Void*), 0, (1024 * sizeof(UInt32)).to_u64)
              ka = ka_init
              kb = kb_init
              ia = ia_init
              ib = ib_init
              nn = 0
              nc = 0

              if has_nulls
                vbm = valid.not_nil!
                i = 0
                while i < m
                  r = rptr[i]
                  if vbm.null?(r)
                    nptr[nc] = r
                    nc += 1
                  else
                    k = yield vptr[r]
                    ka[nn] = k
                    ia[nn] = r
                    hptr[(k & 0xFF_u32).to_i32] += 1_u32
                    hptr[256 + ((k >> 8) & 0xFF_u32).to_i32] += 1_u32
                    hptr[512 + ((k >> 16) & 0xFF_u32).to_i32] += 1_u32
                    hptr[768 + ((k >> 24) & 0xFF_u32).to_i32] += 1_u32
                    nn += 1
                  end
                  i += 1
                end
              else
                i = 0
                while i < m
                  r = rptr[i]
                  k = yield vptr[r]
                  ka[i] = k
                  ia[i] = r
                  hptr[(k & 0xFF_u32).to_i32] += 1_u32
                  hptr[256 + ((k >> 8) & 0xFF_u32).to_i32] += 1_u32
                  hptr[512 + ((k >> 16) & 0xFF_u32).to_i32] += 1_u32
                  hptr[768 + ((k >> 24) & 0xFF_u32).to_i32] += 1_u32
                  i += 1
                end
                nn = m
              end

              if nn > 1
                nn_u32 = nn.to_u32
                pass = 0
                while pass < 4
                  shift = pass * 8
                  base = hptr + (pass * 256)
                  first_byte = ((ka[0] >> shift) & 0xFF_u32).to_i32
                  if base[first_byte] == nn_u32
                    pass += 1
                    next
                  end
                  sum = 0_u32
                  b = 0
                  while b < 256
                    c = base[b]
                    base[b] = sum
                    sum += c
                    b += 1
                  end
                  i = 0
                  while i < nn
                    k = ka[i]
                    bucket = ((k >> shift) & 0xFF_u32).to_i32
                    pos = base[bucket]
                    base[bucket] = pos + 1_u32
                    kb[pos] = k
                    ib[pos] = ia[i]
                    i += 1
                  end
                  ka, kb = kb, ka
                  ia, ib = ib, ia
                  pass += 1
                end
              end

              if nc == 0
                Arrow::AlignedLibC.memcpy(rptr.as(Void*), ia.as(Void*), (nn.to_i64 * sizeof(Int32)).to_u64)
              elsif nulls_first
                Arrow::AlignedLibC.memcpy(rptr.as(Void*), nptr.as(Void*), (nc.to_i64 * sizeof(Int32)).to_u64)
                Arrow::AlignedLibC.memcpy((rptr + nc).as(Void*), ia.as(Void*), (nn.to_i64 * sizeof(Int32)).to_u64) if nn > 0
              else
                Arrow::AlignedLibC.memcpy(rptr.as(Void*), ia.as(Void*), (nn.to_i64 * sizeof(Int32)).to_u64) if nn > 0
                Arrow::AlignedLibC.memcpy((rptr + nn).as(Void*), nptr.as(Void*), (nc.to_i64 * sizeof(Int32)).to_u64)
              end
            end
          ensure
            ka_buf.try(&.release)
            kb_buf.try(&.release)
            ia_buf.try(&.release)
            ib_buf.try(&.release)
            null_buf.try(&.release)
          end
        end

        # Groups row indices of `batch` into `RowPartitions` by evaluating `part_exprs`.
        private def build_partitions(
          batch : Arrow::RecordBatch,
          part_exprs : Array(PhysicalExpr),
        ) : RowPartitions
          n = batch.row_count
          return RowPartitions.single(n) if part_exprs.empty?

          part_cols = Array(Arrow::ColumnArray).new(part_exprs.size)
          begin
            part_exprs.each do |pe|
              raw = pe.evaluate(batch, @pool)
              dense_col = QueryFlow.materialize_if_constant(raw, @pool)
              raw.release unless dense_col.same?(raw)
              part_cols << dense_col
            end

            if part_cols.size == 1 && (ucol = part_cols[0].as?(Arrow::Utf8ViewArray))
              return build_partitions_utf8(ucol, n)
            end

            tbl = QueryFlow::FlatGroupTable.new(Math.max(16, n // 4), pool: @pool)
            group_ids = Slice(Int32).new(n)
            begin
              encoded = Arrow::RowEncoder.encode(part_cols, n, @pool)
              begin
                n.times do |r|
                  ptr = encoded.row_ptr(r)
                  len = encoded.row_len(r)
                  group_ids[r], _ = tbl.find_or_insert(ptr, len, Arrow::RowEncoder.hash_bytes(ptr, len))
                end
              ensure
                encoded.release
              end
              RowPartitions.new(group_ids, tbl.group_count)
            ensure
              tbl.release
            end
          ensure
            part_cols.each(&.release)
          end
        end

        # Fast 2-pass exact-capacity partition builder for single Utf8ViewArray keys:
        # bypasses RowEncoder completely using a 64-slot stack cache (with inline word
        # mixing so shared-prefix keys like "svc-alpha"/"svc-gamma" never thrash).
        private def build_partitions_utf8(col : Arrow::Utf8ViewArray, n : Int32) : RowPartitions
          group_ids = Slice(Int32).new(n)
          tbl = QueryFlow::FlatGroupTable.new(64, pool: @pool)
          begin
            gids_ptr = group_ids.to_unsafe
            null_byte = 0_u8
            null_hash = Arrow::RowEncoder.hash_bytes(pointerof(null_byte), 1)
            has_nulls = col.null_count > 0
            vptr = col.views_ptr

            cache_v = StaticArray(Arrow::StringView, 64).new(Arrow::StringView.new)
            cache_ptr = StaticArray(Pointer(UInt8), 64).new(Pointer(UInt8).null)
            cache_gid = StaticArray(Int32, 64).new(-1)
            cache_rr = StaticArray(UInt8, 32).new(0_u8)
            cv_ptr = cache_v.to_unsafe
            cp_ptr = cache_ptr.to_unsafe
            cg_ptr = cache_gid.to_unsafe
            crr_ptr = cache_rr.to_unsafe

            r = 0
            while r < n
              if has_nulls && col.null?(r)
                gid, _ = tbl.find_or_insert(pointerof(null_byte), 1, null_hash)
                gids_ptr[r] = gid
                r += 1
                next
              end

              sv = vptr[r]
              hkey = if sv.length <= Arrow::StringView::INLINE_MAX_LEN
                       (sv.prefix ^ sv.word_a.to_u32! ^ sv.word_b.to_u32! ^ sv.length.to_u32) &* 0x9e3779b1_u32
                     else
                       (sv.prefix ^ sv.length.to_u32) &* 0x9e3779b1_u32
                     end
              set_idx = (hkey >> 27).to_i32
              base = set_idx << 1

              matched = -1
              cg0 = cg_ptr[base]
              if cg0 >= 0
                cv0 = cv_ptr[base]
                if sv.length == cv0.length && sv.prefix == cv0.prefix
                  if sv.word_a == cv0.word_a && sv.word_b == cv0.word_b
                    matched = cg0
                  elsif sv.length > Arrow::StringView::INLINE_MAX_LEN
                    raw = col.raw_bytes(r)
                    if Arrow::AlignedLibC.memcmp((raw.to_unsafe + 4).as(Void*), (cp_ptr[base] + 4).as(Void*), (sv.length - 4).to_u64) == 0
                      matched = cg0
                    end
                  end
                end
                if matched < 0
                  cg1 = cg_ptr[base + 1]
                  if cg1 >= 0
                    cv1 = cv_ptr[base + 1]
                    if sv.length == cv1.length && sv.prefix == cv1.prefix
                      if sv.word_a == cv1.word_a && sv.word_b == cv1.word_b
                        matched = cg1
                      elsif sv.length > Arrow::StringView::INLINE_MAX_LEN
                        raw = col.raw_bytes(r)
                        if Arrow::AlignedLibC.memcmp((raw.to_unsafe + 4).as(Void*), (cp_ptr[base + 1] + 4).as(Void*), (sv.length - 4).to_u64) == 0
                          matched = cg1
                        end
                      end
                    end
                  end
                end
              end

              if matched >= 0
                gids_ptr[r] = matched
                r += 1
                next
              end

              raw = col.raw_bytes(r)
              slen = raw.size
              rptr = raw.to_unsafe
              h = Arrow::RowEncoder.hash_utf8_key(rptr, slen)
              gid, _ = tbl.find_or_insert_utf8(rptr, slen, h)
              gids_ptr[r] = gid

              victim = if cg0 < 0
                         base
                       elsif cg_ptr[base + 1] < 0
                         base + 1
                       else
                         rr = crr_ptr[set_idx]
                         crr_ptr[set_idx] = rr ^ 1_u8
                         base + rr.to_i32
                       end
              cv_ptr[victim] = sv
              cp_ptr[victim] = rptr
              cg_ptr[victim] = gid
              r += 1
            end

            RowPartitions.new(group_ids, tbl.group_count)
          ensure
            tbl.release
          end
        end

        # Evaluates the specific window function in `spec` across sorted `partitions`
        # and returns the resulting `n`-row `Arrow::ColumnArray`.
        private def eval_function(
          spec : PhysicalWindowSpec,
          partitions : RowPartitions,
          order_cols : Array(Arrow::ColumnArray),
          arg_cols : Array(Arrow::ColumnArray),
          n : Int32,
        ) : Arrow::ColumnArray
          has_order = !spec.order_by.empty?

          case spec.func
          when .row_number?
            buf = Arrow::AlignedBuffer.allocate(n * sizeof(Int64), pool: @pool, zero: false)
            ptr = buf.as_ptr(Int64)
            partitions.each do |rows|
              rows.each_with_index { |row_idx, pos| ptr[row_idx] = (pos + 1).to_i64 }
            end
            Arrow::Int64Array.new(buf, n, nil)
          when .rank?, .dense_rank?
            buf = Arrow::AlignedBuffer.allocate(n * sizeof(Int64), pool: @pool, zero: false)
            ptr = buf.as_ptr(Int64)
            is_dense = spec.func.dense_rank?
            partitions.each do |rows|
              rank = 0_i64
              rows.each_with_index do |row_idx, pos|
                if pos == 0
                  rank = 1_i64
                elsif !has_order || compare_order_rows(order_cols, spec.order_by, rows[pos - 1], row_idx) != 0
                  rank = is_dense ? (rank + 1_i64) : (pos + 1).to_i64
                end
                ptr[row_idx] = rank
              end
            end
            Arrow::Int64Array.new(buf, n, nil)
          when .ntile?
            buckets = spec.args.empty? ? 1_i64 : read_i64(arg_cols[0], 0)
            if buckets <= 0_i64
              raise ExecutionError.new("NTILE bucket count must be positive, got #{buckets}")
            end
            buf = Arrow::AlignedBuffer.allocate(n * sizeof(Int64), pool: @pool, zero: false)
            ptr = buf.as_ptr(Int64)
            partitions.each do |rows|
              m = rows.size.to_i64
              base = m // buckets
              rem = m % buckets
              bucket = 1_i64
              in_bucket = 0_i64
              bucket_cap = base + (bucket <= rem ? 1_i64 : 0_i64)
              rows.each do |row_idx|
                while in_bucket >= bucket_cap && bucket < buckets
                  bucket += 1_i64
                  in_bucket = 0_i64
                  bucket_cap = base + (bucket <= rem ? 1_i64 : 0_i64)
                end
                ptr[row_idx] = bucket
                in_bucket += 1_i64
              end
            end
            Arrow::Int64Array.new(buf, n, nil)
          when .percent_rank?
            buf = Arrow::AlignedBuffer.allocate(n * sizeof(Float64), pool: @pool, zero: false)
            ptr = buf.as_ptr(Float64)
            partitions.each do |rows|
              m = rows.size
              if m <= 1
                rows.each { |r| ptr[r] = 0.0 }
                next
              end
              denom = (m - 1).to_f64
              rank = 0_i64
              rows.each_with_index do |row_idx, pos|
                if pos == 0
                  rank = 1_i64
                elsif !has_order || compare_order_rows(order_cols, spec.order_by, rows[pos - 1], row_idx) != 0
                  rank = (pos + 1).to_i64
                end
                ptr[row_idx] = (rank - 1_i64).to_f64 / denom
              end
            end
            Arrow::Float64Array.new(buf, n, nil)
          when .cume_dist?
            buf = Arrow::AlignedBuffer.allocate(n * sizeof(Float64), pool: @pool, zero: false)
            ptr = buf.as_ptr(Float64)
            partitions.each do |rows|
              m = rows.size
              next if m == 0
              mf = m.to_f64
              pos = 0
              while pos < m
                peer_end = pos
                if has_order
                  while peer_end + 1 < m && compare_order_rows(order_cols, spec.order_by, rows[peer_end + 1], rows[pos]) == 0
                    peer_end += 1
                  end
                else
                  peer_end = m - 1
                end
                dist = (peer_end + 1).to_f64 / mf
                k = pos
                while k <= peer_end
                  ptr[rows[k]] = dist
                  k += 1
                end
                pos = peer_end + 1
              end
            end
            Arrow::Float64Array.new(buf, n, nil)
          when .lag?, .lead?
            offset = if spec.args.size >= 2
                       read_i64(arg_cols[1], 0).to_i32
                     else
                       1
                     end
            delta = spec.func.lag? ? -offset : offset
            default_col = spec.args.size >= 3 ? arg_cols[2] : nil
            gather_idx = Array(Int32).new(n, -1)
            partitions.each do |rows|
              @cancellation.check!
              rows.each_with_index do |row_idx, pos|
                src_pos = pos + delta
                if src_pos >= 0 && src_pos < rows.size
                  gather_idx[row_idx] = rows[src_pos]
                end
              end
            end
            if dcol = default_col
              eval_lag_lead_with_default(arg_cols[0], dcol, gather_idx, n)
            else
              Arrow::Kernels.take_nullable(arg_cols[0], gather_idx, @pool)
            end
          when .count_all?, .count?
            src = spec.func.count? ? arg_cols[0] : nil
            if frame = spec.frame
              eval_window_count_framed(src, partitions, order_cols, spec.order_by, frame, n)
            else
              buf = Arrow::AlignedBuffer.allocate(n * sizeof(Int64), pool: @pool, zero: false)
              ptr = buf.as_ptr(Int64)
              partitions.each do |rows|
                @cancellation.check!
                if has_order
                  # SQL standard default frame with ORDER BY: RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                  running = 0_i64
                  pos = 0
                  m = rows.size
                  while pos < m
                    peer_end = pos
                    while peer_end + 1 < m && compare_order_rows(order_cols, spec.order_by, rows[peer_end + 1], rows[pos]) == 0
                      peer_end += 1
                    end
                    k = pos
                    while k <= peer_end
                      running += 1_i64 if src.nil? || src.valid?(rows[k])
                      k += 1
                    end
                    k = pos
                    while k <= peer_end
                      ptr[rows[k]] = running
                      k += 1
                    end
                    pos = peer_end + 1
                  end
                else
                  total = 0_i64
                  rows.each { |r| total += 1_i64 if src.nil? || src.valid?(r) }
                  rows.each { |r| ptr[r] = total }
                end
              end
              Arrow::Int64Array.new(buf, n, nil)
            end
          when .sum?
            if (dec = arg_cols[0]).is_a?(Arrow::Decimal128Array)
              eval_window_decimal_sum(dec, spec.output_type, partitions, order_cols, spec.order_by, spec.frame, has_order, n)
            elsif frame = spec.frame
              eval_window_sum_framed(arg_cols[0], spec.output_type, partitions, order_cols, spec.order_by, frame, n)
            else
              eval_window_sum(arg_cols[0], spec.output_type, partitions, order_cols, spec.order_by, has_order, n)
            end
          when .avg?
            if frame = spec.frame
              eval_window_avg_framed(arg_cols[0], partitions, order_cols, spec.order_by, frame, n)
            else
              eval_window_avg(arg_cols[0], partitions, order_cols, spec.order_by, has_order, n)
            end
          when .min?, .max?
            eval_window_minmax(arg_cols[0], spec.func.min?, partitions, order_cols, spec.order_by, spec.frame, has_order, n)
          when .first_value?, .last_value?
            is_first = spec.func.first_value?
            gather_idx = Array(Int32).new(n, -1)
            partitions.each do |rows|
              @cancellation.check!
              m = rows.size
              rows.each_with_index do |row_idx, pos|
                lo, hi = if frame = spec.frame
                           frame_range_for(rows, pos, order_cols, spec.order_by, frame)
                         elsif has_order
                           # Default SQL window frame with ORDER BY is RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                           p = pos
                           while p + 1 < m && compare_order_rows(order_cols, spec.order_by, rows[p + 1], row_idx) == 0
                             p += 1
                           end
                           {0, p}
                         else
                           {0, m - 1}
                         end
                if lo <= hi && lo >= 0 && hi < m
                  gather_idx[row_idx] = is_first ? rows[lo] : rows[hi]
                end
              end
            end
            Arrow::Kernels.take_nullable(arg_cols[0], gather_idx, @pool)
          when .nth_value?
            nth = spec.args.size >= 2 ? read_i64(arg_cols[1], 0) : 1_i64
            gather_idx = Array(Int32).new(n, -1)
            if nth >= 1_i64
              partitions.each do |rows|
                @cancellation.check!
                m = rows.size
                rows.each_with_index do |row_idx, pos|
                  lo, hi = if frame = spec.frame
                             frame_range_for(rows, pos, order_cols, spec.order_by, frame)
                           elsif has_order
                             p = pos
                             while p + 1 < m && compare_order_rows(order_cols, spec.order_by, rows[p + 1], row_idx) == 0
                               p += 1
                             end
                             {0, p}
                           else
                             {0, m - 1}
                           end
                  target_pos = lo.to_i64 + (nth - 1_i64)
                  if lo <= hi && target_pos >= lo.to_i64 && target_pos <= hi.to_i64 && target_pos < m.to_i64
                    gather_idx[row_idx] = rows[target_pos.to_i32]
                  end
                end
              end
            end
            Arrow::Kernels.take_nullable(arg_cols[0], gather_idx, @pool)
          when .udf?
            udwf = spec.udwf || raise UnsupportedError.new("Missing WindowUDF implementation")
            return ScalarValue.null(spec.output_type).to_array(0, @pool) if n == 0
            part_outputs = Array(Arrow::ColumnArray).new(partitions.size)
            scatter_pos = Array(UInt32).new(n, 0_u32)
            flat_offset = 0_u32
            begin
              partitions.each do |rows|
                @cancellation.check!
                res = udwf.evaluate_partition(arg_cols, rows.to_a, @pool)
                part_outputs << res
                rows.each_with_index do |row_idx, local_i|
                  scatter_pos[row_idx] = flat_offset + local_i.to_u32
                end
                flat_offset += rows.size.to_u32
              end
              merged = Arrow::Kernels.concat_arrays(part_outputs, @pool)
              begin
                sel = Arrow::SelectionVector.from_indices(scatter_pos, pool: @pool)
                begin
                  Arrow::Kernels.take(merged, sel, @pool)
                ensure
                  sel.release
                end
              ensure
                merged.release
              end
            ensure
              part_outputs.each(&.release)
            end
          else
            raise UnsupportedError.new("WindowExec does not support #{spec.func} yet")
          end
        end

        # Computes the inclusive `{lo, hi}` position range within `rows` for row position `pos`
        # under the specified `ROWS` or `RANGE` window `frame`.
        private def frame_range_for(
          rows : Slice(Int32),
          pos : Int32,
          order_cols : Array(Arrow::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SqlParser::SqlWindowFrame,
        ) : {Int32, Int32}
          m = rows.size
          if frame.units.rows?
            lo = case frame.start_bound.kind
                 when .unbounded_preceding? then 0
                 when .preceding?           then Math.max(0, pos - (frame.start_bound.offset || 0_i64).to_i32)
                 when .current_row?         then pos
                 when .following?           then pos + (frame.start_bound.offset || 0_i64).to_i32
                 when .unbounded_following? then m - 1
                 else                            0
                 end
            hi = case frame.end_bound.kind
                 when .unbounded_preceding? then 0
                 when .preceding?           then pos - (frame.end_bound.offset || 0_i64).to_i32
                 when .current_row?         then pos
                 when .following?           then Math.min(m - 1, pos + (frame.end_bound.offset || 0_i64).to_i32)
                 when .unbounded_following? then m - 1
                 else                            m - 1
                 end
            return {lo, hi}
          end

          # RANGE frame bounds (NULL-safe and exact Int128 arithmetic for integers/timestamps)
          if order_by.empty?
            return {0, m - 1}
          end
          cur_row = rows[pos]
          ord_col = order_cols[0]
          cur_is_null = ord_col.null?(cur_row)
          asc = order_by[0].asc?
          use_int = !ord_col.data_type.float?

          lo = case frame.start_bound.kind
               when .unbounded_preceding? then 0
               when .current_row?
                 p = pos
                 while p > 0 && compare_order_rows(order_cols, order_by, rows[p - 1], cur_row) == 0
                   p -= 1
                 end
                 p
               when .preceding?
                 if cur_is_null
                   p = pos
                   while p > 0 && ord_col.null?(rows[p - 1])
                     p -= 1
                   end
                   p
                 elsif use_int
                   off_i = (frame.start_bound.offset || 0_i64).to_i128
                   cur_i = read_i128(ord_col, cur_row)
                   bound_i = asc ? (cur_i - off_i) : (cur_i + off_i)
                   p = 0
                   while p < m
                     r = rows[p]
                     if !ord_col.null?(r)
                       rv = read_i128(ord_col, r)
                       break if asc ? (rv >= bound_i) : (rv <= bound_i)
                     end
                     p += 1
                   end
                   p
                 else
                   off = (frame.start_bound.offset || 0_i64).to_f64
                   cur_v = read_f64(ord_col, cur_row)
                   p = 0
                   while p < m
                     r = rows[p]
                     if !ord_col.null?(r)
                       rv = read_f64(ord_col, r)
                       break if asc ? (rv >= cur_v - off) : (rv <= cur_v + off)
                     end
                     p += 1
                   end
                   p
                 end
               when .following?
                 if cur_is_null
                   p = pos
                   while p > 0 && ord_col.null?(rows[p - 1])
                     p -= 1
                   end
                   p
                 elsif use_int
                   off_i = (frame.start_bound.offset || 0_i64).to_i128
                   cur_i = read_i128(ord_col, cur_row)
                   bound_i = asc ? (cur_i + off_i) : (cur_i - off_i)
                   p = pos
                   while p < m
                     r = rows[p]
                     if !ord_col.null?(r)
                       rv = read_i128(ord_col, r)
                       break if asc ? (rv >= bound_i) : (rv <= bound_i)
                     end
                     p += 1
                   end
                   p
                 else
                   off = (frame.start_bound.offset || 0_i64).to_f64
                   cur_v = read_f64(ord_col, cur_row)
                   p = pos
                   while p < m
                     r = rows[p]
                     if !ord_col.null?(r)
                       rv = read_f64(ord_col, r)
                       break if asc ? (rv >= cur_v + off) : (rv <= cur_v - off)
                     end
                     p += 1
                   end
                   p
                 end
               else
                 m - 1
               end

          hi = case frame.end_bound.kind
               when .unbounded_following? then m - 1
               when .current_row?
                 p = pos
                 while p + 1 < m && compare_order_rows(order_cols, order_by, rows[p + 1], cur_row) == 0
                   p += 1
                 end
                 p
               when .preceding?
                 if cur_is_null
                   p = pos
                   while p + 1 < m && ord_col.null?(rows[p + 1])
                     p += 1
                   end
                   p
                 elsif use_int
                   off_i = (frame.end_bound.offset || 0_i64).to_i128
                   cur_i = read_i128(ord_col, cur_row)
                   bound_i = asc ? (cur_i - off_i) : (cur_i + off_i)
                   p = pos
                   while p >= 0
                     r = rows[p]
                     if !ord_col.null?(r)
                       rv = read_i128(ord_col, r)
                       break if asc ? (rv <= bound_i) : (rv >= bound_i)
                     end
                     p -= 1
                   end
                   p
                 else
                   off = (frame.end_bound.offset || 0_i64).to_f64
                   cur_v = read_f64(ord_col, cur_row)
                   p = pos
                   while p >= 0
                     r = rows[p]
                     if !ord_col.null?(r)
                       rv = read_f64(ord_col, r)
                       break if asc ? (rv <= cur_v - off) : (rv >= cur_v + off)
                     end
                     p -= 1
                   end
                   p
                 end
               when .following?
                 if cur_is_null
                   p = pos
                   while p + 1 < m && ord_col.null?(rows[p + 1])
                     p += 1
                   end
                   p
                 elsif use_int
                   off_i = (frame.end_bound.offset || 0_i64).to_i128
                   cur_i = read_i128(ord_col, cur_row)
                   bound_i = asc ? (cur_i + off_i) : (cur_i - off_i)
                   p = pos
                   while p + 1 < m
                     r = rows[p + 1]
                     break if ord_col.null?(r)
                     rv = read_i128(ord_col, r)
                     break unless asc ? (rv <= bound_i) : (rv >= bound_i)
                     p += 1
                   end
                   p
                 else
                   off = (frame.end_bound.offset || 0_i64).to_f64
                   cur_v = read_f64(ord_col, cur_row)
                   p = pos
                   while p + 1 < m
                     r = rows[p + 1]
                     break if ord_col.null?(r)
                     rv = read_f64(ord_col, r)
                     break unless asc ? (rv <= cur_v + off) : (rv >= cur_v - off)
                     p += 1
                   end
                   p
                 end
               else
                 0
               end

          {lo, hi}
        end

        # Evaluates `LAG`/`LEAD` using `gather_idx`, substituting values from `default_col`
        # wherever `gather_idx[r] < 0`.
        private def eval_lag_lead_with_default(
          src : Arrow::ColumnArray,
          default_col : Arrow::ColumnArray,
          gather_idx : Array(Int32),
          n : Int32,
        ) : Arrow::ColumnArray
          case src
          when Arrow::Int8Array    then lag_default_prim(Int8, src, default_col, gather_idx, n)
          when Arrow::Int16Array   then lag_default_prim(Int16, src, default_col, gather_idx, n)
          when Arrow::Int32Array   then lag_default_prim(Int32, src, default_col, gather_idx, n)
          when Arrow::Int64Array   then lag_default_prim(Int64, src, default_col, gather_idx, n)
          when Arrow::UInt8Array   then lag_default_prim(UInt8, src, default_col, gather_idx, n)
          when Arrow::UInt16Array  then lag_default_prim(UInt16, src, default_col, gather_idx, n)
          when Arrow::UInt32Array  then lag_default_prim(UInt32, src, default_col, gather_idx, n)
          when Arrow::UInt64Array  then lag_default_prim(UInt64, src, default_col, gather_idx, n)
          when Arrow::Float32Array then lag_default_prim(Float32, src, default_col, gather_idx, n)
          when Arrow::Float64Array then lag_default_prim(Float64, src, default_col, gather_idx, n)
          when Arrow::BooleanArray
            words = Arrow::ValidityBitmap.words_for_bits(n)
            val_buf = Arrow::AlignedBuffer.allocate(words * 8, pool: @pool, zero: true)
            val_ptr = val_buf.data_ptr
            vb = Arrow::ValidityBitmapBuilder.new(n, pool: @pool)
            d_arr = default_col.as(Arrow::BooleanArray)
            n.times do |r|
              g = gather_idx[r]
              if g >= 0
                if src.valid?(g)
                  val_ptr[r >> 3] |= (1_u8 << (r & 7)) if src.raw_value(g)
                  vb.append(true)
                else
                  vb.append(false)
                end
              elsif d_arr.valid?(r)
                val_ptr[r >> 3] |= (1_u8 << (r & 7)) if d_arr.raw_value(r)
                vb.append(true)
              else
                vb.append(false)
              end
            end
            Arrow::BooleanArray.new(Arrow::ValidityBitmap.new(val_buf, 0, n), vb.finish, n)
          when Arrow::Utf8ViewArray
            builder = Arrow::Utf8ViewArrayBuilder.new(n, pool: @pool)
            d_arr = default_col.as(Arrow::Utf8ViewArray)
            begin
              n.times do |r|
                g = gather_idx[r]
                if g >= 0
                  src.valid?(g) ? builder.append_bytes(src.raw_bytes(g)) : builder.append_null
                else
                  d_arr.valid?(r) ? builder.append_bytes(d_arr.raw_bytes(r)) : builder.append_null
                end
              end
              builder.finish
            rescue ex
              builder.release
              raise ex
            end
          when Arrow::BinaryViewArray
            builder = Arrow::BinaryViewArrayBuilder.new(n, pool: @pool)
            d_arr = default_col.as(Arrow::BinaryViewArray)
            begin
              n.times do |r|
                g = gather_idx[r]
                if g >= 0
                  src.valid?(g) ? builder.append_bytes(src.raw_bytes(g)) : builder.append_null
                else
                  d_arr.valid?(r) ? builder.append_bytes(d_arr.raw_bytes(r)) : builder.append_null
                end
              end
              builder.finish
            rescue ex
              builder.release
              raise ex
            end
          else
            raise UnsupportedError.new("LAG/LEAD default not supported for #{src.data_type}")
          end
        end

        # Typed primitive implementation of `LAG`/`LEAD` with a per-row fallback `default_col`.
        private def lag_default_prim(
          type : T.class,
          src : Arrow::PrimitiveArray(T),
          default_col : Arrow::ColumnArray,
          gather_idx : Array(Int32),
          n : Int32,
        ) : Arrow::PrimitiveArray(T) forall T
          buf = Arrow::AlignedBuffer.allocate(n * sizeof(T), pool: @pool, zero: true)
          out_ptr = buf.as_ptr(T)
          vb = Arrow::ValidityBitmapBuilder.new(n, pool: @pool)
          n.times do |r|
            g = gather_idx[r]
            if g >= 0
              if src.valid?(g)
                out_ptr[r] = src.raw_value(g)
                vb.append(true)
              else
                vb.append(false)
              end
            else
              if default_col.valid?(r)
                out_ptr[r] = read_prim_as(T, default_col, r)
                vb.append(true)
              else
                vb.append(false)
              end
            end
          end
          Arrow::PrimitiveArray(T).new(buf, n, vb.finish, src.data_type)
        end

        # Reads the non-null value at `row` from `col` and converts it to primitive type `T`.
        private def read_prim_as(type : T.class, col : Arrow::ColumnArray, row : Int32) : T forall T
          if col.is_a?(Arrow::PrimitiveArray(T))
            return col.raw_value(row)
          end
          {% if T == Float64 %}
            read_f64(col, row)
          {% elsif T == Float32 %}
            read_f64(col, row).to_f32
          {% elsif T == Int64 %}
            read_i64(col, row)
          {% elsif T == Int32 %}
            read_i64(col, row).to_i32
          {% elsif T == Int16 %}
            read_i64(col, row).to_i16
          {% elsif T == Int8 %}
            read_i64(col, row).to_i8
          {% elsif T == UInt64 %}
            read_i64(col, row).to_u64!
          {% elsif T == UInt32 %}
            read_i64(col, row).to_u32!
          {% elsif T == UInt16 %}
            read_i64(col, row).to_u16!
          {% else %}
            read_i64(col, row).to_u8!
          {% end %}
        end

        # Evaluates `COUNT(*)` or `COUNT(expr)` over explicit `frame` bounds for each row.
        private def eval_window_count_framed(
          src : Arrow::ColumnArray?,
          partitions : RowPartitions,
          order_cols : Array(Arrow::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SqlParser::SqlWindowFrame,
          n : Int32,
        ) : Arrow::Int64Array
          buf = Arrow::AlignedBuffer.allocate(n * sizeof(Int64), pool: @pool, zero: true)
          ptr = buf.as_ptr(Int64)
          partitions.each do |rows|
            @cancellation.check!
            rows.each_with_index do |row_idx, pos|
              lo, hi = frame_range_for(rows, pos, order_cols, order_by, frame)
              cnt = 0_i64
              k = lo
              while k <= hi && k < rows.size
                if k >= 0
                  r = rows[k]
                  cnt += 1_i64 if src.nil? || src.valid?(r)
                end
                k += 1
              end
              ptr[row_idx] = cnt
            end
          end
          Arrow::Int64Array.new(buf, n, nil)
        end

        # Evaluates `SUM(expr)` over explicit `frame` bounds for each row.
        private def eval_window_sum_framed(
          src : Arrow::ColumnArray,
          out_type : Arrow::DataType,
          partitions : RowPartitions,
          order_cols : Array(Arrow::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SqlParser::SqlWindowFrame,
          n : Int32,
        ) : Arrow::ColumnArray
          if out_type.kind.float64?
            buf = Arrow::AlignedBuffer.allocate(n * sizeof(Float64), pool: @pool, zero: true)
            ptr = buf.as_ptr(Float64)
            valid_flags = Array(Bool).new(n, false)
            partitions.each do |rows|
              @cancellation.check!
              rows.each_with_index do |row_idx, pos|
                lo, hi = frame_range_for(rows, pos, order_cols, order_by, frame)
                acc = 0.0
                seen = false
                k = lo
                while k <= hi && k < rows.size
                  if k >= 0 && src.valid?(rows[k])
                    acc += read_f64(src, rows[k])
                    seen = true
                  end
                  k += 1
                end
                if seen
                  ptr[row_idx] = acc
                  valid_flags[row_idx] = true
                end
              end
            end
            vb = valid_flags.all? ? nil : Arrow::ValidityBitmap.from_bools(valid_flags, pool: @pool)
            Arrow::Float64Array.new(buf, n, vb)
          else
            buf = Arrow::AlignedBuffer.allocate(n * sizeof(Int64), pool: @pool, zero: true)
            ptr = buf.as_ptr(Int64)
            valid_flags = Array(Bool).new(n, false)
            partitions.each do |rows|
              @cancellation.check!
              rows.each_with_index do |row_idx, pos|
                lo, hi = frame_range_for(rows, pos, order_cols, order_by, frame)
                acc = 0_i64
                seen = false
                k = lo
                while k <= hi && k < rows.size
                  if k >= 0 && src.valid?(rows[k])
                    acc &+= read_i64(src, rows[k])
                    seen = true
                  end
                  k += 1
                end
                if seen
                  ptr[row_idx] = acc
                  valid_flags[row_idx] = true
                end
              end
            end
            vb = valid_flags.all? ? nil : Arrow::ValidityBitmap.from_bools(valid_flags, pool: @pool)
            Arrow::Int64Array.new(buf, n, vb)
          end
        end

        # Evaluates `AVG(expr)` over explicit `frame` bounds for each row.
        private def eval_window_avg_framed(
          src : Arrow::ColumnArray,
          partitions : RowPartitions,
          order_cols : Array(Arrow::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SqlParser::SqlWindowFrame,
          n : Int32,
        ) : Arrow::Float64Array
          buf = Arrow::AlignedBuffer.allocate(n * sizeof(Float64), pool: @pool, zero: true)
          ptr = buf.as_ptr(Float64)
          valid_flags = Array(Bool).new(n, false)
          partitions.each do |rows|
            @cancellation.check!
            rows.each_with_index do |row_idx, pos|
              lo, hi = frame_range_for(rows, pos, order_cols, order_by, frame)
              sum = 0.0
              cnt = 0_i64
              k = lo
              while k <= hi && k < rows.size
                if k >= 0 && src.valid?(rows[k])
                  sum += read_f64(src, rows[k])
                  cnt += 1_i64
                end
                k += 1
              end
              if cnt > 0
                ptr[row_idx] = sum / cnt.to_f64
                valid_flags[row_idx] = true
              end
            end
          end
          vb = valid_flags.all? ? nil : Arrow::ValidityBitmap.from_bools(valid_flags, pool: @pool)
          Arrow::Float64Array.new(buf, n, vb)
        end

        # Dispatches `MIN`/`MAX` window evaluation to the typed primitive, bytes, or decimal helper.
        private def eval_window_minmax(
          src : Arrow::ColumnArray,
          is_min : Bool,
          partitions : RowPartitions,
          order_cols : Array(Arrow::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SqlParser::SqlWindowFrame?,
          has_order : Bool,
          n : Int32,
        ) : Arrow::ColumnArray
          case src
          when Arrow::Int8Array       then eval_minmax_prim(Int8, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Arrow::Int16Array      then eval_minmax_prim(Int16, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Arrow::Int32Array      then eval_minmax_prim(Int32, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Arrow::Int64Array      then eval_minmax_prim(Int64, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Arrow::UInt8Array      then eval_minmax_prim(UInt8, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Arrow::UInt16Array     then eval_minmax_prim(UInt16, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Arrow::UInt32Array     then eval_minmax_prim(UInt32, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Arrow::UInt64Array     then eval_minmax_prim(UInt64, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Arrow::Float32Array    then eval_minmax_prim(Float32, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Arrow::Float64Array    then eval_minmax_prim(Float64, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Arrow::Utf8ViewArray   then eval_minmax_bytes(src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Arrow::BinaryViewArray then eval_minmax_bytes(src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Arrow::Decimal128Array then eval_window_decimal_minmax(src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          else
            raise UnsupportedError.new("Window MIN/MAX not supported for #{src.data_type}")
          end
        end

        # Yields the `{first, last}` positions within `rows` framing each position,
        # in ascending position order.
        private def each_window_frame(
          rows : Slice(Int32),
          order_cols : Array(Arrow::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SqlParser::SqlWindowFrame?,
          has_order : Bool,
          & : Int32, Int32, Int32 -> _
        ) : Nil
          last = has_order ? -1 : rows.size - 1
          rows.size.times do |pos|
            if frame
              lo, hi = frame_range_for(rows, pos, order_cols, order_by, frame)
              yield pos, Math.max(lo, 0), Math.min(hi, rows.size - 1)
            else
              # Default frame: everything up to the last peer of the current row.
              if pos > last
                last = pos
                while last + 1 < rows.size && compare_order_rows(order_cols, order_by, rows[last + 1], rows[pos]) == 0
                  last += 1
                end
              end
              yield pos, 0, last
            end
          end
        end

        # Evaluates `SUM(Decimal128)` across partitions using incremental frame extension
        # and raises `ExecutionError` on `Int128` overflow.
        private def eval_window_decimal_sum(
          src : Arrow::Decimal128Array,
          out_type : Arrow::DataType,
          partitions : RowPartitions,
          order_cols : Array(Arrow::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SqlParser::SqlWindowFrame?,
          has_order : Bool,
          n : Int32,
        ) : Arrow::Decimal128Array
          sums = Array(Int128?).new(n, nil)
          partitions.each do |rows|
            @cancellation.check!
            sum : Int128? = nil
            from = 0
            upto = -1
            each_window_frame(rows, order_cols, order_by, frame, has_order) do |pos, lo, hi|
              # Extend the running sum when the frame only grew, and restart it otherwise.
              if lo != from || hi < upto
                sum = nil
                from = lo
                upto = lo - 1
              end
              while upto < hi
                upto += 1
                row = rows[upto]
                sum = (sum || 0_i128) + src.raw_value(row) if src.valid?(row)
              end
              sums[rows[pos]] = sum
            end
          end
          Arrow::Decimal128Array.from_nullable(sums, pool: @pool, data_type: out_type)
        rescue ex : OverflowError
          raise ExecutionError.new("Decimal128 overflow in window SUM: #{ex.message}")
        end

        # Evaluates `MIN`/`MAX` on a `Decimal128Array` across partitions and window frames.
        private def eval_window_decimal_minmax(
          src : Arrow::Decimal128Array,
          is_min : Bool,
          partitions : RowPartitions,
          order_cols : Array(Arrow::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SqlParser::SqlWindowFrame?,
          has_order : Bool,
          n : Int32,
        ) : Arrow::ColumnArray
          best_rows = Array(Int32).new(n, -1)
          partitions.each do |rows|
            @cancellation.check!
            best = -1
            from = 0
            upto = -1
            each_window_frame(rows, order_cols, order_by, frame, has_order) do |pos, lo, hi|
              if lo != from || hi < upto
                best = -1
                from = lo
                upto = lo - 1
              end
              while upto < hi
                upto += 1
                row = rows[upto]
                next unless src.valid?(row)
                value = src.raw_value(row)
                best = row if best < 0 || (is_min ? value < src.raw_value(best) : value > src.raw_value(best))
              end
              best_rows[rows[pos]] = best
            end
          end
          Arrow::Kernels.take_nullable(src, best_rows, @pool)
        end

        # Evaluates `MIN` or `MAX` on a primitive column across partitions, handling framed,
        # peer-ordered, and whole-partition modes.
        private def eval_minmax_prim(
          type : T.class,
          src : Arrow::PrimitiveArray(T),
          is_min : Bool,
          partitions : RowPartitions,
          order_cols : Array(Arrow::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SqlParser::SqlWindowFrame?,
          has_order : Bool,
          n : Int32,
        ) : Arrow::PrimitiveArray(T) forall T
          buf = Arrow::AlignedBuffer.allocate(n * sizeof(T), pool: @pool, zero: true)
          ptr = buf.as_ptr(T)
          valid_flags = Array(Bool).new(n, false)

          partitions.each do |rows|
            @cancellation.check!
            if f = frame
              rows.each_with_index do |row_idx, pos|
                lo, hi = frame_range_for(rows, pos, order_cols, order_by, f)
                best = T.zero
                seen = false
                k = lo
                while k <= hi && k < rows.size
                  if k >= 0 && src.valid?(rows[k])
                    v = src.raw_value(rows[k])
                    if !seen || (is_min ? (v < best) : (v > best))
                      best = v
                      seen = true
                    end
                  end
                  k += 1
                end
                if seen
                  ptr[row_idx] = best
                  valid_flags[row_idx] = true
                end
              end
            elsif has_order
              best = T.zero
              seen = false
              pos = 0
              m = rows.size
              while pos < m
                peer_end = pos
                while peer_end + 1 < m && compare_order_rows(order_cols, order_by, rows[peer_end + 1], rows[pos]) == 0
                  peer_end += 1
                end
                k = pos
                while k <= peer_end
                  r = rows[k]
                  if src.valid?(r)
                    v = src.raw_value(r)
                    if !seen || (is_min ? (v < best) : (v > best))
                      best = v
                      seen = true
                    end
                  end
                  k += 1
                end
                if seen
                  k = pos
                  while k <= peer_end
                    ptr[rows[k]] = best
                    valid_flags[rows[k]] = true
                    k += 1
                  end
                end
                pos = peer_end + 1
              end
            else
              best = T.zero
              seen = false
              rows.each do |r|
                if src.valid?(r)
                  v = src.raw_value(r)
                  if !seen || (is_min ? (v < best) : (v > best))
                    best = v
                    seen = true
                  end
                end
              end
              if seen
                rows.each do |r|
                  ptr[r] = best
                  valid_flags[r] = true
                end
              end
            end
          end

          vb = valid_flags.all? ? nil : Arrow::ValidityBitmap.from_bools(valid_flags, pool: @pool)
          Arrow::PrimitiveArray(T).new(buf, n, vb, src.data_type)
        end

        # Performs a lexicographical unsigned byte comparison between `a` and `b`.
        @[AlwaysInline]
        private def compare_raw_bytes(a : Bytes, b : Bytes) : Int32
          min_len = Math.min(a.size, b.size)
          if min_len > 0
            c = Arrow::AlignedLibC.memcmp(a.to_unsafe.as(Void*), b.to_unsafe.as(Void*), min_len.to_u64)
            return c if c != 0
          end
          a.size <=> b.size
        end

        # Evaluates `MIN` or `MAX` on `Utf8ViewArray` or `BinaryViewArray` columns across partitions.
        private def eval_minmax_bytes(
          src : Arrow::Utf8ViewArray | Arrow::BinaryViewArray,
          is_min : Bool,
          partitions : RowPartitions,
          order_cols : Array(Arrow::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SqlParser::SqlWindowFrame?,
          has_order : Bool,
          n : Int32,
        ) : Arrow::ColumnArray
          best_rows = Array(Int32).new(n, -1)
          partitions.each do |rows|
            @cancellation.check!
            if f = frame
              rows.each_with_index do |row_idx, pos|
                lo, hi = frame_range_for(rows, pos, order_cols, order_by, f)
                frame_best = -1
                k = lo
                while k <= hi && k < rows.size
                  if k >= 0
                    cand = rows[k]
                    if src.valid?(cand)
                      if frame_best < 0
                        frame_best = cand
                      else
                        cmp = compare_raw_bytes(src.raw_bytes(cand), src.raw_bytes(frame_best))
                        frame_best = cand if (is_min ? cmp < 0 : cmp > 0)
                      end
                    end
                  end
                  k += 1
                end
                best_rows[row_idx] = frame_best
              end
            elsif has_order
              run_best = -1
              pos = 0
              m = rows.size
              while pos < m
                peer_end = pos
                while peer_end + 1 < m && compare_order_rows(order_cols, order_by, rows[peer_end + 1], rows[pos]) == 0
                  peer_end += 1
                end
                k = pos
                while k <= peer_end
                  r = rows[k]
                  if src.valid?(r)
                    if run_best < 0
                      run_best = r
                    else
                      cmp = compare_raw_bytes(src.raw_bytes(r), src.raw_bytes(run_best))
                      run_best = r if (is_min ? cmp < 0 : cmp > 0)
                    end
                  end
                  k += 1
                end
                k = pos
                while k <= peer_end
                  best_rows[rows[k]] = run_best
                  k += 1
                end
                pos = peer_end + 1
              end
            else
              part_best = -1
              rows.each do |r|
                if src.valid?(r)
                  if part_best < 0
                    part_best = r
                  else
                    cmp = compare_raw_bytes(src.raw_bytes(r), src.raw_bytes(part_best))
                    part_best = r if (is_min ? cmp < 0 : cmp > 0)
                  end
                end
              end
              rows.each { |r| best_rows[r] = part_best }
            end
          end

          if src.is_a?(Arrow::Utf8ViewArray)
            builder = Arrow::Utf8ViewArrayBuilder.new(n, pool: @pool)
            begin
              n.times do |r|
                br = best_rows[r]
                br >= 0 ? builder.append_bytes(src.raw_bytes(br)) : builder.append_null
              end
              builder.finish
            rescue ex
              builder.release
              raise ex
            end
          else
            builder = Arrow::BinaryViewArrayBuilder.new(n, pool: @pool)
            begin
              n.times do |r|
                br = best_rows[r]
                br >= 0 ? builder.append_bytes(src.raw_bytes(br)) : builder.append_null
              end
              builder.finish
            rescue ex
              builder.release
              raise ex
            end
          end
        end

        # Evaluates unframed `SUM(expr)` across partitions (whole-partition or running peer sum).
        private def eval_window_sum(
          src : Arrow::ColumnArray,
          out_type : Arrow::DataType,
          partitions : RowPartitions,
          order_cols : Array(Arrow::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          has_order : Bool,
          n : Int32,
        ) : Arrow::ColumnArray
          if out_type.kind.float64?
            if !has_order && src.is_a?(Arrow::Float64Array) && src.null_count == 0
              buf = Arrow::AlignedBuffer.allocate(n.to_i64 * sizeof(Float64), pool: @pool, zero: false)
              ptr = buf.as_ptr(Float64)
              s_ptr = src.values_ptr
              partitions.each do |rows|
                m = rows.size
                next if m == 0
                rptr = rows.to_unsafe
                acc = 0.0
                i = 0
                while i < m
                  acc += s_ptr[rptr[i]]
                  i += 1
                end
                i = 0
                while i < m
                  ptr[rptr[i]] = acc
                  i += 1
                end
              end
              return Arrow::Float64Array.new(buf, n, nil)
            end
            buf = Arrow::AlignedBuffer.allocate(n * sizeof(Float64), pool: @pool, zero: true)
            ptr = buf.as_ptr(Float64)
            valid_flags = Array(Bool).new(n, false)
            partitions.each do |rows|
              if has_order
                acc = 0.0
                seen = false
                pos = 0
                m = rows.size
                while pos < m
                  peer_end = pos
                  while peer_end + 1 < m && compare_order_rows(order_cols, order_by, rows[peer_end + 1], rows[pos]) == 0
                    peer_end += 1
                  end
                  k = pos
                  while k <= peer_end
                    r = rows[k]
                    if src.valid?(r)
                      acc += read_f64(src, r)
                      seen = true
                    end
                    k += 1
                  end
                  if seen
                    k = pos
                    while k <= peer_end
                      ptr[rows[k]] = acc
                      valid_flags[rows[k]] = true
                      k += 1
                    end
                  end
                  pos = peer_end + 1
                end
              else
                acc = 0.0
                seen = false
                rows.each do |r|
                  if src.valid?(r)
                    acc += read_f64(src, r)
                    seen = true
                  end
                end
                if seen
                  rows.each do |r|
                    ptr[r] = acc
                    valid_flags[r] = true
                  end
                end
              end
            end
            vb = valid_flags.all? ? nil : Arrow::ValidityBitmap.from_bools(valid_flags, pool: @pool)
            Arrow::Float64Array.new(buf, n, vb)
          else
            buf = Arrow::AlignedBuffer.allocate(n * sizeof(Int64), pool: @pool, zero: true)
            ptr = buf.as_ptr(Int64)
            valid_flags = Array(Bool).new(n, false)
            partitions.each do |rows|
              if has_order
                acc = 0_i64
                seen = false
                pos = 0
                m = rows.size
                while pos < m
                  peer_end = pos
                  while peer_end + 1 < m && compare_order_rows(order_cols, order_by, rows[peer_end + 1], rows[pos]) == 0
                    peer_end += 1
                  end
                  k = pos
                  while k <= peer_end
                    r = rows[k]
                    if src.valid?(r)
                      acc &+= read_i64(src, r)
                      seen = true
                    end
                    k += 1
                  end
                  if seen
                    k = pos
                    while k <= peer_end
                      ptr[rows[k]] = acc
                      valid_flags[rows[k]] = true
                      k += 1
                    end
                  end
                  pos = peer_end + 1
                end
              else
                acc = 0_i64
                seen = false
                rows.each do |r|
                  if src.valid?(r)
                    acc &+= read_i64(src, r)
                    seen = true
                  end
                end
                if seen
                  rows.each do |r|
                    ptr[r] = acc
                    valid_flags[r] = true
                  end
                end
              end
            end
            vb = valid_flags.all? ? nil : Arrow::ValidityBitmap.from_bools(valid_flags, pool: @pool)
            Arrow::Int64Array.new(buf, n, vb)
          end
        end

        # Evaluates unframed `AVG(expr)` across partitions (whole-partition or running peer average).
        private def eval_window_avg(
          src : Arrow::ColumnArray,
          partitions : RowPartitions,
          order_cols : Array(Arrow::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          has_order : Bool,
          n : Int32,
        ) : Arrow::ColumnArray
          buf = Arrow::AlignedBuffer.allocate(n * sizeof(Float64), pool: @pool, zero: true)
          ptr = buf.as_ptr(Float64)
          valid_flags = Array(Bool).new(n, false)

          partitions.each do |rows|
            if has_order
              sum = 0.0
              cnt = 0_i64
              pos = 0
              m = rows.size
              while pos < m
                peer_end = pos
                while peer_end + 1 < m && compare_order_rows(order_cols, order_by, rows[peer_end + 1], rows[pos]) == 0
                  peer_end += 1
                end
                k = pos
                while k <= peer_end
                  r = rows[k]
                  if src.valid?(r)
                    sum += read_f64(src, r)
                    cnt += 1_i64
                  end
                  k += 1
                end
                if cnt > 0
                  avg = sum / cnt.to_f64
                  k = pos
                  while k <= peer_end
                    ptr[rows[k]] = avg
                    valid_flags[rows[k]] = true
                    k += 1
                  end
                end
                pos = peer_end + 1
              end
            else
              sum = 0.0
              cnt = 0_i64
              rows.each do |r|
                if src.valid?(r)
                  sum += read_f64(src, r)
                  cnt += 1_i64
                end
              end
              if cnt > 0
                avg = sum / cnt.to_f64
                rows.each do |r|
                  ptr[r] = avg
                  valid_flags[r] = true
                end
              end
            end
          end

          vb = valid_flags.all? ? nil : Arrow::ValidityBitmap.from_bools(valid_flags, pool: @pool)
          Arrow::Float64Array.new(buf, n, vb)
        end

        # Reads the numeric value at `row` from `arr` as a `Float64`.
        @[AlwaysInline]
        private def read_f64(arr : Arrow::ColumnArray, row : Int32) : Float64
          case arr
          when Arrow::Float64Array then arr.raw_value(row)
          when Arrow::Float32Array then arr.raw_value(row).to_f64
          when Arrow::Int64Array   then arr.raw_value(row).to_f64
          when Arrow::Int32Array   then arr.raw_value(row).to_f64
          when Arrow::Int16Array   then arr.raw_value(row).to_f64
          when Arrow::Int8Array    then arr.raw_value(row).to_f64
          when Arrow::UInt64Array  then arr.raw_value(row).to_f64
          when Arrow::UInt32Array  then arr.raw_value(row).to_f64
          when Arrow::UInt16Array  then arr.raw_value(row).to_f64
          when Arrow::UInt8Array   then arr.raw_value(row).to_f64
          else                          raise UnsupportedError.new("Cannot read numeric value from #{arr.class}")
          end
        end

        # Reads the integer value at `row` from `arr` as an `Int64`.
        @[AlwaysInline]
        private def read_i64(arr : Arrow::ColumnArray, row : Int32) : Int64
          case arr
          when Arrow::Int64Array  then arr.raw_value(row)
          when Arrow::Int32Array  then arr.raw_value(row).to_i64
          when Arrow::Int16Array  then arr.raw_value(row).to_i64
          when Arrow::Int8Array   then arr.raw_value(row).to_i64
          when Arrow::UInt64Array then arr.raw_value(row).to_i64!
          when Arrow::UInt32Array then arr.raw_value(row).to_i64
          when Arrow::UInt16Array then arr.raw_value(row).to_i64
          when Arrow::UInt8Array  then arr.raw_value(row).to_i64
          else                         raise UnsupportedError.new("Cannot read integer value from #{arr.class}")
          end
        end

        # Reads the exact integer or `Decimal128` value at `row` from `arr` as an `Int128`.
        @[AlwaysInline]
        private def read_i128(arr : Arrow::ColumnArray, row : Int32) : Int128
          case arr
          when Arrow::Int64Array      then arr.raw_value(row).to_i128
          when Arrow::Int32Array      then arr.raw_value(row).to_i128
          when Arrow::Int16Array      then arr.raw_value(row).to_i128
          when Arrow::Int8Array       then arr.raw_value(row).to_i128
          when Arrow::UInt64Array     then arr.raw_value(row).to_i128
          when Arrow::UInt32Array     then arr.raw_value(row).to_i128
          when Arrow::UInt16Array     then arr.raw_value(row).to_i128
          when Arrow::UInt8Array      then arr.raw_value(row).to_i128
          when Arrow::Decimal128Array then arr.raw_value(row)
          else                             raise UnsupportedError.new("Cannot read exact integer value from #{arr.class}")
          end
        end

        # Compares rows `a` and `b` according to `specs` over `cols` using `RowSorter.compare`.
        private def compare_order_rows(
          cols : Array(Arrow::ColumnArray),
          specs : Array(PhysicalSortExpr),
          a : Int32,
          b : Int32,
        ) : Int32
          RowSorter.compare(cols, specs, a, b)
        end
      end
    end
  end
end
