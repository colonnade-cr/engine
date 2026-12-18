require "./execution_plan"
require "./sort"
require "../expr/window_expr"
require "querious-columnar"

module Querious
  module Physical
    struct PhysicalWindowSpec
      getter func : WindowFunc
      getter args : Array(PhysicalExpr)
      getter partition_by : Array(PhysicalExpr)
      getter order_by : Array(PhysicalSortExpr)
      getter output_name : String
      getter output_type : Columnar::DataType
      getter frame : SQL::SqlWindowFrame?

      def initialize(
        @func : WindowFunc,
        @args : Array(PhysicalExpr),
        @partition_by : Array(PhysicalExpr),
        @order_by : Array(PhysicalSortExpr),
        @output_name : String,
        @output_type : Columnar::DataType,
        @frame : SQL::SqlWindowFrame? = nil,
      )
      end
    end

    # Evaluates SQL `OVER (PARTITION BY ... ORDER BY ...)` window functions,
    # supporting multiple independent window specs in a single query without
    # disturbing row alignment.
    class WindowExec < ExecutionPlan
      getter input : ExecutionPlan
      getter specs : Array(PhysicalWindowSpec)
      getter schema : Columnar::Schema

      def initialize(
        @input : ExecutionPlan,
        @specs : Array(PhysicalWindowSpec),
        @schema : Columnar::Schema,
      )
      end

      def boundedness : Boundedness
        @input.boundedness
      end

      def required_input_distribution : Array(Distribution)
        [Distribution::SinglePartition.new] of Distribution
      end

      def children : Array(ExecutionPlan)
        [@input] of ExecutionPlan
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        WindowExec.new(children[0], @specs, @schema)
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        if @input.boundedness.unbounded?
          raise UnsupportedError.new("WindowExec requires a bounded input stream")
        end
        WindowStream.new(@input.execute(partition, context), @specs, @schema, context.memory_pool, context.cancellation)
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        write_line(io, indent, "WindowExec: #{@specs.map(&.output_name).join(", ")}")
        @input.describe(io, indent + 1)
      end

      private class WindowStream < RecordBatchStream
        getter schema : Columnar::Schema

        @input : RecordBatchStream
        @specs : Array(PhysicalWindowSpec)
        @pool : Columnar::MemoryPool
        @cancellation : CancellationToken
        @ready = Deque(StreamMessage).new
        @finished = false
        @closed = false

        def initialize(@input, @specs, @schema, @pool, @cancellation = CancellationToken.new)
        end

        def next_message : StreamMessage
          return @ready.shift unless @ready.empty?
          return EndOfStream.new if @closed || @finished
          @cancellation.check!

          compute_all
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

        private def compute_all : Nil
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
                out_cols = dense.columns.map(&.retain)
                begin
                  @specs.each do |spec|
                    @cancellation.check!
                    out_cols << eval_window(dense, spec)
                  end
                  @ready << Columnar::RecordBatch.new(@schema, out_cols, dense.row_count, nil)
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

        private def eval_window(batch : Columnar::RecordBatch, spec : PhysicalWindowSpec) : Columnar::ColumnArray
          n = batch.row_count
          partitions = build_partitions(batch, spec.partition_by)

          order_cols = Array(Columnar::ColumnArray).new(spec.order_by.size)
          arg_cols = Array(Columnar::ColumnArray).new(spec.args.size)
          begin
            spec.order_by.each do |ob|
              raw = ob.expr.evaluate(batch, @pool)
              dense_col = Querious.materialize_if_constant(raw, @pool)
              raw.release unless dense_col.same?(raw)
              order_cols << dense_col
            end

            spec.args.each do |arg|
              raw = arg.evaluate(batch, @pool)
              dense_col = Querious.materialize_if_constant(raw, @pool)
              raw.release unless dense_col.same?(raw)
              arg_cols << dense_col
            end

            # Sort rows within each partition if ORDER BY is specified
            unless spec.order_by.empty?
              partitions.each do |rows|
                rows.sort! { |a, b| compare_order_rows(order_cols, spec.order_by, a, b) }
              end
            end

            eval_function(spec, partitions, order_cols, arg_cols, n)
          ensure
            order_cols.each(&.release)
            arg_cols.each(&.release)
          end
        end

        private def build_partitions(
          batch : Columnar::RecordBatch,
          part_exprs : Array(PhysicalExpr),
        ) : Array(Array(Int32))
          n = batch.row_count
          return [Array(Int32).new(n) { |i| i }] if part_exprs.empty?

          part_cols = Array(Columnar::ColumnArray).new(part_exprs.size)
          tbl = Columnar::FlatGroupTable.new(Math.max(16, n // 4), pool: @pool)
          groups = [] of Array(Int32)

          begin
            part_exprs.each do |pe|
              raw = pe.evaluate(batch, @pool)
              dense_col = Querious.materialize_if_constant(raw, @pool)
              raw.release unless dense_col.same?(raw)
              part_cols << dense_col
            end

            encoded = Columnar::RowEncoder.encode(part_cols, n, @pool)
            begin
              n.times do |r|
                ptr = encoded.row_ptr(r)
                len = encoded.row_len(r)
                h = Columnar::RowEncoder.hash_bytes(ptr, len)
                gid, inserted = tbl.find_or_insert(ptr, len, h)
                if inserted
                  groups << [r]
                else
                  groups[gid] << r
                end
              end
            ensure
              encoded.release
            end
          ensure
            tbl.release
            part_cols.each(&.release)
          end

          groups
        end

        private def eval_function(
          spec : PhysicalWindowSpec,
          partitions : Array(Array(Int32)),
          order_cols : Array(Columnar::ColumnArray),
          arg_cols : Array(Columnar::ColumnArray),
          n : Int32,
        ) : Columnar::ColumnArray
          has_order = !spec.order_by.empty?

          case spec.func
          when .row_number?
            buf = Columnar::AlignedBuffer.allocate(n * sizeof(Int64), pool: @pool, zero: false)
            ptr = buf.as_ptr(Int64)
            partitions.each do |rows|
              rows.each_with_index { |row_idx, pos| ptr[row_idx] = (pos + 1).to_i64 }
            end
            Columnar::Int64Array.new(buf, n, nil)
          when .rank?, .dense_rank?
            buf = Columnar::AlignedBuffer.allocate(n * sizeof(Int64), pool: @pool, zero: false)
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
            Columnar::Int64Array.new(buf, n, nil)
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
              Columnar::Kernels.take_nullable(arg_cols[0], gather_idx, @pool)
            end
          when .count_all?, .count?
            src = spec.func.count? ? arg_cols[0] : nil
            if frame = spec.frame
              eval_window_count_framed(src, partitions, order_cols, spec.order_by, frame, n)
            else
              buf = Columnar::AlignedBuffer.allocate(n * sizeof(Int64), pool: @pool, zero: false)
              ptr = buf.as_ptr(Int64)
              partitions.each do |rows|
                @cancellation.check!
                if has_order
                  running = 0_i64
                  rows.each do |row_idx|
                    running += 1_i64 if src.nil? || src.valid?(row_idx)
                    ptr[row_idx] = running
                  end
                else
                  total = 0_i64
                  rows.each { |r| total += 1_i64 if src.nil? || src.valid?(r) }
                  rows.each { |r| ptr[r] = total }
                end
              end
              Columnar::Int64Array.new(buf, n, nil)
            end
          when .sum?
            if frame = spec.frame
              eval_window_sum_framed(arg_cols[0], spec.output_type, partitions, order_cols, spec.order_by, frame, n)
            else
              eval_window_sum(arg_cols[0], spec.output_type, partitions, has_order, n)
            end
          when .avg?
            if frame = spec.frame
              eval_window_avg_framed(arg_cols[0], partitions, order_cols, spec.order_by, frame, n)
            else
              eval_window_avg(arg_cols[0], partitions, has_order, n)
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
            Columnar::Kernels.take_nullable(arg_cols[0], gather_idx, @pool)
          else
            raise UnsupportedError.new("WindowExec does not support #{spec.func} yet")
          end
        end

        private def frame_range_for(
          rows : Array(Int32),
          pos : Int32,
          order_cols : Array(Columnar::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SQL::SqlWindowFrame,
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

          # RANGE frame bounds
          if order_by.empty?
            return {0, m - 1}
          end
          cur_row = rows[pos]
          lo = case frame.start_bound.kind
               when .unbounded_preceding? then 0
               when .current_row?
                 p = pos
                 while p > 0 && compare_order_rows(order_cols, order_by, rows[p - 1], cur_row) == 0
                   p -= 1
                 end
                 p
               when .preceding?
                 off = (frame.start_bound.offset || 0_i64).to_f64
                 cur_v = read_f64(order_cols[0], cur_row)
                 asc = order_by[0].asc?
                 p = 0
                 while p < m
                   rv = read_f64(order_cols[0], rows[p])
                   break if asc ? (rv >= cur_v - off) : (rv <= cur_v + off)
                   p += 1
                 end
                 p
               when .following?
                 off = (frame.start_bound.offset || 0_i64).to_f64
                 cur_v = read_f64(order_cols[0], cur_row)
                 asc = order_by[0].asc?
                 p = pos
                 while p < m
                   rv = read_f64(order_cols[0], rows[p])
                   break if asc ? (rv >= cur_v + off) : (rv <= cur_v - off)
                   p += 1
                 end
                 p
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
                 off = (frame.end_bound.offset || 0_i64).to_f64
                 cur_v = read_f64(order_cols[0], cur_row)
                 asc = order_by[0].asc?
                 p = pos
                 while p >= 0
                   rv = read_f64(order_cols[0], rows[p])
                   break if asc ? (rv <= cur_v - off) : (rv >= cur_v + off)
                   p -= 1
                 end
                 p
               when .following?
                 off = (frame.end_bound.offset || 0_i64).to_f64
                 cur_v = read_f64(order_cols[0], cur_row)
                 asc = order_by[0].asc?
                 p = pos
                 while p + 1 < m
                   rv = read_f64(order_cols[0], rows[p + 1])
                   break unless asc ? (rv <= cur_v + off) : (rv >= cur_v - off)
                   p += 1
                 end
                 p
               else
                 0
               end

          {lo, hi}
        end

        private def eval_lag_lead_with_default(
          src : Columnar::ColumnArray,
          default_col : Columnar::ColumnArray,
          gather_idx : Array(Int32),
          n : Int32,
        ) : Columnar::ColumnArray
          case src
          when Columnar::Int8Array     then lag_default_prim(Int8, src, default_col, gather_idx, n)
          when Columnar::Int16Array    then lag_default_prim(Int16, src, default_col, gather_idx, n)
          when Columnar::Int32Array    then lag_default_prim(Int32, src, default_col, gather_idx, n)
          when Columnar::Int64Array    then lag_default_prim(Int64, src, default_col, gather_idx, n)
          when Columnar::UInt8Array    then lag_default_prim(UInt8, src, default_col, gather_idx, n)
          when Columnar::UInt16Array   then lag_default_prim(UInt16, src, default_col, gather_idx, n)
          when Columnar::UInt32Array   then lag_default_prim(UInt32, src, default_col, gather_idx, n)
          when Columnar::UInt64Array   then lag_default_prim(UInt64, src, default_col, gather_idx, n)
          when Columnar::Float32Array  then lag_default_prim(Float32, src, default_col, gather_idx, n)
          when Columnar::Float64Array  then lag_default_prim(Float64, src, default_col, gather_idx, n)
          when Columnar::BooleanArray
            words = Columnar::ValidityBitmap.words_for_bits(n)
            val_buf = Columnar::AlignedBuffer.allocate(words * 8, pool: @pool, zero: true)
            val_ptr = val_buf.data_ptr
            vb = Columnar::ValidityBitmapBuilder.new(n, pool: @pool)
            d_arr = default_col.as(Columnar::BooleanArray)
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
            Columnar::BooleanArray.new(Columnar::ValidityBitmap.new(val_buf, 0, n), vb.finish, n)
          when Columnar::Utf8ViewArray
            builder = Columnar::Utf8ViewArrayBuilder.new(n, pool: @pool)
            d_arr = default_col.as(Columnar::Utf8ViewArray)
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

        private def lag_default_prim(
          type : T.class,
          src : Columnar::PrimitiveArray(T),
          default_col : Columnar::ColumnArray,
          gather_idx : Array(Int32),
          n : Int32,
        ) : Columnar::PrimitiveArray(T) forall T
          buf = Columnar::AlignedBuffer.allocate(n * sizeof(T), pool: @pool, zero: true)
          out_ptr = buf.as_ptr(T)
          vb = Columnar::ValidityBitmapBuilder.new(n, pool: @pool)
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
          Columnar::PrimitiveArray(T).new(buf, n, vb.finish, src.data_type)
        end

        private def read_prim_as(type : T.class, col : Columnar::ColumnArray, row : Int32) : T forall T
          if col.is_a?(Columnar::PrimitiveArray(T))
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

        private def eval_window_count_framed(
          src : Columnar::ColumnArray?,
          partitions : Array(Array(Int32)),
          order_cols : Array(Columnar::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SQL::SqlWindowFrame,
          n : Int32,
        ) : Columnar::Int64Array
          buf = Columnar::AlignedBuffer.allocate(n * sizeof(Int64), pool: @pool, zero: true)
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
          Columnar::Int64Array.new(buf, n, nil)
        end

        private def eval_window_sum_framed(
          src : Columnar::ColumnArray,
          out_type : Columnar::DataType,
          partitions : Array(Array(Int32)),
          order_cols : Array(Columnar::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SQL::SqlWindowFrame,
          n : Int32,
        ) : Columnar::ColumnArray
          if out_type.kind.float64?
            buf = Columnar::AlignedBuffer.allocate(n * sizeof(Float64), pool: @pool, zero: true)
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
            vb = valid_flags.all? ? nil : Columnar::ValidityBitmap.from_bools(valid_flags, pool: @pool)
            Columnar::Float64Array.new(buf, n, vb)
          else
            buf = Columnar::AlignedBuffer.allocate(n * sizeof(Int64), pool: @pool, zero: true)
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
            vb = valid_flags.all? ? nil : Columnar::ValidityBitmap.from_bools(valid_flags, pool: @pool)
            Columnar::Int64Array.new(buf, n, vb)
          end
        end

        private def eval_window_avg_framed(
          src : Columnar::ColumnArray,
          partitions : Array(Array(Int32)),
          order_cols : Array(Columnar::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SQL::SqlWindowFrame,
          n : Int32,
        ) : Columnar::Float64Array
          buf = Columnar::AlignedBuffer.allocate(n * sizeof(Float64), pool: @pool, zero: true)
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
          vb = valid_flags.all? ? nil : Columnar::ValidityBitmap.from_bools(valid_flags, pool: @pool)
          Columnar::Float64Array.new(buf, n, vb)
        end

        private def eval_window_minmax(
          src : Columnar::ColumnArray,
          is_min : Bool,
          partitions : Array(Array(Int32)),
          order_cols : Array(Columnar::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SQL::SqlWindowFrame?,
          has_order : Bool,
          n : Int32,
        ) : Columnar::ColumnArray
          case src
          when Columnar::Int8Array     then eval_minmax_prim(Int8, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Columnar::Int16Array    then eval_minmax_prim(Int16, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Columnar::Int32Array    then eval_minmax_prim(Int32, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Columnar::Int64Array    then eval_minmax_prim(Int64, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Columnar::UInt8Array    then eval_minmax_prim(UInt8, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Columnar::UInt16Array   then eval_minmax_prim(UInt16, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Columnar::UInt32Array   then eval_minmax_prim(UInt32, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Columnar::UInt64Array   then eval_minmax_prim(UInt64, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Columnar::Float32Array  then eval_minmax_prim(Float32, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Columnar::Float64Array  then eval_minmax_prim(Float64, src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          when Columnar::Utf8ViewArray then eval_minmax_utf8(src, is_min, partitions, order_cols, order_by, frame, has_order, n)
          else
            raise UnsupportedError.new("Window MIN/MAX not supported for #{src.data_type}")
          end
        end

        private def eval_minmax_prim(
          type : T.class,
          src : Columnar::PrimitiveArray(T),
          is_min : Bool,
          partitions : Array(Array(Int32)),
          order_cols : Array(Columnar::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SQL::SqlWindowFrame?,
          has_order : Bool,
          n : Int32,
        ) : Columnar::PrimitiveArray(T) forall T
          buf = Columnar::AlignedBuffer.allocate(n * sizeof(T), pool: @pool, zero: true)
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
              rows.each do |r|
                if src.valid?(r)
                  v = src.raw_value(r)
                  if !seen || (is_min ? (v < best) : (v > best))
                    best = v
                    seen = true
                  end
                end
                if seen
                  ptr[r] = best
                  valid_flags[r] = true
                end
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

          vb = valid_flags.all? ? nil : Columnar::ValidityBitmap.from_bools(valid_flags, pool: @pool)
          Columnar::PrimitiveArray(T).new(buf, n, vb, src.data_type)
        end

        private def eval_minmax_utf8(
          src : Columnar::Utf8ViewArray,
          is_min : Bool,
          partitions : Array(Array(Int32)),
          order_cols : Array(Columnar::ColumnArray),
          order_by : Array(PhysicalSortExpr),
          frame : SQL::SqlWindowFrame?,
          has_order : Bool,
          n : Int32,
        ) : Columnar::Utf8ViewArray
          results = Array(String?).new(n, nil)
          partitions.each do |rows|
            @cancellation.check!
            if f = frame
              rows.each_with_index do |row_idx, pos|
                lo, hi = frame_range_for(rows, pos, order_cols, order_by, f)
                frame_best : String? = nil
                k = lo
                while k <= hi && k < rows.size
                  if k >= 0 && src.valid?(rows[k])
                    v = String.new(src.raw_bytes(rows[k]))
                    if frame_best.nil? || (is_min ? (v < frame_best) : (v > frame_best))
                      frame_best = v
                    end
                  end
                  k += 1
                end
                results[row_idx] = frame_best
              end
            elsif has_order
              run_best : String? = nil
              rows.each do |r|
                if src.valid?(r)
                  v = String.new(src.raw_bytes(r))
                  if run_best.nil? || (is_min ? (v < run_best) : (v > run_best))
                    run_best = v
                  end
                end
                results[r] = run_best
              end
            else
              part_best : String? = nil
              rows.each do |r|
                if src.valid?(r)
                  v = String.new(src.raw_bytes(r))
                  if part_best.nil? || (is_min ? (v < part_best) : (v > part_best))
                    part_best = v
                  end
                end
              end
              rows.each { |r| results[r] = part_best }
            end
          end
          Columnar::Utf8ViewArray.from_nullable(results, pool: @pool)
        end

        private def eval_window_sum(
          src : Columnar::ColumnArray,
          out_type : Columnar::DataType,
          partitions : Array(Array(Int32)),
          has_order : Bool,
          n : Int32,
        ) : Columnar::ColumnArray
          if out_type.kind.float64?
            buf = Columnar::AlignedBuffer.allocate(n * sizeof(Float64), pool: @pool, zero: true)
            ptr = buf.as_ptr(Float64)
            valid_flags = Array(Bool).new(n, false)
            partitions.each do |rows|
              if has_order
                acc = 0.0
                seen = false
                rows.each do |r|
                  if src.valid?(r)
                    acc += read_f64(src, r)
                    seen = true
                  end
                  if seen
                    ptr[r] = acc
                    valid_flags[r] = true
                  end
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
            vb = valid_flags.all? ? nil : Columnar::ValidityBitmap.from_bools(valid_flags, pool: @pool)
            Columnar::Float64Array.new(buf, n, vb)
          else
            buf = Columnar::AlignedBuffer.allocate(n * sizeof(Int64), pool: @pool, zero: true)
            ptr = buf.as_ptr(Int64)
            valid_flags = Array(Bool).new(n, false)
            partitions.each do |rows|
              if has_order
                acc = 0_i64
                seen = false
                rows.each do |r|
                  if src.valid?(r)
                    acc &+= read_i64(src, r)
                    seen = true
                  end
                  if seen
                    ptr[r] = acc
                    valid_flags[r] = true
                  end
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
            vb = valid_flags.all? ? nil : Columnar::ValidityBitmap.from_bools(valid_flags, pool: @pool)
            Columnar::Int64Array.new(buf, n, vb)
          end
        end

        private def eval_window_avg(
          src : Columnar::ColumnArray,
          partitions : Array(Array(Int32)),
          has_order : Bool,
          n : Int32,
        ) : Columnar::ColumnArray
          buf = Columnar::AlignedBuffer.allocate(n * sizeof(Float64), pool: @pool, zero: true)
          ptr = buf.as_ptr(Float64)
          valid_flags = Array(Bool).new(n, false)

          partitions.each do |rows|
            if has_order
              sum = 0.0
              cnt = 0_i64
              rows.each do |r|
                if src.valid?(r)
                  sum += read_f64(src, r)
                  cnt += 1_i64
                end
                if cnt > 0
                  ptr[r] = sum / cnt.to_f64
                  valid_flags[r] = true
                end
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

          vb = valid_flags.all? ? nil : Columnar::ValidityBitmap.from_bools(valid_flags, pool: @pool)
          Columnar::Float64Array.new(buf, n, vb)
        end

        @[AlwaysInline]
        private def read_f64(arr : Columnar::ColumnArray, row : Int32) : Float64
          case arr
          when Columnar::Float64Array then arr.raw_value(row)
          when Columnar::Float32Array then arr.raw_value(row).to_f64
          when Columnar::Int64Array   then arr.raw_value(row).to_f64
          when Columnar::Int32Array   then arr.raw_value(row).to_f64
          when Columnar::Int16Array   then arr.raw_value(row).to_f64
          when Columnar::Int8Array    then arr.raw_value(row).to_f64
          when Columnar::UInt64Array  then arr.raw_value(row).to_f64
          when Columnar::UInt32Array  then arr.raw_value(row).to_f64
          when Columnar::UInt16Array  then arr.raw_value(row).to_f64
          when Columnar::UInt8Array   then arr.raw_value(row).to_f64
          else                             raise UnsupportedError.new("Cannot read numeric value from #{arr.class}")
          end
        end

        @[AlwaysInline]
        private def read_i64(arr : Columnar::ColumnArray, row : Int32) : Int64
          case arr
          when Columnar::Int64Array  then arr.raw_value(row)
          when Columnar::Int32Array  then arr.raw_value(row).to_i64
          when Columnar::Int16Array  then arr.raw_value(row).to_i64
          when Columnar::Int8Array   then arr.raw_value(row).to_i64
          when Columnar::UInt64Array then arr.raw_value(row).to_i64!
          when Columnar::UInt32Array then arr.raw_value(row).to_i64
          when Columnar::UInt16Array then arr.raw_value(row).to_i64
          when Columnar::UInt8Array  then arr.raw_value(row).to_i64
          else                            raise UnsupportedError.new("Cannot read integer value from #{arr.class}")
          end
        end

        private def compare_order_rows(
          cols : Array(Columnar::ColumnArray),
          specs : Array(PhysicalSortExpr),
          a : Int32,
          b : Int32,
        ) : Int32
          specs.each_with_index do |se, k|
            col = cols[k]
            an = col.null?(a)
            bn = col.null?(b)
            if an || bn
              next if an && bn
              return an ? (se.nulls_first? ? -1 : 1) : (se.nulls_first? ? 1 : -1)
            end
            cmp = case col
                  when Columnar::Int64Array   then col.raw_value(a) <=> col.raw_value(b)
                  when Columnar::Int32Array   then col.raw_value(a) <=> col.raw_value(b)
                  when Columnar::Float64Array then col.raw_value(a) < col.raw_value(b) ? -1 : (col.raw_value(a) > col.raw_value(b) ? 1 : 0)
                  when Columnar::Utf8ViewArray
                    ba = col.raw_bytes(a)
                    bb = col.raw_bytes(b)
                    min_len = Math.min(ba.size, bb.size)
                    c = min_len > 0 ? Columnar::AlignedLibC.memcmp(ba.to_unsafe.as(Void*), bb.to_unsafe.as(Void*), min_len.to_u64) : 0
                    c != 0 ? c : (ba.size <=> bb.size)
                  else 0
                  end
            next if cmp == 0
            return se.asc? ? cmp : -cmp
          end
          0
        end
      end
    end
  end
end
