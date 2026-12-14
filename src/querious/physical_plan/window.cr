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

      def initialize(
        @func : WindowFunc,
        @args : Array(PhysicalExpr),
        @partition_by : Array(PhysicalExpr),
        @order_by : Array(PhysicalSortExpr),
        @output_name : String,
        @output_type : Columnar::DataType,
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
        WindowStream.new(@input.execute(partition, context), @specs, @schema, context.memory_pool)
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
        @ready = Deque(StreamMessage).new
        @finished = false
        @closed = false

        def initialize(@input, @specs, @schema, @pool)
        end

        def next_message : StreamMessage
          return @ready.shift unless @ready.empty?
          return EndOfStream.new if @closed || @finished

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
              if b.empty?
                b.release
              else
                chunks << b
              end
            end

            unless chunks.empty?
              dense = Columnar::Kernels.concat_batches(chunks, @input.schema, @pool)
              begin
                out_cols = dense.columns.map(&.retain)
                begin
                  @specs.each do |spec|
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
                       arg_cols[1].as(Columnar::Int64Array).raw_value(0).to_i32
                     else
                       1
                     end
            delta = spec.func.lag? ? -offset : offset
            gather_idx = Array(Int32).new(n, -1)
            partitions.each do |rows|
              rows.each_with_index do |row_idx, pos|
                src_pos = pos + delta
                if src_pos >= 0 && src_pos < rows.size
                  gather_idx[row_idx] = rows[src_pos]
                end
              end
            end
            Columnar::Kernels.take_nullable(arg_cols[0], gather_idx, @pool)
          when .count_all?, .count?
            buf = Columnar::AlignedBuffer.allocate(n * sizeof(Int64), pool: @pool, zero: false)
            ptr = buf.as_ptr(Int64)
            src = spec.func.count? ? arg_cols[0] : nil
            partitions.each do |rows|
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
          when .sum?
            eval_window_sum(arg_cols[0], spec.output_type, partitions, has_order, n)
          when .avg?
            eval_window_avg(arg_cols[0], partitions, has_order, n)
          else
            raise UnsupportedError.new("WindowExec does not support #{spec.func} yet")
          end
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
          else                             raise UnsupportedError.new("Cannot read numeric value from #{arr.class}")
          end
        end

        @[AlwaysInline]
        private def read_i64(arr : Columnar::ColumnArray, row : Int32) : Int64
          case arr
          when Columnar::Int64Array then arr.raw_value(row)
          when Columnar::Int32Array then arr.raw_value(row).to_i64
          else                           raise UnsupportedError.new("Cannot read integer value from #{arr.class}")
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
