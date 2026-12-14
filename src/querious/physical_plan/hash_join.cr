require "./execution_plan"
require "../expr/stateful_plans"
require "querious-columnar"

module Querious
  module Physical
    # Streaming Build-Probe Hash Join operator.
    #
    # Builds an off-GC `FlatGroupTable` from the smaller bounded build side
    # (`right` by default, or `left` when `build_left` is true for `Inner` joins),
    # then streams probe batches one-by-one without concatenating the probe side.
    # Uses zero-copy single-key probing (bypassing `RowEncoder`) and zero-copy
    # probe column retention when every probe row matches 1:1 in order.
    class HashJoinExec < ExecutionPlan
      getter left : ExecutionPlan
      getter right : ExecutionPlan
      getter left_key_indices : Array(Int32)
      getter right_key_indices : Array(Int32)
      getter join_type : JoinType
      getter schema : Columnar::Schema
      getter? build_left : Bool

      def initialize(
        @left : ExecutionPlan,
        @right : ExecutionPlan,
        @left_key_indices : Array(Int32),
        @right_key_indices : Array(Int32),
        @join_type : JoinType,
        @schema : Columnar::Schema,
        @build_left : Bool = false,
      )
      end

      def boundedness : Boundedness
        @build_left ? @right.boundedness : @left.boundedness
      end

      def output_partitioning : Partitioning
        @build_left ? @right.output_partitioning : @left.output_partitioning
      end

      def required_input_distribution : Array(Distribution)
        if @build_left
          [Distribution::SinglePartition.new, Distribution::Unspecified.new] of Distribution
        else
          [Distribution::Unspecified.new, Distribution::SinglePartition.new] of Distribution
        end
      end

      def with_new_children(children : Array(ExecutionPlan)) : ExecutionPlan
        HashJoinExec.new(children[0], children[1], @left_key_indices, @right_key_indices, @join_type, @schema, @build_left)
      end

      def children : Array(ExecutionPlan)
        [@left, @right] of ExecutionPlan
      end

      def execute(partition : Int32, context : TaskContext) : RecordBatchStream
        HashJoinStream.new(
          @left.execute(partition, context),
          @right.execute(partition, context),
          @left_key_indices,
          @right_key_indices,
          @join_type,
          @schema,
          context.memory_pool,
          @build_left,
        )
      end

      def describe(io : IO, indent : Int32 = 0) : Nil
        pairs = @left_key_indices.zip(@right_key_indices).map do |li, ri|
          "#{@left.schema[li].name}@#{li} = #{@right.schema[ri].name}@#{ri}"
        end
        side = @build_left ? " build=left" : ""
        write_line(io, indent, "HashJoinExec: type=#{@join_type}#{side} on=[#{pairs.join(" AND ")}]")
        @left.describe(io, indent + 1)
        @right.describe(io, indent + 1)
      end

      private class HashJoinStream < RecordBatchStream
        getter schema : Columnar::Schema

        @left_stream : RecordBatchStream
        @right_stream : RecordBatchStream
        @left_keys : Array(Int32)
        @right_keys : Array(Int32)
        @join_type : JoinType
        @pool : Columnar::MemoryPool
        @build_left : Bool
        @single_raw_key : Bool = false

        @built = false
        @closed = false
        @build_batch : Columnar::RecordBatch? = nil
        @table : Columnar::FlatGroupTable? = nil
        @build_rows_by_group = [] of Array(Int32)
        @single_build_rows = [] of UInt32
        @unique_build_keys = true
        @right_matched : Array(Bool)? = nil
        @ready = Deque(StreamMessage).new

        def initialize(
          @left_stream,
          @right_stream,
          @left_keys,
          @right_keys,
          @join_type,
          @schema,
          @pool,
          @build_left = false,
        )
          if @left_keys.size == 1 && @right_keys.size == 1
            lt = @left_stream.schema[@left_keys[0]].data_type
            rt = @right_stream.schema[@right_keys[0]].data_type
            @single_raw_key = (lt.kind == rt.kind) && raw_key_supported?(lt)
          end
        end

        private def raw_key_supported?(dt : Columnar::DataType) : Bool
          case dt.kind
          when .utf8_view?, .int64?, .uint64?, .int32?, .uint32?, .timestamp?, .duration?, .date32?
            true
          else
            false
          end
        end

        private def probe_stream : RecordBatchStream
          @build_left ? @right_stream : @left_stream
        end

        private def build_stream : RecordBatchStream
          @build_left ? @left_stream : @right_stream
        end

        private def build_keys : Array(Int32)
          @build_left ? @left_keys : @right_keys
        end

        private def probe_keys : Array(Int32)
          @build_left ? @right_keys : @left_keys
        end

        def next_message : StreamMessage
          return @ready.shift unless @ready.empty?
          return EndOfStream.new if @closed

          ensure_built!

          pstream = probe_stream
          loop do
            msg = pstream.next_message
            case msg
            when EndOfStream
              emit_unmatched_right if !@build_left && (@join_type.right? || @join_type.full?)
              release_build_state
              @ready << EndOfStream.new
              return @ready.shift
            when Columnar::RecordBatch
              begin
                next if msg.empty?
                if joined = probe_batch(msg)
                  return joined
                end
              ensure
                msg.release
              end
            else
              # Forward Watermark / CheckpointBarrier from probe stream
              return msg
            end
          end
        end

        def close : Nil
          return if @closed
          @closed = true
          release_build_state
          until @ready.empty?
            msg = @ready.shift
            msg.release if msg.is_a?(Columnar::RecordBatch)
          end
          @left_stream.close
          @right_stream.close
        end

        private def ensure_built! : Nil
          return if @built
          @built = true

          bstream = build_stream
          bkeys = build_keys
          chunks = [] of Columnar::RecordBatch
          begin
            bstream.each_batch do |b|
              if b.empty?
                b.release
              else
                chunks << b
              end
            end

            return if chunks.empty?

            dense = if chunks.size == 1 && !chunks[0].filtered?
                      chunks[0].retain
                    else
                      Columnar::Kernels.concat_batches(chunks, bstream.schema, @pool)
                    end
            @build_batch = dense
            tbl = Columnar::FlatGroupTable.new(Math.max(64, dense.row_count * 2), pool: @pool)
            @table = tbl
            if !@build_left && (@join_type.right? || @join_type.full?)
              @right_matched = Array(Bool).new(dense.row_count, false)
            end

            if @single_raw_key
              build_single_raw(dense[bkeys[0]], dense.row_count, tbl)
            else
              key_cols = bkeys.map { |idx| dense[idx] }
              encoded = Columnar::RowEncoder.encode(key_cols, dense.row_count, @pool)
              begin
                dense.row_count.times do |r|
                  next if any_null?(key_cols, r)
                  ptr = encoded.row_ptr(r)
                  len = encoded.row_len(r)
                  h = Columnar::RowEncoder.hash_bytes(ptr, len)
                  gid, inserted = tbl.find_or_insert(ptr, len, h)
                  record_build_row(gid, inserted, r)
                end
              ensure
                encoded.release
              end
            end
          ensure
            chunks.each(&.release)
          end
        end

        private def build_single_raw(col : Columnar::ColumnArray, row_count : Int32, tbl : Columnar::FlatGroupTable) : Nil
          has_nulls = col.null_count > 0
          case col
          when Columnar::Utf8ViewArray
            row_count.times do |r|
              next if has_nulls && col.null?(r)
              raw = col.raw_bytes(r)
              h = Columnar::RowEncoder.hash_bytes(raw.to_unsafe, raw.size)
              gid, inserted = tbl.find_or_insert(raw.to_unsafe, raw.size, h)
              record_build_row(gid, inserted, r)
            end
          when Columnar::Int64Array
            insert_prim_keys(col, row_count, tbl, has_nulls)
          when Columnar::UInt64Array
            insert_prim_keys(col, row_count, tbl, has_nulls)
          when Columnar::Int32Array
            insert_prim_keys(col, row_count, tbl, has_nulls)
          when Columnar::UInt32Array
            insert_prim_keys(col, row_count, tbl, has_nulls)
          end
        end

        private def insert_prim_keys(col : Columnar::PrimitiveArray(T), row_count : Int32, tbl : Columnar::FlatGroupTable, has_nulls : Bool) : Nil forall T
          ptr = col.values_ptr
          row_count.times do |r|
            next if has_nulls && col.null?(r)
            p = (ptr + r).as(Pointer(UInt8))
            h = hash_prim(ptr[r])
            gid, inserted = tbl.find_or_insert(p, sizeof(T), h)
            record_build_row(gid, inserted, r)
          end
        end

        @[AlwaysInline]
        private def record_build_row(gid : Int32, inserted : Bool, row : Int32) : Nil
          if inserted
            @build_rows_by_group << [row]
            @single_build_rows << row.to_u32
          else
            @unique_build_keys = false
            @build_rows_by_group[gid] << row
          end
        end

        @[AlwaysInline]
        private def hash_prim(v : T) : UInt64 forall T
          h = v.to_u64! ^ 0x9e3779b97f4a7c15_u64
          h ^= h >> 30
          h &*= 0xbf58476d1ce4e5b9_u64
          h ^= h >> 27
          h &*= 0x94d049bb133111eb_u64
          h ^ (h >> 31)
        end

        private def probe_batch(raw_probe : Columnar::RecordBatch) : Columnar::RecordBatch?
          probe = raw_probe.filtered? ? Columnar::Kernels.compact(raw_probe, @pool) : raw_probe.retain
          begin
            row_count = probe.row_count
            pkeys = probe_keys

            # Fast zero-GC path for INNER JOIN with unique build keys & single raw key:
            # writes directly into off-GC SelectionVector buffers (zero GC Array(Int32)#push,
            # zero nested Array derefs, uses Kernels.take without ValidityBitmapBuilder!).
            if @join_type.inner? && @unique_build_keys && @single_raw_key
              tbl = @table
              return nil if tbl.nil? || tbl.empty?
              return probe_inner_unique_fast(probe, probe[pkeys[0]], row_count, tbl)
            end

            probe_indices = Array(Int32).new(row_count)
            build_indices = Array(Int32).new(row_count)
            probe_is_identity = true

            if (tbl = @table) && !tbl.empty?
              if @single_raw_key
                probe_is_identity = probe_single_raw(probe[pkeys[0]], row_count, tbl, probe_indices, build_indices)
              else
                key_cols = pkeys.map { |idx| probe[idx] }
                encoded = Columnar::RowEncoder.encode(key_cols, row_count, @pool)
                begin
                  row_count.times do |pr|
                    if any_null?(key_cols, pr)
                      probe_is_identity = false
                      if !@build_left && (@join_type.left? || @join_type.full?)
                        probe_indices << pr
                        build_indices << -1
                      elsif !@build_left && @join_type.left_anti?
                        probe_indices << pr
                      end
                      next
                    end

                    ptr = encoded.row_ptr(pr)
                    len = encoded.row_len(pr)
                    h = Columnar::RowEncoder.hash_bytes(ptr, len)

                    if gid = tbl.find(ptr, len, h)
                      matches = @build_rows_by_group[gid]
                      probe_is_identity = false if matches.size != 1
                      case @join_type
                      when .left_semi?
                        probe_indices << pr
                      when .left_anti?
                        probe_is_identity = false
                      else
                        matches.each do |br|
                          probe_indices << pr
                          build_indices << br
                          if rm = @right_matched
                            rm[br] = true
                          end
                        end
                      end
                    else
                      probe_is_identity = false
                      if !@build_left && (@join_type.left? || @join_type.full?)
                        probe_indices << pr
                        build_indices << -1
                      elsif !@build_left && @join_type.left_anti?
                        probe_indices << pr
                      end
                    end
                  end
                ensure
                  encoded.release
                end
              end
            else
              probe_is_identity = false
              if !@build_left && (@join_type.left? || @join_type.full?)
                row_count.times do |pr|
                  probe_indices << pr
                  build_indices << -1
                end
                probe_is_identity = true
              elsif !@build_left && @join_type.left_anti?
                row_count.times { |pr| probe_indices << pr }
                probe_is_identity = true
              end
            end

            return nil if probe_indices.empty?
            probe_is_identity = false unless probe_indices.size == row_count
            materialize_join_output(probe, @build_batch, probe_indices, build_indices, probe_is_identity)
          ensure
            probe.release
          end
        end

        private def probe_inner_unique_fast(
          probe : Columnar::RecordBatch,
          col : Columnar::ColumnArray,
          row_count : Int32,
          tbl : Columnar::FlatGroupTable,
        ) : Columnar::RecordBatch?
          probe_sel_buf = Columnar::AlignedBuffer.allocate(row_count * sizeof(UInt32), pool: @pool, zero: false)
          build_sel_buf = Columnar::AlignedBuffer.allocate(row_count * sizeof(UInt32), pool: @pool, zero: false)
          probe_buf_owned = true
          build_buf_owned = true
          p_ptr = probe_sel_buf.as_ptr(UInt32)
          b_ptr = build_sel_buf.as_ptr(UInt32)
          single_ptr = @single_build_rows.to_unsafe
          has_nulls = col.null_count > 0
          out_n = 0

          begin
            case col
            when Columnar::Utf8ViewArray
              vptr = col.views_ptr
              has_last = false
              last_v = Columnar::StringView.new
              last_found = false
              last_br = 0_u32
              row_count.times do |pr|
                next if has_nulls && col.null?(pr)
                sv = vptr[pr]
                if has_last && sv.length == last_v.length && sv.prefix == last_v.prefix && sv.word_a == last_v.word_a && sv.word_b == last_v.word_b
                  if last_found
                    p_ptr[out_n] = pr.to_u32
                    b_ptr[out_n] = last_br
                    out_n += 1
                  end
                  next
                end
                raw = col.raw_bytes(pr)
                h = Columnar::RowEncoder.hash_bytes(raw.to_unsafe, raw.size)
                if gid = tbl.find(raw.to_unsafe, raw.size, h)
                  br = single_ptr[gid]
                  p_ptr[out_n] = pr.to_u32
                  b_ptr[out_n] = br
                  out_n += 1
                  has_last = true
                  last_v = sv
                  last_found = true
                  last_br = br
                else
                  has_last = true
                  last_v = sv
                  last_found = false
                end
              end
            when Columnar::Int64Array
              out_n = probe_inner_unique_prim(col, row_count, tbl, single_ptr, p_ptr, b_ptr, has_nulls)
            when Columnar::UInt64Array
              out_n = probe_inner_unique_prim(col, row_count, tbl, single_ptr, p_ptr, b_ptr, has_nulls)
            when Columnar::Int32Array
              out_n = probe_inner_unique_prim(col, row_count, tbl, single_ptr, p_ptr, b_ptr, has_nulls)
            when Columnar::UInt32Array
              out_n = probe_inner_unique_prim(col, row_count, tbl, single_ptr, p_ptr, b_ptr, has_nulls)
            end

            if out_n == 0
              probe_sel_buf.release
              probe_buf_owned = false
              build_sel_buf.release
              build_buf_owned = false
              return nil
            end

            probe_is_identity = (out_n == row_count)
            build_sel = Columnar::SelectionVector.new(build_sel_buf, out_n)
            build_buf_owned = false
            probe_sel : Columnar::SelectionVector? = if probe_is_identity
                                                       probe_sel_buf.release
                                                       probe_buf_owned = false
                                                       nil
                                                     else
                                                       probe_buf_owned = false
                                                       Columnar::SelectionVector.new(probe_sel_buf, out_n)
                                                     end

            begin
              build = @build_batch.not_nil!
              cols = Array(Columnar::ColumnArray).new(@schema.size)
              begin
                if @build_left
                  build.columns.each { |lc| cols << Columnar::Kernels.take(lc, build_sel, @pool) }
                  if psel = probe_sel
                    probe.columns.each { |rc| cols << Columnar::Kernels.take(rc, psel, @pool) }
                  else
                    probe.columns.each { |rc| cols << rc.retain }
                  end
                else
                  if psel = probe_sel
                    probe.columns.each { |lc| cols << Columnar::Kernels.take(lc, psel, @pool) }
                  else
                    probe.columns.each { |lc| cols << lc.retain }
                  end
                  build.columns.each { |rc| cols << Columnar::Kernels.take(rc, build_sel, @pool) }
                end
                Columnar::RecordBatch.new(@schema, cols, out_n, nil)
              rescue ex
                cols.each(&.release)
                raise ex
              end
            ensure
              build_sel.release
              probe_sel.try(&.release)
            end
          rescue ex
            probe_sel_buf.release if probe_buf_owned
            build_sel_buf.release if build_buf_owned
            raise ex
          end
        end

        private def probe_inner_unique_prim(
          col : Columnar::PrimitiveArray(T),
          row_count : Int32,
          tbl : Columnar::FlatGroupTable,
          single_ptr : Pointer(UInt32),
          p_ptr : Pointer(UInt32),
          b_ptr : Pointer(UInt32),
          has_nulls : Bool,
        ) : Int32 forall T
          ptr = col.values_ptr
          out_n = 0
          if has_nulls
            row_count.times do |pr|
              next if col.null?(pr)
              p = (ptr + pr).as(Pointer(UInt8))
              h = hash_prim(ptr[pr])
              if gid = tbl.find(p, sizeof(T), h)
                p_ptr[out_n] = pr.to_u32
                b_ptr[out_n] = single_ptr[gid]
                out_n += 1
              end
            end
          else
            row_count.times do |pr|
              p = (ptr + pr).as(Pointer(UInt8))
              h = hash_prim(ptr[pr])
              if gid = tbl.find(p, sizeof(T), h)
                p_ptr[out_n] = pr.to_u32
                b_ptr[out_n] = single_ptr[gid]
                out_n += 1
              end
            end
          end
          out_n
        end

        private def probe_single_raw(
          col : Columnar::ColumnArray,
          row_count : Int32,
          tbl : Columnar::FlatGroupTable,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
        ) : Bool
          has_nulls = col.null_count > 0
          case col
          when Columnar::Utf8ViewArray
            probe_utf8_raw(col, row_count, tbl, probe_indices, build_indices, has_nulls)
          when Columnar::Int64Array
            probe_prim_raw(col, row_count, tbl, probe_indices, build_indices, has_nulls)
          when Columnar::UInt64Array
            probe_prim_raw(col, row_count, tbl, probe_indices, build_indices, has_nulls)
          when Columnar::Int32Array
            probe_prim_raw(col, row_count, tbl, probe_indices, build_indices, has_nulls)
          when Columnar::UInt32Array
            probe_prim_raw(col, row_count, tbl, probe_indices, build_indices, has_nulls)
          else
            false
          end
        end

        private def probe_utf8_raw(
          col : Columnar::Utf8ViewArray,
          row_count : Int32,
          tbl : Columnar::FlatGroupTable,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
          has_nulls : Bool,
        ) : Bool
          ident = true
          is_inner = @join_type.inner?
          row_count.times do |pr|
            if has_nulls && col.null?(pr)
              ident = false
              unless is_inner
                if !@build_left && (@join_type.left? || @join_type.full?)
                  probe_indices << pr
                  build_indices << -1
                elsif !@build_left && @join_type.left_anti?
                  probe_indices << pr
                end
              end
              next
            end

            raw = col.raw_bytes(pr)
            h = Columnar::RowEncoder.hash_bytes(raw.to_unsafe, raw.size)
            if gid = tbl.find(raw.to_unsafe, raw.size, h)
              matches = @build_rows_by_group[gid]
              if is_inner
                if matches.size == 1
                  probe_indices << pr
                  build_indices << matches[0]
                else
                  ident = false
                  matches.each do |br|
                    probe_indices << pr
                    build_indices << br
                  end
                end
              else
                ident = false if matches.size != 1
                case @join_type
                when .left_semi?
                  probe_indices << pr
                when .left_anti?
                  ident = false
                else
                  matches.each do |br|
                    probe_indices << pr
                    build_indices << br
                    if rm = @right_matched
                      rm[br] = true
                    end
                  end
                end
              end
            else
              ident = false
              unless is_inner
                if !@build_left && (@join_type.left? || @join_type.full?)
                  probe_indices << pr
                  build_indices << -1
                elsif !@build_left && @join_type.left_anti?
                  probe_indices << pr
                end
              end
            end
          end
          ident
        end

        private def probe_prim_raw(
          col : Columnar::PrimitiveArray(T),
          row_count : Int32,
          tbl : Columnar::FlatGroupTable,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
          has_nulls : Bool,
        ) : Bool forall T
          ident = true
          is_inner = @join_type.inner?
          ptr = col.values_ptr
          row_count.times do |pr|
            if has_nulls && col.null?(pr)
              ident = false
              unless is_inner
                if !@build_left && (@join_type.left? || @join_type.full?)
                  probe_indices << pr
                  build_indices << -1
                elsif !@build_left && @join_type.left_anti?
                  probe_indices << pr
                end
              end
              next
            end

            p = (ptr + pr).as(Pointer(UInt8))
            h = hash_prim(ptr[pr])
            if gid = tbl.find(p, sizeof(T), h)
              matches = @build_rows_by_group[gid]
              if is_inner
                if matches.size == 1
                  probe_indices << pr
                  build_indices << matches[0]
                else
                  ident = false
                  matches.each do |br|
                    probe_indices << pr
                    build_indices << br
                  end
                end
              else
                ident = false if matches.size != 1
                case @join_type
                when .left_semi?
                  probe_indices << pr
                when .left_anti?
                  ident = false
                else
                  matches.each do |br|
                    probe_indices << pr
                    build_indices << br
                    if rm = @right_matched
                      rm[br] = true
                    end
                  end
                end
              end
            else
              ident = false
              unless is_inner
                if !@build_left && (@join_type.left? || @join_type.full?)
                  probe_indices << pr
                  build_indices << -1
                elsif !@build_left && @join_type.left_anti?
                  probe_indices << pr
                end
              end
            end
          end
          ident
        end

        private def emit_unmatched_right : Nil
          build = @build_batch
          rm = @right_matched
          return unless build && rm

          right_indices = [] of Int32
          rm.each_with_index do |matched, rr|
            right_indices << rr unless matched
          end
          return if right_indices.empty?

          cols = Array(Columnar::ColumnArray).new(@schema.size)
          begin
            left_width = @left_stream.schema.size
            left_width.times do |li|
              cols << null_array_for(@left_stream.schema[li].data_type, right_indices.size)
            end
            build.columns.each do |rc|
              cols << Columnar::Kernels.take_nullable(rc, right_indices, @pool)
            end
            @ready << Columnar::RecordBatch.new(@schema, cols, right_indices.size, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        end

        private def materialize_join_output(
          probe : Columnar::RecordBatch,
          build : Columnar::RecordBatch?,
          probe_indices : Array(Int32),
          build_indices : Array(Int32),
          probe_is_identity : Bool,
        ) : Columnar::RecordBatch
          out_len = probe_indices.size
          cols = Array(Columnar::ColumnArray).new(@schema.size)
          begin
            if @build_left
              # Output schema order is [left (build)..., right (probe)...]
              if lb = build
                lb.columns.each do |lc|
                  cols << Columnar::Kernels.take_nullable(lc, build_indices, @pool)
                end
              else
                @left_stream.schema.fields.each do |lf|
                  cols << null_array_for(lf.data_type, out_len)
                end
              end

              if probe_is_identity
                probe.columns.each { |rc| cols << rc.retain }
              else
                probe.columns.each { |rc| cols << Columnar::Kernels.take_nullable(rc, probe_indices, @pool) }
              end
            else
              # Output schema order is [left (probe)..., right (build)...]
              if probe_is_identity
                probe.columns.each { |lc| cols << lc.retain }
              else
                probe.columns.each { |lc| cols << Columnar::Kernels.take_nullable(lc, probe_indices, @pool) }
              end

              unless @join_type.left_semi? || @join_type.left_anti?
                if rb = build
                  rb.columns.each do |rc|
                    cols << Columnar::Kernels.take_nullable(rc, build_indices, @pool)
                  end
                else
                  @right_stream.schema.fields.each do |rf|
                    cols << null_array_for(rf.data_type, out_len)
                  end
                end
              end
            end

            Columnar::RecordBatch.new(@schema, cols, out_len, nil)
          rescue ex
            cols.each(&.release)
            raise ex
          end
        end

        private def null_array_for(dt : Columnar::DataType, length : Int32) : Columnar::ColumnArray
          ScalarValue.null(dt).to_array(length, @pool)
        end

        @[AlwaysInline]
        private def any_null?(cols : Array(Columnar::ColumnArray), row : Int32) : Bool
          cols.any? { |c| c.null?(row) }
        end

        private def release_build_state : Nil
          @build_batch.try(&.release)
          @build_batch = nil
          @table.try(&.release)
          @table = nil
          @build_rows_by_group.clear
          @single_build_rows.clear
          @unique_build_keys = true
          @right_matched = nil
        end
      end
    end
  end
end
