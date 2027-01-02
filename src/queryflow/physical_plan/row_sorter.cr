require "../physical_expr/physical_expr"

module QueryFlow
  module Physical
    # Sorts row numbers by any number of key columns of any orderable type.
    #
    # Rows are sorted by the first 8 bytes of a key, encoded as an integer with
    # the same order. Only runs of rows for which these are equal are then sorted
    # by what follows: the next bytes of a string, or the next key.
    #
    # :nodoc:
    class RowSorter
      # An encoded part of the key of `row`.
      record Entry, prefix : UInt64, row : UInt32

      # Up to this many rows are compared with each other directly.
      INSERTION_ROWS = 16
      # From this many rows on, a radix sort is faster than one that compares.
      RADIX_ROWS = 512
      # Bytes of equal strings to look at before comparing them as a whole.
      MAX_PREFIX_BYTES = 64

      @entries : Arrow::AlignedBuffer? = nil
      @capacity = 0
      @base = Pointer(UInt32).null

      # Sorts by `keys`, of which none may be constant arrays, as `exprs` tell.
      def initialize(@keys : Array(Arrow::ColumnArray), @exprs : Array(PhysicalSortExpr), @pool : Arrow::MemoryPool)
      end

      # Yields a sorter and releases its memory afterwards.
      def self.open(keys : Array(Arrow::ColumnArray), exprs : Array(PhysicalSortExpr), pool : Arrow::MemoryPool, &)
        sorter = new(keys, exprs, pool)
        begin
          yield sorter
        ensure
          sorter.release
        end
      end

      # Releases the scratch entry buffer back to the memory pool.
      def release : Nil
        @entries.try(&.release)
        @entries = nil
        @capacity = 0
      end

      # Sorts the `count` row numbers at `rows`, which have to be ascending. Rows
      # with equal keys remain so.
      def sort(rows : Pointer(UInt32), count : Int32) : Nil
        return if count < 2
        if count > INSERTION_ROWS && count > @capacity
          release
          # Room for the entries, and for moving them around while sorting.
          @entries = Arrow::AlignedBuffer.allocate(count.to_i64 * 2 * sizeof(Entry), pool: @pool, zero: false)
          @capacity = count
        end
        @base = rows
        sort_run(rows, count, 0, 0)
      end

      # Compares rows `a` and `b` by the keys from number `level` on.
      def compare(a : UInt32, b : UInt32, level : Int32 = 0) : Int32
        RowSorter.compare(@keys, @exprs, a.to_i32!, b.to_i32!, level)
      end

      # :ditto:
      def self.compare(keys : Array(Arrow::ColumnArray), exprs : Array(PhysicalSortExpr), a : Int32, b : Int32, level : Int32 = 0) : Int32
        while level < exprs.size
          key, expr = keys.unsafe_fetch(level), exprs.unsafe_fetch(level)
          level += 1
          a_null, b_null = key.null?(a), key.null?(b)
          if a_null || b_null
            next if a_null && b_null
            return a_null == expr.nulls_first? ? -1 : 1
          end
          result = compare_values(key, a, b)
          return expr.asc? ? result : -result unless result == 0
        end
        0
      end

      # Compares non-null values at rows `a` and `b` in column `key`, returning
      # `-1`, `0`, or `1`.
      private def self.compare_values(key : Arrow::ColumnArray, a : Int32, b : Int32) : Int32
        {% begin %}
        case key
        {% for type in %w(Int64 Int32 Int16 Int8 UInt64 UInt32 UInt16 UInt8 Decimal128) %}
          when Arrow::{{type.id}}Array then key.raw_value(a) <=> key.raw_value(b)
        {% end %}
        when Arrow::Float64Array then compare_floats(key.raw_value(a), key.raw_value(b))
        when Arrow::Float32Array then compare_floats(key.raw_value(a), key.raw_value(b))
        when Arrow::BooleanArray
          (key.raw_value(a) ? 1 : 0) <=> (key.raw_value(b) ? 1 : 0)
        when Arrow::Utf8ViewArray
          (key.raw_bytes(a) <=> key.raw_bytes(b)).sign
        when Arrow::BinaryViewArray
          (key.raw_bytes(a) <=> key.raw_bytes(b)).sign
        when Arrow::IntervalArray
          key[a].not_nil! <=> key[b].not_nil!
        when Arrow::DictionaryArray
          compare_values(key.values, key.key_at(a), key.key_at(b))
        when Arrow::NullColumnArray
          0
        else
          raise UnsupportedError.new("Cannot sort by #{key.data_type}")
        end
        {% end %}
      end

      # `NaN` equals itself and is larger than any other number.
      private def self.compare_floats(a : Float, b : Float) : Int32
        (a <=> b) || (a.nan? ? 1 : 0) - (b.nan? ? 1 : 0)
      end

      # Sorts rows that are equal in all keys before number `level`, and in the
      # first `offset` bytes of that one if it is a string.
      private def sort_run(rows : Pointer(UInt32), count : Int32, level : Int32, offset : Int32) : Nil
        return if count < 2 || level == @keys.size
        return insertion_sort(rows, count, level) if count <= INSERTION_ROWS
        key = @keys[level]
        if offset == 0
          rows, count = split_nulls(rows, count, level)
          return if count < 2
        end

        entries = entries_for(rows)
        asc = @exprs[level].asc?
        {% begin %}
        case key
        {% for type in %w(Int64 Int32 Int16 Int8) %}
          when Arrow::{{type.id}}Array
            encode(rows, count, entries, asc) { |row| key.raw_value(row).to_i64!.to_u64! ^ (1_u64 << 63) }
        {% end %}
        {% for type in %w(UInt64 UInt32 UInt16 UInt8) %}
          when Arrow::{{type.id}}Array
            encode(rows, count, entries, asc) { |row| key.raw_value(row).to_u64! }
        {% end %}
        {% for type in %w(Float64 Float32) %}
          when Arrow::{{type.id}}Array
            encode(rows, count, entries, asc) { |row| RowSorter.encode_float(key.raw_value(row).to_f64) }
        {% end %}
        when Arrow::BooleanArray
          encode(rows, count, entries, asc) { |row| key.raw_value(row) ? 1_u64 : 0_u64 }
        when Arrow::Decimal128Array
          encode(rows, count, entries, asc) do |row|
            key.raw_value(row).clamp(Int64::MIN.to_i128, Int64::MAX.to_i128).to_i64!.to_u64! ^ (1_u64 << 63)
          end
        when Arrow::Utf8ViewArray
          encode(rows, count, entries, asc) { |row| RowSorter.encode_bytes(key.raw_bytes(row), offset) }
        when Arrow::BinaryViewArray
          encode(rows, count, entries, asc) { |row| RowSorter.encode_bytes(key.raw_bytes(row), offset) }
        when Arrow::DictionaryArray
          values = key.values
          return compare_sort(rows, count, level) unless values.is_a?(Arrow::Utf8ViewArray)
          encode(rows, count, entries, asc) { |row| RowSorter.encode_bytes(values.raw_bytes(key.key_at(row)), offset) }
        else
          return compare_sort(rows, count, level)
        end
        {% end %}

        sort_entries(entries, count)
        count.times { |i| rows[i] = entries[i].row }
        sort_ties(rows, count, entries, level, offset)
      end

      # Sorts every run of rows with equal prefixes by the rest of their keys.
      private def sort_ties(rows : Pointer(UInt32), count : Int32, entries : Pointer(Entry), level : Int32, offset : Int32) : Nil
        start = 0
        while start < count
          prefix = entries[start].prefix
          finish = start + 1
          while finish < count && entries[finish].prefix == prefix
            finish += 1
          end
          if finish - start > 1
            run, size = rows + start, finish - start
            case rest_after(run, size, level, offset, prefix)
            in .next_key?   then sort_run(run, size, level + 1, 0)
            in .next_bytes? then sort_run(run, size, level, offset + 8)
            in .unknown?    then compare_sort(run, size, level)
            end
          end
          start = finish
        end
      end

      # What remains to be sorted by among rows with equal prefixes.
      private enum Rest
        # The current key is completely resolved; tie-break on the next sort key.
        NextKey
        # More bytes remain in the current variable-length key; encode the next 8-byte chunk.
        NextBytes
        # Prefix encoding cannot distinguish the tie; fall back to full comparison sort.
        Unknown
      end

      # Determines how a run of rows sharing `prefix` at key `level` and byte
      # `offset` should be tie-broken.
      private def rest_after(rows : Pointer(UInt32), count : Int32, level : Int32, offset : Int32, prefix : UInt64) : Rest
        key = @keys[level]
        case key
        when Arrow::Decimal128Array
          # Larger numbers than fit are all encoded as the largest one.
          prefix == 0 || prefix == UInt64::MAX ? Rest::Unknown : Rest::NextKey
        when Arrow::Utf8ViewArray
          rest_of_bytes(rows, count, offset) { |row| key.raw_bytes(row).size }
        when Arrow::BinaryViewArray
          rest_of_bytes(rows, count, offset) { |row| key.raw_bytes(row).size }
        when Arrow::DictionaryArray
          values = key.values.as(Arrow::Utf8ViewArray)
          rest_of_bytes(rows, count, offset) { |row| values.raw_bytes(key.key_at(row)).size }
        else
          Rest::NextKey
        end
      end

      # Inspects byte lengths of tied string/binary rows at `offset` to decide
      # whether to advance to the next key, encode the next 8 bytes, or fall back
      # to full comparison.
      private def rest_of_bytes(rows : Pointer(UInt32), count : Int32, offset : Int32, &) : Rest
        shortest = Int32::MAX
        longest = 0
        count.times do |i|
          size = yield rows[i].to_i32!
          shortest = size if size < shortest
          longest = size if size > longest
        end
        if longest <= offset + 8
          # Different sizes mean that some end with zero bytes.
          shortest == longest ? Rest::NextKey : Rest::Unknown
        else
          offset + 8 < MAX_PREFIX_BYTES ? Rest::NextBytes : Rest::Unknown
        end
      end

      # Moves rows without a value to their end, sorts them by the next key, and
      # returns the other ones.
      private def split_nulls(rows : Pointer(UInt32), count : Int32, level : Int32) : {Pointer(UInt32), Int32}
        key = @keys[level]
        return {rows, count} if key.null_count == 0 && !(key.is_a?(Arrow::DictionaryArray) && key.values.null_count > 0)
        nulls_first = @exprs[level].nulls_first?
        # Whichever kind comes first is compacted in place, the other one set aside.
        aside = entries_for(rows).as(Pointer(UInt32))
        kept = moved = 0
        count.times do |i|
          row = rows[i]
          if key.null?(row.to_i32!) == nulls_first
            rows[kept] = row
            kept += 1
          else
            aside[moved] = row
            moved += 1
          end
        end
        (rows + kept).copy_from(aside, moved)
        if nulls_first
          sort_run(rows, kept, level + 1, 0)
          {rows + kept, moved}
        else
          sort_run(rows + kept, moved, level + 1, 0)
          {rows, kept}
        end
      end

      # Every run has the part of the buffer to itself that corresponds to its
      # position, so sorting one does not affect the entries of later ones.
      private def entries_for(rows : Pointer(UInt32)) : Pointer(Entry)
        @entries.not_nil!.as_ptr(Entry) + (rows - @base)
      end

      # Populates `entries` with order-preserving `UInt64` prefixes for `rows`,
      # bitwise-inverting prefixes when sorting descending (`asc == false`).
      @[AlwaysInline]
      private def encode(rows : Pointer(UInt32), count : Int32, entries : Pointer(Entry), asc : Bool, & : Int32 -> UInt64) : Nil
        flip = asc ? 0_u64 : UInt64::MAX
        i = 0
        while i < count
          row = rows[i]
          entries[i] = Entry.new((yield row.to_i32!) ^ flip, row)
          i += 1
        end
      end

      # Returns bytes `offset...offset + 8`, padded with zeros.
      @[AlwaysInline]
      def self.encode_bytes(bytes : Bytes, offset : Int32) : UInt64
        left = bytes.size - offset
        source = bytes.to_unsafe + offset
        if left >= 8
          source.as(Pointer(UInt64)).value.byte_swap
        else
          prefix = 0_u64
          left.times { |i| prefix |= source[i].to_u64! << (56 - 8 * i) } if left > 0
          prefix
        end
      end

      # Encodes a `Float64` as a `UInt64` whose unsigned order matches SQL float
      # ordering (`-0.0 == +0.0`, `NaN` sorts last).
      @[AlwaysInline]
      def self.encode_float(value : Float64) : UInt64
        return UInt64::MAX if value.nan?
        return 1_u64 << 63 if value == 0.0
        bits = value.unsafe_as(UInt64)
        bits >> 63 == 1 ? ~bits : bits | (1_u64 << 63)
      end

      # Stable insertion sort for small runs (`count <= INSERTION_ROWS`) starting at key `level`.
      private def insertion_sort(rows : Pointer(UInt32), count : Int32, level : Int32) : Nil
        i = 1
        while i < count
          row = rows[i]
          at = i
          while at > 0 && compare(rows[at - 1], row, level) > 0
            rows[at] = rows[at - 1]
            at -= 1
          end
          rows[at] = row
          i += 1
        end
      end

      # Comparison-based fallback sort starting at key `level`, breaking ties by row index for stability.
      private def compare_sort(rows : Pointer(UInt32), count : Int32, level : Int32) : Nil
        Slice.new(rows, count).sort! do |a, b|
          result = compare(a, b, level)
          result == 0 ? a <=> b : result
        end
      end

      # Sorts `entries` by `prefix` (and stably by `row` on ties), using an 8-pass
      # LSD radix sort for `count >= RADIX_ROWS` and comparison sort for smaller runs.
      private def sort_entries(entries : Pointer(Entry), count : Int32) : Nil
        if count < RADIX_ROWS
          Slice.new(entries, count).unstable_sort! do |a, b|
            result = a.prefix <=> b.prefix
            result == 0 ? a.row <=> b.row : result
          end
          return
        end

        # Entries and working space alternate, one byte of the prefix at a time.
        source, target = entries, entries + @capacity
        counts = StaticArray(UInt32, 2048).new(0_u32)
        at = counts.to_unsafe
        count.times do |i|
          prefix = source[i].prefix
          8.times { |digit| (at + digit * 256 + ((prefix >> (digit * 8)) & 0xFF)).value &+= 1 }
        end
        first = source[0].prefix
        8.times do |digit|
          shift = digit * 8
          digits = at + digit * 256
          next if digits[(first >> shift) & 0xFF] == count
          total = 0_u32
          256.times do |value|
            size = digits[value]
            digits[value] = total
            total &+= size
          end
          i = 0
          while i < count
            entry = source[i]
            slot = digits + ((entry.prefix >> shift) & 0xFF)
            target[slot.value] = entry
            slot.value &+= 1
            i += 1
          end
          source, target = target, source
        end
        entries.copy_from(source, count) unless source == entries
      end
    end
  end
end
