require "sync"
require "./execution_plan"
require "../common/workers"

module QueryFlow
  module Physical
    # Join keys seen on the build side of a hash join, used to discard rows of
    # the probe side before they are even decoded.
    #
    # Keeps the range of the keys and, unless that is very wide, the exact set. A
    # filter may let through rows that do not match, but never drops one that does.
    # NULLs never match.
    #
    # ```
    # keys = Arrow::Int64Array.from_values([3_i64, 5_i64, 9_i64])
    # filter = QueryFlow::Physical::RuntimeFilter.build(keys).not_nil!
    # filter.matches?(5_i64)        # => true
    # filter.matches?(6_i64)        # => false
    # filter.matches?(4_i64..8_i64) # => true
    # keys.release
    # ```
    class RuntimeFilter
      # Integer types a filter can hold.
      alias Key = Int32 | Int64 | UInt32 | UInt64

      # Maximum number of bitset bits budgeted per build row before falling back to range-only filtering.
      BITS_PER_ROW = 256_u64

      # Minimum bitset span (in bits) always allowed regardless of build row count.
      MIN_BITS = 1_u64 << 20

      # Hard upper bound on bitset size (in bits) to cap memory usage for wide key ranges.
      MAX_BITS = 1_u64 << 27

      @min : UInt64
      @span : UInt64
      @bits : Array(UInt64)?
      @empty : Bool

      # Creates a `RuntimeFilter` covering `min..(min + span)` with an optional exact bitset `bits`.
      private def initialize(@min : UInt64, @span : UInt64, @bits : Array(UInt64)?, @empty : Bool = false)
      end

      # Whether join keys of type `kind` can be filtered.
      #
      # ```
      # QueryFlow::Physical::RuntimeFilter.supported?(Arrow::DataType.date32.kind)  # => true
      # QueryFlow::Physical::RuntimeFilter.supported?(Arrow::DataType.float64.kind) # => false
      # ```
      def self.supported?(kind : Arrow::TypeKind) : Bool
        kind.int32? || kind.int64? || kind.uint32? || kind.uint64? || kind.date32? || kind.timestamp? || kind.duration?
      end

      # Returns the filter of a build side without rows, which matches nothing.
      #
      # ```
      # QueryFlow::Physical::RuntimeFilter.none.matches?(1_i64) # => false
      # ```
      def self.none : RuntimeFilter
        new(0_u64, 0_u64, nil, empty: true)
      end

      # Collects the values of `column`, or returns `nil` if its type is not
      # supported or its values are not stored plainly.
      #
      # ```
      # keys = Arrow::Int32Array.from_values([1, 2])
      # filter = QueryFlow::Physical::RuntimeFilter.build(keys)
      # keys.release
      # ```
      def self.build(column : Arrow::ColumnArray) : RuntimeFilter?
        case column
        when Arrow::Int64Array  then build_typed(column)
        when Arrow::Int32Array  then build_typed(column)
        when Arrow::UInt64Array then build_typed(column)
        when Arrow::UInt32Array then build_typed(column)
        end
      end

      # Builds a `RuntimeFilter` from a typed integer primitive array `column`,
      # recording an exact bitset when the value span fits within the bit budget.
      private def self.build_typed(column : Arrow::PrimitiveArray(T)) : RuntimeFilter forall T
        rows = column.length
        return none if column.null_count == rows
        values = column.values_ptr
        has_nulls = column.null_count > 0
        min = T::MAX
        max = T::MIN
        rows.times do |i|
          next if has_nulls && column.null?(i)
          value = values[i]
          min = value if value < min
          max = value if value > max
        end
        low = widen(min)
        span = widen(max) &- low
        return new(low, span, nil) if span >= (rows.to_u64 * BITS_PER_ROW).clamp(MIN_BITS, MAX_BITS)

        bits = Array(UInt64).new((span >> 6).to_i32 + 1, 0_u64)
        words = bits.to_unsafe
        rows.times do |i|
          next if has_nulls && column.null?(i)
          offset = widen(values[i]) &- low
          words[offset >> 6] |= 1_u64 << (offset & 63)
        end
        new(low, span, bits)
      end

      # Whether no key can match, so a join has nothing to return.
      #
      # ```
      # QueryFlow::Physical::RuntimeFilter.none.empty? # => true
      # ```
      def empty? : Bool
        @empty
      end

      # Returns the size of the key set in bytes.
      #
      # ```
      # QueryFlow::Physical::RuntimeFilter.none.size_bytes # => 0
      # ```
      def size_bytes : Int64
        (@bits.try(&.size) || 0).to_i64 * sizeof(UInt64)
      end

      # Whether `key` may be on the build side.
      #
      # ```
      # filter.matches?(42_i64)
      # ```
      @[AlwaysInline]
      def matches?(key : Key) : Bool
        return false if @empty
        offset = self.class.widen(key) &- @min
        return false if offset > @span
        bits = @bits
        bits.nil? || bits.unsafe_fetch(offset >> 6).bit(offset & 63) == 1
      end

      # Whether any key in the inclusive `range` may be on the build side.
      #
      # ```
      # filter.matches?(1_i64..100_i64)
      # ```
      def matches?(range : Range(T, T)) : Bool forall T
        return false if @empty
        # The smallest key as a number of type `T`, which wrapped around if negative.
        low = T.new!(@min).to_i128
        first = Math.max(range.begin.to_i128, low)
        last = Math.min(range.end.to_i128, low + @span)
        return false if first > last
        bits = @bits
        bits.nil? || any_bit?(bits, (first - low).to_u64, (last - low).to_u64)
      end

      # Returns `true` if any bit in the inclusive bit range `from..to` is set in `bits`.
      private def any_bit?(bits : Array(UInt64), from : UInt64, to : UInt64) : Bool
        first_word = from >> 6
        last_word = to >> 6
        first_mask = UInt64::MAX << (from & 63)
        last_mask = UInt64::MAX >> (63 - (to & 63))
        return (bits[first_word] & first_mask & last_mask) != 0 if first_word == last_word
        return true if (bits[first_word] & first_mask) != 0 || (bits[last_word] & last_mask) != 0
        (first_word + 1...last_word).any? { |word| bits[word] != 0 }
      end

      # Returns the rows of `column` that may match, or `nil` if it is not
      # stored as plain integers.
      #
      # ```
      # selection = filter.select(batch["l_partkey"], pool)
      # ```
      def select(column : Arrow::ColumnArray, pool : Arrow::MemoryPool) : Arrow::SelectionVector?
        case column
        when Arrow::Int64Array  then select_typed(column, pool)
        when Arrow::Int32Array  then select_typed(column, pool)
        when Arrow::UInt64Array then select_typed(column, pool)
        when Arrow::UInt32Array then select_typed(column, pool)
        end
      end

      # Evaluates this filter against a typed integer `column` and returns a
      # `SelectionVector` of non-null row indices that pass.
      private def select_typed(column : Arrow::PrimitiveArray(T), pool : Arrow::MemoryPool) : Arrow::SelectionVector forall T
        rows = column.length
        buffer = Arrow::AlignedBuffer.allocate(Math.max(rows, 1).to_i64 * sizeof(UInt32), pool: pool, zero: false)
        selected = buffer.as_ptr(UInt32)
        values = column.values_ptr
        min = @min
        span = @span
        count = 0
        if @empty
          # Nothing can match.
        elsif bits = @bits
          words = bits.to_unsafe
          i = 0
          while i < rows
            offset = self.class.widen(values[i]) &- min
            inside = offset <= span
            # Reads the first word for keys out of range, rather than branching.
            word = words[(inside ? offset : 0_u64) >> 6]
            selected[count] = i.to_u32!
            count &+= (inside ? (word >> (offset & 63)) & 1 : 0_u64).to_i32!
            i &+= 1
          end
        else
          i = 0
          while i < rows
            selected[count] = i.to_u32!
            count &+= 1 if (self.class.widen(values[i]) &- min) <= span
            i &+= 1
          end
        end

        if column.null_count > 0
          valid = 0
          count.times do |n|
            row = selected[n]
            next if column.null?(row.to_i32!)
            selected[valid] = row
            valid += 1
          end
          count = valid
        end
        Arrow::SelectionVector.new(buffer, count)
      end

      # Maps a key to an unsigned number such that differences keep their meaning.
      #
      # :nodoc:
      @[AlwaysInline]
      def self.widen(value : Int32 | Int64) : UInt64
        value.to_i64!.to_u64!
      end

      # Widens an unsigned integer key to `UInt64` for offset arithmetic.
      #
      # :nodoc:
      @[AlwaysInline]
      def self.widen(value : UInt32 | UInt64) : UInt64
        value.to_u64!
      end
    end

    # Hands a `RuntimeFilter` from the join that builds it to the scans using it.
    #
    # ```
    # slot = QueryFlow::Physical::RuntimeFilterSlot.new
    # slot.resolve(QueryFlow::Physical::RuntimeFilter.none)
    # slot.wait(QueryFlow::CancellationToken.new).try(&.empty?) # => true
    # ```
    class RuntimeFilterSlot
      # Interval between cancellation checks while waiting for `#resolve`.
      POLL_INTERVAL = 20.milliseconds

      @filter : RuntimeFilter?
      @resolved = Atomic(Bool).new(false)
      @done = Channel(Nil).new
      @waiting = Atomic(Int32).new(0)

      # Creates a slot whose filter is not known yet.
      def initialize
      end

      # Provides the filter, or `nil` if there will be none. Only the first call counts.
      #
      # ```
      # slot.resolve(nil)
      # ```
      def resolve(filter : RuntimeFilter?) : Nil
        return if @resolved.swap(true)
        @filter = filter
        @done.close
        Workers.wake(@waiting.get)
      end

      # Waits for the filter. Returns `nil` if there is none or `cancellation`
      # was requested.
      #
      # ```
      # filter = slot.wait(context.cancellation)
      # ```
      def wait(cancellation : CancellationToken) : RuntimeFilter?
        @waiting.add(1)
        until cancellation.cancelled?
          select
          when @done.receive?
            return @filter
          when timeout(POLL_INTERVAL)
          end
        end
      end
    end

    # A join key whose values a `HashJoinExec` publishes to scans of its probe side.
    #
    # ```
    # source = QueryFlow::Physical::RuntimeFilterSource.new(key: 0)
    # ```
    struct RuntimeFilterSource
      @@last_id = Atomic(UInt64).new(0_u64)

      # Identifies the filter among those of a query.
      getter id : UInt64

      # Position of the key among the key columns of the join.
      getter key : Int32

      # Creates a source for join key number `key`, with an `id` of its own.
      def initialize(@key : Int32)
        @id = @@last_id.add(1_u64) + 1
      end
    end

    # Use of a runtime filter by a scan.
    #
    # ```
    # target = QueryFlow::Physical::RuntimeFilterTarget.new(source.id, column: 1, selectivity: 0.05)
    # ```
    record RuntimeFilterTarget,
      # `RuntimeFilterSource#id` of the filter.
      id : UInt64,
      # Output column of the scan to check.
      column : Int32,
      # Estimated share of rows that pass.
      selectivity : Float64
  end
end
