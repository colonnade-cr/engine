module QueryFlow
  module Physical
    # Row numbers by the group they belong to, all in one piece of memory.
    #
    # ```
    # partitions = QueryFlow::Physical::RowPartitions.new(Slice[0, 1, 0], 2)
    # partitions.size # => 2
    # ```
    #
    # :nodoc:
    class RowPartitions
      include Enumerable(Slice(Int32))

      # Creates a `RowPartitions` backed by packed row indices `rows` and group
      # boundary offsets `starts`.
      protected def initialize(@rows : Slice(Int32), @starts : Slice(Int32))
      end

      # Groups rows by `group_ids`, numbers less than `group_count`. The rows of
      # every group are in ascending order.
      def self.new(group_ids : Slice(Int32), group_count : Int32) : self
        starts = Slice(Int32).new(group_count + 1)
        group_ids.each { |group| starts[group + 1] += 1 }
        group_count.times { |group| starts[group + 1] += starts[group] }
        rows = Slice(Int32).new(group_ids.size)
        group_ids.each_with_index do |group, row|
          rows[starts[group]] = row
          starts[group] += 1
        end
        # Every start was moved to that of the next group.
        group_count.downto(1) { |group| starts[group] = starts[group - 1] }
        starts[0] = 0
        new(rows, starts)
      end

      # A single group of `count` rows.
      def self.single(count : Int32) : self
        new(Slice(Int32).new(count) { |row| row }, Slice[0, count])
      end

      # Returns the number of groups.
      def size : Int32
        @starts.size - 1
      end

      # Yields the rows of each group, which may be reordered.
      def each(& : Slice(Int32) ->) : Nil
        size.times { |group| yield @rows[@starts[group], @starts[group + 1] - @starts[group]] }
      end

      # Returns a copy whose rows can be reordered independently.
      def dup : self
        self.class.new(@rows.dup, @starts)
      end
    end
  end
end
