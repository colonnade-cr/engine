require "arrow-parquet"
require "../physical_plan/execution_plan"

module Colonnade
  module IOFormat
    module Parquet
      # Hands out the row groups of a scan to its partitions. Each has a share of
      # its own, and once that is done takes row groups from other partitions that
      # are running. Shares of partitions that nobody executes remain untouched.
      #
      # :nodoc:
      class RowGroupQueue
        # Kept so that no other context can get the same identity.
        getter context : TaskContext

        # Position of the next row group in each share, and where the share ends.
        # Atomics are used through pointers, as `Array#[]` would return copies.
        @next : Array(Atomic(Int32))
        @ends : Array(Int32)
        @claimed : Array(Atomic(Bool))
        @claims = 0

        def initialize(@row_groups : Array(Arrow::Parquet::RowGroupMeta), partitions : Int32, @context : TaskContext)
          total = @row_groups.size
          @next = Array.new(partitions) { |p| Atomic(Int32).new((total.to_i64 * p // partitions).to_i32) }
          @ends = Array.new(partitions) { |p| (total.to_i64 * (p + 1) // partitions).to_i32 }
          @claimed = Array.new(partitions) { Atomic(Bool).new(false) }
        end

        # Whether `reader` was called for `partition`.
        def claimed?(partition : Int32) : Bool
          (@claimed.to_unsafe + partition).value.get
        end

        # Whether `reader` was called for every partition.
        def fully_claimed? : Bool
          @claims == @claimed.size
        end

        # Returns what `partition` reads. Not safe to call from several fibers at once.
        def reader(partition : Int32) : Reader
          (@claimed.to_unsafe + partition).value.set(true)
          @claims += 1
          Reader.new(self, partition)
        end

        protected def next?(partition : Int32) : Arrow::Parquet::RowGroupMeta?
          if row_group = take?(partition)
            return row_group
          end
          loop do
            busiest = -1
            most = 0
            @ends.each_with_index do |finish, other|
              left = finish - (@next.to_unsafe + other).value.get
              busiest, most = other, left if left > most && claimed?(other)
            end
            return nil if most == 0
            if row_group = take?(busiest)
              return row_group
            end
          end
        end

        private def take?(share : Int32) : Arrow::Parquet::RowGroupMeta?
          return nil if (@next.to_unsafe + share).value.get >= @ends[share]
          index = (@next.to_unsafe + share).value.add(1)
          index < @ends[share] ? @row_groups[index] : nil
        end

        # The row groups one partition reads.
        struct Reader
          def initialize(@queue : RowGroupQueue, @partition : Int32)
          end

          # Returns a row group that no other partition gets, or `nil` once all
          # that can be read are taken.
          def next? : Arrow::Parquet::RowGroupMeta?
            @queue.next?(@partition)
          end

          # Whether the scan has no row groups at all.
          def empty? : Bool
            @queue.@row_groups.empty?
          end
        end
      end
    end
  end
end
