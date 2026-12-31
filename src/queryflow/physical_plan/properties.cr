require "../physical_expr/physical_expr"

module QueryFlow
  # Describes how an `ExecutionPlan`'s output rows are distributed across
  # its `#partition_count` output streams.
  #
  # ```
  # part = QueryFlow::Partitioning::RoundRobin.new(4)
  # part.partition_count # => 4
  # ```
  abstract struct Partitioning
    # :nodoc:
    def initialize
    end

    # Returns the number of output partitions described by this partitioning.
    abstract def partition_count : Int32

    # Returns `true` if `other` represents the same partitioning scheme and count.
    abstract def ==(other : Partitioning) : Bool

    # Formats a readable representation of this partitioning scheme to `io`.
    abstract def to_s(io : IO) : Nil

    # Partitioning where the row-to-partition mapping is arbitrary or unknown.
    struct Unknown < Partitioning
      # Number of output partitions.
      getter partition_count : Int32

      # Creates an `Unknown` partitioning with `partition_count` partitions (>= 1).
      def initialize(@partition_count : Int32 = 1)
        raise ArgumentError.new("partition_count must be >= 1") if @partition_count < 1
      end

      # Returns `true` if `other` is also `Unknown` with the same `#partition_count`.
      def ==(other : Partitioning) : Bool
        other.is_a?(Unknown) && @partition_count == other.partition_count
      end

      # Writes `"Unknown(<partition_count>)"` to `io`.
      def to_s(io : IO) : Nil
        io << "Unknown(" << @partition_count << ')'
      end
    end

    # Partitioning where batches are distributed round-robin across partitions.
    struct RoundRobin < Partitioning
      # Number of output partitions.
      getter partition_count : Int32

      # Creates a `RoundRobin` partitioning with `partition_count` partitions (>= 1).
      def initialize(@partition_count : Int32)
        raise ArgumentError.new("partition_count must be >= 1") if @partition_count < 1
      end

      # Returns `true` if `other` is also `RoundRobin` with the same `#partition_count`.
      def ==(other : Partitioning) : Bool
        other.is_a?(RoundRobin) && @partition_count == other.partition_count
      end

      # Writes `"RoundRobin(<partition_count>)"` to `io`.
      def to_s(io : IO) : Nil
        io << "RoundRobin(" << @partition_count << ')'
      end
    end

    # Hash partitioning routing rows with equal key `#exprs` to the same partition.
    #
    # ```
    # key = QueryFlow::PhysicalColumn.new("user_id", 0, Arrow::DataType.int64)
    # part = QueryFlow::Partitioning::Hash.new([key.as(QueryFlow::PhysicalExpr)], 4)
    # part.partition_count # => 4
    # ```
    struct Hash < Partitioning
      # Key expressions hashed to determine each row's destination partition.
      getter exprs : Array(PhysicalExpr)

      # Number of hash output partitions.
      getter partition_count : Int32

      # Creates a `Hash` partitioning over non-empty `exprs` across `partition_count` partitions.
      def initialize(@exprs : Array(PhysicalExpr), @partition_count : Int32)
        raise ArgumentError.new("Hash partitioning requires >= 1 expr") if @exprs.empty?
        raise ArgumentError.new("partition_count must be >= 1") if @partition_count < 1
      end

      # Returns `true` if `other` is a `Hash` partitioning with matching `#exprs`
      # and `#partition_count`.
      def ==(other : Partitioning) : Bool
        return false unless other.is_a?(Hash) && @partition_count == other.partition_count
        @exprs.map(&.to_s) == other.exprs.map(&.to_s)
      end

      # Writes `"Hash([<exprs>], <partition_count>)"` to `io`.
      def to_s(io : IO) : Nil
        io << "Hash([" << @exprs.map(&.to_s).join(", ") << "], " << @partition_count << ')'
      end
    end
  end

  # Input distribution requirement declared by a physical operator for the
  # `PhysicalOptimizerRules::EnforceDistribution` rule.
  #
  # ```
  # req = QueryFlow::Distribution::SinglePartition.new
  # req.satisfied_by?(QueryFlow::Partitioning::Unknown.new(1)) # => true
  # req.satisfied_by?(QueryFlow::Partitioning::Unknown.new(4)) # => false
  # ```
  abstract struct Distribution
    # :nodoc:
    def initialize
    end

    # Returns `true` if an input with `partitioning` already satisfies this
    # distribution requirement without inserting a repartition or coalesce.
    abstract def satisfied_by?(partitioning : Partitioning) : Bool

    # Accepts any input partitioning without redistribution.
    struct Unspecified < Distribution
      # Creates an `Unspecified` distribution requirement.
      def initialize
      end

      # Always returns `true`.
      def satisfied_by?(partitioning : Partitioning) : Bool
        true
      end
    end

    # Requires all input rows to arrive in a single partition (`partition_count == 1`).
    struct SinglePartition < Distribution
      # Creates a `SinglePartition` distribution requirement.
      def initialize
      end

      # Returns `true` iff `partitioning.partition_count == 1`.
      def satisfied_by?(partitioning : Partitioning) : Bool
        partitioning.partition_count == 1
      end
    end

    # Requires rows with identical `#exprs` values to be co-located on the same partition.
    struct HashPartitioned < Distribution
      # Expressions whose values must be co-located by hash partition.
      getter exprs : Array(PhysicalExpr)

      # Creates a `HashPartitioned` requirement over `exprs`.
      def initialize(@exprs : Array(PhysicalExpr))
      end

      # Returns `true` if `partitioning` has 1 partition or is a `Partitioning::Hash`
      # over the same `#exprs`.
      def satisfied_by?(partitioning : Partitioning) : Bool
        return true if partitioning.partition_count == 1
        return false unless partitioning.is_a?(Partitioning::Hash)
        @exprs.map(&.to_s) == partitioning.exprs.map(&.to_s)
      end
    end
  end
end
