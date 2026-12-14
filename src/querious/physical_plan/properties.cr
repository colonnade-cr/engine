require "../physical_expr/physical_expr"

module Querious
  # Describes how an `ExecutionPlan`'s output rows are distributed across
  # its `partition_count` output streams.
  abstract struct Partitioning
    abstract def partition_count : Int32
    abstract def ==(other : Partitioning) : Bool
    abstract def to_s(io : IO) : Nil

    struct Unknown < Partitioning
      getter partition_count : Int32

      def initialize(@partition_count : Int32 = 1)
        raise ArgumentError.new("partition_count must be >= 1") if @partition_count < 1
      end

      def ==(other : Partitioning) : Bool
        other.is_a?(Unknown) && @partition_count == other.partition_count
      end

      def to_s(io : IO) : Nil
        io << "Unknown(" << @partition_count << ')'
      end
    end

    struct RoundRobin < Partitioning
      getter partition_count : Int32

      def initialize(@partition_count : Int32)
        raise ArgumentError.new("partition_count must be >= 1") if @partition_count < 1
      end

      def ==(other : Partitioning) : Bool
        other.is_a?(RoundRobin) && @partition_count == other.partition_count
      end

      def to_s(io : IO) : Nil
        io << "RoundRobin(" << @partition_count << ')'
      end
    end

    struct Hash < Partitioning
      getter exprs : Array(PhysicalExpr)
      getter partition_count : Int32

      def initialize(@exprs : Array(PhysicalExpr), @partition_count : Int32)
        raise ArgumentError.new("Hash partitioning requires >= 1 expr") if @exprs.empty?
        raise ArgumentError.new("partition_count must be >= 1") if @partition_count < 1
      end

      def ==(other : Partitioning) : Bool
        return false unless other.is_a?(Hash) && @partition_count == other.partition_count
        @exprs.map(&.to_s) == other.exprs.map(&.to_s)
      end

      def to_s(io : IO) : Nil
        io << "Hash([" << @exprs.map(&.to_s).join(", ") << "], " << @partition_count << ')'
      end
    end
  end

  # Input distribution requirement declared by a physical operator for the
  # `EnforceDistribution` physical optimizer rule.
  abstract struct Distribution
    abstract def satisfied_by?(partitioning : Partitioning) : Bool

    struct Unspecified < Distribution
      def satisfied_by?(partitioning : Partitioning) : Bool
        true
      end
    end

    struct SinglePartition < Distribution
      def satisfied_by?(partitioning : Partitioning) : Bool
        partitioning.partition_count == 1
      end
    end

    struct HashPartitioned < Distribution
      getter exprs : Array(PhysicalExpr)

      def initialize(@exprs : Array(PhysicalExpr))
      end

      def satisfied_by?(partitioning : Partitioning) : Bool
        return true if partitioning.partition_count == 1
        return false unless partitioning.is_a?(Partitioning::Hash)
        @exprs.map(&.to_s) == partitioning.exprs.map(&.to_s)
      end
    end
  end
end
