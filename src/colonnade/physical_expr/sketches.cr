require "xxhash"
require "hyperloglog"
require "tdigest"

module Colonnade
  # Probabilistic sketch and fast hashing utilities used by approximate
  # aggregate accumulators such as `ApproxCountDistinctGroupsAccumulator` and
  # `ApproxPercentileGroupsAccumulator`.
  #
  # ```
  # digest = Colonnade::Sketches.xxhash64("analytics-key")
  # hll = Colonnade::Sketches::HyperLogLog.new
  # hll.add("user-1")
  # hll.add("user-2")
  # hll.estimate.round.to_i64 # => 2
  # ```
  module Sketches
    # Re-exported 64-bit streaming XXHash64 hasher from the `xxhash` shard.
    alias XXHash64 = ::XXHash::XXHash64

    # Re-exported HyperLogLog cardinality estimation sketch from the `hyperloglog` shard.
    alias HyperLogLog = ::HyperLogLog

    # Re-exported t-digest streaming quantile sketch from the `tdigest` shard.
    alias TDigest = ::TDigest

    # Computes the 64-bit XXHash64 digest of raw `bytes` using an optional `seed`.
    #
    # ```
    # hash = Colonnade::Sketches.xxhash64("hello".to_slice, seed: 42_u64)
    # ```
    def self.xxhash64(bytes : Bytes, seed : UInt64 = 0_u64) : UInt64
      ::XXHash.hash64(bytes, seed)
    end

    # Computes the 64-bit XXHash64 digest of `value` using an optional `seed`.
    #
    # ```
    # hash = Colonnade::Sketches.xxhash64("hello", seed: 42_u64)
    # ```
    def self.xxhash64(value : String, seed : UInt64 = 0_u64) : UInt64
      ::XXHash.hash64(value, seed)
    end
  end

  # Top-level alias for `::HyperLogLog` used by approximate distinct-count accumulators.
  alias HyperLogLog = ::HyperLogLog

  # Top-level alias for `::TDigest` used by approximate percentile accumulators.
  alias TDigest = ::TDigest
end
