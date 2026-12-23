require "xxhash"
require "hyperloglog"
require "tdigest"

module Querious
  module Sketches
    alias XXHash64 = ::XXHash::XXHash64
    alias HyperLogLog = ::HyperLogLog
    alias TDigest = ::TDigest

    def self.xxhash64(bytes : Bytes, seed : UInt64 = 0_u64) : UInt64
      ::XXHash.hash64(bytes, seed)
    end

    def self.xxhash64(value : String, seed : UInt64 = 0_u64) : UInt64
      ::XXHash.hash64(value, seed)
    end
  end

  alias HyperLogLog = ::HyperLogLog
  alias TDigest = ::TDigest
end
