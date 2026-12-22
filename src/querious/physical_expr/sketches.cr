require "sketches"

module Querious
  # Mergeable approximate sketch primitives (`XXHash64`, `HyperLogLog`, `TDigest`,
  # `CountMinSketch`, `SplitBlockBloomFilter`) backed by the `sketches` shard.
  alias Sketches = ::Sketches
  alias HyperLogLog = ::Sketches::HyperLogLog
  alias TDigest = ::Sketches::TDigest
end
