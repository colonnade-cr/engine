module Querious
  # Self-contained mergeable approximate sketch primitives for distributed
  # partial+final aggregation in bounded memory.
  module Sketches
    private XXH_PRIME64_1 = 0x9E3779B185EBCA87_u64
    private XXH_PRIME64_2 = 0xC2B2AE3D27D4EB4F_u64
    private XXH_PRIME64_3 = 0x165667B19E3779F9_u64
    private XXH_PRIME64_4 = 0x85EBCA77C2B2AE63_u64
    private XXH_PRIME64_5 = 0x27D4EB2F165667C5_u64

    @[AlwaysInline]
    private def self.rotl64(x : UInt64, r : Int32) : UInt64
      (x << r) | (x >> (64 - r))
    end

    @[AlwaysInline]
    private def self.xxh64_round(acc : UInt64, input : UInt64) : UInt64
      acc = acc &+ (input &* XXH_PRIME64_2)
      acc = rotl64(acc, 31)
      acc &* XXH_PRIME64_1
    end

    @[AlwaysInline]
    private def self.xxh64_merge_round(acc : UInt64, val : UInt64) : UInt64
      v = xxh64_round(0_u64, val)
      acc ^= v
      (acc &* XXH_PRIME64_1) &+ XXH_PRIME64_4
    end

    @[AlwaysInline]
    private def self.read_u64_le(ptr : Pointer(UInt8), off : Int32) : UInt64
      ptr[off].to_u64 |
        (ptr[off + 1].to_u64 << 8) |
        (ptr[off + 2].to_u64 << 16) |
        (ptr[off + 3].to_u64 << 24) |
        (ptr[off + 4].to_u64 << 32) |
        (ptr[off + 5].to_u64 << 40) |
        (ptr[off + 6].to_u64 << 48) |
        (ptr[off + 7].to_u64 << 56)
    end

    @[AlwaysInline]
    private def self.read_u32_le(ptr : Pointer(UInt8), off : Int32) : UInt32
      ptr[off].to_u32 |
        (ptr[off + 1].to_u32 << 8) |
        (ptr[off + 2].to_u32 << 16) |
        (ptr[off + 3].to_u32 << 24)
    end

    def self.xxhash64(bytes : Bytes, seed : UInt64 = 0_u64) : UInt64
      ptr = bytes.to_unsafe
      len = bytes.size
      p = 0

      if len >= 32
        v1 = seed &+ XXH_PRIME64_1 &+ XXH_PRIME64_2
        v2 = seed &+ XXH_PRIME64_2
        v3 = seed
        v4 = seed &- XXH_PRIME64_1
        limit = len - 32

        while p <= limit
          v1 = xxh64_round(v1, read_u64_le(ptr, p)); p += 8
          v2 = xxh64_round(v2, read_u64_le(ptr, p)); p += 8
          v3 = xxh64_round(v3, read_u64_le(ptr, p)); p += 8
          v4 = xxh64_round(v4, read_u64_le(ptr, p)); p += 8
        end

        h64 = rotl64(v1, 1) &+ rotl64(v2, 7) &+ rotl64(v3, 12) &+ rotl64(v4, 18)
        h64 = xxh64_merge_round(h64, v1)
        h64 = xxh64_merge_round(h64, v2)
        h64 = xxh64_merge_round(h64, v3)
        h64 = xxh64_merge_round(h64, v4)
      else
        h64 = seed &+ XXH_PRIME64_5
      end

      h64 = h64 &+ len.to_u64

      while p + 8 <= len
        k1 = xxh64_round(0_u64, read_u64_le(ptr, p))
        h64 ^= k1
        h64 = (rotl64(h64, 27) &* XXH_PRIME64_1) &+ XXH_PRIME64_4
        p += 8
      end

      if p + 4 <= len
        h64 ^= read_u32_le(ptr, p).to_u64 &* XXH_PRIME64_1
        h64 = (rotl64(h64, 23) &* XXH_PRIME64_2) &+ XXH_PRIME64_3
        p += 4
      end

      while p < len
        h64 ^= ptr[p].to_u64 &* XXH_PRIME64_5
        h64 = rotl64(h64, 11) &* XXH_PRIME64_1
        p += 1
      end

      h64 ^= h64 >> 33
      h64 = h64 &* XXH_PRIME64_2
      h64 ^= h64 >> 29
      h64 = h64 &* XXH_PRIME64_3
      h64 ^= h64 >> 32
      h64
    end
  end

  # Constant-memory mergeable HyperLogLog sketch (p = 12, 4096 registers)
  # using the Ertl (2017) unbiased cardinality estimator.
  class HyperLogLog
    PRECISION = 12
    REGISTERS = 1 << PRECISION # 4096 bytes
    Q_BITS    = 64 - PRECISION # 52
    ALPHA_INF = 0.5 / Math.log(2.0)

    getter registers : Slice(UInt8)

    def initialize(@registers : Slice(UInt8) = Slice(UInt8).new(REGISTERS, 0_u8))
      raise ArgumentError.new("HyperLogLog requires #{REGISTERS} registers") unless @registers.size == REGISTERS
    end

    def add_hash(hash : UInt64) : Nil
      idx = (hash >> (64 - PRECISION)).to_i32
      w = (hash << PRECISION) | (1_u64 << (PRECISION - 1))
      rho = (w.leading_zeros_count + 1).to_u8
      @registers[idx] = rho if rho > @registers[idx]
    end

    def add(bytes : Bytes) : Nil
      add_hash(Sketches.xxhash64(bytes))
    end

    def add(value : String) : Nil
      add(value.to_slice)
    end

    def add(value : Int64) : Nil
      v = value
      add(Bytes.new(pointerof(v).as(Pointer(UInt8)), sizeof(Int64)))
    end

    def add(value : UInt64) : Nil
      v = value
      add(Bytes.new(pointerof(v).as(Pointer(UInt8)), sizeof(UInt64)))
    end

    def add(value : Float64) : Nil
      v = value
      add(Bytes.new(pointerof(v).as(Pointer(UInt8)), sizeof(Float64)))
    end

    def add(value : Bool) : Nil
      v = value ? 1_u8 : 0_u8
      add(Bytes.new(pointerof(v), 1))
    end

    def merge(other : HyperLogLog) : self
      merge_registers(other.registers)
    end

    def merge_registers(other_regs : Bytes) : self
      raise ArgumentError.new("Invalid HyperLogLog register length #{other_regs.size}") unless other_regs.size == REGISTERS
      REGISTERS.times do |i|
        ov = other_regs[i]
        @registers[i] = ov if ov > @registers[i]
      end
      self
    end

    def serialize : Bytes
      @registers
    end

    def self.deserialize(bytes : Bytes) : HyperLogLog
      raise ArgumentError.new("Invalid HyperLogLog serialized length #{bytes.size}") unless bytes.size == REGISTERS
      new(bytes.dup)
    end

    def estimate : Float64
      counts = StaticArray(Int32, 54).new(0)
      REGISTERS.times do |i|
        r = @registers[i].to_i32
        counts[r] += 1 if r < 54
      end

      m = REGISTERS.to_f64
      return 0.0 if counts[0] == REGISTERS

      z = m * ertl_tau(1.0 - counts[Q_BITS + 1].to_f64 / m)
      Q_BITS.downto(1) do |k|
        z = (z + counts[k].to_f64) * 0.5
      end
      z += m * ertl_sigma(counts[0].to_f64 / m)
      ALPHA_INF * m * m / z
    end

    private def ertl_sigma(x : Float64) : Float64
      return Float64::INFINITY if x == 1.0
      y = 1.0
      z = x
      loop do
        x *= x
        z_prev = z
        z += x * y
        y += y
        break if z_prev == z
      end
      z
    end

    private def ertl_tau(x : Float64) : Float64
      return 0.0 if x == 0.0 || x == 1.0
      y = 1.0
      z = 1.0 - x
      loop do
        x = Math.sqrt(x)
        z_prev = z
        y *= 0.5
        z -= (1.0 - x) * (1.0 - x) * y
        break if z_prev == z
      end
      z / 3.0
    end
  end

  # Merging centroid T-Digest for bounded-memory distributed percentile estimation
  # with compact binary serialization for Partial -> Final merge.
  class TDigest
    struct Centroid
      property mean : Float64
      property weight : Float64

      def initialize(@mean : Float64, @weight : Float64 = 1.0)
      end
    end

    MAGIC = 0x5444_4731_u32 # "TDG1"

    getter compression : Float64
    getter min : Float64 = Float64::INFINITY
    getter max : Float64 = -Float64::INFINITY

    @centroids : Array(Centroid)
    @buffer : Array(Centroid)
    @total_weight : Float64 = 0.0
    @max_buffer_size : Int32

    def initialize(@compression : Float64 = 100.0)
      raise ArgumentError.new("TDigest compression must be > 0") if @compression <= 0.0
      @centroids = [] of Centroid
      @buffer = [] of Centroid
      @max_buffer_size = Math.max(500, (@compression * 5.0).to_i32)
    end

    def count : Float64
      @total_weight
    end

    def empty? : Bool
      @total_weight == 0.0
    end

    def add(value : Float64, weight : Float64 = 1.0) : Nil
      return if value.nan? || weight <= 0.0
      @min = value if value < @min
      @max = value if value > @max
      @total_weight += weight
      @buffer << Centroid.new(value, weight)
      compress! if @buffer.size >= @max_buffer_size
    end

    def merge(other : TDigest) : self
      return self if other.empty?
      other.compress!
      @min = other.min if other.min < @min
      @max = other.max if other.max > @max
      other.centroids_internal.each do |c|
        @buffer << c
        @total_weight += c.weight
      end
      compress!
      self
    end

    def compress! : Nil
      return if @buffer.empty?

      all = Array(Centroid).new(@centroids.size + @buffer.size)
      all.concat(@centroids)
      all.concat(@buffer)
      @buffer.clear
      @centroids.clear
      return if all.empty?

      all.sort_by!(&.mean)

      total = 0.0
      all.each { |c| total += c.weight }
      @total_weight = total

      cur_mean = all[0].mean
      cur_weight = all[0].weight
      weight_so_far = 0.0
      k_limit = scale_k(0.0) + 1.0
      q_limit = scale_q(k_limit)

      i = 1
      while i < all.size
        c = all[i]
        proposed = weight_so_far + cur_weight + c.weight
        if proposed / total <= q_limit
          new_weight = cur_weight + c.weight
          cur_mean = cur_mean + (c.mean - cur_mean) * (c.weight / new_weight)
          cur_weight = new_weight
        else
          @centroids << Centroid.new(cur_mean, cur_weight)
          weight_so_far += cur_weight
          k_limit = scale_k(weight_so_far / total) + 1.0
          q_limit = scale_q(k_limit)
          cur_mean = c.mean
          cur_weight = c.weight
        end
        i += 1
      end
      @centroids << Centroid.new(cur_mean, cur_weight)
    end

    def quantile(q : Float64) : Float64
      compress!
      return Float64::NAN if @centroids.empty?
      return @min if q <= 0.0
      return @max if q >= 1.0
      return @centroids[0].mean if @centroids.size == 1

      # When no centroids were merged (all unit weight), compute exact linear interpolation
      # matching SQL PERCENTILE_CONT / DataFusion approx_percentile_cont on small datasets.
      if @centroids.all? { |c| c.weight == 1.0 }
        pos = q * (@centroids.size - 1)
        lo = pos.floor.to_i32
        hi = pos.ceil.to_i32
        return @centroids[lo].mean if lo == hi
        frac = pos - lo
        return @centroids[lo].mean + (@centroids[hi].mean - @centroids[lo].mean) * frac
      end

      index = q * @total_weight

      first = @centroids[0]
      if index < first.weight * 0.5
        return @min if first.weight <= 1.0
        return @min + (first.mean - @min) * (index / (first.weight * 0.5))
      end

      last = @centroids[-1]
      if index > @total_weight - last.weight * 0.5
        return @max if last.weight <= 1.0
        rem = @total_weight - index
        return @max - (@max - last.mean) * (rem / (last.weight * 0.5))
      end

      weight_so_far = first.weight * 0.5
      i = 0
      while i < @centroids.size - 1
        c1 = @centroids[i]
        c2 = @centroids[i + 1]
        dw = (c1.weight + c2.weight) * 0.5
        if weight_so_far + dw >= index
          frac = dw > 0.0 ? (index - weight_so_far) / dw : 0.5
          return c1.mean + (c2.mean - c1.mean) * frac
        end
        weight_so_far += dw
        i += 1
      end

      last.mean
    end

    # Compact binary encoding: [MAGIC:u32][compression:f64][min:f64][max:f64][total_weight:f64][n:u32]([mean:f64][weight:f64])*
    def serialize : Bytes
      compress!
      io = IO::Memory.new(40 + @centroids.size * 16)
      io.write_bytes(MAGIC, IO::ByteFormat::LittleEndian)
      io.write_bytes(@compression, IO::ByteFormat::LittleEndian)
      io.write_bytes(@min, IO::ByteFormat::LittleEndian)
      io.write_bytes(@max, IO::ByteFormat::LittleEndian)
      io.write_bytes(@total_weight, IO::ByteFormat::LittleEndian)
      io.write_bytes(@centroids.size.to_u32, IO::ByteFormat::LittleEndian)
      @centroids.each do |c|
        io.write_bytes(c.mean, IO::ByteFormat::LittleEndian)
        io.write_bytes(c.weight, IO::ByteFormat::LittleEndian)
      end
      io.to_slice
    end

    def self.deserialize(bytes : Bytes) : TDigest
      io = IO::Memory.new(bytes, writable: false)
      magic = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian)
      raise Error.new("Invalid TDigest magic: 0x#{magic.to_s(16)}") unless magic == MAGIC
      compression = io.read_bytes(Float64, IO::ByteFormat::LittleEndian)
      min_v = io.read_bytes(Float64, IO::ByteFormat::LittleEndian)
      max_v = io.read_bytes(Float64, IO::ByteFormat::LittleEndian)
      total_w = io.read_bytes(Float64, IO::ByteFormat::LittleEndian)
      n = io.read_bytes(UInt32, IO::ByteFormat::LittleEndian).to_i32
      td = new(compression)
      td.load_state(min_v, max_v, total_w, n, io)
      td
    end

    protected def load_state(min_v : Float64, max_v : Float64, total_w : Float64, n : Int32, io : IO) : Nil
      @min = min_v
      @max = max_v
      @total_weight = total_w
      @centroids = Array(Centroid).new(n) do
        m = io.read_bytes(Float64, IO::ByteFormat::LittleEndian)
        w = io.read_bytes(Float64, IO::ByteFormat::LittleEndian)
        Centroid.new(m, w)
      end
    end

    protected def centroids_internal : Array(Centroid)
      @centroids
    end

    private def scale_k(q : Float64) : Float64
      clamped = q < 0.0 ? 0.0 : (q > 1.0 ? 1.0 : q)
      (@compression / (2.0 * Math::PI)) * Math.asin(2.0 * clamped - 1.0)
    end

    private def scale_q(k : Float64) : Float64
      max_k = @compression * 0.25
      return 1.0 if k >= max_k
      return 0.0 if k <= -max_k
      (Math.sin(2.0 * Math::PI * k / @compression) + 1.0) * 0.5
    end
  end
end
