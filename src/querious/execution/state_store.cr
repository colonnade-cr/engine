require "../common/stream_message"

module Querious
  # Pluggable durable state snapshot backend for streaming checkpoints.
  module StateStore
    abstract def put(epoch : UInt64, operator_id : String, partition : Int32, payload : Bytes) : Nil
    abstract def get(epoch : UInt64, operator_id : String, partition : Int32) : Bytes?
    abstract def commit_epoch(epoch : UInt64) : Nil
    abstract def latest_epoch : UInt64?
    abstract def prune_before(epoch : UInt64) : Nil
  end

  # Thread-safe in-memory `StateStore` for testing and fast ephemeral recovery.
  class MemoryStateStore
    include StateStore

    @mutex = Mutex.new
    @data = {} of {UInt64, String, Int32} => Bytes
    @committed = [] of UInt64

    def put(epoch : UInt64, operator_id : String, partition : Int32, payload : Bytes) : Nil
      copy = Bytes.new(payload.size)
      payload.copy_to(copy)
      @mutex.synchronize do
        @data[{epoch, operator_id, partition}] = copy
      end
    end

    def get(epoch : UInt64, operator_id : String, partition : Int32) : Bytes?
      @mutex.synchronize do
        @data[{epoch, operator_id, partition}]?
      end
    end

    def commit_epoch(epoch : UInt64) : Nil
      @mutex.synchronize do
        @committed << epoch unless @committed.includes?(epoch)
        @committed.sort!
      end
    end

    def latest_epoch : UInt64?
      @mutex.synchronize { @committed.last? }
    end

    def prune_before(epoch : UInt64) : Nil
      @mutex.synchronize do
        @data.reject! { |k, _| k[0] < epoch }
        @committed.reject! { |e| e < epoch }
      end
    end
  end

  # Durable filesystem-backed `StateStore` with atomic rename commits.
  class FileStateStore
    include StateStore

    getter base_dir : String
    @mutex = Mutex.new

    def initialize(@base_dir : String)
      Dir.mkdir_p(@base_dir)
    end

    def put(epoch : UInt64, operator_id : String, partition : Int32, payload : Bytes) : Nil
      @mutex.synchronize do
        dir = epoch_dir(epoch)
        Dir.mkdir_p(dir)
        final_path = snapshot_path(epoch, operator_id, partition)
        tmp_path = "#{final_path}.tmp"
        File.write(tmp_path, payload)
        File.rename(tmp_path, final_path)
      end
    end

    def get(epoch : UInt64, operator_id : String, partition : Int32) : Bytes?
      @mutex.synchronize do
        path = snapshot_path(epoch, operator_id, partition)
        return nil unless File.exists?(path)
        File.read(path).to_slice
      end
    end

    def commit_epoch(epoch : UInt64) : Nil
      @mutex.synchronize do
        dir = epoch_dir(epoch)
        Dir.mkdir_p(dir)
        marker = File.join(dir, "_committed")
        tmp = "#{marker}.tmp"
        File.write(tmp, epoch.to_s)
        File.rename(tmp, marker)
      end
    end

    def latest_epoch : UInt64?
      @mutex.synchronize do
        best : UInt64? = nil
        return nil unless Dir.exists?(@base_dir)
        Dir.each_child(@base_dir) do |entry|
          next unless entry.starts_with?("epoch_")
          ep = entry.lchop("epoch_").to_u64?
          next unless ep
          next unless File.exists?(File.join(@base_dir, entry, "_committed"))
          best = best.nil? || ep > best ? ep : best
        end
        best
      end
    end

    def prune_before(epoch : UInt64) : Nil
      @mutex.synchronize do
        return unless Dir.exists?(@base_dir)
        Dir.each_child(@base_dir) do |entry|
          next unless entry.starts_with?("epoch_")
          ep = entry.lchop("epoch_").to_u64?
          next unless ep && ep < epoch
          FileUtils.rm_rf(File.join(@base_dir, entry))
        end
      end
    end

    private def epoch_dir(epoch : UInt64) : String
      File.join(@base_dir, "epoch_#{epoch}")
    end

    private def snapshot_path(epoch : UInt64, operator_id : String, partition : Int32) : String
      safe_op = operator_id.gsub(/[^A-Za-z0-9_\-]/, "_")
      File.join(epoch_dir(epoch), "#{safe_op}_p#{partition}.chk")
    end
  end

  # Chandy-Lamport checkpoint barrier aligner for N-input streaming operators.
  #
  # When input channel `i` receives `CheckpointBarrier(epoch)`, subsequent
  # messages on channel `i` are buffered until all remaining active input
  # channels also deliver `CheckpointBarrier(epoch)`. Once aligned, emits the
  # single aligned `CheckpointBarrier(epoch)` followed by all buffered
  # post-barrier messages in arrival order.
  class BarrierAligner
    getter active_epoch : UInt64? = nil

    @input_count : Int32
    @blocked : Array(Bool)
    @ended : Array(Bool)
    @buffered = Deque(StreamMessage).new

    def initialize(@input_count : Int32)
      @blocked = Array(Bool).new(@input_count, false)
      @ended = Array(Bool).new(@input_count, false)
    end

    def blocked?(channel_idx : Int32) : Bool
      @blocked[channel_idx]
    end

    # Processes a message arriving on `channel_idx`.
    # Yields zero or more messages ready to emit downstream (including an aligned
    # `CheckpointBarrier(epoch)` + replayed buffered messages when alignment completes).
    def process(channel_idx : Int32, msg : StreamMessage, &) : Nil
      case msg
      when CheckpointBarrier
        handle_barrier(channel_idx, msg) { |out_msg| yield out_msg }
      when EndOfStream
        @ended[channel_idx] = true
        if @active_epoch
          # Channel ended before delivering the barrier -> unblock it so active barrier can complete
          @blocked[channel_idx] = true
          maybe_complete_alignment { |out_msg| yield out_msg }
        end
      else
        if @blocked[channel_idx]
          @buffered << msg
        else
          yield msg
        end
      end
    end

    # Releases any buffered `RecordBatch`es (leak-free teardown on cancel/error).
    def release : Nil
      until @buffered.empty?
        msg = @buffered.shift
        msg.release if msg.is_a?(Columnar::RecordBatch)
      end
      @active_epoch = nil
      @blocked.fill(false)
    end

    private def handle_barrier(channel_idx : Int32, barrier : CheckpointBarrier, &) : Nil
      if ep = @active_epoch
        if barrier.epoch == ep
          @blocked[channel_idx] = true
          maybe_complete_alignment { |out_msg| yield out_msg }
        elsif barrier.epoch > ep
          # Newer barrier arrived on an already-blocked channel -> buffer it for the next round
          @buffered << barrier
        end
      else
        @active_epoch = barrier.epoch
        @blocked[channel_idx] = true
        # Mark already-ended channels as aligned
        @input_count.times do |i|
          @blocked[i] = true if @ended[i]
        end
        maybe_complete_alignment { |out_msg| yield out_msg }
      end
    end

    private def maybe_complete_alignment(&) : Nil
      return unless @blocked.all?
      ep = @active_epoch.not_nil!
      @active_epoch = nil
      @blocked.fill(false)

      # Emit the single aligned checkpoint barrier first
      yield CheckpointBarrier.new(ep)

      # Replay buffered post-barrier messages
      pending = @buffered
      @buffered = Deque(StreamMessage).new
      until pending.empty?
        yield pending.shift
      end
    end
  end
end
