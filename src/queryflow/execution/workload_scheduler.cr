require "sync"
require "../common/stream_message"

module QueryFlow
  # Query workload isolation priority classes.
  enum WorkloadClass
    # High-priority, latency-sensitive interactive queries.
    Interactive
    # Medium-priority background maintenance or dashboard refresh queries.
    Background
    # Low-priority bulk analytical or ETL batch queries.
    Batch

    # Parses a workload class name case-insensitively (`"interactive"`, `"background"`, `"batch"`).
    def self.parse?(str : String) : WorkloadClass?
      case str.strip.downcase
      when "interactive" then Interactive
      when "background"  then Background
      when "batch"       then Batch
      else                    nil
      end
    end

    # Lowercase label used in Prometheus metrics and error messages.
    def label : String
      case self
      when Interactive then "interactive"
      when Background  then "background"
      when Batch       then "batch"
      else                  to_s.downcase
      end
    end
  end

  # Raised when a query cannot be admitted by `WorkloadScheduler` because the
  # class queue is full or the queue wait timeout elapsed.
  class WorkloadRejectedError < Error
    # Suggested client backoff delay in seconds (`Retry-After`).
    getter retry_after_seconds : Int32

    # Workload class whose queue rejected or timed out the request.
    getter workload_class : WorkloadClass

    # Creates a `WorkloadRejectedError` for `workload_class` with an optional retry hint.
    def initialize(
      message : String,
      @workload_class : WorkloadClass,
      @retry_after_seconds : Int32 = 1,
    )
      super(message)
    end
  end

  # Concurrency, reservation, fairness, and queueing limits for a single `WorkloadClass`.
  #
  # ```
  # cfg = QueryFlow::WorkloadClassConfig.new(
  #   max_concurrency: 16,
  #   reserved_slots: 4,
  #   weight: 4,
  #   max_queue_depth: 64,
  #   queue_timeout: 10.seconds,
  # )
  # ```
  struct WorkloadClassConfig
    # Maximum concurrent queries permitted in this workload class.
    getter max_concurrency : Int32

    # Minimum concurrency slots exclusively reserved for this class.
    getter reserved_slots : Int32

    # Relative scheduling weight for this workload class.
    getter weight : Int32

    # Maximum number of queued waiters allowed before immediate rejection.
    getter max_queue_depth : Int32

    # Default maximum duration a request may wait in the queue before timing out.
    getter queue_timeout : Time::Span

    # Creates a validated `WorkloadClassConfig`.
    def initialize(
      @max_concurrency : Int32,
      @reserved_slots : Int32 = 0,
      @weight : Int32 = 1,
      @max_queue_depth : Int32 = 128,
      @queue_timeout : Time::Span = 15.seconds,
    )
      raise ArgumentError.new("max_concurrency must be >= 1, got #{@max_concurrency}") if @max_concurrency < 1
      raise ArgumentError.new("reserved_slots must be >= 0, got #{@reserved_slots}") if @reserved_slots < 0
      if @reserved_slots > @max_concurrency
        raise ArgumentError.new("reserved_slots (#{@reserved_slots}) cannot exceed max_concurrency (#{@max_concurrency})")
      end
      raise ArgumentError.new("weight must be >= 1, got #{@weight}") if @weight < 1
      raise ArgumentError.new("max_queue_depth must be >= 0, got #{@max_queue_depth}") if @max_queue_depth < 0
      raise ArgumentError.new("queue_timeout cannot be negative: #{@queue_timeout}") if @queue_timeout < Time::Span.zero
    end
  end

  # Point-in-time metrics snapshot for one `WorkloadClass`.
  struct WorkloadClassStats
    # Workload class described by this snapshot.
    getter workload_class : WorkloadClass

    # Number of queries currently holding active permits.
    getter active : Int32

    # Number of queries currently waiting in the class queue.
    getter queued : Int32

    # Total number of permits released after execution.
    getter completed : Int64

    # Total number of requests rejected (queue full or timed out).
    getter rejected : Int64

    # Total number of requests that exceeded their queue timeout.
    getter timed_out : Int64

    # Total number of requests cancelled via `CancellationToken`.
    getter cancelled : Int64

    # Cumulative queue wait time in milliseconds across granted requests.
    getter total_wait_ms : Float64

    # Creates a `WorkloadClassStats` metrics snapshot.
    def initialize(
      @workload_class : WorkloadClass,
      @active : Int32,
      @queued : Int32,
      @completed : Int64,
      @rejected : Int64,
      @timed_out : Int64,
      @cancelled : Int64,
      @total_wait_ms : Float64,
    )
    end
  end

  # Point-in-time snapshot of `WorkloadScheduler` utilization and counters.
  struct WorkloadStats
    # Total active queries across all workload classes.
    getter total_active : Int32

    # Configured global concurrency ceiling across all workload classes.
    getter total_limit : Int32

    # Per-class utilization and counter snapshots.
    getter classes : Hash(WorkloadClass, WorkloadClassStats)

    # Creates a `WorkloadStats` snapshot.
    def initialize(
      @total_active : Int32,
      @total_limit : Int32,
      @classes : Hash(WorkloadClass, WorkloadClassStats),
    )
    end

    # Returns the `WorkloadClassStats` entry for `workload_class`.
    def [](workload_class : WorkloadClass) : WorkloadClassStats
      @classes[workload_class]
    end
  end

  # RAII-style concurrency slot permit issued by `WorkloadScheduler#acquire`.
  # `#release` is thread-safe and idempotent via `Atomic(Bool)`.
  class WorkloadPermit
    # Workload class that owns this concurrency slot.
    getter workload_class : WorkloadClass

    # Tenant identifier associated with this permit.
    getter tenant_id : String

    # Time spent waiting in the scheduler queue before this permit was granted.
    getter wait_duration : Time::Span

    @scheduler : WorkloadScheduler
    @released = Atomic(Bool).new(false)

    # Creates a `WorkloadPermit` bound to `scheduler`, `workload_class`, and `tenant_id`.
    def initialize(
      @scheduler : WorkloadScheduler,
      @workload_class : WorkloadClass,
      @tenant_id : String,
      @wait_duration : Time::Span = Time::Span.zero,
    )
    end

    # Returns `true` if `#release` has already been called.
    def released? : Bool
      @released.get
    end

    # Atomically releases the concurrency slot back to the scheduler (idempotent).
    def release : Nil
      return if @released.swap(true)
      @scheduler.release_slot(@workload_class)
    end
  end

  # Multi-class query workload isolation and per-tenant fair queuing scheduler.
  #
  # Guarantees:
  # - **Reserved slots isolation**: Lower-priority classes (`Background`, `Batch`)
  #   can never consume slots reserved for `Interactive` (or any other class).
  # - **Per-tenant round-robin fairness**: Within each workload class, queued
  #   waiters are grouped by `tenant_id` and dequeued round-robin across tenants
  #   so a single noisy tenant cannot starve other tenants.
  # - **Prompt timeout & cancellation**: Waiters honor both queue timeouts
  #   (`WorkloadRejectedError`) and cooperative `CancellationToken`s
  #   (`QueryCancelledError` / `QueryTimeoutError`) without leaking slots.
  # - **Multi-threaded fiber safety**: Safe under `-Dexecution_context` using a
  #   `Mutex` and non-blocking capacity-1 per-waiter wakeup channels.
  #
  # ```
  # scheduler = QueryFlow::WorkloadScheduler.new(total_max_concurrency: 16)
  # scheduler.with_permit(QueryFlow::WorkloadClass::Interactive, tenant_id: "acme") do |permit|
  #   # Run query with guaranteed concurrency isolation
  # end
  # ```
  class WorkloadScheduler
    # Scheduling priority order from highest to lowest workload class.
    PRIORITY_ORDER = {WorkloadClass::Interactive, WorkloadClass::Background, WorkloadClass::Batch}

    # Polling interval used to check `CancellationToken` while waiting for a permit.
    private CANCEL_POLL_INTERVAL = 5.milliseconds

    # Internal queue entry representing a fiber waiting for a concurrency slot.
    private class Waiter
      # Workload class requested by this waiter.
      getter workload_class : WorkloadClass
      # Tenant identifier used for per-tenant round-robin fairness.
      getter tenant_id : String
      # Capacity-1 wakeup channel signaled when a slot is granted.
      getter channel : Channel(Bool)
      # Whether a slot has been handed off to this waiter.
      property granted : Bool = false
      # Whether this waiter timed out or was cancelled before receiving a slot.
      property aborted : Bool = false

      # Creates a new `Waiter` for `workload_class` and `tenant_id`.
      def initialize(@workload_class : WorkloadClass, @tenant_id : String)
        @channel = Channel(Bool).new(1)
      end
    end

    # Mutable per-class concurrency counters and per-tenant fair waiter queues.
    private class ClassState
      # Workload class tracked by this state object.
      getter workload_class : WorkloadClass
      # Effective concurrency and queueing limits for this class.
      getter config : WorkloadClassConfig
      # Currently active permits in this class.
      property active : Int32 = 0
      # Currently queued waiters in this class.
      property queued : Int32 = 0
      # Cumulative completed permits in this class.
      property completed : Int64 = 0_i64
      # Cumulative rejected requests in this class.
      property rejected : Int64 = 0_i64
      # Cumulative timed-out requests in this class.
      property timed_out : Int64 = 0_i64
      # Cumulative cancelled requests in this class.
      property cancelled : Int64 = 0_i64
      # Cumulative queue wait time in milliseconds across granted requests.
      property total_wait_ms : Float64 = 0.0

      @tenant_queues = Hash(String, Deque(Waiter)).new
      @tenant_order = Deque(String).new

      # Initializes empty counters and queues for `workload_class` with `config`.
      def initialize(@workload_class : WorkloadClass, @config : WorkloadClassConfig)
      end

      # Enqueues `waiter` into its tenant's FIFO queue (caller must hold `@mutex`).
      def enqueue_locked(waiter : Waiter) : Nil
        queue = @tenant_queues[waiter.tenant_id]?
        if queue.nil?
          queue = Deque(Waiter).new
          @tenant_queues[waiter.tenant_id] = queue
          @tenant_order.push(waiter.tenant_id)
        end
        queue.push(waiter)
        @queued += 1
      end

      # Pops the next non-aborted waiter in round-robin order across tenants.
      def dequeue_fair_locked : Waiter?
        until @tenant_order.empty?
          tid = @tenant_order.shift
          queue = @tenant_queues[tid]?
          next if queue.nil?

          until queue.empty?
            waiter = queue.shift
            @queued -= 1
            next if waiter.aborted

            if queue.empty?
              @tenant_queues.delete(tid)
            else
              # Rotate tenant to the back so other waiting tenants go next.
              @tenant_order.push(tid)
            end
            return waiter
          end

          @tenant_queues.delete(tid)
        end
        nil
      end

      # Removes a specific waiter from its tenant queue if still queued.
      def remove_waiter_locked(waiter : Waiter) : Bool
        queue = @tenant_queues[waiter.tenant_id]?
        return false if queue.nil?

        removed = false
        idx = queue.index { |w| w.same?(waiter) }
        if idx
          queue.delete_at(idx)
          @queued -= 1
          removed = true
          if queue.empty?
            @tenant_queues.delete(waiter.tenant_id)
            if t_idx = @tenant_order.index(waiter.tenant_id)
              @tenant_order.delete_at(t_idx)
            end
          end
        end
        removed
      end

      # Captures an immutable `WorkloadClassStats` snapshot (caller must hold `@mutex`).
      def snapshot_locked : WorkloadClassStats
        WorkloadClassStats.new(
          workload_class: @workload_class,
          active: @active,
          queued: @queued,
          completed: @completed,
          rejected: @rejected,
          timed_out: @timed_out,
          cancelled: @cancelled,
          total_wait_ms: @total_wait_ms,
        )
      end
    end

    # Global maximum concurrent queries allowed across all workload classes.
    getter total_max_concurrency : Int32

    @mutex = Sync::Mutex.new
    @total_active : Int32 = 0
    @states : Hash(WorkloadClass, ClassState)

    # Returns default `WorkloadClassConfig` limits for `Interactive`, `Background`, and `Batch`.
    def self.default_configs : Hash(WorkloadClass, WorkloadClassConfig)
      {
        WorkloadClass::Interactive => WorkloadClassConfig.new(
          max_concurrency: 24,
          reserved_slots: 8,
          weight: 4,
          max_queue_depth: 128,
          queue_timeout: 15.seconds,
        ),
        WorkloadClass::Background => WorkloadClassConfig.new(
          max_concurrency: 8,
          reserved_slots: 2,
          weight: 2,
          max_queue_depth: 128,
          queue_timeout: 15.seconds,
        ),
        WorkloadClass::Batch => WorkloadClassConfig.new(
          max_concurrency: 8,
          reserved_slots: 0,
          weight: 1,
          max_queue_depth: 128,
          queue_timeout: 15.seconds,
        ),
      }
    end

    # Creates a `WorkloadScheduler` with `total_max_concurrency` and optional per-class `configs`.
    def initialize(
      @total_max_concurrency : Int32 = 32,
      configs : Hash(WorkloadClass, WorkloadClassConfig)? = nil,
    )
      if @total_max_concurrency < 1
        raise ArgumentError.new("total_max_concurrency must be >= 1, got #{@total_max_concurrency}")
      end

      defaults = WorkloadScheduler.default_configs
      explicit_reserved = 0
      if cfg_map = configs
        cfg_map.each_value { |c| explicit_reserved += c.reserved_slots }
      end
      if explicit_reserved > @total_max_concurrency
        raise ArgumentError.new(
          "Sum of reserved_slots (#{explicit_reserved}) exceeds total_max_concurrency (#{@total_max_concurrency})"
        )
      end

      remaining_reservable = @total_max_concurrency - explicit_reserved
      @states = Hash(WorkloadClass, ClassState).new(initial_capacity: PRIORITY_ORDER.size)

      PRIORITY_ORDER.each do |klass|
        cfg = if cfg_map && (explicit = cfg_map[klass]?)
                explicit
              else
                base = defaults[klass]
                eff_max = Math.min(base.max_concurrency, @total_max_concurrency)
                eff_res = Math.min(base.reserved_slots, Math.min(eff_max, remaining_reservable))
                remaining_reservable -= eff_res
                WorkloadClassConfig.new(
                  max_concurrency: eff_max,
                  reserved_slots: eff_res,
                  weight: base.weight,
                  max_queue_depth: base.max_queue_depth,
                  queue_timeout: base.queue_timeout,
                )
              end
        @states[klass] = ClassState.new(klass, cfg)
      end

      total_reserved = @states.values.sum(&.config.reserved_slots)
      if total_reserved > @total_max_concurrency
        raise ArgumentError.new(
          "Sum of reserved_slots (#{total_reserved}) exceeds total_max_concurrency (#{@total_max_concurrency})"
        )
      end
    end

    # Returns the effective `WorkloadClassConfig` for `workload_class`.
    def config_for(workload_class : WorkloadClass) : WorkloadClassConfig
      @states[workload_class].config
    end

    # Acquires a concurrency permit for `workload_class` and `tenant_id`.
    #
    # - Starts immediately when both class concurrency and global reservation
    #   constraints allow admission.
    # - Otherwise queues fairly per-tenant (round-robin across tenants) up to
    #   `timeout || config.queue_timeout`.
    # - Raises `WorkloadRejectedError` if the class queue is full or times out.
    # - Raises `QueryCancelledError` / `QueryTimeoutError` if `cancellation` fires.
    def acquire(
      workload_class : WorkloadClass = WorkloadClass::Interactive,
      tenant_id : String = "default",
      cancellation : CancellationToken? = nil,
      timeout : Time::Span? = nil,
    ) : WorkloadPermit
      if cancel = cancellation
        begin
          cancel.check!
        rescue ex : QueryCancelledError
          @mutex.synchronize { @states[workload_class].cancelled += 1 }
          raise ex
        end
      end

      waiter : Waiter? = nil
      effective_timeout = timeout || @states[workload_class].config.queue_timeout
      start_time = Time.instant

      @mutex.synchronize do
        state = @states[workload_class]
        if can_admit_locked?(workload_class)
          state.active += 1
          @total_active += 1
          return WorkloadPermit.new(self, workload_class, tenant_id, Time::Span.zero)
        end

        if state.queued >= state.config.max_queue_depth
          state.rejected += 1
          retry_after = retry_after_for_locked(state)
          raise WorkloadRejectedError.new(
            "Workload class #{workload_class.label} queue full (#{state.queued}/#{state.config.max_queue_depth})",
            workload_class,
            retry_after,
          )
        end

        if effective_timeout <= Time::Span.zero
          state.timed_out += 1
          state.rejected += 1
          retry_after = retry_after_for_locked(state)
          raise WorkloadRejectedError.new(
            "Workload class #{workload_class.label} queue timeout (#{effective_timeout})",
            workload_class,
            retry_after,
          )
        end

        w = Waiter.new(workload_class, tenant_id)
        state.enqueue_locked(w)
        waiter = w
      end

      w = waiter.not_nil!
      deadline = start_time + effective_timeout
      granted = false
      cancelled_error : QueryCancelledError? = nil

      loop do
        if cancel = cancellation
          begin
            cancel.check!
          rescue ex : QueryCancelledError
            cancelled_error = ex
            break
          end
        end

        remaining = deadline - Time.instant
        break if remaining <= Time::Span.zero

        wait_slice = cancellation ? Math.min(remaining, CANCEL_POLL_INTERVAL) : remaining
        received = false
        select
        when val = w.channel.receive
          granted = val
          received = true
        when timeout(wait_slice)
          received = false
        end

        break if received
      end

      if granted
        # Double-check cancellation right after wakeup: if cancelled already,
        # hand off the slot cleanly rather than running a cancelled query.
        if cancel = cancellation
          begin
            cancel.check!
          rescue ex : QueryCancelledError
            cancelled_handoff : Waiter? = nil
            @mutex.synchronize do
              state = @states[workload_class]
              state.active -= 1
              @total_active -= 1
              state.cancelled += 1
              cancelled_handoff = dispatch_next_locked
            end
            cancelled_handoff.try(&.channel.send(true))
            raise ex
          end
        end

        wait_span = Time.instant - start_time
        @mutex.synchronize do
          @states[workload_class].total_wait_ms += wait_span.total_milliseconds
        end
        return WorkloadPermit.new(self, workload_class, tenant_id, wait_span)
      end

      # Wait ended due to timeout or cancellation: resolve any grant race atomically.
      handoff_waiter : Waiter? = nil
      retry_after = 1

      @mutex.synchronize do
        state = @states[workload_class]
        if w.granted
          # A releaser already handed us a slot while we were exiting; hand it off.
          state.active -= 1
          @total_active -= 1
          handoff_waiter = dispatch_next_locked
        else
          w.aborted = true
          state.remove_waiter_locked(w)
        end

        if cancelled_error
          state.cancelled += 1
        else
          state.timed_out += 1
          state.rejected += 1
          retry_after = retry_after_for_locked(state)
        end
      end

      # Always send outside `@mutex`.
      handoff_waiter.try(&.channel.send(true))

      if ex = cancelled_error
        raise ex
      else
        raise WorkloadRejectedError.new(
          "Workload class #{workload_class.label} timed out after #{effective_timeout}",
          workload_class,
          retry_after,
        )
      end
    end

    # Acquires a permit, yields it to the block, and guarantees release in `ensure`.
    def with_permit(
      workload_class : WorkloadClass = WorkloadClass::Interactive,
      tenant_id : String = "default",
      cancellation : CancellationToken? = nil,
      timeout : Time::Span? = nil,
      &
    )
      permit = acquire(
        workload_class: workload_class,
        tenant_id: tenant_id,
        cancellation: cancellation,
        timeout: timeout,
      )
      begin
        yield permit
      ensure
        permit.release
      end
    end

    # :nodoc:
    # Internal callback invoked once by `WorkloadPermit#release`.
    protected def release_slot(workload_class : WorkloadClass) : Nil
      waiter_to_wake : Waiter? = nil
      @mutex.synchronize do
        state = @states[workload_class]
        state.active -= 1 if state.active > 0
        @total_active -= 1 if @total_active > 0
        state.completed += 1
        waiter_to_wake = dispatch_next_locked
      end
      # Non-blocking send (channel capacity is 1, single sender) outside `@mutex`.
      waiter_to_wake.try(&.channel.send(true))
    end

    # Returns a consistent point-in-time snapshot of active/queued/counter stats.
    def stats : WorkloadStats
      @mutex.synchronize do
        map = Hash(WorkloadClass, WorkloadClassStats).new(initial_capacity: PRIORITY_ORDER.size)
        PRIORITY_ORDER.each do |klass|
          map[klass] = @states[klass].snapshot_locked
        end
        WorkloadStats.new(@total_active, @total_max_concurrency, map)
      end
    end

    # Writes Prometheus text exposition metrics to `io`.
    def export_prometheus(io : IO) : Nil
      snap = stats

      io << "# HELP queryflow_workload_active Currently active queries per workload class.\n"
      io << "# TYPE queryflow_workload_active gauge\n"
      PRIORITY_ORDER.each do |klass|
        io << "queryflow_workload_active{class=\"" << klass.label << "\"} " << snap[klass].active << '\n'
      end

      io << "# HELP queryflow_workload_queued Currently queued queries per workload class.\n"
      io << "# TYPE queryflow_workload_queued gauge\n"
      PRIORITY_ORDER.each do |klass|
        io << "queryflow_workload_queued{class=\"" << klass.label << "\"} " << snap[klass].queued << '\n'
      end

      io << "# HELP queryflow_workload_rejected_total Total rejected queries per workload class.\n"
      io << "# TYPE queryflow_workload_rejected_total counter\n"
      PRIORITY_ORDER.each do |klass|
        io << "queryflow_workload_rejected_total{class=\"" << klass.label << "\"} " << snap[klass].rejected << '\n'
      end

      io << "# HELP queryflow_workload_wait_ms_total Cumulative queue wait time in milliseconds per workload class.\n"
      io << "# TYPE queryflow_workload_wait_ms_total counter\n"
      PRIORITY_ORDER.each do |klass|
        io << "queryflow_workload_wait_ms_total{class=\"" << klass.label << "\"} " << snap[klass].total_wait_ms.round(3) << '\n'
      end
    end

    # Returns Prometheus text exposition metrics as a `String`.
    def to_prometheus : String
      String.build { |io| export_prometheus(io) }
    end

    # Checks both per-class concurrency and reserved-slot protection for other classes.
    private def can_admit_locked?(workload_class : WorkloadClass) : Bool
      state = @states[workload_class]
      return false if state.active >= state.config.max_concurrency

      reserved_by_others = reserved_needed_by_other_classes_locked(workload_class)
      @total_active < (@total_max_concurrency - reserved_by_others)
    end

    # Sums unused reserved slots still guaranteed to classes other than `workload_class` (caller must hold `@mutex`).
    private def reserved_needed_by_other_classes_locked(workload_class : WorkloadClass) : Int32
      needed = 0
      PRIORITY_ORDER.each do |other|
        next if other == workload_class
        st = @states[other]
        rem = st.config.reserved_slots - st.active
        needed += rem if rem > 0
      end
      needed
    end

    # Picks the highest-priority eligible class (`Interactive` -> `Background` -> `Batch`)
    # and dequeues the next waiter in per-tenant round-robin order.
    private def dispatch_next_locked : Waiter?
      PRIORITY_ORDER.each do |klass|
        state = @states[klass]
        next if state.queued <= 0
        next unless can_admit_locked?(klass)

        if waiter = state.dequeue_fair_locked
          waiter.granted = true
          state.active += 1
          @total_active += 1
          return waiter
        end
      end
      nil
    end

    # Computes a suggested `Retry-After` backoff in seconds scaled by queue pressure (caller must hold `@mutex`).
    private def retry_after_for_locked(state : ClassState) : Int32
      base = case state.workload_class
             when .interactive? then 1
             when .background?  then 2
             when .batch?       then 5
             else                    1
             end
      # Scale gently with queue pressure, clamped to [1, 60] seconds.
      pressure = state.config.max_concurrency > 0 ? (state.queued // state.config.max_concurrency) : 0
      Math.min(60, Math.max(1, base + pressure))
    end
  end
end
