require "./spec_helper"

private def wait_until(timeout : Time::Span = 2.seconds, &)
  deadline = Time.instant + timeout
  until yield
    raise "Timed out waiting for condition" if Time.instant >= deadline
    Fiber.yield
    sleep 1.millisecond
  end
end

describe Colonnade::WorkloadClass do
  it "parses workload class names case-insensitively" do
    Colonnade::WorkloadClass.parse?("interactive").should eq(Colonnade::WorkloadClass::Interactive)
    Colonnade::WorkloadClass.parse?("INTERACTIVE").should eq(Colonnade::WorkloadClass::Interactive)
    Colonnade::WorkloadClass.parse?("  Background ").should eq(Colonnade::WorkloadClass::Background)
    Colonnade::WorkloadClass.parse?("BATCH").should eq(Colonnade::WorkloadClass::Batch)
    Colonnade::WorkloadClass.parse?("unknown").should be_nil
    Colonnade::WorkloadClass.parse?("").should be_nil
  end

  it "exposes lowercase labels" do
    Colonnade::WorkloadClass::Interactive.label.should eq("interactive")
    Colonnade::WorkloadClass::Background.label.should eq("background")
    Colonnade::WorkloadClass::Batch.label.should eq("batch")
  end
end

describe Colonnade::WorkloadScheduler do
  it "validates configuration constraints" do
    expect_raises(ArgumentError) do
      Colonnade::WorkloadClassConfig.new(max_concurrency: 0)
    end
    expect_raises(ArgumentError) do
      Colonnade::WorkloadClassConfig.new(max_concurrency: 2, reserved_slots: 3)
    end
    expect_raises(ArgumentError) do
      Colonnade::WorkloadScheduler.new(
        total_max_concurrency: 4,
        configs: {
          Colonnade::WorkloadClass::Interactive => Colonnade::WorkloadClassConfig.new(max_concurrency: 4, reserved_slots: 3),
          Colonnade::WorkloadClass::Background  => Colonnade::WorkloadClassConfig.new(max_concurrency: 2, reserved_slots: 2),
          Colonnade::WorkloadClass::Batch       => Colonnade::WorkloadClassConfig.new(max_concurrency: 2, reserved_slots: 0),
        }
      )
    end
  end

  it "makes permit release idempotent and guarantees release in with_permit" do
    scheduler = Colonnade::WorkloadScheduler.new(total_max_concurrency: 2)
    permit = scheduler.acquire(Colonnade::WorkloadClass::Interactive, tenant_id: "t1")
    permit.released?.should be_false
    scheduler.stats.total_active.should eq(1)

    permit.release
    permit.released?.should be_true
    permit.release # second call is a no-op
    scheduler.stats.total_active.should eq(0)
    scheduler.stats[Colonnade::WorkloadClass::Interactive].completed.should eq(1_i64)

    expect_raises(RuntimeError, "boom") do
      scheduler.with_permit(Colonnade::WorkloadClass::Interactive, tenant_id: "t1") do |p|
        p.tenant_id.should eq("t1")
        scheduler.stats.total_active.should eq(1)
        raise RuntimeError.new("boom")
      end
    end
    scheduler.stats.total_active.should eq(0)
    scheduler.stats[Colonnade::WorkloadClass::Interactive].completed.should eq(2_i64)
  end

  it "guarantees Interactive reserved slots even when Batch and Background are completely saturated" do
    scheduler = Colonnade::WorkloadScheduler.new(
      total_max_concurrency: 10,
      configs: {
        Colonnade::WorkloadClass::Interactive => Colonnade::WorkloadClassConfig.new(
          max_concurrency: 8, reserved_slots: 4, weight: 4, queue_timeout: 50.milliseconds
        ),
        Colonnade::WorkloadClass::Background => Colonnade::WorkloadClassConfig.new(
          max_concurrency: 4, reserved_slots: 2, weight: 2, queue_timeout: 50.milliseconds
        ),
        Colonnade::WorkloadClass::Batch => Colonnade::WorkloadClassConfig.new(
          max_concurrency: 6, reserved_slots: 0, weight: 1, queue_timeout: 50.milliseconds
        ),
      }
    )

    permits = [] of Colonnade::WorkloadPermit
    begin
      # Batch can take at most 10 - (4 + 2) = 4 slots despite max_concurrency = 6.
      4.times do
        p = scheduler.acquire(Colonnade::WorkloadClass::Batch, tenant_id: "batch-tenant")
        p.wait_duration.should eq(Time::Span.zero)
        permits << p
      end

      # 5th Batch request must NOT consume Interactive or Background reserved slots!
      expect_raises(Colonnade::WorkloadRejectedError) do
        scheduler.acquire(Colonnade::WorkloadClass::Batch, tenant_id: "batch-tenant", timeout: 25.milliseconds)
      end

      # Background can still claim its 2 reserved slots immediately.
      2.times do
        p = scheduler.acquire(Colonnade::WorkloadClass::Background, tenant_id: "bg-tenant")
        p.wait_duration.should eq(Time::Span.zero)
        permits << p
      end

      # 3rd Background request must NOT consume Interactive's 4 reserved slots!
      expect_raises(Colonnade::WorkloadRejectedError) do
        scheduler.acquire(Colonnade::WorkloadClass::Background, tenant_id: "bg-tenant", timeout: 25.milliseconds)
      end

      # Interactive STILL acquires ALL 4 of its reserved slots immediately with zero wait!
      4.times do
        p = scheduler.acquire(Colonnade::WorkloadClass::Interactive, tenant_id: "vip")
        p.wait_duration.should eq(Time::Span.zero)
        permits << p
      end

      st = scheduler.stats
      st.total_active.should eq(10)
      st[Colonnade::WorkloadClass::Batch].active.should eq(4)
      st[Colonnade::WorkloadClass::Background].active.should eq(2)
      st[Colonnade::WorkloadClass::Interactive].active.should eq(4)
    ensure
      permits.each(&.release)
    end

    scheduler.stats.total_active.should eq(0)
  end

  it "dispatches waiting Interactive before Background before Batch when slots free" do
    scheduler = Colonnade::WorkloadScheduler.new(
      total_max_concurrency: 1,
      configs: {
        Colonnade::WorkloadClass::Interactive => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, weight: 4),
        Colonnade::WorkloadClass::Background  => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, weight: 2),
        Colonnade::WorkloadClass::Batch       => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, weight: 1),
      }
    )

    holder = scheduler.acquire(Colonnade::WorkloadClass::Batch, tenant_id: "init")
    order = [] of Colonnade::WorkloadClass
    order_mutex = Mutex.new
    done = Channel(Nil).new(3)

    [Colonnade::WorkloadClass::Batch, Colonnade::WorkloadClass::Background, Colonnade::WorkloadClass::Interactive].each do |klass|
      spawn do
        scheduler.with_permit(klass, tenant_id: "t1", timeout: 2.seconds) do
          order_mutex.synchronize { order << klass }
        end
        done.send(nil)
      end
      wait_until { scheduler.stats[klass].queued == 1 }
    end

    holder.release
    3.times { done.receive }

    order.should eq([
      Colonnade::WorkloadClass::Interactive,
      Colonnade::WorkloadClass::Background,
      Colonnade::WorkloadClass::Batch,
    ])
    scheduler.stats.total_active.should eq(0)
  end

  it "enforces per-tenant round-robin fairness so a noisy tenant cannot starve another tenant" do
    scheduler = Colonnade::WorkloadScheduler.new(
      total_max_concurrency: 1,
      configs: {
        Colonnade::WorkloadClass::Interactive => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, weight: 4),
        Colonnade::WorkloadClass::Background  => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, weight: 2),
        Colonnade::WorkloadClass::Batch       => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, weight: 1),
      }
    )

    holder = scheduler.acquire(Colonnade::WorkloadClass::Batch, tenant_id: "holder")
    execution_order = [] of String
    order_mutex = Mutex.new
    done = Channel(Nil).new(6)

    # Tenant A queues 5 requests first.
    5.times do |i|
      spawn do
        scheduler.with_permit(Colonnade::WorkloadClass::Batch, tenant_id: "tenant-a", timeout: 2.seconds) do
          order_mutex.synchronize { execution_order << "tenant-a:#{i}" }
        end
        done.send(nil)
      end
      wait_until { scheduler.stats[Colonnade::WorkloadClass::Batch].queued == i + 1 }
    end

    # Tenant B queues 1 request behind all 5 of Tenant A's requests.
    spawn do
      scheduler.with_permit(Colonnade::WorkloadClass::Batch, tenant_id: "tenant-b", timeout: 2.seconds) do
        order_mutex.synchronize { execution_order << "tenant-b:0" }
      end
      done.send(nil)
    end
    wait_until { scheduler.stats[Colonnade::WorkloadClass::Batch].queued == 6 }

    # Release initial holder and let the fair queue drain.
    holder.release
    6.times { done.receive }

    execution_order.size.should eq(6)
    # Tenant B MUST run immediately after Tenant A's first request (index 1),
    # never starved behind all 5 of Tenant A's requests!
    execution_order[0].should start_with("tenant-a:")
    execution_order[1].should eq("tenant-b:0")
    scheduler.stats.total_active.should eq(0)
    scheduler.stats[Colonnade::WorkloadClass::Batch].queued.should eq(0)
  end

  it "interleaves multiple queued tenants in strict round-robin order" do
    scheduler = Colonnade::WorkloadScheduler.new(
      total_max_concurrency: 1,
      configs: {
        Colonnade::WorkloadClass::Interactive => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0),
        Colonnade::WorkloadClass::Background  => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0),
        Colonnade::WorkloadClass::Batch       => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0),
      }
    )

    holder = scheduler.acquire(Colonnade::WorkloadClass::Interactive, tenant_id: "init")
    order = [] of String
    order_mutex = Mutex.new
    done = Channel(Nil).new(6)

    enqueued = 0
    [{"A", 3}, {"B", 2}, {"C", 1}].each do |tenant, count|
      count.times do
        enqueued += 1
        target = enqueued
        spawn do
          scheduler.with_permit(Colonnade::WorkloadClass::Interactive, tenant_id: tenant, timeout: 2.seconds) do
            order_mutex.synchronize { order << tenant }
          end
          done.send(nil)
        end
        wait_until { scheduler.stats[Colonnade::WorkloadClass::Interactive].queued == target }
      end
    end

    holder.release
    6.times { done.receive }

    order.should eq(["A", "B", "C", "A", "B", "A"])
  end

  it "rejects immediately with WorkloadRejectedError when max_queue_depth is reached" do
    scheduler = Colonnade::WorkloadScheduler.new(
      total_max_concurrency: 1,
      configs: {
        Colonnade::WorkloadClass::Interactive => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, max_queue_depth: 1),
        Colonnade::WorkloadClass::Background  => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, max_queue_depth: 1),
        Colonnade::WorkloadClass::Batch       => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, max_queue_depth: 1),
      }
    )

    holder = scheduler.acquire(Colonnade::WorkloadClass::Batch, tenant_id: "t1")
    done = Channel(Nil).new(1)
    begin
      spawn do
        scheduler.with_permit(Colonnade::WorkloadClass::Batch, tenant_id: "t1", timeout: 2.seconds) { }
        done.send(nil)
      end
      wait_until { scheduler.stats[Colonnade::WorkloadClass::Batch].queued == 1 }

      err = expect_raises(Colonnade::WorkloadRejectedError) do
        scheduler.acquire(Colonnade::WorkloadClass::Batch, tenant_id: "t2", timeout: 2.seconds)
      end
      err.workload_class.should eq(Colonnade::WorkloadClass::Batch)
      err.retry_after_seconds.should be >= 1
      scheduler.stats[Colonnade::WorkloadClass::Batch].rejected.should eq(1_i64)
    ensure
      holder.release
    end
    done.receive
    scheduler.stats.total_active.should eq(0)
  end

  it "times out waiting requests cleanly and removes them from the queue" do
    scheduler = Colonnade::WorkloadScheduler.new(
      total_max_concurrency: 1,
      configs: {
        Colonnade::WorkloadClass::Interactive => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, queue_timeout: 30.milliseconds),
        Colonnade::WorkloadClass::Background  => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, queue_timeout: 30.milliseconds),
        Colonnade::WorkloadClass::Batch       => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, queue_timeout: 30.milliseconds),
      }
    )

    holder = scheduler.acquire(Colonnade::WorkloadClass::Interactive, tenant_id: "t1")
    begin
      err = expect_raises(Colonnade::WorkloadRejectedError) do
        scheduler.acquire(Colonnade::WorkloadClass::Interactive, tenant_id: "t2")
      end
      err.workload_class.should eq(Colonnade::WorkloadClass::Interactive)
      err.retry_after_seconds.should be >= 1

      st = scheduler.stats[Colonnade::WorkloadClass::Interactive]
      st.queued.should eq(0)
      st.timed_out.should eq(1_i64)
      st.rejected.should eq(1_i64)
    ensure
      holder.release
    end
    scheduler.stats.total_active.should eq(0)
  end

  it "wakes promptly on CancellationToken cancellation without leaking slots" do
    scheduler = Colonnade::WorkloadScheduler.new(
      total_max_concurrency: 1,
      configs: {
        Colonnade::WorkloadClass::Interactive => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, queue_timeout: 5.seconds),
        Colonnade::WorkloadClass::Background  => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, queue_timeout: 5.seconds),
        Colonnade::WorkloadClass::Batch       => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, queue_timeout: 5.seconds),
      }
    )

    # Pre-cancelled token fails immediately.
    pre_cancelled = Colonnade::CancellationToken.new
    pre_cancelled.cancel("already gone")
    expect_raises(Colonnade::QueryCancelledError) do
      scheduler.acquire(Colonnade::WorkloadClass::Interactive, cancellation: pre_cancelled)
    end
    scheduler.stats[Colonnade::WorkloadClass::Interactive].cancelled.should eq(1_i64)

    # Queued waiter wakes promptly when cancelled from another fiber.
    holder = scheduler.acquire(Colonnade::WorkloadClass::Interactive, tenant_id: "holder")
    token = Colonnade::CancellationToken.new
    result_ch = Channel(Exception?).new(1)

    spawn do
      begin
        p = scheduler.acquire(
          Colonnade::WorkloadClass::Interactive,
          tenant_id: "waiter",
          cancellation: token,
          timeout: 5.seconds,
        )
        p.release
        result_ch.send(nil)
      rescue ex
        result_ch.send(ex)
      end
    end

    wait_until { scheduler.stats[Colonnade::WorkloadClass::Interactive].queued == 1 }
    started = Time.instant
    token.cancel("client disconnected")
    ex = result_ch.receive
    elapsed = Time.instant - started

    ex.should be_a(Colonnade::QueryCancelledError)
    elapsed.should be < 500.milliseconds
    scheduler.stats[Colonnade::WorkloadClass::Interactive].queued.should eq(0)
    scheduler.stats[Colonnade::WorkloadClass::Interactive].cancelled.should eq(2_i64)

    holder.release
    scheduler.stats.total_active.should eq(0)
  end

  it "exports Prometheus exposition metrics with class labels" do
    scheduler = Colonnade::WorkloadScheduler.new(
      total_max_concurrency: 2,
      configs: {
        Colonnade::WorkloadClass::Interactive => Colonnade::WorkloadClassConfig.new(max_concurrency: 2, reserved_slots: 1),
        Colonnade::WorkloadClass::Background  => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0),
        Colonnade::WorkloadClass::Batch       => Colonnade::WorkloadClassConfig.new(max_concurrency: 1, reserved_slots: 0, max_queue_depth: 0),
      }
    )

    p1 = scheduler.acquire(Colonnade::WorkloadClass::Batch, tenant_id: "t1")
    begin
      expect_raises(Colonnade::WorkloadRejectedError) do
        scheduler.acquire(Colonnade::WorkloadClass::Batch, tenant_id: "t2")
      end

      prom = String.build { |io| scheduler.export_prometheus(io) }
      prom.should contain("colonnade_workload_active{class=\"interactive\"} 0")
      prom.should contain("colonnade_workload_active{class=\"background\"} 0")
      prom.should contain("colonnade_workload_active{class=\"batch\"} 1")
      prom.should contain("colonnade_workload_queued{class=\"batch\"} 0")
      prom.should contain("colonnade_workload_rejected_total{class=\"batch\"} 1")
      prom.should contain("colonnade_workload_wait_ms_total{class=\"interactive\"}")
    ensure
      p1.release
    end
  end

  it "remains race-free and respects concurrency bounds under multi-fiber stress" do
    scheduler = Colonnade::WorkloadScheduler.new(
      total_max_concurrency: 6,
      configs: {
        Colonnade::WorkloadClass::Interactive => Colonnade::WorkloadClassConfig.new(max_concurrency: 4, reserved_slots: 2, weight: 4, queue_timeout: 5.seconds),
        Colonnade::WorkloadClass::Background  => Colonnade::WorkloadClassConfig.new(max_concurrency: 3, reserved_slots: 1, weight: 2, queue_timeout: 5.seconds),
        Colonnade::WorkloadClass::Batch       => Colonnade::WorkloadClassConfig.new(max_concurrency: 3, reserved_slots: 0, weight: 1, queue_timeout: 5.seconds),
      }
    )

    total_workers = 48
    done = Channel(Nil).new(total_workers)
    active_total = Atomic(Int32).new(0)
    peak_total = Atomic(Int32).new(0)
    errors = Channel(Exception).new(total_workers)

    classes = [
      Colonnade::WorkloadClass::Interactive,
      Colonnade::WorkloadClass::Background,
      Colonnade::WorkloadClass::Batch,
    ]
    tenants = ["t1", "t2", "t3", "t4"]

    env = Colonnade::RuntimeEnv.default_parallel(target_partitions: 4)

    total_workers.times do |i|
      klass = classes[i % classes.size]
      tenant = tenants[i % tenants.size]
      env.spawn_work do
        begin
          scheduler.with_permit(klass, tenant_id: tenant, timeout: 5.seconds) do
            cur = active_total.add(1) + 1
            loop do
              prev = peak_total.get
              break if cur <= prev
              break if peak_total.compare_and_set(prev, cur)[1]
            end
            Fiber.yield
            sleep 1.millisecond
            active_total.sub(1)
          end
        rescue ex
          errors.send(ex)
        ensure
          done.send(nil)
        end
      end
    end

    total_workers.times { done.receive }

    errors.close
    errors.receive?.should be_nil

    peak_total.get.should be <= 6
    st = scheduler.stats
    st.total_active.should eq(0)
    total_completed = st[Colonnade::WorkloadClass::Interactive].completed +
                      st[Colonnade::WorkloadClass::Background].completed +
                      st[Colonnade::WorkloadClass::Batch].completed
    total_completed.should eq(total_workers.to_i64)
    st[Colonnade::WorkloadClass::Interactive].queued.should eq(0)
    st[Colonnade::WorkloadClass::Background].queued.should eq(0)
    st[Colonnade::WorkloadClass::Batch].queued.should eq(0)
  end
end
