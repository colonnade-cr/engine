module QueryFlow
  # Wakes idle threads for fibers that just became runnable.
  #
  # When a fiber starts another one or hands it a message, Crystal queues that
  # fiber on the current thread. Other threads could take it, but the ones that
  # have gone to sleep are not told, so without this it would wait until the
  # current fiber blocks, which can take milliseconds.
  #
  # :nodoc:
  module Workers
    # Makes up to `count` sleeping threads of the current execution context look for work.
    def self.wake(count : Int32 = 1) : Nil
      {% if flag?(:execution_context) %}
        context = Fiber::ExecutionContext.current
        return unless context.is_a?(Fiber::ExecutionContext::Parallel)
        capacity = context.capacity
        return if capacity == 1
        active = context.size
        context.scale_up(to: Math.min(capacity, active + count)) if active < capacity
      {% end %}
    end
  end
end
