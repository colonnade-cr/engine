require "../expr/logical_plan"

module QueryFlow
  # Extensible logical optimization rule contract.
  #
  # Implement `OptimizerRule` and register it with `LogicalOptimizer#add_rule`
  # to add custom query rewrites.
  #
  # ```
  # struct MyRule
  #   include QueryFlow::OptimizerRule
  #
  #   def name : String
  #     "my_rule"
  #   end
  #
  #   def rewrite(plan : QueryFlow::LogicalPlan) : QueryFlow::LogicalPlan
  #     plan
  #   end
  # end
  # ```
  module OptimizerRule
    # Returns the unique human-readable name of this optimizer rule.
    abstract def name : String

    # Rewrites `plan` into an equivalent (ideally more efficient) `LogicalPlan`.
    abstract def rewrite(plan : LogicalPlan) : LogicalPlan

    # Whether to run this rule only on the optimizer's first pass. Rules that add
    # to the plan instead of simplifying it need this, or they would add the same
    # thing again on every pass.
    def once? : Bool
      false
    end
  end

  # Fixed-point rule-based logical optimizer.
  # Runs registered `OptimizerRule`s iteratively until the plan stabilizes or
  # `max_passes` is reached.
  #
  # ```
  # optimizer = QueryFlow::LogicalOptimizer.default
  # optimized = optimizer.optimize(plan)
  # ```
  class LogicalOptimizer
    # Ordered list of logical optimization rules applied on each pass.
    getter rules : Array(OptimizerRule)

    # Maximum number of fixed-point rewrite passes before terminating.
    getter max_passes : Int32

    # Returns a `LogicalOptimizer` pre-populated with all built-in `OptimizerRules`.
    def self.default : LogicalOptimizer
      new([
        OptimizerRules::ConstantFolding.new,
        OptimizerRules::SimplifyExpressions.new,
        OptimizerRules::UnwrapCastInComparison.new,
        OptimizerRules::EliminateDuplicatedExpr.new,
        OptimizerRules::EliminateOuterJoin.new,
        OptimizerRules::PushJoinFilter.new,
        OptimizerRules::DeriveDisjunctFilters.new,
        OptimizerRules::ReorderCrossJoins.new,
        OptimizerRules::EliminateCrossJoin.new,
        OptimizerRules::FilterPushdown.new,
        OptimizerRules::CommonSubexprEliminate.new,
        OptimizerRules::ProjectionPushdown.new,
        OptimizerRules::LimitPushdown.new,
      ] of OptimizerRule)
    end

    # Creates a `LogicalOptimizer` executing `rules` for up to `max_passes` iterations.
    def initialize(@rules : Array(OptimizerRule), @max_passes : Int32 = 8)
    end

    # Appends a custom `OptimizerRule` to `#rules`.
    def add_rule(rule : OptimizerRule) : Nil
      @rules << rule
    end

    # Iteratively rewrites `plan` through all registered `#rules` until convergence
    # or `#max_passes` is reached.
    def optimize(plan : LogicalPlan) : LogicalPlan
      current = plan
      @max_passes.times do |pass|
        prev = current
        @rules.each do |rule|
          next if pass > 0 && rule.once?
          current = rule.rewrite(current)
        end
        break if current.same?(prev)
        break if pass > 0 && current.explain == prev.explain
      end
      current
    end
  end
end
