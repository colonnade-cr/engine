require "../expr/logical_plan"

module Querious
  # Extensible logical optimization rule contract.
  module OptimizerRule
    abstract def name : String
    abstract def rewrite(plan : LogicalPlan) : LogicalPlan
  end

  # Fixed-point rule-based logical optimizer.
  # Runs registered `OptimizerRule`s iteratively until the plan stabilizes or
  # `max_passes` is reached.
  class LogicalOptimizer
    getter rules : Array(OptimizerRule)
    getter max_passes : Int32

    def self.default : LogicalOptimizer
      new([
        OptimizerRules::ConstantFolding.new,
        OptimizerRules::SimplifyExpressions.new,
        OptimizerRules::UnwrapCastInComparison.new,
        OptimizerRules::EliminateDuplicatedExpr.new,
        OptimizerRules::EliminateOuterJoin.new,
        OptimizerRules::EliminateCrossJoin.new,
        OptimizerRules::FilterPushdown.new,
        OptimizerRules::CommonSubexprEliminate.new,
        OptimizerRules::ProjectionPushdown.new,
        OptimizerRules::LimitPushdown.new,
      ] of OptimizerRule)
    end

    def initialize(@rules : Array(OptimizerRule), @max_passes : Int32 = 8)
    end

    def add_rule(rule : OptimizerRule) : Nil
      @rules << rule
    end

    def optimize(plan : LogicalPlan) : LogicalPlan
      current = plan
      @max_passes.times do |pass|
        prev = current
        @rules.each do |rule|
          current = rule.rewrite(current)
        end
        break if current.same?(prev)
        break if pass > 0 && current.explain == prev.explain
      end
      current
    end
  end
end
