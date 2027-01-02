require "./hash_aggregate"

module QueryFlow
  module Physical
    # Plans aggregates over distinct values, such as `COUNT(DISTINCT x)`, as an
    # aggregation that removes duplicates followed by an ordinary one. Unlike sets
    # of values per group, both of these run in parallel and may spill.
    #
    # :nodoc:
    module DistinctAggregates
      # Columns with at most this many different integers are left alone, as
      # merging sets of that size takes less time than another aggregation.
      SMALL_DOMAIN = 65_536

      # Returns the input, group expressions and aggregates equivalent to
      # aggregating `input` by `groups` with `specs`, or `nil` if there are no
      # distinct aggregates or they cannot be planned this way.
      def self.rewrite(input : ExecutionPlan, groups : Array(PhysicalExpr), specs : Array(PhysicalAggregateSpec)) : {ExecutionPlan, Array(PhysicalExpr), Array(PhysicalAggregateSpec)}?
        return nil unless input.boundedness.bounded?
        return nil unless specs.all? { |spec| splittable?(spec, groups.empty?) }
        value = shared_argument(specs)
        return nil unless value && worthwhile?(input, value)

        keys = groups + [value]
        fields = keys.map_with_index { |key, i| Arrow::Field.new("__key_#{i}", key.data_type, nullable: true) }
        inner = [] of PhysicalAggregateSpec
        outer = specs.map do |spec|
          if func = plain(spec.func)
            next PhysicalAggregateSpec.new(func, column(fields, groups.size), spec.output_name)
          end
          partial = PhysicalAggregateSpec.new(spec.func, spec.arg_expr, "__agg_#{inner.size}")
          inner << partial
          fields << Arrow::Field.new(partial.output_name, partial.output_type, nullable: true)
          merge = spec.func.count? || spec.func.count_all? ? AggregateFunc::Sum : spec.func
          PhysicalAggregateSpec.new(merge, column(fields, fields.size - 1), spec.output_name)
        end
        return nil unless outer.zip(specs).all? { |(new_spec, old_spec)| new_spec.output_type == old_spec.output_type }

        unique = HashAggregateExec.new(input, keys, inner, Arrow::Schema.new(fields))
        {unique, Array.new(groups.size) { |i| column(fields, i) }, outer}
      end

      # Returns the function that does the same as `func` if there are no duplicates.
      private def self.plain(func : AggregateFunc) : AggregateFunc?
        case func
        when .count_distinct? then AggregateFunc::Count
        when .sum_distinct?   then AggregateFunc::Sum
        when .avg_distinct?   then AggregateFunc::Avg
        end
      end

      # Whether `spec` can be computed from its results for parts of a group.
      private def self.splittable?(spec : PhysicalAggregateSpec, global : Bool) : Bool
        return false if spec.filter_expr || spec.second_arg_expr || !spec.order_by.empty?
        func = spec.func
        return true if plain(func) || func.min? || func.max?
        # Without groups there may be no counts to add up, which must give 0.
        return !global if func.count? || func.count_all?
        kind = spec.arg_type.try(&.kind)
        func.sum? && !kind.nil? && (kind.int8? || kind.int16? || kind.int32? || kind.int64? || kind.float32? || kind.float64?)
      end

      # Returns the argument of the distinct aggregates if it is the same for all.
      private def self.shared_argument(specs : Array(PhysicalAggregateSpec)) : PhysicalExpr?
        arguments = specs.compact_map { |spec| spec.arg_expr if plain(spec.func) }
        return nil if arguments.empty?
        first = arguments[0]
        return first if arguments.size == 1
        first if first.is_a?(PhysicalColumn) && arguments.all? { |argument| argument.is_a?(PhysicalColumn) && argument.index == first.index }
      end

      # Returns `true` if splitting distinct aggregation into two stages is
      # worthwhile for `value` given its data type and estimated domain size.
      private def self.worthwhile?(input : ExecutionPlan, value : PhysicalExpr) : Bool
        case value.data_type.kind
        when .utf8_view?, .binary_view?, .decimal128?
          true
        when .int8?, .int16?, .uint8?, .uint16?, .boolean?
          false
        when .int32?, .int64?, .uint32?, .uint64?, .date32?, .timestamp?
          domain = value.is_a?(PhysicalColumn) ? input.column_domain(value.index) : nil
          domain.nil? || domain.distinct > SMALL_DOMAIN
        else
          # Grouping and sets of floats may treat zeros and NaNs differently.
          false
        end
      end

      # Builds a nullable `PhysicalColumn` referencing `fields[index]`.
      private def self.column(fields : Array(Arrow::Field), index : Int32) : PhysicalExpr
        PhysicalColumn.new(fields[index].name, index, fields[index].data_type, true).as(PhysicalExpr)
      end
    end
  end
end
