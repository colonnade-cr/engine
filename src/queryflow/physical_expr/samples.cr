module QueryFlow
  # The values of every group of an exact percentile.
  #
  # :nodoc:
  class SampleGroups
    # Up to this many values are sorted instead of searched for one.
    SMALL = 32

    @groups = [] of Array(Float64)

    # Returns the values of `group`, or `nil` if there are none.
    def []?(group : Int32) : Array(Float64)?
      values = @groups[group]?
      values unless values.nil? || values.empty?
    end

    # Adds `value` to `group`, for which `reserve` was called. `NaN` is ignored.
    @[AlwaysInline]
    def add(group : Int32, value : Float64) : Nil
      @groups.unsafe_fetch(group) << value unless value.nan?
    end

    # Ensures internal storage has slots allocated for at least `total_groups` groups.
    def reserve(total_groups : Int32) : Nil
      while @groups.size < total_groups
        @groups << [] of Float64
      end
    end

    # Removes all stored group sample arrays, resetting the container to empty.
    def clear : Nil
      @groups.clear
    end

    # Copies the values of every group to a string each, for `merge`.
    def serialize(total_groups : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
      builder = Arrow::Utf8ViewArrayBuilder.new(total_groups, pool: pool)
      begin
        total_groups.times do |group|
          if values = self[group]?
            size = values.size * sizeof(Float64)
            builder.append_with_bytes(size) { |target| target.copy_from(values.to_unsafe.as(Pointer(UInt8)), size) }
          else
            builder.append_null
          end
        end
        builder.finish
      rescue ex
        builder.release
        raise ex
      end
    end

    # Adds the values in `states`, as returned by `serialize`.
    def merge(states : Arrow::Utf8ViewArray, group_ids : Pointer(Int32), row_count : Int32, total_groups : Int32) : Nil
      reserve(total_groups)
      row_count.times do |i|
        next if states.null?(i)
        raw = states.raw_bytes(i)
        @groups[group_ids[i]].concat(raw.unsafe_slice_of(Float64))
      end
    end

    # Reorders `values` so that the one at `index` is the one that would be there
    # if they were sorted, with none after it being smaller. Returns it.
    def self.select(values : Array(Float64), index : Int32) : Float64
      data = values.to_unsafe
      first, last = 0, values.size - 1
      # Bad choices of pivots are unlikely, but must not take quadratic time.
      attempts = 2 * (Math.log2(values.size).to_i + 1)
      while last - first >= SMALL && attempts > 0
        attempts -= 1
        middle = first + (last - first) // 2
        low, high = {data[first], data[last]}.minmax
        pivot = data[middle].clamp(low, high)
        i, j = first, last
        while i <= j
          while data[i] < pivot
            i += 1
          end
          while data[j] > pivot
            j -= 1
          end
          if i <= j
            data[i], data[j] = data[j], data[i]
            i += 1
            j -= 1
          end
        end
        # Now all up to `j` are at most the pivot, and all from `i` on at least that.
        if index <= j
          last = j
        elsif index >= i
          first = i
        else
          return data[index]
        end
      end
      Slice.new(data + first, last - first + 1).sort!
      data[index]
    end
  end
end
