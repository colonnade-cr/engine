require "../expr/plan_builder"
require "../io/csv"
require "../io/ipc"

module QueryFlow
  # Session-bound fluent DataFrame API modeled after Apache DataFusion's `DataFrame`.
  # Wraps a `Session` and a `LogicalPlanBuilder` so transformations remain lazy
  # until an action (`#collect`, `#count`, `#show`, `#cache`, `#write_csv`, `#write_ipc`)
  # is invoked.
  #
  # ```
  # df = session.dataframe("sales")
  #   .filter(QueryFlow.col("amount") > 10.0)
  #   .aggregate(["region"], [QueryFlow.col("amount").sum.alias("revenue")])
  #   .sort(QueryFlow::SortExpr.new(QueryFlow.col("revenue"), asc: false))
  #
  # puts df.show(10)
  # ```
  class DataFrame
    # Owning `Session` used to optimize and execute this DataFrame.
    getter session : Session

    # Underlying `LogicalPlanBuilder` accumulating lazy transformations.
    getter builder : LogicalPlanBuilder

    # Creates a `DataFrame` bound to `session` and wrapping `builder`.
    def initialize(@session : Session, @builder : LogicalPlanBuilder)
    end

    # Builds and returns the underlying `LogicalPlan`.
    def plan : LogicalPlan
      @builder.build
    end

    # Returns the output `Arrow::Schema` of this DataFrame.
    def schema : Arrow::Schema
      @builder.schema
    end

    # Filters rows matching the boolean `predicate` expression.
    def filter(predicate : LogicalExpr) : DataFrame
      DataFrame.new(@session, @builder.filter(predicate))
    end

    # Filters rows using a predicate yielded by the block.
    def filter(&) : DataFrame
      filter(yield)
    end

    # Projects the DataFrame to the given list of `LogicalExpr` columns/computations.
    def project(exprs : Array(LogicalExpr)) : DataFrame
      DataFrame.new(@session, @builder.project(exprs))
    end

    # Projects the DataFrame to the given expressions or column names.
    def project(*exprs : LogicalExpr | String | Symbol) : DataFrame
      DataFrame.new(@session, @builder.project(*exprs))
    end

    # Selects a subset of columns by name.
    def select_columns(*names : String | Symbol) : DataFrame
      DataFrame.new(@session, @builder.select_columns(*names))
    end

    # Selects a subset of columns from `names`.
    def select_columns(names : Enumerable(String | Symbol)) : DataFrame
      DataFrame.new(@session, @builder.select_columns(names))
    end

    # Adds or replaces column `name` with the evaluated `expr`.
    def with_column(name : String | Symbol, expr : LogicalExpr) : DataFrame
      DataFrame.new(@session, @builder.with_column(name, expr))
    end

    # Renames column `old_name` to `new_name`.
    def with_column_renamed(old_name : String | Symbol, new_name : String | Symbol) : DataFrame
      DataFrame.new(@session, @builder.with_column_renamed(old_name, new_name))
    end

    # Returns a new DataFrame excluding the named columns.
    def drop_columns(*names : String | Symbol) : DataFrame
      DataFrame.new(@session, @builder.drop_columns(*names))
    end

    # Sorts rows according to `exprs`.
    def sort(exprs : Array(SortExpr)) : DataFrame
      DataFrame.new(@session, @builder.sort(exprs))
    end

    # Sorts rows according to the given sort expressions or column names.
    def sort(*exprs : SortExpr | LogicalExpr | String | Symbol) : DataFrame
      DataFrame.new(@session, @builder.sort(*exprs))
    end

    # Deduplicates identical rows (`SELECT DISTINCT`).
    def distinct : DataFrame
      DataFrame.new(@session, @builder.distinct)
    end

    # Skips `skip` rows and takes at most `fetch` rows (`LIMIT` / `OFFSET`).
    def limit(fetch : Int64? = nil, skip : Int64 = 0_i64) : DataFrame
      DataFrame.new(@session, @builder.limit(fetch, skip))
    end

    # Convenience overload accepting `Int32` `fetch` and `skip` counts.
    def limit(fetch : Int32, skip : Int32 = 0) : DataFrame
      limit(fetch.to_i64, skip.to_i64)
    end

    # Groups by `group_by` expressions and computes `aggs` (optionally with an
    # event-time `window` and streaming `emit_mode`).
    def aggregate(
      group_by : Enumerable(LogicalExpr | String | Symbol),
      aggs : Enumerable(LogicalExpr),
      window : WindowSpec? = nil,
      emit_mode : EmitMode? = nil,
    ) : DataFrame
      DataFrame.new(@session, @builder.aggregate(group_by, aggs, window, emit_mode))
    end

    # Joins this DataFrame with `right` on equi-join key pairs `on` using `type`
    # semantics and optional streaming `interval` bounds or non-equi `filter`.
    def join(
      right : DataFrame | LogicalPlanBuilder,
      on : Array({String, String}),
      type : JoinType = JoinType::Inner,
      interval : IntervalBound? = nil,
      right_suffix : String = "_right",
      filter : LogicalExpr? = nil,
    ) : DataFrame
      right_b = right.is_a?(DataFrame) ? right.builder : right
      DataFrame.new(@session, @builder.join(right_b, on, type, interval, right_suffix, filter))
    end

    # Computes the Cartesian product with `right` (`CROSS JOIN`).
    def cross_join(right : DataFrame | LogicalPlanBuilder, right_suffix : String = "_right") : DataFrame
      right_b = right.is_a?(DataFrame) ? right.builder : right
      DataFrame.new(@session, @builder.cross_join(right_b, right_suffix))
    end

    # Appends rows from `other` (`UNION ALL`).
    def union(other : DataFrame | LogicalPlanBuilder) : DataFrame
      other_b = other.is_a?(DataFrame) ? other.builder : other
      DataFrame.new(@session, @builder.union(other_b))
    end

    # Computes the deduplicated union with `other` (`UNION DISTINCT`).
    def union_distinct(other : DataFrame | LogicalPlanBuilder) : DataFrame
      other_b = other.is_a?(DataFrame) ? other.builder : other
      DataFrame.new(@session, @builder.union_distinct(other_b))
    end

    # Computes the row intersection with `other` (`INTERSECT [ALL]`).
    def intersect(other : DataFrame | LogicalPlanBuilder, all : Bool = false) : DataFrame
      other_b = other.is_a?(DataFrame) ? other.builder : other
      DataFrame.new(@session, @builder.intersect(other_b, all))
    end

    # Computes the row difference with `other` (`EXCEPT [ALL]`).
    def except(other : DataFrame | LogicalPlanBuilder, all : Bool = false) : DataFrame
      other_b = other.is_a?(DataFrame) ? other.builder : other
      DataFrame.new(@session, @builder.except(other_b, all))
    end

    # Appends analytical SQL window functions (`OVER (...)`) to the DataFrame.
    def window(window_exprs : Array(LogicalExpr)) : DataFrame
      DataFrame.new(@session, @builder.window(window_exprs))
    end

    # Appends one or more analytical SQL window expressions to the DataFrame.
    def window(*window_exprs : LogicalExpr) : DataFrame
      DataFrame.new(@session, @builder.window(*window_exprs))
    end

    # Materializes the current DataFrame into an in-memory `MemoryTable` and
    # returns a new `DataFrame` backed by that cached table.
    # Note: the returned cached DataFrame holds retained batches via its
    # `MemoryTable` provider; call `release_cache` when done to return memory to
    # the `MemoryPool`.
    def cache : DataFrame
      batches = collect
      tbl = MemoryTable.new(schema, batches)
      DataFrame.new(@session, LogicalPlanBuilder.scan("__df_cache__", tbl))
    end

    # Releases the underlying `MemoryTable` if this DataFrame was created by `#cache`.
    def release_cache : Nil
      p = @builder.plan
      if p.is_a?(Plan::TableScan) && (mt = p.provider.as?(MemoryTable))
        mt.release
      end
    end

    # Executes the DataFrame and collects all resulting `Arrow::RecordBatch`es.
    # Callers must release each returned batch when finished.
    #
    # ```
    # session.dataframe("sales").filter(QueryFlow.col("amount") > 0.0).each_batch do |batch|
    #   puts batch.row_count
    # end
    # ```
    def collect : Array(Arrow::RecordBatch)
      @session.collect(@builder)
    end

    # Scoped block form of `#collect`: collects all batches, yields them to the block,
    # and deterministically releases every batch when the block exits.
    def collect(& : Array(Arrow::RecordBatch) -> U) : U forall U
      @session.collect(@builder) { |batches| yield batches }
    end

    # Opens a scoped `Arrow::BatchCursor` (`Iterator(Arrow::LeasedBatch)`) over this
    # DataFrame, releasing each batch back to the `MemoryPool` before pulling the next.
    def with_batches(
      cancellation : CancellationToken = CancellationToken.new,
      & : Arrow::BatchCursor -> U
    ) : U forall U
      @session.with_batches(@builder, cancellation: cancellation) { |cursor| yield cursor }
    end

    # Lazily iterates over this DataFrame as scoped `Arrow::LeasedBatch`es,
    # automatically releasing each batch after its iteration and closing the stream on exit.
    def each_batch(
      cancellation : CancellationToken = CancellationToken.new,
      & : Arrow::LeasedBatch ->
    ) : Nil
      @session.each_batch(@builder, cancellation: cancellation) { |lease| yield lease }
    end

    # Executes the DataFrame and returns the total row count in O(1) memory,
    # releasing each batch as it streams through.
    def count : Int64
      with_batches do |cursor|
        total = 0_i64
        cursor.each { |b| total += b.row_count.to_i64 }
        total
      end
    end

    # Formats up to `limit` rows as a readable ASCII table and optionally prints
    # to `io` (returns the formatted table string).
    def show(limit : Int32? = 20, io : IO? = nil) : String
      target = limit ? self.limit(limit) : self
      batches = target.collect
      begin
        formatted = format_batches(schema, batches)
        io.puts(formatted) if io
        formatted
      ensure
        batches.each(&.release)
      end
    end

    # Streams the DataFrame to a CSV file at `uri`, returning the row count written.
    def write_csv(uri : String, options : IOFormat::CsvOptions = IOFormat::CsvOptions.new) : Int64
      @session.write_csv(@builder, uri, options)
    end

    # Streams the DataFrame to a QIPC binary file at `uri`, returning the row count written.
    def write_ipc(uri : String) : Int64
      @session.write_ipc(@builder, uri)
    end

    # Returns a human-readable indented description of the logical plan tree.
    def explain : String
      @builder.explain
    end

    # Renders `batches` conforming to `schema` as a padded ASCII grid table.
    private def format_batches(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : String
      headers = schema.fields.map(&.name)
      rows = [] of Array(String)
      batches.each do |b|
        if sel = b.selection
          sel_ptr = sel.indices_ptr
          sel.length.times do |k|
            r = sel_ptr[k].to_i32
            row = Array(String).new(b.column_count)
            b.column_count.times { |c| row << format_cell(b[c], r) }
            rows << row
          end
        else
          b.physical_row_count.times do |r|
            row = Array(String).new(b.column_count)
            b.column_count.times { |c| row << format_cell(b[c], r) }
            rows << row
          end
        end
      end

      widths = headers.map(&.size)
      rows.each do |row|
        row.each_with_index do |cell, i|
          widths[i] = cell.size if cell.size > widths[i]
        end
      end

      String.build do |io|
        sep = "+" + widths.map { |w| "-" * (w + 2) }.join("+") + "+"
        io << sep << '\n'
        io << "|"
        headers.each_with_index do |h, i|
          io << ' ' << h.ljust(widths[i]) << " |"
        end
        io << '\n' << sep << '\n'
        rows.each do |row|
          io << "|"
          row.each_with_index do |cell, i|
            io << ' ' << cell.ljust(widths[i]) << " |"
          end
          io << '\n'
        end
        io << sep
      end
    end

    # Formats the cell at physical row `r` of `col` as a display string.
    private def format_cell(col : Arrow::ColumnArray, r : Int32) : String
      if col.is_a?(Arrow::ConstantArray)
        return format_cell(col.value, 0)
      end
      return "NULL" if col.is_a?(Arrow::NullColumnArray) || col.null?(r)
      case col
      when Arrow::BooleanArray    then col.raw_value(r).to_s
      when Arrow::Int8Array       then col.raw_value(r).to_s
      when Arrow::Int16Array      then col.raw_value(r).to_s
      when Arrow::Int32Array      then col.raw_value(r).to_s
      when Arrow::Int64Array      then col.raw_value(r).to_s
      when Arrow::UInt8Array      then col.raw_value(r).to_s
      when Arrow::UInt16Array     then col.raw_value(r).to_s
      when Arrow::UInt32Array     then col.raw_value(r).to_s
      when Arrow::UInt64Array     then col.raw_value(r).to_s
      when Arrow::Float32Array    then col.raw_value(r).to_s
      when Arrow::Float64Array    then col.raw_value(r).to_s
      when Arrow::Utf8ViewArray   then String.new(col.raw_bytes(r))
      when Arrow::BinaryViewArray then "\\x#{col.raw_bytes(r).hexstring}"
      when Arrow::Decimal128Array then col.raw_value(r).to_s
      when Arrow::IntervalArray   then col[r].to_s
      when Arrow::DictionaryArray
        format_cell(col.values, col.keys.raw_value(r).to_i32)
      when Arrow::ListArray
        s, e = col.value_range(r)
        vals = (s...e).map { |i| format_cell(col.values, i) }
        "[#{vals.join(", ")}]"
      when Arrow::StructArray
        parts = col.field_names.map_with_index { |fname, idx| "#{fname}: #{format_cell(col.children[idx], r)}" }
        "{#{parts.join(", ")}}"
      else
        col.class.name
      end
    end
  end
end
