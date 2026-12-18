require "../expr/plan_builder"
require "../io/csv"
require "../io/ipc"

module Querious
  # Session-bound fluent DataFrame API modeled after Apache DataFusion's `DataFrame`.
  # Wraps a `Session` and a `LogicalPlanBuilder` so transformations remain lazy
  # until an action (`collect`, `count`, `show`, `cache`, `write_csv`, `write_ipc`)
  # is invoked.
  class DataFrame
    getter session : Session
    getter builder : LogicalPlanBuilder

    def initialize(@session : Session, @builder : LogicalPlanBuilder)
    end

    def plan : LogicalPlan
      @builder.build
    end

    def schema : Columnar::Schema
      @builder.schema
    end

    def filter(predicate : LogicalExpr) : DataFrame
      DataFrame.new(@session, @builder.filter(predicate))
    end

    def filter(&) : DataFrame
      filter(yield)
    end

    def project(exprs : Array(LogicalExpr)) : DataFrame
      DataFrame.new(@session, @builder.project(exprs))
    end

    def project(*exprs : LogicalExpr | String | Symbol) : DataFrame
      DataFrame.new(@session, @builder.project(*exprs))
    end

    def select_columns(*names : String | Symbol) : DataFrame
      DataFrame.new(@session, @builder.select_columns(*names))
    end

    def select_columns(names : Enumerable(String | Symbol)) : DataFrame
      DataFrame.new(@session, @builder.select_columns(names))
    end

    def with_column(name : String | Symbol, expr : LogicalExpr) : DataFrame
      DataFrame.new(@session, @builder.with_column(name, expr))
    end

    def with_column_renamed(old_name : String | Symbol, new_name : String | Symbol) : DataFrame
      DataFrame.new(@session, @builder.with_column_renamed(old_name, new_name))
    end

    def drop_columns(*names : String | Symbol) : DataFrame
      DataFrame.new(@session, @builder.drop_columns(*names))
    end

    def sort(exprs : Array(SortExpr)) : DataFrame
      DataFrame.new(@session, @builder.sort(exprs))
    end

    def sort(*exprs : SortExpr | LogicalExpr | String | Symbol) : DataFrame
      DataFrame.new(@session, @builder.sort(*exprs))
    end

    def distinct : DataFrame
      DataFrame.new(@session, @builder.distinct)
    end

    def limit(fetch : Int64? = nil, skip : Int64 = 0_i64) : DataFrame
      DataFrame.new(@session, @builder.limit(fetch, skip))
    end

    def limit(fetch : Int32, skip : Int32 = 0) : DataFrame
      limit(fetch.to_i64, skip.to_i64)
    end

    def aggregate(
      group_by : Enumerable(LogicalExpr | String | Symbol),
      aggs : Enumerable(LogicalExpr),
      window : WindowSpec? = nil,
      emit_mode : EmitMode? = nil,
    ) : DataFrame
      DataFrame.new(@session, @builder.aggregate(group_by, aggs, window, emit_mode))
    end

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

    def cross_join(right : DataFrame | LogicalPlanBuilder, right_suffix : String = "_right") : DataFrame
      right_b = right.is_a?(DataFrame) ? right.builder : right
      DataFrame.new(@session, @builder.cross_join(right_b, right_suffix))
    end

    def union(other : DataFrame | LogicalPlanBuilder) : DataFrame
      other_b = other.is_a?(DataFrame) ? other.builder : other
      DataFrame.new(@session, @builder.union(other_b))
    end

    def union_distinct(other : DataFrame | LogicalPlanBuilder) : DataFrame
      other_b = other.is_a?(DataFrame) ? other.builder : other
      DataFrame.new(@session, @builder.union_distinct(other_b))
    end

    def intersect(other : DataFrame | LogicalPlanBuilder, all : Bool = false) : DataFrame
      other_b = other.is_a?(DataFrame) ? other.builder : other
      DataFrame.new(@session, @builder.intersect(other_b, all))
    end

    def except(other : DataFrame | LogicalPlanBuilder, all : Bool = false) : DataFrame
      other_b = other.is_a?(DataFrame) ? other.builder : other
      DataFrame.new(@session, @builder.except(other_b, all))
    end

    def window(window_exprs : Array(LogicalExpr)) : DataFrame
      DataFrame.new(@session, @builder.window(window_exprs))
    end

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

    def collect : Array(Columnar::RecordBatch)
      @session.collect(@builder)
    end

    def count : Int64
      total = 0_i64
      batches = collect
      begin
        batches.each { |b| total += b.row_count.to_i64 }
      ensure
        batches.each(&.release)
      end
      total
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

    def write_csv(uri : String, options : IOFormat::CsvOptions = IOFormat::CsvOptions.new) : Int64
      @session.write_csv(@builder, uri, options)
    end

    def write_ipc(uri : String) : Int64
      @session.write_ipc(@builder, uri)
    end

    def explain : String
      @builder.explain
    end

    private def format_batches(schema : Columnar::Schema, batches : Array(Columnar::RecordBatch)) : String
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

    private def format_cell(col : Columnar::ColumnArray, r : Int32) : String
      if col.is_a?(Columnar::ConstantArray)
        return format_cell(col.value, 0)
      end
      return "NULL" if col.is_a?(Columnar::NullColumnArray) || col.null?(r)
      case col
      when Columnar::BooleanArray    then col.raw_value(r).to_s
      when Columnar::Int8Array       then col.raw_value(r).to_s
      when Columnar::Int16Array      then col.raw_value(r).to_s
      when Columnar::Int32Array      then col.raw_value(r).to_s
      when Columnar::Int64Array      then col.raw_value(r).to_s
      when Columnar::UInt8Array      then col.raw_value(r).to_s
      when Columnar::UInt16Array     then col.raw_value(r).to_s
      when Columnar::UInt32Array     then col.raw_value(r).to_s
      when Columnar::UInt64Array     then col.raw_value(r).to_s
      when Columnar::Float32Array    then col.raw_value(r).to_s
      when Columnar::Float64Array    then col.raw_value(r).to_s
      when Columnar::Utf8ViewArray   then String.new(col.raw_bytes(r))
      when Columnar::BinaryViewArray then "\\x#{col.raw_bytes(r).hexstring}"
      when Columnar::Decimal128Array then col.raw_value(r).to_s
      when Columnar::IntervalArray   then col[r].to_s
      when Columnar::DictionaryArray
        format_cell(col.values, col.keys.raw_value(r).to_i32)
      when Columnar::ListArray
        s, e = col.value_range(r)
        vals = (s...e).map { |i| format_cell(col.values, i) }
        "[#{vals.join(", ")}]"
      when Columnar::StructArray
        parts = col.field_names.map_with_index { |fname, idx| "#{fname}: #{format_cell(col.children[idx], r)}" }
        "{#{parts.join(", ")}}"
      else
        col.class.name
      end
    end
  end
end
