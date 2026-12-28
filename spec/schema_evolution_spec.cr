require "./spec_helper"

describe Colonnade::SchemaEvolution do
  it "detects when schema alignment is or is not needed" do
    base = Arrow::Schema.new([
      Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      Arrow::Field.new("name", Arrow::DataType.utf8, nullable: true),
    ])
    same = Arrow::Schema.new([
      Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      Arrow::Field.new("name", Arrow::DataType.utf8, nullable: true),
    ])
    reordered = Arrow::Schema.new([
      Arrow::Field.new("name", Arrow::DataType.utf8, nullable: true),
      Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
    ])
    widened = Arrow::Schema.new([
      Arrow::Field.new("id", Arrow::DataType.float64, nullable: false),
      Arrow::Field.new("name", Arrow::DataType.utf8, nullable: true),
    ])
    added = Arrow::Schema.new([
      Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      Arrow::Field.new("name", Arrow::DataType.utf8, nullable: true),
      Arrow::Field.new("extra", Arrow::DataType.int32, nullable: true),
    ])

    Colonnade::SchemaEvolution.needs_alignment?(base, same).should be_false
    Colonnade::SchemaEvolution.needs_alignment?(base, reordered).should be_true
    Colonnade::SchemaEvolution.needs_alignment?(base, widened).should be_true
    Colonnade::SchemaEvolution.needs_alignment?(base, added).should be_true
  end

  it "uses a zero-copy fast path when source and target schemas already match" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("label", Arrow::DataType.utf8, nullable: true),
      ])

      id_col = Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool)
      lbl_col = Arrow::Utf8ViewArray.from_nullable(["a", nil, "c"], pool: pool)
      batch = Arrow::RecordBatch.new(schema, [id_col, lbl_col] of Arrow::ColumnArray)

      aligned = Colonnade::SchemaEvolution.align_batch(batch, schema, pool)
      begin
        # Zero-copy: underlying off-GC data pointers are identical!
        aligned[0].as(Arrow::Int64Array).values.data_ptr.should eq(
          batch[0].as(Arrow::Int64Array).values.data_ptr
        )
        aligned[1].as(Arrow::Utf8ViewArray).views.data_ptr.should eq(
          batch[1].as(Arrow::Utf8ViewArray).views.data_ptr
        )
        aligned[0].as(Arrow::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64])
        aligned[1].as(Arrow::Utf8ViewArray).to_a.should eq(["a", nil, "c"])
      ensure
        aligned.release
        batch.release
      end
    end
  end

  it "reorders columns zero-copy and drops extra columns not in target schema" do
    with_checked_pool do |pool|
      src_schema = Arrow::Schema.new([
        Arrow::Field.new("a", Arrow::DataType.int64),
        Arrow::Field.new("secret", Arrow::DataType.utf8),
        Arrow::Field.new("b", Arrow::DataType.float64),
        Arrow::Field.new("legacy", Arrow::DataType.boolean),
      ])
      target_schema = Arrow::Schema.new([
        Arrow::Field.new("b", Arrow::DataType.float64),
        Arrow::Field.new("a", Arrow::DataType.int64),
      ])

      batch = Arrow::RecordBatch.new(
        src_schema,
        [
          Arrow::Int64Array.from_values([10_i64, 20_i64], pool: pool),
          Arrow::Utf8ViewArray.from_values(["x", "y"], pool: pool),
          Arrow::Float64Array.from_values([1.5, 2.5], pool: pool),
          Arrow::BooleanArray.from_values([true, false], pool: pool),
        ] of Arrow::ColumnArray
      )

      aligned = Colonnade::SchemaEvolution.align_batch(batch, target_schema, pool)
      begin
        aligned.schema.should eq(target_schema)
        aligned.column_count.should eq(2)
        aligned.row_count.should eq(2)
        # Reordered columns still share buffers zero-copy!
        aligned[0].as(Arrow::Float64Array).values.data_ptr.should eq(
          batch["b"].as(Arrow::Float64Array).values.data_ptr
        )
        aligned[1].as(Arrow::Int64Array).values.data_ptr.should eq(
          batch["a"].as(Arrow::Int64Array).values.data_ptr
        )
        aligned["b"].as(Arrow::Float64Array).to_a.should eq([1.5, 2.5])
        aligned["a"].as(Arrow::Int64Array).to_a.should eq([10_i64, 20_i64])
      ensure
        aligned.release
        batch.release
      end
    end
  end

  it "synthesizes all-null columns for every Arrow::DataType variant without leaks" do
    with_checked_pool do |pool|
      src_schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      ])

      ts_dt = Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC")
      dur_dt = Arrow::DataType.duration(Arrow::TimeUnit::Millisecond)
      list_dt = Arrow::DataType.list(Arrow::DataType.int64)
      map_dt = Arrow::DataType.map(Arrow::DataType.utf8, Arrow::DataType.int64)
      struct_dt = Arrow::DataType.struct_type([
        {"x", Arrow::DataType.int32},
        {"y", Arrow::DataType.utf8},
      ])
      dict_dt = Arrow::DataType.dictionary(Arrow::DataType.int32, Arrow::DataType.utf8)
      dec_dt = Arrow::DataType.decimal128(18, 2)

      target_schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("c_i8", Arrow::DataType.int8),
        Arrow::Field.new("c_i16", Arrow::DataType.int16),
        Arrow::Field.new("c_i32", Arrow::DataType.int32),
        Arrow::Field.new("c_i64", Arrow::DataType.int64),
        Arrow::Field.new("c_u8", Arrow::DataType.uint8),
        Arrow::Field.new("c_u16", Arrow::DataType.uint16),
        Arrow::Field.new("c_u32", Arrow::DataType.uint32),
        Arrow::Field.new("c_u64", Arrow::DataType.uint64),
        Arrow::Field.new("c_f32", Arrow::DataType.float32),
        Arrow::Field.new("c_f64", Arrow::DataType.float64),
        Arrow::Field.new("c_bool", Arrow::DataType.boolean),
        Arrow::Field.new("c_utf8", Arrow::DataType.utf8),
        Arrow::Field.new("c_bin", Arrow::DataType.binary_view),
        Arrow::Field.new("c_date32", Arrow::DataType.date32),
        Arrow::Field.new("c_ts", ts_dt),
        Arrow::Field.new("c_dur", dur_dt),
        Arrow::Field.new("c_list", list_dt),
        Arrow::Field.new("c_map", map_dt),
        Arrow::Field.new("c_struct", struct_dt),
        Arrow::Field.new("c_dict", dict_dt),
        Arrow::Field.new("c_dec", dec_dt),
        Arrow::Field.new("c_null", Arrow::DataType.null),
      ])

      batch = Arrow::RecordBatch.new(
        src_schema,
        [Arrow::Int64Array.from_values([100_i64, 200_i64, 300_i64], pool: pool)] of Arrow::ColumnArray
      )

      aligned = Colonnade::SchemaEvolution.align_batch(batch, target_schema, pool)
      begin
        aligned.schema.should eq(target_schema)
        aligned.row_count.should eq(3)
        aligned["id"].as(Arrow::Int64Array).to_a.should eq([100_i64, 200_i64, 300_i64])

        # Every added column must have matching DataType, length == 3, and all rows null.
        (1...target_schema.size).each do |col_idx|
          col = aligned[col_idx]
          col.data_type.should eq(target_schema[col_idx].data_type)
          col.length.should eq(3)
          col.null_count.should eq(3)
          3.times do |row|
            col.null?(row).should be_true
            col.valid?(row).should be_false
          end
        end

        # Verify slicing & retaining works cleanly on all synthesized columns.
        sliced = aligned.slice(1, 2)
        begin
          sliced.row_count.should eq(2)
          sliced["c_bin"].data_type.should eq(Arrow::DataType.binary_view)
          sliced["c_dec"].data_type.should eq(dec_dt)
          sliced["c_map"].data_type.should eq(map_dt)
          sliced["c_struct"].data_type.should eq(struct_dt)
          sliced["c_null"].null_count.should eq(2)
        ensure
          sliced.release
        end
      ensure
        aligned.release
        batch.release
      end
    end
  end

  it "performs compatible widening casts while preserving nulls" do
    with_checked_pool do |pool|
      src_schema = Arrow::Schema.new([
        Arrow::Field.new("c_i8", Arrow::DataType.int8),
        Arrow::Field.new("c_i32", Arrow::DataType.int32),
        Arrow::Field.new("c_u16", Arrow::DataType.uint16),
        Arrow::Field.new("c_f32", Arrow::DataType.float32),
        Arrow::Field.new("c_i64_to_f64", Arrow::DataType.int64),
        Arrow::Field.new("c_ts_sec", Arrow::DataType.timestamp(Arrow::TimeUnit::Second)),
      ])
      target_schema = Arrow::Schema.new([
        Arrow::Field.new("c_i8", Arrow::DataType.int64),
        Arrow::Field.new("c_i32", Arrow::DataType.int64),
        Arrow::Field.new("c_u16", Arrow::DataType.uint64),
        Arrow::Field.new("c_f32", Arrow::DataType.float64),
        Arrow::Field.new("c_i64_to_f64", Arrow::DataType.float64),
        Arrow::Field.new("c_ts_sec", Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond)),
      ])

      batch = Arrow::RecordBatch.new(
        src_schema,
        [
          Arrow::Int8Array.from_nullable([-5_i8, nil, 12_i8], pool: pool),
          Arrow::Int32Array.from_nullable([100_i32, nil, -42_i32], pool: pool),
          Arrow::UInt16Array.from_nullable([nil, 500_u16, 65_000_u16], pool: pool),
          Arrow::Float32Array.from_nullable([1.5_f32, nil, -2.25_f32], pool: pool),
          Arrow::Int64Array.from_nullable([42_i64, nil, 1_000_i64], pool: pool),
          Arrow::Int64Array.from_nullable(
            [1_700_000_000_i64, nil, 1_700_000_005_i64],
            pool: pool,
            data_type: Arrow::DataType.timestamp(Arrow::TimeUnit::Second),
          ),
        ] of Arrow::ColumnArray
      )

      aligned = Colonnade::SchemaEvolution.align_batch(batch, target_schema, pool)
      begin
        aligned["c_i8"].as(Arrow::Int64Array).to_a.should eq([-5_i64, nil, 12_i64])
        aligned["c_i32"].as(Arrow::Int64Array).to_a.should eq([100_i64, nil, -42_i64])
        aligned["c_u16"].as(Arrow::UInt64Array).to_a.should eq([nil, 500_u64, 65_000_u64])
        aligned["c_f32"].as(Arrow::Float64Array).to_a.should eq([1.5_f64, nil, -2.25_f64])
        aligned["c_i64_to_f64"].as(Arrow::Float64Array).to_a.should eq([42.0_f64, nil, 1_000.0_f64])
        aligned["c_ts_sec"].as(Arrow::Int64Array).to_a.should eq([1_700_000_000_000_i64, nil, 1_700_000_005_000_i64])
      ensure
        aligned.release
        batch.release
      end
    end
  end

  it "rejects incompatible narrowing casts and missing non-nullable columns without leaking memory" do
    with_checked_pool do |pool|
      src_schema = Arrow::Schema.new([
        Arrow::Field.new("a", Arrow::DataType.int64),
        Arrow::Field.new("s", Arrow::DataType.utf8),
      ])
      batch = Arrow::RecordBatch.new(
        src_schema,
        [
          Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
          Arrow::Utf8ViewArray.from_values(["hello", "world"], pool: pool),
        ] of Arrow::ColumnArray
      )

      begin
        # Narrowing Int64 -> Int32 must fail cleanly.
        narrow_schema = Arrow::Schema.new([
          Arrow::Field.new("a", Arrow::DataType.int32),
        ])
        expect_raises(Colonnade::TypeError) do
          Colonnade::SchemaEvolution.align_batch(batch, narrow_schema, pool)
        end

        # Incompatible Utf8 -> Int64 must fail cleanly.
        incompat_schema = Arrow::Schema.new([
          Arrow::Field.new("a", Arrow::DataType.int64),
          Arrow::Field.new("s", Arrow::DataType.int64),
        ])
        expect_raises(Colonnade::TypeError) do
          Colonnade::SchemaEvolution.align_batch(batch, incompat_schema, pool)
        end

        # Missing non-nullable column on non-empty batch must fail cleanly.
        non_null_missing = Arrow::Schema.new([
          Arrow::Field.new("a", Arrow::DataType.int64),
          Arrow::Field.new("required_col", Arrow::DataType.int64, nullable: false),
        ])
        expect_raises(Colonnade::SchemaError) do
          Colonnade::SchemaEvolution.align_batch(batch, non_null_missing, pool)
        end
      ensure
        batch.release
      end
    end
  end

  it "preserves SelectionVector on aligned batches without leaks" do
    with_checked_pool do |pool|
      src_schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int32),
      ])
      target_schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64),
        Arrow::Field.new("tag", Arrow::DataType.utf8),
      ])

      raw = Arrow::RecordBatch.new(
        src_schema,
        [Arrow::Int32Array.from_values([10_i32, 20_i32, 30_i32, 40_i32], pool: pool)] of Arrow::ColumnArray
      )
      sel = Arrow::SelectionVector.from_indices([1_u32, 3_u32], pool: pool)
      filtered = raw.with_selection(sel, pool)
      raw.release
      sel.release

      aligned = Colonnade::SchemaEvolution.align_batch(filtered, target_schema, pool)
      begin
        aligned.filtered?.should be_true
        aligned.physical_row_count.should eq(4)
        aligned.row_count.should eq(2)
        aligned["id"].as(Arrow::Int64Array)[1].should eq(20_i64)
        aligned["id"].as(Arrow::Int64Array)[3].should eq(40_i64)
        aligned["tag"].null_count.should eq(4)
      ensure
        aligned.release
        filtered.release
      end
    end
  end
end

describe Colonnade::Physical::SchemaEvolutionExec do
  it "aligns streamed batches end-to-end with zero MemoryPool leaks" do
    with_checked_pool do |pool|
      old_schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int32, nullable: false),
        Arrow::Field.new("score", Arrow::DataType.float32, nullable: true),
        Arrow::Field.new("deprecated", Arrow::DataType.utf8, nullable: true),
      ])
      evolved_schema = Arrow::Schema.new([
        Arrow::Field.new("score", Arrow::DataType.float64, nullable: true),
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("region", Arrow::DataType.utf8, nullable: true),
        Arrow::Field.new("amount", Arrow::DataType.decimal128(18, 2), nullable: true),
      ])

      b1 = Arrow::RecordBatch.new(
        old_schema,
        [
          Arrow::Int32Array.from_values([1_i32, 2_i32], pool: pool),
          Arrow::Float32Array.from_nullable([10.5_f32, nil], pool: pool),
          Arrow::Utf8ViewArray.from_values(["old1", "old2"], pool: pool),
        ] of Arrow::ColumnArray
      )
      b2 = Arrow::RecordBatch.new(
        old_schema,
        [
          Arrow::Int32Array.from_values([3_i32], pool: pool),
          Arrow::Float32Array.from_nullable([99.0_f32], pool: pool),
          Arrow::Utf8ViewArray.from_values(["old3"], pool: pool),
        ] of Arrow::ColumnArray
      )

      begin
        source = Colonnade::Physical::MemorySourceExec.new(old_schema, [b1, b2])
        plan = Colonnade::Physical::SchemaEvolutionExec.new(source, evolved_schema)

        plan.schema.should eq(evolved_schema)
        plan.boundedness.should eq(Colonnade::Boundedness::Bounded)
        plan.children.size.should eq(1)
        plan.explain.should contain("SchemaEvolutionExec")

        rebuilt = plan.with_new_children([source] of Colonnade::ExecutionPlan)
        rebuilt.should be_a(Colonnade::Physical::SchemaEvolutionExec)

        env = Colonnade::RuntimeEnv.new(memory_pool: pool)
        ctx = Colonnade::TaskContext.new(runtime_env: env)
        stream = plan.execute(0, ctx)

        saw_watermark = false
        out_batches = [] of Arrow::RecordBatch
        begin
          stream.each_message do |msg|
            case msg
            when Arrow::RecordBatch
              out_batches << msg
            when Colonnade::Watermark
              saw_watermark = true
            end
          end

          saw_watermark.should be_true
          out_batches.size.should eq(2)

          out_batches[0].schema.should eq(evolved_schema)
          out_batches[0]["score"].as(Arrow::Float64Array).to_a.should eq([10.5_f64, nil])
          out_batches[0]["id"].as(Arrow::Int64Array).to_a.should eq([1_i64, 2_i64])
          out_batches[0]["region"].as(Arrow::Utf8ViewArray).to_a.should eq([nil, nil])
          out_batches[0]["amount"].null_count.should eq(2)

          out_batches[1].schema.should eq(evolved_schema)
          out_batches[1]["score"].as(Arrow::Float64Array).to_a.should eq([99.0_f64])
          out_batches[1]["id"].as(Arrow::Int64Array).to_a.should eq([3_i64])
          out_batches[1]["region"].as(Arrow::Utf8ViewArray).to_a.should eq([nil])
          out_batches[1]["amount"].null_count.should eq(1)
        ensure
          out_batches.each(&.release)
        end
      ensure
        b1.release
        b2.release
      end
    end
  end
end
