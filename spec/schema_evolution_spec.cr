require "./spec_helper"

describe Querious::SchemaEvolution do
  it "detects when schema alignment is or is not needed" do
    base = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8, nullable: true),
    ])
    same = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8, nullable: true),
    ])
    reordered = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8, nullable: true),
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
    ])
    widened = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.float64, nullable: false),
      Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8, nullable: true),
    ])
    added = Querious::Columnar::Schema.new([
      Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      Querious::Columnar::Field.new("name", Querious::Columnar::DataType.utf8, nullable: true),
      Querious::Columnar::Field.new("extra", Querious::Columnar::DataType.int32, nullable: true),
    ])

    Querious::SchemaEvolution.needs_alignment?(base, same).should be_false
    Querious::SchemaEvolution.needs_alignment?(base, reordered).should be_true
    Querious::SchemaEvolution.needs_alignment?(base, widened).should be_true
    Querious::SchemaEvolution.needs_alignment?(base, added).should be_true
  end

  it "uses a zero-copy fast path when source and target schemas already match" do
    with_checked_pool do |pool|
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("label", Querious::Columnar::DataType.utf8, nullable: true),
      ])

      id_col = Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool)
      lbl_col = Querious::Columnar::Utf8ViewArray.from_nullable(["a", nil, "c"], pool: pool)
      batch = Querious::Columnar::RecordBatch.new(schema, [id_col, lbl_col] of Querious::Columnar::ColumnArray)

      aligned = Querious::SchemaEvolution.align_batch(batch, schema, pool)
      begin
        # Zero-copy: underlying off-GC data pointers are identical!
        aligned[0].as(Querious::Columnar::Int64Array).values.data_ptr.should eq(
          batch[0].as(Querious::Columnar::Int64Array).values.data_ptr
        )
        aligned[1].as(Querious::Columnar::Utf8ViewArray).views.data_ptr.should eq(
          batch[1].as(Querious::Columnar::Utf8ViewArray).views.data_ptr
        )
        aligned[0].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64])
        aligned[1].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["a", nil, "c"])
      ensure
        aligned.release
        batch.release
      end
    end
  end

  it "reorders columns zero-copy and drops extra columns not in target schema" do
    with_checked_pool do |pool|
      src_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("a", Querious::Columnar::DataType.int64),
        Querious::Columnar::Field.new("secret", Querious::Columnar::DataType.utf8),
        Querious::Columnar::Field.new("b", Querious::Columnar::DataType.float64),
        Querious::Columnar::Field.new("legacy", Querious::Columnar::DataType.boolean),
      ])
      target_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("b", Querious::Columnar::DataType.float64),
        Querious::Columnar::Field.new("a", Querious::Columnar::DataType.int64),
      ])

      batch = Querious::Columnar::RecordBatch.new(
        src_schema,
        [
          Querious::Columnar::Int64Array.from_values([10_i64, 20_i64], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(["x", "y"], pool: pool),
          Querious::Columnar::Float64Array.from_values([1.5, 2.5], pool: pool),
          Querious::Columnar::BooleanArray.from_values([true, false], pool: pool),
        ] of Querious::Columnar::ColumnArray
      )

      aligned = Querious::SchemaEvolution.align_batch(batch, target_schema, pool)
      begin
        aligned.schema.should eq(target_schema)
        aligned.column_count.should eq(2)
        aligned.row_count.should eq(2)
        # Reordered columns still share buffers zero-copy!
        aligned[0].as(Querious::Columnar::Float64Array).values.data_ptr.should eq(
          batch["b"].as(Querious::Columnar::Float64Array).values.data_ptr
        )
        aligned[1].as(Querious::Columnar::Int64Array).values.data_ptr.should eq(
          batch["a"].as(Querious::Columnar::Int64Array).values.data_ptr
        )
        aligned["b"].as(Querious::Columnar::Float64Array).to_a.should eq([1.5, 2.5])
        aligned["a"].as(Querious::Columnar::Int64Array).to_a.should eq([10_i64, 20_i64])
      ensure
        aligned.release
        batch.release
      end
    end
  end

  it "synthesizes all-null columns for every Columnar::DataType variant without leaks" do
    with_checked_pool do |pool|
      src_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
      ])

      ts_dt = Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, "UTC")
      dur_dt = Querious::Columnar::DataType.duration(Querious::Columnar::TimeUnit::Millisecond)
      list_dt = Querious::Columnar::DataType.list(Querious::Columnar::DataType.int64)
      map_dt = Querious::Columnar::DataType.map(Querious::Columnar::DataType.utf8, Querious::Columnar::DataType.int64)
      struct_dt = Querious::Columnar::DataType.struct_type([
        {"x", Querious::Columnar::DataType.int32},
        {"y", Querious::Columnar::DataType.utf8},
      ])
      dict_dt = Querious::Columnar::DataType.dictionary(Querious::Columnar::DataType.int32, Querious::Columnar::DataType.utf8)
      dec_dt = Querious::Columnar::DataType.decimal128(18, 2)

      target_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("c_i8", Querious::Columnar::DataType.int8),
        Querious::Columnar::Field.new("c_i16", Querious::Columnar::DataType.int16),
        Querious::Columnar::Field.new("c_i32", Querious::Columnar::DataType.int32),
        Querious::Columnar::Field.new("c_i64", Querious::Columnar::DataType.int64),
        Querious::Columnar::Field.new("c_u8", Querious::Columnar::DataType.uint8),
        Querious::Columnar::Field.new("c_u16", Querious::Columnar::DataType.uint16),
        Querious::Columnar::Field.new("c_u32", Querious::Columnar::DataType.uint32),
        Querious::Columnar::Field.new("c_u64", Querious::Columnar::DataType.uint64),
        Querious::Columnar::Field.new("c_f32", Querious::Columnar::DataType.float32),
        Querious::Columnar::Field.new("c_f64", Querious::Columnar::DataType.float64),
        Querious::Columnar::Field.new("c_bool", Querious::Columnar::DataType.boolean),
        Querious::Columnar::Field.new("c_utf8", Querious::Columnar::DataType.utf8),
        Querious::Columnar::Field.new("c_bin", Querious::Columnar::DataType.binary_view),
        Querious::Columnar::Field.new("c_date32", Querious::Columnar::DataType.date32),
        Querious::Columnar::Field.new("c_ts", ts_dt),
        Querious::Columnar::Field.new("c_dur", dur_dt),
        Querious::Columnar::Field.new("c_list", list_dt),
        Querious::Columnar::Field.new("c_map", map_dt),
        Querious::Columnar::Field.new("c_struct", struct_dt),
        Querious::Columnar::Field.new("c_dict", dict_dt),
        Querious::Columnar::Field.new("c_dec", dec_dt),
        Querious::Columnar::Field.new("c_null", Querious::Columnar::DataType.null),
      ])

      batch = Querious::Columnar::RecordBatch.new(
        src_schema,
        [Querious::Columnar::Int64Array.from_values([100_i64, 200_i64, 300_i64], pool: pool)] of Querious::Columnar::ColumnArray
      )

      aligned = Querious::SchemaEvolution.align_batch(batch, target_schema, pool)
      begin
        aligned.schema.should eq(target_schema)
        aligned.row_count.should eq(3)
        aligned["id"].as(Querious::Columnar::Int64Array).to_a.should eq([100_i64, 200_i64, 300_i64])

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
          sliced["c_bin"].data_type.should eq(Querious::Columnar::DataType.binary_view)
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
      src_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("c_i8", Querious::Columnar::DataType.int8),
        Querious::Columnar::Field.new("c_i32", Querious::Columnar::DataType.int32),
        Querious::Columnar::Field.new("c_u16", Querious::Columnar::DataType.uint16),
        Querious::Columnar::Field.new("c_f32", Querious::Columnar::DataType.float32),
        Querious::Columnar::Field.new("c_i64_to_f64", Querious::Columnar::DataType.int64),
        Querious::Columnar::Field.new("c_ts_sec", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Second)),
      ])
      target_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("c_i8", Querious::Columnar::DataType.int64),
        Querious::Columnar::Field.new("c_i32", Querious::Columnar::DataType.int64),
        Querious::Columnar::Field.new("c_u16", Querious::Columnar::DataType.uint64),
        Querious::Columnar::Field.new("c_f32", Querious::Columnar::DataType.float64),
        Querious::Columnar::Field.new("c_i64_to_f64", Querious::Columnar::DataType.float64),
        Querious::Columnar::Field.new("c_ts_sec", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Millisecond)),
      ])

      batch = Querious::Columnar::RecordBatch.new(
        src_schema,
        [
          Querious::Columnar::Int8Array.from_nullable([-5_i8, nil, 12_i8], pool: pool),
          Querious::Columnar::Int32Array.from_nullable([100_i32, nil, -42_i32], pool: pool),
          Querious::Columnar::UInt16Array.from_nullable([nil, 500_u16, 65_000_u16], pool: pool),
          Querious::Columnar::Float32Array.from_nullable([1.5_f32, nil, -2.25_f32], pool: pool),
          Querious::Columnar::Int64Array.from_nullable([42_i64, nil, 1_000_i64], pool: pool),
          Querious::Columnar::Int64Array.from_nullable(
            [1_700_000_000_i64, nil, 1_700_000_005_i64],
            pool: pool,
            data_type: Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Second),
          ),
        ] of Querious::Columnar::ColumnArray
      )

      aligned = Querious::SchemaEvolution.align_batch(batch, target_schema, pool)
      begin
        aligned["c_i8"].as(Querious::Columnar::Int64Array).to_a.should eq([-5_i64, nil, 12_i64])
        aligned["c_i32"].as(Querious::Columnar::Int64Array).to_a.should eq([100_i64, nil, -42_i64])
        aligned["c_u16"].as(Querious::Columnar::UInt64Array).to_a.should eq([nil, 500_u64, 65_000_u64])
        aligned["c_f32"].as(Querious::Columnar::Float64Array).to_a.should eq([1.5_f64, nil, -2.25_f64])
        aligned["c_i64_to_f64"].as(Querious::Columnar::Float64Array).to_a.should eq([42.0_f64, nil, 1_000.0_f64])
        aligned["c_ts_sec"].as(Querious::Columnar::Int64Array).to_a.should eq([1_700_000_000_000_i64, nil, 1_700_000_005_000_i64])
      ensure
        aligned.release
        batch.release
      end
    end
  end

  it "rejects incompatible narrowing casts and missing non-nullable columns without leaking memory" do
    with_checked_pool do |pool|
      src_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("a", Querious::Columnar::DataType.int64),
        Querious::Columnar::Field.new("s", Querious::Columnar::DataType.utf8),
      ])
      batch = Querious::Columnar::RecordBatch.new(
        src_schema,
        [
          Querious::Columnar::Int64Array.from_values([1_i64, 2_i64], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(["hello", "world"], pool: pool),
        ] of Querious::Columnar::ColumnArray
      )

      begin
        # Narrowing Int64 -> Int32 must fail cleanly.
        narrow_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("a", Querious::Columnar::DataType.int32),
        ])
        expect_raises(Querious::TypeError) do
          Querious::SchemaEvolution.align_batch(batch, narrow_schema, pool)
        end

        # Incompatible Utf8 -> Int64 must fail cleanly.
        incompat_schema = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("a", Querious::Columnar::DataType.int64),
          Querious::Columnar::Field.new("s", Querious::Columnar::DataType.int64),
        ])
        expect_raises(Querious::TypeError) do
          Querious::SchemaEvolution.align_batch(batch, incompat_schema, pool)
        end

        # Missing non-nullable column on non-empty batch must fail cleanly.
        non_null_missing = Querious::Columnar::Schema.new([
          Querious::Columnar::Field.new("a", Querious::Columnar::DataType.int64),
          Querious::Columnar::Field.new("required_col", Querious::Columnar::DataType.int64, nullable: false),
        ])
        expect_raises(Querious::SchemaError) do
          Querious::SchemaEvolution.align_batch(batch, non_null_missing, pool)
        end
      ensure
        batch.release
      end
    end
  end

  it "preserves SelectionVector on aligned batches without leaks" do
    with_checked_pool do |pool|
      src_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int32),
      ])
      target_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64),
        Querious::Columnar::Field.new("tag", Querious::Columnar::DataType.utf8),
      ])

      raw = Querious::Columnar::RecordBatch.new(
        src_schema,
        [Querious::Columnar::Int32Array.from_values([10_i32, 20_i32, 30_i32, 40_i32], pool: pool)] of Querious::Columnar::ColumnArray
      )
      sel = Querious::Columnar::SelectionVector.from_indices([1_u32, 3_u32], pool: pool)
      filtered = raw.with_selection(sel, pool)
      raw.release
      sel.release

      aligned = Querious::SchemaEvolution.align_batch(filtered, target_schema, pool)
      begin
        aligned.filtered?.should be_true
        aligned.physical_row_count.should eq(4)
        aligned.row_count.should eq(2)
        aligned["id"].as(Querious::Columnar::Int64Array)[1].should eq(20_i64)
        aligned["id"].as(Querious::Columnar::Int64Array)[3].should eq(40_i64)
        aligned["tag"].null_count.should eq(4)
      ensure
        aligned.release
        filtered.release
      end
    end
  end
end

describe Querious::Physical::SchemaEvolutionExec do
  it "aligns streamed batches end-to-end with zero MemoryPool leaks" do
    with_checked_pool do |pool|
      old_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int32, nullable: false),
        Querious::Columnar::Field.new("score", Querious::Columnar::DataType.float32, nullable: true),
        Querious::Columnar::Field.new("deprecated", Querious::Columnar::DataType.utf8, nullable: true),
      ])
      evolved_schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("score", Querious::Columnar::DataType.float64, nullable: true),
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8, nullable: true),
        Querious::Columnar::Field.new("amount", Querious::Columnar::DataType.decimal128(18, 2), nullable: true),
      ])

      b1 = Querious::Columnar::RecordBatch.new(
        old_schema,
        [
          Querious::Columnar::Int32Array.from_values([1_i32, 2_i32], pool: pool),
          Querious::Columnar::Float32Array.from_nullable([10.5_f32, nil], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(["old1", "old2"], pool: pool),
        ] of Querious::Columnar::ColumnArray
      )
      b2 = Querious::Columnar::RecordBatch.new(
        old_schema,
        [
          Querious::Columnar::Int32Array.from_values([3_i32], pool: pool),
          Querious::Columnar::Float32Array.from_nullable([99.0_f32], pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(["old3"], pool: pool),
        ] of Querious::Columnar::ColumnArray
      )

      begin
        source = Querious::Physical::MemorySourceExec.new(old_schema, [b1, b2])
        plan = Querious::Physical::SchemaEvolutionExec.new(source, evolved_schema)

        plan.schema.should eq(evolved_schema)
        plan.boundedness.should eq(Querious::Boundedness::Bounded)
        plan.children.size.should eq(1)
        plan.explain.should contain("SchemaEvolutionExec")

        rebuilt = plan.with_new_children([source] of Querious::ExecutionPlan)
        rebuilt.should be_a(Querious::Physical::SchemaEvolutionExec)

        env = Querious::RuntimeEnv.new(memory_pool: pool)
        ctx = Querious::TaskContext.new(runtime_env: env)
        stream = plan.execute(0, ctx)

        saw_watermark = false
        out_batches = [] of Querious::Columnar::RecordBatch
        begin
          stream.each_message do |msg|
            case msg
            when Querious::Columnar::RecordBatch
              out_batches << msg
            when Querious::Watermark
              saw_watermark = true
            end
          end

          saw_watermark.should be_true
          out_batches.size.should eq(2)

          out_batches[0].schema.should eq(evolved_schema)
          out_batches[0]["score"].as(Querious::Columnar::Float64Array).to_a.should eq([10.5_f64, nil])
          out_batches[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64])
          out_batches[0]["region"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq([nil, nil])
          out_batches[0]["amount"].null_count.should eq(2)

          out_batches[1].schema.should eq(evolved_schema)
          out_batches[1]["score"].as(Querious::Columnar::Float64Array).to_a.should eq([99.0_f64])
          out_batches[1]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([3_i64])
          out_batches[1]["region"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq([nil])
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
