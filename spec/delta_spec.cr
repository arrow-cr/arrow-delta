require "file_utils"
require "./spec_helper"

describe Arrow::Delta do
  it "supports ACID append/remove commits, time-travel reads, and incremental changes_since with zero leaks" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      log = Arrow::Delta::DeltaLog.new(store, "lakehouse/events")
      log.latest_version.should eq(-1_i64)
      log.exists?.should be_false

      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("category", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("value", Arrow::DataType.float64, nullable: false),
      ])

      # v0: initial append
      b0 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["alpha", "beta"], pool: pool),
        Arrow::Float64Array.from_values([10.0, 20.0], pool: pool),
      ] of Arrow::ColumnArray)

      v0 = log.append(schema, [b0], pool: pool)
      v0.should eq(0_i64)
      log.latest_version.should eq(0_i64)
      log.exists?.should be_true
      store.exists?("lakehouse/events/_delta_log/00000000000000000000.json").should be_true

      # v1: second append
      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["gamma", nil], pool: pool),
        Arrow::Float64Array.from_values([300.0, 400.0], pool: pool),
      ] of Arrow::ColumnArray)

      v1 = log.append(schema, [b1], pool: pool)
      v1.should eq(1_i64)
      log.latest_version.should eq(1_i64)
      store.exists?("lakehouse/events/_delta_log/00000000000000000001.json").should be_true

      # v2: ACID remove of v0's data file
      snap0 = log.snapshot(0_i64, pool: pool)
      snap0.active_files.size.should eq(1)
      v0_file = snap0.active_files[0].path

      v2 = log.remove_file(v0_file)
      v2.should eq(2_i64)
      log.latest_version.should eq(2_i64)
      store.exists?("lakehouse/events/_delta_log/00000000000000000002.json").should be_true

      snap1 = log.snapshot(1_i64, pool: pool)
      snap1.active_files.size.should eq(2)
      snap2 = log.snapshot(pool: pool)
      snap2.version.should eq(2_i64)
      snap2.active_files.size.should eq(1)
      snap2.commit_info.try(&.operation).should eq("DELETE")

      # Incremental changes_since
      ver_from_neg1, files_all = log.changes_since(-1_i64)
      ver_from_neg1.should eq(2_i64)
      files_all.size.should eq(2)

      ver_from_0, files_after_0 = log.changes_since(0_i64)
      ver_from_0.should eq(2_i64)
      files_after_0.size.should eq(1)
      files_after_0[0].path.should eq(snap2.active_files[0].path)

      ver_from_2, files_after_2 = log.changes_since(2_i64)
      ver_from_2.should eq(2_i64)
      files_after_2.should be_empty

      # Time-travel reads via DeltaTable
      tbl_latest = Arrow::Delta::DeltaTable.new(log, pool: pool)
      tbl_v0 = tbl_latest.at_version(0_i64, pool: pool)
      tbl_v1 = tbl_latest.at_version(1_i64, pool: pool)

      # Version 0: rows 1, 2 (projected [id, category])
      res0 = tbl_v0.read_all(projection: [0, 1], pool: pool)
      begin
        res0.size.should eq(1)
        res0[0]["id"].as(Arrow::Int64Array).to_a.should eq([1_i64, 2_i64])
        res0[0]["category"].as(Arrow::Utf8ViewArray).to_a.should eq(["alpha", "beta"])
      ensure
        res0.each(&.release)
      end

      # Version 1: rows 1, 2, 3, 4 (all rows)
      res1 = tbl_v1.read_all(projection: [0, 2], pool: pool)
      begin
        ids1 = res1.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.sort!
        ids1.should eq([1_i64, 2_i64, 3_i64, 4_i64])
      ensure
        res1.each(&.release)
      end

      # Latest (Version 2): v0 file removed, only rows 3, 4 remain
      res2 = tbl_latest.read_all(projection: [0, 1], pool: pool)
      begin
        ids2 = res2.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }
        cats2 = res2.flat_map { |b| b["category"].as(Arrow::Utf8ViewArray).to_a }
        ids2.should eq([3_i64, 4_i64])
        cats2.should eq(["gamma", nil])
      ensure
        res2.each(&.release)
      end

      b0.release
      b1.release
    end
  end

  it "emits required Delta protocol metaData.configuration field and round-trips configuration entries" do
    schema = Arrow::Schema.new([
      Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
    ])
    meta_default = Arrow::Delta::MetadataAction.from_schema(schema)
    parsed_default = JSON.parse(meta_default.to_json_line)
    parsed_default["metaData"]["configuration"].as_h.should eq({} of String => JSON::Any)

    meta_custom = Arrow::Delta::MetadataAction.from_schema(
      schema,
      configuration: {"delta.appendOnly" => "true"},
    )
    round_tripped = Arrow::Delta::DeltaAction.parse_line(meta_custom.to_json_line).as(Arrow::Delta::MetadataAction)
    round_tripped.configuration.should eq({"delta.appendOnly" => "true"})
  end

  it "round-trips all DeltaSchemaCodec column types, time units, nullability, user metadata, and rejects invalid schemas" do
    schema = Arrow::Schema.new([
      Arrow::Field.new("b", Arrow::DataType.boolean, nullable: false),
      Arrow::Field.new("i8", Arrow::DataType.int8, nullable: true),
      Arrow::Field.new("i16", Arrow::DataType.int16, nullable: false),
      Arrow::Field.new("i32", Arrow::DataType.int32, nullable: true),
      Arrow::Field.new("i64", Arrow::DataType.int64, nullable: false, metadata: {"comment" => "primary key"}),
      Arrow::Field.new("u8", Arrow::DataType.uint8, nullable: true),
      Arrow::Field.new("u16", Arrow::DataType.uint16, nullable: true),
      Arrow::Field.new("u32", Arrow::DataType.uint32, nullable: true),
      Arrow::Field.new("u64", Arrow::DataType.uint64, nullable: true),
      Arrow::Field.new("f32", Arrow::DataType.float32, nullable: true),
      Arrow::Field.new("f64", Arrow::DataType.float64, nullable: false),
      Arrow::Field.new("s", Arrow::DataType.utf8_view, nullable: true),
      Arrow::Field.new("bin", Arrow::DataType.binary_view, nullable: true),
      Arrow::Field.new("d", Arrow::DataType.date32, nullable: false),
      Arrow::Field.new("ts_s", Arrow::DataType.timestamp(Arrow::TimeUnit::Second, "UTC"), nullable: true),
      Arrow::Field.new("ts_ms", Arrow::DataType.timestamp(Arrow::TimeUnit::Millisecond, "America/New_York"), nullable: true),
      Arrow::Field.new("ts_us", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC"), nullable: true),
      Arrow::Field.new("ts_ns", Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC"), nullable: true),
      Arrow::Field.new("ts_ntz", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, nil), nullable: true),
      Arrow::Field.new("dur", Arrow::DataType.duration(Arrow::TimeUnit::Millisecond), nullable: true),
    ])

    json_str = Arrow::Delta::DeltaSchemaCodec.to_delta_json(schema)
    restored = Arrow::Delta::DeltaSchemaCodec.from_delta_json(json_str)
    restored.size.should eq(schema.size)
    schema.fields.each_with_index do |orig, idx|
      got = restored[idx]
      got.name.should eq(orig.name)
      got.data_type.should eq(orig.data_type)
      got.nullable?.should eq(orig.nullable?)
    end
    restored[restored.index_of("i64")].metadata.should eq({"comment" => "primary key"})
    restored[restored.index_of("u8")].metadata.should be_nil

    # timestamp_ntz maps to timezone-less timestamp
    ntz_json = %({"type":"struct","fields":[{"name":"t","type":"timestamp_ntz","nullable":true,"metadata":{}}]})
    ntz_schema = Arrow::Delta::DeltaSchemaCodec.from_delta_json(ntz_json)
    ntz_schema[0].data_type.timezone.should be_nil

    # Error handling
    expect_raises(Arrow::SchemaError) do
      Arrow::Delta::DeltaSchemaCodec.from_delta_json(%({"type":"struct"}))
    end
    expect_raises(Arrow::SchemaError) do
      Arrow::Delta::DeltaSchemaCodec.from_delta_json("not-json")
    end
    expect_raises(Arrow::UnsupportedError) do
      Arrow::Delta::DeltaSchemaCodec.from_delta_json(%({"type":"struct","fields":[{"name":"x","type":"decimal(50,2)","nullable":true}]}))
    end
  end

  it "round-trips Protocol, Metadata, Add, Remove, and CommitInfo actions and ignores auxiliary actions" do
    fmt = Arrow::Delta::Format.new("parquet", {"compression" => "zstd"})
    fmt.should eq(Arrow::Delta::Format.new("parquet", {"compression" => "zstd"}))

    proto = Arrow::Delta::ProtocolAction.new(2, 5)
    p2 = Arrow::Delta::DeltaAction.parse_line(proto.to_json_line).as(Arrow::Delta::ProtocolAction)
    p2.min_reader_version.should eq(2)
    p2.min_writer_version.should eq(5)
    p2.should eq(proto)

    schema = Arrow::Schema.new([
      Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
    ])
    meta = Arrow::Delta::MetadataAction.from_schema(
      schema,
      id: "table-123",
      format: fmt,
      name: "orders",
      description: "Order events",
      partition_columns: ["dt"],
      configuration: {"delta.logRetentionDuration" => "interval 30 days"},
    )
    m2 = Arrow::Delta::DeltaAction.parse_line(meta.to_json_line).as(Arrow::Delta::MetadataAction)
    m2.id.should eq("table-123")
    m2.name.should eq("orders")
    m2.description.should eq("Order events")
    m2.format.should eq(fmt)
    m2.partition_columns.should eq(["dt"])
    m2.configuration.should eq({"delta.logRetentionDuration" => "interval 30 days"})
    m2.created_time.should_not be_nil

    stats_json = %({"numRecords":2,"minValues":{"k":1},"maxValues":{"k":10},"nullCount":{"k":0}})
    add = Arrow::Delta::AddAction.new(
      path: "dt=2026-01-01/part-000.parquet",
      size: 4096_i64,
      modification_time: 1_700_000_000_000_i64,
      data_change: false,
      partition_values: {"dt" => "2026-01-01"},
      stats: stats_json,
    )
    a2 = Arrow::Delta::DeltaAction.parse_line(add.to_json_line).as(Arrow::Delta::AddAction)
    a2.path.should eq("dt=2026-01-01/part-000.parquet")
    a2.size.should eq(4096_i64)
    a2.modification_time.should eq(1_700_000_000_000_i64)
    a2.data_change?.should be_false
    a2.partition_values.should eq({"dt" => "2026-01-01"})
    a2.stats.should eq(stats_json)

    rem = Arrow::Delta::RemoveAction.new("dt=2026-01-01/part-000.parquet", 1_700_000_005_000_i64, false)
    r2 = Arrow::Delta::DeltaAction.parse_line(rem.to_json_line).as(Arrow::Delta::RemoveAction)
    r2.path.should eq("dt=2026-01-01/part-000.parquet")
    r2.deletion_timestamp.should eq(1_700_000_005_000_i64)
    r2.data_change?.should be_false

    ci = Arrow::Delta::CommitInfo.new(
      operation: "WRITE",
      timestamp: 1_700_000_010_000_i64,
      operation_parameters: {"mode" => "Append"},
      read_version: 1_i64,
      isolation_level: "Serializable",
      is_blind_append: true,
      engine_info: "arrow-delta/0.1.0",
      operation_metrics: {"numFiles" => "1"},
    )
    c2 = Arrow::Delta::DeltaAction.parse_line(ci.to_json_line).as(Arrow::Delta::CommitInfo)
    c2.operation.should eq("WRITE")
    c2.timestamp.should eq(1_700_000_010_000_i64)
    c2.operation_parameters.should eq({"mode" => "Append"})
    c2.read_version.should eq(1_i64)
    c2.isolation_level.should eq("Serializable")
    c2.is_blind_append.should eq(true)
    c2.engine_info.should eq("arrow-delta/0.1.0")
    c2.operation_metrics.should eq({"numFiles" => "1"})

    # Blank lines and optional auxiliary actions (txn) return nil
    Arrow::Delta::DeltaAction.parse_line("   ").should be_nil
    Arrow::Delta::DeltaAction.parse_line(%({"txn":{"appId":"app1","version":1}})).should be_nil

    # Malformed or non-object lines raise Arrow::Delta::Error
    expect_raises(Arrow::Delta::Error) { Arrow::Delta::DeltaAction.parse_line("[1,2,3]") }
    expect_raises(Arrow::Delta::Error) { Arrow::Delta::DeltaAction.parse_line("{bad json") }
    expect_raises(Arrow::Delta::Error) { Arrow::Delta::DeltaAction.parse_line(%({"add":{"size":10}})) }
  end

  it "formats 20-digit commit paths, normalizes root/trailing slashes, and ignores checkpoint/auxiliary files in list_versions" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      root_log = Arrow::Delta::DeltaLog.new(store, "")
      root_log.log_dir.should eq("_delta_log")
      root_log.commit_path(0_i64).should eq("_delta_log/00000000000000000000.json")
      root_log.commit_path(42_i64).should eq("_delta_log/00000000000000000042.json")
      root_log.checkpoint_path(42_i64).should eq("_delta_log/00000000000000000042.checkpoint.parquet")
      root_log.data_file_path("/part-0.parquet").should eq("part-0.parquet")

      nested_log = Arrow::Delta::DeltaLog.new(store, "warehouse/metrics///")
      nested_log.table_path.should eq("warehouse/metrics")
      nested_log.log_dir.should eq("warehouse/metrics/_delta_log")
      nested_log.data_file_path("/part-1.parquet").should eq("warehouse/metrics/part-1.parquet")

      schema = Arrow::Schema.new([
        Arrow::Field.new("v", Arrow::DataType.int64, nullable: false),
      ])
      b = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        3.times { nested_log.append(schema, [b], pool: pool) }
        # Drop dummy checkpoint & stray files into _delta_log/ — list_versions must ignore them
        store.put("warehouse/metrics/_delta_log/_last_checkpoint", %({"version":2,"size":3}).to_slice)
        store.put("warehouse/metrics/_delta_log/00000000000000000002.checkpoint.parquet", Bytes[0_u8, 1_u8])
        store.put("warehouse/metrics/_delta_log/notes.json", "{}".to_slice)

        nested_log.list_versions.should eq([0_i64, 1_i64, 2_i64])
        nested_log.latest_version.should eq(2_i64)
        # Snapshot gracefully falls back to JSON replay when dummy checkpoint is unreadable
        snap = nested_log.snapshot(2_i64, pool: pool)
        snap.active_files.size.should eq(3)
      ensure
        b.release
      end
    end
  end

  it "handles empty/missing Delta commits with clear errors and infers schema from Parquet when metaData is absent" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      empty_log = Arrow::Delta::DeltaLog.new(store, "empty_tbl")

      expect_raises(Arrow::Delta::Error, /has no commits/) { empty_log.snapshot(pool: pool) }
      expect_raises(Arrow::Delta::Error, /empty Delta table/) { empty_log.remove_file("x.parquet") }

      # Commit v0 with only ProtocolAction (no metaData and no active files) -> Arrow::SchemaError
      store.put(
        empty_log.commit_path(0_i64),
        (Arrow::Delta::ProtocolAction.new(1, 2).to_json_line + "\n").to_slice,
      )
      expect_raises(Arrow::SchemaError, /no metadata or active files/) { empty_log.snapshot(0_i64, pool: pool) }
      expect_raises(Arrow::Delta::VersionNotFoundError, /does not exist/) { empty_log.snapshot(5_i64, pool: pool) }

      # Commit with AddAction only (no MetadataAction) -> infers schema from Parquet footer!
      infer_log = Arrow::Delta::DeltaLog.new(store, "infer_tbl")
      schema = Arrow::Schema.new([
        Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("label", Arrow::DataType.utf8_view, nullable: true),
      ])
      batch = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([10_i64, 20_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["x", "y"], pool: pool),
      ] of Arrow::ColumnArray)
      begin
        pq_io = IO::Memory.new
        Arrow::Parquet::Writer.write_batches([batch], schema, pq_io, pool)
        store.put(infer_log.data_file_path("part-0.parquet"), pq_io.to_slice)
        add = Arrow::Delta::AddAction.new("part-0.parquet", pq_io.to_slice.size.to_i64)
        store.put(infer_log.commit_path(0_i64), (add.to_json_line + "\n").to_slice)

        snap = infer_log.snapshot(0_i64, pool: pool)
        snap.metadata.should be_nil
        snap.schema.column_names.should eq(["k", "label"])
        snap.active_files.size.should eq(1)
      ensure
        batch.release
      end
    end
  end

  it "supports DeltaTable create, atomic overwrite, schema evolution, and #refresh while keeping pinned time-travel immutable" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema_v1 = Arrow::Schema.new([
        Arrow::Field.new("acct", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("bal", Arrow::DataType.float64, nullable: false),
      ])

      b0 = Arrow::RecordBatch.new(schema_v1, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Float64Array.from_values([100.0, 200.0], pool: pool),
      ] of Arrow::ColumnArray)
      b1 = Arrow::RecordBatch.new(schema_v1, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Float64Array.from_values([150.0, 250.0], pool: pool),
      ] of Arrow::ColumnArray)

      schema_v2 = Arrow::Schema.new([
        Arrow::Field.new("acct", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("bal", Arrow::DataType.float64, nullable: false),
        Arrow::Field.new("currency", Arrow::DataType.utf8_view, nullable: true),
      ])
      b2 = Arrow::RecordBatch.new(schema_v2, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Float64Array.from_values([500.0, 600.0], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["USD", "EUR"], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        live_tbl = Arrow::Delta::DeltaTable.create(
          store,
          "lake/balances",
          schema_v1,
          batches: [b0],
          pool: pool,
          name: "balances",
          configuration: {"delta.appendOnly" => "false"},
        )
        orig_id = live_tbl.snapshot.metadata.not_nil!.id
        pinned_tbl = live_tbl.at_version(0_i64, pool: pool)

        # Atomic single-commit overwrite (v1)
        v1 = live_tbl.overwrite([b1], pool: pool)
        v1.should eq(1_i64)
        live_tbl.snapshot.version.should eq(1_i64)
        pinned_tbl.refresh(pool: pool).version.should eq(0_i64)

        res_live = live_tbl.read_all(pool: pool)
        res_v0 = pinned_tbl.read_all(pool: pool)
        begin
          res_live.flat_map { |b| b["bal"].as(Arrow::Float64Array).to_a.compact }.sum.should eq(400.0)
          res_v0.flat_map { |b| b["bal"].as(Arrow::Float64Array).to_a.compact }.sum.should eq(300.0)
        ensure
          res_live.each(&.release)
          res_v0.each(&.release)
        end

        # Schema evolution overwrite (v2): preserves table ID & configuration
        v2 = live_tbl.overwrite([b2], schema: schema_v2, pool: pool)
        v2.should eq(2_i64)
        live_tbl.schema.column_names.should eq(["acct", "bal", "currency"])
        live_tbl.snapshot.metadata.not_nil!.id.should eq(orig_id)
        live_tbl.snapshot.metadata.not_nil!.configuration.should eq({"delta.appendOnly" => "false"})

        res_v2 = live_tbl.read_all(pool: pool)
        begin
          res_v2[0]["currency"].as(Arrow::Utf8ViewArray).to_a.should eq(["USD", "EUR"])
        ensure
          res_v2.each(&.release)
        end

        # Time-travel to v0 still returns 2-column schema
        pinned_tbl.schema.column_names.should eq(["acct", "bal"])
      ensure
        b0.release
        b1.release
        b2.release
      end
    end
  end

  it "supports Writer.append_stream and Writer.overwrite_stream with zero leaks" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      log = Arrow::Delta::DeltaLog.new(store, "lake/stream_writes")
      schema = Arrow::Schema.new([
        Arrow::Field.new("k", Arrow::DataType.int64, nullable: false),
      ])

      b0 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool)] of Arrow::ColumnArray)
      b1 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool)] of Arrow::ColumnArray)
      v0 = Arrow::Delta::Writer.append_stream(log, Arrow::ArrayBatchStream.new(schema, [b0, b1]), pool: pool)
      v0.should eq(0_i64)

      b2 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([99_i64], pool: pool)] of Arrow::ColumnArray)
      v1 = Arrow::Delta::Writer.overwrite_stream(log, Arrow::ArrayBatchStream.new(schema, [b2]), pool: pool)
      v1.should eq(1_i64)

      out = Arrow::Delta::Reader.read_all(log, pool: pool)
      begin
        out.flat_map { |b| b["k"].as(Arrow::Int64Array).to_a.compact }.should eq([99_i64])
      ensure
        out.each(&.release)
      end
    end
  end

  it "writes and reloads Parquet checkpoints and replays post-checkpoint commits even when pre-checkpoint logs are absent" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      log = Arrow::Delta::DeltaLog.new(store, "lake/checkpoints")
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("label", Arrow::DataType.utf8_view, nullable: false),
      ])

      b0 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["a", "b"], pool: pool),
      ] of Arrow::ColumnArray)
      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["c", "d"], pool: pool),
      ] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([5_i64, 6_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["e", "f"], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        log.append(schema, [b0], pool: pool) # v0
        v0_path = log.snapshot(0_i64, pool: pool).active_files[0].path
        log.append(schema, [b1], pool: pool) # v1
        log.remove_file(v0_path)             # v2 (only b1 active)

        lc = log.checkpoint(pool: pool)
        lc.version.should eq(2_i64)
        lc.size.should eq(4_i64) # protocol + metaData + 1 unexpired tombstone + 1 active add
        store.exists?(log.checkpoint_path(2_i64)).should be_true
        store.exists?(log.last_checkpoint_path).should be_true
        log.read_last_checkpoint.should eq(lc)

        # Append v3 after checkpoint
        log.append(schema, [b2], pool: pool) # v3

        # Delete pre-checkpoint JSON logs (v0, v1, v2) to prove snapshot reloads from checkpoint v2 + JSON v3!
        store.delete(log.commit_path(0_i64))
        store.delete(log.commit_path(1_i64))
        store.delete(log.commit_path(2_i64))

        snap2 = log.snapshot(2_i64, pool: pool)
        snap2.version.should eq(2_i64)
        snap2.active_files.size.should eq(1)

        snap3 = log.snapshot(3_i64, pool: pool)
        snap3.version.should eq(3_i64)
        snap3.active_files.size.should eq(2)
        snap3.protocol.should eq(Arrow::Delta::ProtocolAction.new(1, 2))
        snap3.metadata.should_not be_nil

        rows = Arrow::Delta::Reader.read_all(log, pool: pool)
        begin
          ids = rows.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.sort!
          ids.should eq([3_i64, 4_i64, 5_i64, 6_i64])
        ensure
          rows.each(&.release)
        end
      ensure
        b0.release
        b1.release
        b2.release
      end
    end
  end

  it "detects optimistic concurrency conflicts via put_if_absent and supports retryable OCC commits" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      log = Arrow::Delta::DeltaLog.new(store, "lake/occ")
      commit0 = log.commit_path(0_i64)
      payload_a = (Arrow::Delta::ProtocolAction.new(1, 2).to_json_line + "\n").to_slice
      payload_b = (Arrow::Delta::ProtocolAction.new(1, 3).to_json_line + "\n").to_slice

      store.put_if_absent(commit0, payload_a).should be_true
      store.put_if_absent(commit0, payload_b).should be_false
      expect_raises(ObjectStore::PreconditionFailedError) do
        store.put_opts(commit0, payload_b, ObjectStore::PutMode::Create)
      end

      # DeltaLog#commit raises CommitConflictError when version already exists
      expect_raises(Arrow::Delta::CommitConflictError) do
        log.commit(0_i64, [Arrow::Delta::ProtocolAction.new(1, 3)] of Arrow::Delta::DeltaAction)
      end

      # Winning commit payload remains intact
      actions = log.read_commit(0_i64)
      actions.size.should eq(1)
      actions[0].as(Arrow::Delta::ProtocolAction).min_writer_version.should eq(2)

      # DeltaLog#create raises CommitConflictError if v0 already exists
      schema = Arrow::Schema.new([Arrow::Field.new("x", Arrow::DataType.int64, nullable: false)])
      expect_raises(Arrow::Delta::CommitConflictError) do
        log.create(schema, pool: pool)
      end

      # Concurrent writers with max_retries all commit cleanly with zero lost updates
      conc_log = Arrow::Delta::DeltaLog.new(store, "lake/occ_concurrent")
      conc_log.create(schema, pool: pool)
      done = Channel(Int64).new(4)
      4.times do |i|
        spawn do
          b = Arrow::RecordBatch.new(schema, [
            Arrow::Int64Array.from_values([i.to_i64 + 1_i64], pool: pool),
          ] of Arrow::ColumnArray)
          begin
            ver = conc_log.append(schema, [b], pool: pool, max_retries: 10)
            done.send(ver)
          ensure
            b.release
          end
        end
      end
      committed = Array(Int64).new(4) { done.receive }.sort!
      committed.should eq([1_i64, 2_i64, 3_i64, 4_i64])
      out = Arrow::Delta::Reader.read_all(conc_log, pool: pool)
      begin
        out.flat_map { |b| b["x"].as(Arrow::Int64Array).to_a.compact }.sort!.should eq([1_i64, 2_i64, 3_i64, 4_i64])
      ensure
        out.each(&.release)
      end
    end
  end

  it "round-trips Zstd-compressed Parquet data files containing NULLs across primitive, boolean, string, date, and timestamp columns" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      log = Arrow::Delta::DeltaLog.new(store, "lake/zstd_nulls")
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: true),
        Arrow::Field.new("score", Arrow::DataType.float64, nullable: true),
        Arrow::Field.new("active", Arrow::DataType.boolean, nullable: true),
        Arrow::Field.new("note", Arrow::DataType.utf8_view, nullable: true),
        Arrow::Field.new("dt", Arrow::DataType.date32, nullable: true),
        Arrow::Field.new("ts", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC"), nullable: true),
      ])

      batch = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_nullable([1_i64, nil, 3_i64, 4_i64], pool: pool),
        Arrow::Float64Array.from_nullable([nil, 2.5, 3.5, nil], pool: pool),
        Arrow::BooleanArray.from_nullable([true, false, nil, true], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["short", nil, "a-longer-outline-string-for-zstd", ""], pool: pool),
        Arrow::Int32Array.from_nullable([20_000_i32, nil, 20_002_i32, 20_003_i32], pool: pool, data_type: Arrow::DataType.date32),
        Arrow::Int64Array.from_nullable([1_700_000_000_000_000_i64, 1_700_000_001_000_000_i64, nil, 1_700_000_003_000_000_i64], pool: pool, data_type: Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC")),
      ] of Arrow::ColumnArray)

      opts = Arrow::Parquet::WriterOptions.new(
        compression: Arrow::Parquet::Compression::Zstd,
        row_group_size: 2,
      )

      begin
        log.append(schema, [batch], pool: pool, options: opts)
        res = Arrow::Delta::Reader.read_all(log, pool: pool)
        begin
          res.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a }.should eq([1_i64, nil, 3_i64, 4_i64])
          res.flat_map { |b| b["score"].as(Arrow::Float64Array).to_a }.should eq([nil, 2.5, 3.5, nil])
          res.flat_map { |b| b["active"].as(Arrow::BooleanArray).to_a }.should eq([true, false, nil, true])
          res.flat_map { |b| b["note"].as(Arrow::Utf8ViewArray).to_a }.should eq(["short", nil, "a-longer-outline-string-for-zstd", ""])
          res.flat_map { |b| b["dt"].as(Arrow::Int32Array).to_a }.should eq([20_000_i32, nil, 20_002_i32, 20_003_i32])
          res.flat_map { |b| b["ts"].as(Arrow::Int64Array).to_a }.should eq([1_700_000_000_000_000_i64, 1_700_000_001_000_000_i64, nil, 1_700_000_003_000_000_i64])
        ensure
          res.each(&.release)
        end
      ensure
        batch.release
      end
    end
  end

  it "prunes Parquet row groups via FilePredicate, supports Bloom filters, reorders projections, and slices limits" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      log = Arrow::Delta::DeltaLog.new(store, "lake/pruned")
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("tag", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("metric", Arrow::DataType.float64, nullable: false),
      ])

      # Two distinct row groups: RG0 has id in [1, 2], tag in ["a", "e"]; RG1 has id in [100, 101], tag in ["f", "j"]
      b_rg0 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["a", "e"], pool: pool),
        Arrow::Float64Array.from_values([1.0, 2.0], pool: pool),
      ] of Arrow::ColumnArray)
      b_rg1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([100_i64, 101_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["f", "j"], pool: pool),
        Arrow::Float64Array.from_values([10.0, 20.0], pool: pool),
      ] of Arrow::ColumnArray)

      opts = Arrow::Parquet::WriterOptions.new(row_group_size: 2, bloom_filter_columns: ["tag"])
      begin
        log.append(schema, [b_rg0, b_rg1], pool: pool, options: opts)
        tbl = Arrow::Delta::DeltaTable.new(log, pool: pool)

        # Reordered projection [2, 0] (metric, id) + predicate id > 50 + limit 1
        metrics = Arrow::Delta::ReadMetrics.new
        pred = [Arrow::Delta::FilePredicate.gt("id", 50_i64)]
        batches = tbl.read_all(projection: [2, 0], predicates: pred, limit: 1_i64, pool: pool, metrics: metrics)
        begin
          metrics.row_groups_pruned.should eq(1)
          metrics.row_groups_read.should eq(1)
          batches.sum(&.row_count).should eq(1)
          batches[0].schema.column_names.should eq(["metric", "id"])
          batches[0]["metric"].as(Arrow::Float64Array)[0].should eq(10.0)
          batches[0]["id"].as(Arrow::Int64Array)[0].should eq(100_i64)
        ensure
          batches.each(&.release)
        end

        # Bloom filter pruning on tag == "c" (inside RG0 min/max ["a", "e"], so min/max cannot prune RG0, SBBF prunes it!)
        bloom_metrics = Arrow::Delta::ReadMetrics.new
        bloom_pred = [Arrow::Delta::FilePredicate.eq("tag", "c")]
        bloom_res = tbl.read_all(predicates: bloom_pred, pool: pool, metrics: bloom_metrics)
        begin
          bloom_res.should be_empty
          bloom_metrics.bloom_pruned.should eq(1)
          bloom_metrics.row_groups_pruned.should eq(2)
        ensure
          bloom_res.each(&.release)
        end
      ensure
        b_rg0.release
        b_rg1.release
      end
    end
  end

  it "prunes Delta files via partition_values and JSON stats before opening Parquet footers and handles parallel early close cleanly" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      log = Arrow::Delta::DeltaLog.new(store, "lake/stats_prune")
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("val", Arrow::DataType.int64, nullable: false),
      ])

      regions = ["us-east", "us-west", "eu-west", "ap-south"]
      log.create(schema, pool: pool, partition_columns: ["region"])

      4.times do |fidx|
        base = fidx.to_i64 * 100_i64
        ids = Array(Int64).new(10) { |i| base + i.to_i64 }
        regs = Array(String).new(10, regions[fidx])
        vals = Array(Int64).new(10) { |i| (base + i.to_i64) * 2_i64 }
        batch = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values(ids, pool: pool),
          Arrow::Utf8ViewArray.from_values(regs, pool: pool),
          Arrow::Int64Array.from_values(vals, pool: pool),
        ] of Arrow::ColumnArray)
        begin
          log.append(schema, [batch], pool: pool, partition_values: {"region" => regions[fidx]})
        ensure
          batch.release
        end
      end

      tbl = Arrow::Delta::DeltaTable.new(log, pool: pool)

      # 1. Prune 3 of 4 files via auto-computed Delta JSON stats (id >= 300 matches only file 3)
      m_stats = Arrow::Delta::ReadMetrics.new
      res_stats = tbl.read_all(
        predicates: [Arrow::Delta::FilePredicate.gte("id", 300_i64)],
        pool: pool,
        metrics: m_stats,
      )
      begin
        m_stats.files_total.should eq(4)
        m_stats.files_pruned.should eq(3)
        m_stats.files_read.should eq(1)
        got_ids = res_stats.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.sort!
        got_ids.should eq((300_i64..309_i64).to_a)
      ensure
        res_stats.each(&.release)
      end

      # 2. Prune 2 of 4 files via partition_values IN list
      m_part = Arrow::Delta::ReadMetrics.new
      res_part = tbl.read_all(
        predicates: [Arrow::Delta::FilePredicate.in_list("region", ["us-east", "eu-west"] of Arrow::Delta::PredicateValue)],
        pool: pool,
        metrics: m_part,
      )
      begin
        m_part.files_pruned.should eq(2)
        m_part.files_read.should eq(2)
        res_part.sum(&.row_count).should eq(20)
      ensure
        res_part.each(&.release)
      end

      # 3. Compound AND / OR predicate pruning
      m_or = Arrow::Delta::ReadMetrics.new
      or_pred = Arrow::Delta::FilePredicate.or(
        Arrow::Delta::FilePredicate.eq("region", "us-west"),
        Arrow::Delta::FilePredicate.gte("id", 305_i64),
      )
      res_or = tbl.read_all(predicates: [or_pred], pool: pool, metrics: m_or)
      begin
        m_or.files_pruned.should eq(2)
        m_or.files_read.should eq(2)
      ensure
        res_or.each(&.release)
      end

      # 4. Full multi-file parallel scan returns all 40 rows
      all_batches = tbl.read_all(pool: pool, parallel: true)
      begin
        all_batches.sum(&.row_count).should eq(40)
      ensure
        all_batches.each(&.release)
      end

      # 5. Early close after reading 1 batch from multi-file parallel scan leaks zero pool bytes
      early_stream = tbl.scan(pool: pool, parallel: true)
      begin
        b = early_stream.next_batch
        b.try(&.release)
      ensure
        early_stream.close
      end
    end
  end

  it "slices multi-file scans cleanly under limit pushdown with zero MemoryPool leaks" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      log = Arrow::Delta::DeltaLog.new(store, "lake/multifile_limit")
      schema = Arrow::Schema.new([
        Arrow::Field.new("n", Arrow::DataType.int64, nullable: false),
      ])

      batches_in = [
        Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool)] of Arrow::ColumnArray),
        Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([4_i64, 5_i64, 6_i64], pool: pool)] of Arrow::ColumnArray),
        Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([7_i64, 8_i64, 9_i64], pool: pool)] of Arrow::ColumnArray),
      ]
      begin
        batches_in.each { |b| log.append(schema, [b], pool: pool) }

        tbl = Arrow::Delta::DeltaTable.new(log, pool: pool)
        got = tbl.read_all(limit: 5_i64, pool: pool)
        begin
          got.sum(&.row_count).should eq(5)
        ensure
          got.each(&.release)
        end
      ensure
        batches_in.each(&.release)
      end
    end
  end

  it "reads and writes Delta tables on LocalObjectStore with time-travel and zero leaks" do
    with_checked_pool do |pool|
      tmp_dir = File.join(Dir.tempdir, "arrow_delta_spec_#{UUID.random}")
      Dir.mkdir_p(tmp_dir)

      begin
        local_store = ObjectStore::LocalObjectStore.new(tmp_dir)
        log = Arrow::Delta::DeltaLog.new(local_store, "warehouse/sales")
        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
        ])

        b0 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
          Arrow::Float64Array.from_values([50.0, 75.0], pool: pool),
        ] of Arrow::ColumnArray)
        b1 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([3_i64], pool: pool),
          Arrow::Float64Array.from_values([125.0], pool: pool),
        ] of Arrow::ColumnArray)

        begin
          log.append(schema, [b0], pool: pool)
          log.append(schema, [b1], pool: pool)

          tbl_v0 = Arrow::Delta::DeltaTable.open(local_store, "warehouse/sales", version: 0_i64, pool: pool)
          tbl_latest = Arrow::Delta::DeltaTable.open(local_store, "warehouse/sales", pool: pool)

          r0 = tbl_v0.read_all(pool: pool)
          rl = tbl_latest.read_all(pool: pool)
          begin
            r0.sum(&.row_count).should eq(2)
            r0.flat_map { |b| b["amount"].as(Arrow::Float64Array).to_a.compact }.sum.should eq(125.0)
            rl.sum(&.row_count).should eq(3)
            rl.flat_map { |b| b["amount"].as(Arrow::Float64Array).to_a.compact }.sum.should eq(250.0)
          ensure
            r0.each(&.release)
            rl.each(&.release)
          end
        ensure
          b0.release
          b1.release
        end
      ensure
        FileUtils.rm_rf(tmp_dir)
      end
    end
  end

  it "streams newly committed Delta versions incrementally via IncrementalDeltaBatchStream (unbounded live tail, bounded mode, max_polls) with zero leaks" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      log = Arrow::Delta::DeltaLog.new(store, "lakehouse/live_ticks")

      schema = Arrow::Schema.new([
        Arrow::Field.new("seq", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("symbol", Arrow::DataType.utf8_view, nullable: false),
      ])

      b0 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["AAPL", "GOOG"], pool: pool),
      ] of Arrow::ColumnArray)
      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["MSFT", "NVDA"], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        log.append(schema, [b0], pool: pool) # v0

        # 1. Unbounded live streaming with limit 4 while writer commits v1 asynchronously
        stream = Arrow::Delta::Reader.read_incremental(
          log,
          starting_version: 0_i64,
          poll_interval: 10.milliseconds,
          bounded: false,
          limit: 4_i64,
          pool: pool,
        )

        writer_done = Channel(Nil).new(1)
        spawn do
          sleep 25.milliseconds
          log.append(schema, [b1], pool: pool) # v1
          writer_done.send(nil)
        end

        batches = stream.collect_batches
        writer_done.receive
        begin
          seqs = batches.flat_map { |b| b["seq"].as(Arrow::Int64Array).to_a.compact }
          syms = batches.flat_map { |b| b["symbol"].as(Arrow::Utf8ViewArray).to_a.compact }
          seqs.should eq([1_i64, 2_i64, 3_i64, 4_i64])
          syms.should eq(["AAPL", "GOOG", "MSFT", "NVDA"])
        ensure
          batches.each(&.release)
        end

        # 2. Bounded mode skipping v0 and advancing over remove-only commit
        v0_path = log.snapshot(0_i64, pool: pool).active_files[0].path
        log.remove_file(v0_path) # v2 (remove-only)

        bounded_stream = Arrow::Delta::Reader.read_incremental(
          log,
          starting_version: 1_i64,
          bounded: true,
          projection: [0],
          limit: 1_i64,
          pool: pool,
        )
        got = bounded_stream.collect_batches
        begin
          got.flat_map { |b| b["seq"].as(Arrow::Int64Array).to_a.compact }.should eq([3_i64])
        ensure
          got.each(&.release)
        end

        # 3. Unbounded mode with max_polls terminates cleanly when no new versions arrive
        polled = Arrow::Delta::Reader.read_incremental(
          log,
          starting_version: 5_i64,
          poll_interval: 5.milliseconds,
          bounded: false,
          max_polls: 2,
          pool: pool,
        ).collect_batches
        polled.should be_empty
      ensure
        b0.release
        b1.release
      end
    end
  end

  it "vacuums tombstoned and orphaned Parquet files respecting retention and dry_run without touching active files or _delta_log" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      log = Arrow::Delta::DeltaLog.new(store, "lake/vacuum_test")
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      ])

      b0 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64], pool: pool)] of Arrow::ColumnArray)
      b1 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([2_i64], pool: pool)] of Arrow::ColumnArray)

      begin
        log.append(schema, [b0], pool: pool) # v0
        v0_rel = log.snapshot(0_i64, pool: pool).active_files[0].path

        log.overwrite(schema, [b1], pool: pool) # v1 (tombstones v0_rel, adds v1_rel)
        v1_rel = log.snapshot(1_i64, pool: pool).active_files[0].path

        # Add an unreferenced orphaned parquet file
        orphan_rel = "orphan-uncommitted.parquet"
        store.put(log.data_file_path(orphan_rel), Bytes[1_u8, 2_u8, 3_u8])

        # With default 7-day retention at current time, nothing is old enough to delete
        kept = log.vacuum(retention: 168.hours, dry_run: false, pool: pool)
        kept.should be_empty
        store.exists?(log.data_file_path(v0_rel)).should be_true
        store.exists?(log.data_file_path(orphan_rel)).should be_true

        # Dry run with 0s retention reports both v0_rel and orphan_rel without deleting them
        dry = log.vacuum(retention: 0.seconds, dry_run: true, pool: pool)
        dry.should eq([orphan_rel, v0_rel].sort!)
        store.exists?(log.data_file_path(v0_rel)).should be_true
        store.exists?(log.data_file_path(orphan_rel)).should be_true

        # Real vacuum with 0s retention deletes both unreferenced files while preserving active file & _delta_log
        deleted = log.vacuum(retention: 0.seconds, dry_run: false, pool: pool)
        deleted.should eq([orphan_rel, v0_rel].sort!)
        store.exists?(log.data_file_path(v0_rel)).should be_false
        store.exists?(log.data_file_path(orphan_rel)).should be_false
        store.exists?(log.data_file_path(v1_rel)).should be_true
        store.exists?(log.commit_path(0_i64)).should be_true
        store.exists?(log.commit_path(1_i64)).should be_true

        # Active table still reads cleanly
        out = Arrow::Delta::Reader.read_all(log, pool: pool)
        begin
          out.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.should eq([2_i64])
        ensure
          out.each(&.release)
        end
      ensure
        b0.release
        b1.release
      end
    end
  end

  it "exercises full DeltaTable lifecycle (create, append, append_stream, delete, checkpoint, vacuum, stream_changes) with zero leaks" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("dt", Arrow::DataType.date32, nullable: false),
      ])

      table = Arrow::Delta::DeltaTable.create(store, "lake/lifecycle", schema, pool: pool, partition_columns: ["dt"])
      table.latest_version.should eq(0_i64)
      table.active_files.should be_empty

      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Int32Array.from_values([20_000_i32, 20_000_i32], pool: pool, data_type: Arrow::DataType.date32),
      ] of Arrow::ColumnArray)
      b2 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
        Arrow::Int32Array.from_values([20_001_i32, 20_001_i32], pool: pool, data_type: Arrow::DataType.date32),
      ] of Arrow::ColumnArray)

      begin
        table.append([b1], pool: pool, partition_values: {"dt" => "2024-10-04"}).should eq(1_i64)
        f1 = table.active_files[0].path
        table.append_stream(Arrow::ArrayBatchStream.new(schema, [b2.retain]), pool: pool, partition_values: {"dt" => "2024-10-05"}).should eq(2_i64)
        table.active_files.size.should eq(2)

        # Partition pruning on date32 ISO string
        m = Arrow::Delta::ReadMetrics.new
        rows = table.read_all(
          predicates: [Arrow::Delta::FilePredicate.eq("dt", "2024-10-05")],
          pool: pool,
          metrics: m,
        )
        begin
          m.files_pruned.should eq(1)
          rows.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.should eq([3_i64, 4_i64])
        ensure
          rows.each(&.release)
        end

        # Delete first file, checkpoint, and vacuum
        table.delete(f1, pool: pool).should eq(3_i64)
        table.active_files.size.should eq(1)
        lc = table.checkpoint(pool: pool)
        lc.version.should eq(3_i64)
        removed = table.vacuum(retention: 0.seconds, pool: pool)
        removed.should eq([f1])

        # Stream changes via Arrow::BatchStream#with_batches scoped cursor
        seen = [] of Int64
        table.stream_changes(starting_version: 2_i64, bounded: true, pool: pool).with_batches do |cursor|
          cursor.each do |lease|
            lease["id"].as(Arrow::Int64Array).to_a.compact.each { |v| seen << v }
          end
        end
        seen.should eq([3_i64, 4_i64])
      ensure
        b1.release
        b2.release
      end
    end
  end

  it "implements Arrow::Dataset::WritableTable and Arrow::Dataset::ScanPlan uniformly with zero MemoryPool leaks" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("note", Arrow::DataType.utf8_view, nullable: true),
      ])

      delta_tbl = Arrow::Delta::DeltaTable.create(
        store,
        "lake/dataset_iface",
        schema,
        pool: pool,
        partition_columns: ["region"],
      )

      # Verify type conformance and shared aliases
      delta_tbl.is_a?(Arrow::Dataset::Table).should be_true
      delta_tbl.is_a?(Arrow::Dataset::WritableTable).should be_true
      delta_tbl.cache.meta_cache.is_a?(Arrow::Dataset::ParquetMetaCache).should be_true
      Arrow::Delta::ReadMetrics.new.is_a?(Arrow::Stats::ReadMetrics).should be_true

      b0 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["us", "us", "us"], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["a", "b", "c"], pool: pool),
      ] of Arrow::ColumnArray)
      b1 = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([10_i64, 11_i64, 12_i64], pool: pool),
        Arrow::Utf8ViewArray.from_values(["eu", "eu", "eu"], pool: pool),
        Arrow::Utf8ViewArray.from_nullable([nil, nil, nil], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        # Append through generic Arrow::Dataset::WritableTable interface
        writable : Arrow::Dataset::WritableTable = delta_tbl
        v1 = writable.append([b0], pool)
        v1.should eq(1_i64)
        v2 = delta_tbl.append([b1], pool: pool, partition_values: {"region" => "eu"})
        v2.should eq(2_i64)

        # Exercise generic Arrow::Dataset::Table & Arrow::Dataset::ScanPlan interface
        table : Arrow::Dataset::Table = delta_tbl
        table.schema.column_names.should eq(["id", "region", "note"])

        pred = Arrow::Predicate.and(
          Arrow::Predicate.gte("id", 10_i64),
          Arrow::Predicate.is_null("note"),
        )
        plan : Arrow::Dataset::ScanPlan = table.plan_scan(
          projection: [0, 1],
          predicates: [pred],
          limit: 2_i64,
        )
        plan.schema.column_names.should eq(["id", "region"])
        plan.full_schema.column_names.should eq(["id", "region", "note"])
        plan.file_count.should eq(1)
        plan.pruned_files.should eq(1)
        plan.describe.should contain("DeltaScan(v2)")
        plan.describe.should contain("pruned_files=1")

        # Concrete Delta ScanPlan metadata
        delta_plan = plan.as(Arrow::Delta::ScanPlan)
        delta_plan.snapshot_version.should eq(2_i64)
        delta_plan.active_files.size.should eq(1)

        # Open stream through Arrow::Dataset::ScanPlan#open_stream
        stream = plan.open_stream(pool: pool, parallel: true)
        got_stream = stream.collect_batches
        begin
          got_stream.sum(&.row_count).should eq(2)
          got_stream.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.should eq([10_i64, 11_i64])
          got_stream.flat_map { |b| b["region"].as(Arrow::Utf8ViewArray).to_a.compact }.should eq(["eu", "eu"])
        ensure
          got_stream.each(&.release)
        end

        # Execute plan via Arrow::Dataset::ScanPlan#read_batches
        got_plan = plan.read_batches(pool: pool, parallel: false)
        begin
          got_plan.sum(&.row_count).should eq(2)
        ensure
          got_plan.each(&.release)
        end

        # Execute via Arrow::Dataset::Table#read_batches with IS NOT NULL pruning
        not_null_batches = table.read_batches(
          projection: [0],
          predicates: [Arrow::Predicate.is_not_null("note")],
          pool: pool,
        )
        begin
          not_null_batches.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.should eq([1_i64, 2_i64, 3_i64])
        ensure
          not_null_batches.each(&.release)
        end

        # Time-travel plan_scan(version: 1) sees only v1
        m_v1 = Arrow::Delta::ReadMetrics.new
        v1_plan = delta_tbl.plan_scan(version: 1_i64, pool: pool, metrics: m_v1)
        v1_plan.snapshot_version.should eq(1_i64)
        v1_plan.file_count.should eq(1)
        v1_plan.metrics.should eq(m_v1)
        v1_batches = v1_plan.read_batches(pool: pool)
        begin
          v1_batches.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.should eq([1_i64, 2_i64, 3_i64])
          m_v1.files_read.should eq(1_i64)
          m_v1.rows_read.should eq(3_i64)
        ensure
          v1_batches.each(&.release)
        end

        # Cancellation token halts scan cleanly with zero leaks
        cancel = Arrow::CancellationToken.new
        cancel.cancel
        expect_raises(Arrow::CancelledError) { table.read_batches(pool: pool, cancellation: cancel) }

        # Verify uncached raw-stats byte scanner fast path still prunes accurately
        raw_add = delta_tbl.active_files[0]
        raw_stats = raw_add.stats.not_nil!
        Arrow::Delta::DeltaFilePruner.can_prune_raw_stats?(
          raw_add,
          raw_stats,
          schema,
          [Arrow::Predicate.gt("id", 5_i64)],
        ).should be_true
        Arrow::Delta::DeltaFilePruner.can_prune_raw_stats?(
          raw_add,
          raw_stats,
          schema,
          [Arrow::Predicate.is_null("note")],
        ).should be_true
        Arrow::Delta::DeltaFilePruner.can_prune_raw_stats?(
          raw_add,
          raw_stats,
          schema,
          [Arrow::Predicate.eq("id", 2_i64)],
        ).should be_false

        # Named column projection via Arrow::Dataset::Table#plan_scan / #read_batches
        col_plan = table.plan_scan(columns: ["region", "id"])
        col_plan.schema.column_names.should eq(["region", "id"])
        col_batches = table.read_batches(columns: ["region", "id"], limit: 1_i64, pool: pool)
        begin
          col_batches.size.should eq(1)
          col_batches[0].schema.column_names.should eq(["region", "id"])
        ensure
          col_batches.each(&.release)
        end

        expect_raises(ArgumentError, /both projection and columns/) do
          table.plan_scan(projection: [0], columns: ["id"])
        end
      ensure
        b0.release
        b1.release
      end
    end
  end

  it "preserves nil partition values through JSON fast/fallback paths, Hive paths, pruning, and scans" do
    with_checked_pool do |pool|
      # 1. FastJson fast path preserves JSON null as nil (never "null")
      raw_fast = %({"add":{"path":"region=__HIVE_DEFAULT_PARTITION__/p0.parquet","partitionValues":{"region":null,"tier":"gold"},"size":128,"modificationTime":1700000000000,"dataChange":true}})
      parsed_fast = Arrow::Delta::DeltaAction.parse_line(raw_fast).as(Arrow::Delta::AddAction)
      parsed_fast.partition_values.has_key?("region").should be_true
      parsed_fast.partition_values["region"].should be_nil
      parsed_fast.partition_values["tier"].should eq("gold")

      # Round-trip to_json_line emits JSON null (not "null")
      json_obj = JSON.parse(parsed_fast.to_json_line)
      json_obj["add"]["partitionValues"]["region"].raw.should be_nil
      json_obj["add"]["partitionValues"]["tier"].as_s.should eq("gold")

      # 2. JSON::PullParser fallback path (triggered by escaped key) also preserves JSON null as nil
      raw_pull = %({"add":{"pa\\u0074h":"region=__HIVE_DEFAULT_PARTITION__/p1.parquet","partitionValues":{"region":null},"size":64,"modificationTime":1700000000000,"dataChange":true}})
      parsed_pull = Arrow::Delta::DeltaAction.parse_line(raw_pull).as(Arrow::Delta::AddAction)
      parsed_pull.partition_values.has_key?("region").should be_true
      parsed_pull.partition_values["region"].should be_nil

      # 3. End-to-end DeltaTable with nil and non-nil partitions
      store = ObjectStore::MemoryObjectStore.new
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
        Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: true),
      ])
      data_schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      ])

      tbl = Arrow::Delta::DeltaTable.create(store, "lake/null_parts", schema, pool: pool, partition_columns: ["region"])

      b_null = Arrow::RecordBatch.new(data_schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
      ] of Arrow::ColumnArray)
      b_us = Arrow::RecordBatch.new(data_schema, [
        Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
      ] of Arrow::ColumnArray)

      begin
        tbl.append([b_null], pool: pool, schema: data_schema, partition_values: {"region" => nil})
        tbl.append([b_us], pool: pool, schema: data_schema, partition_values: {"region" => "us"})

        null_add = tbl.active_files.find! { |f| f.partition_values["region"].nil? }
        us_add = tbl.active_files.find! { |f| f.partition_values["region"] == "us" }
        null_add.path.should start_with("region=__HIVE_DEFAULT_PARTITION__/")
        us_add.path.should start_with("region=us/")

        # Cached / DeltaFilePruner.can_prune? semantics on nil partition value
        Arrow::Delta::DeltaFilePruner.can_prune?(null_add, schema, [Arrow::Predicate.is_null("region")], nil).should be_false
        Arrow::Delta::DeltaFilePruner.can_prune?(null_add, schema, [Arrow::Predicate.is_not_null("region")], nil).should be_true
        Arrow::Delta::DeltaFilePruner.can_prune?(null_add, schema, [Arrow::Predicate.eq("region", "null")], nil).should be_true
        Arrow::Delta::DeltaFilePruner.can_prune?(null_add, schema, [Arrow::Predicate.eq("region", "us")], nil).should be_true
        Arrow::Delta::DeltaFilePruner.can_prune?(null_add, schema, [Arrow::Predicate.neq("region", "us")], nil).should be_true
        Arrow::Delta::DeltaFilePruner.can_prune?(us_add, schema, [Arrow::Predicate.is_null("region")], nil).should be_true

        # Uncached raw-stats fast path handles nil partition values identically
        raw_st = null_add.stats.not_nil!
        Arrow::Delta::DeltaFilePruner.can_prune_raw_stats?(null_add, raw_st, schema, [Arrow::Predicate.eq("region", "null")]).should be_true
        Arrow::Delta::DeltaFilePruner.can_prune_raw_stats?(null_add, raw_st, schema, [Arrow::Predicate.is_null("region")]).should be_false
        Arrow::Delta::DeltaFilePruner.can_prune_raw_stats?(null_add, raw_st, schema, [Arrow::Predicate.is_not_null("region")]).should be_true

        # Table scan with IS NULL reads only the nil-partitioned file and synthesizes nil values
        m_null = Arrow::Delta::ReadMetrics.new
        null_rows = tbl.read_batches(predicates: [Arrow::Predicate.is_null("region")], pool: pool, metrics: m_null)
        begin
          m_null.files_pruned.should eq(1)
          null_rows.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.should eq([1_i64, 2_i64])
          null_rows.flat_map { |b| b["region"].as(Arrow::Utf8ViewArray).to_a }.should eq([nil, nil])
        ensure
          null_rows.each(&.release)
        end

        # Table scan with region = "null" prunes BOTH files (nil != "null")
        m_str_null = Arrow::Delta::ReadMetrics.new
        str_null_rows = tbl.read_batches(predicates: [Arrow::Predicate.eq("region", "null")], pool: pool, metrics: m_str_null)
        begin
          m_str_null.files_pruned.should eq(2)
          str_null_rows.should be_empty
        ensure
          str_null_rows.each(&.release)
        end
      ensure
        b_null.release
        b_us.release
      end
    end
  end

  it "implements Arrow::Dataset::VersionedTable, shared error markers, and guards pinned handles against writes" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      log = Arrow::Delta::DeltaLog.new(store, "lake/versioned_guard")
      schema = Arrow::Schema.new([
        Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      ])

      b0 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([1_i64], pool: pool)] of Arrow::ColumnArray)
      b1 = Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values([2_i64], pool: pool)] of Arrow::ColumnArray)

      begin
        # Write commits with distinct deterministic CommitInfo timestamps for as_of testing
        ts0 = 1_700_000_000_000_i64
        ts1 = 1_700_000_010_000_i64
        p0 = "part-0.parquet"
        p1 = "part-1.parquet"
        sz0 = Arrow::Dataset::ParquetIO.write_batches(store, log.data_file_path(p0), schema, [b0], pool: pool)
        sz1 = Arrow::Dataset::ParquetIO.write_batches(store, log.data_file_path(p1), schema, [b1], pool: pool)

        log.commit(0_i64, [
          Arrow::Delta::ProtocolAction.new(1, 2),
          Arrow::Delta::MetadataAction.from_schema(schema),
          Arrow::Delta::AddAction.new(p0, sz0, modification_time: ts0),
          Arrow::Delta::CommitInfo.new(operation: "CREATE TABLE", timestamp: ts0),
        ] of Arrow::Delta::DeltaAction)
        log.commit(1_i64, [
          Arrow::Delta::AddAction.new(p1, sz1, modification_time: ts1),
          Arrow::Delta::CommitInfo.new(operation: "WRITE", timestamp: ts1, read_version: 0_i64),
        ] of Arrow::Delta::DeltaAction)

        # Shared error markers
        conflict_err = Arrow::Delta::CommitConflictError.new(1_i64)
        conflict_err.is_a?(Arrow::Dataset::ConflictError).should be_true
        conflict_err.is_a?(Arrow::Dataset::AlreadyExistsError).should be_true

        not_found_err = Arrow::Delta::VersionNotFoundError.new(99_i64)
        not_found_err.is_a?(Arrow::Dataset::NotFoundError).should be_true

        # VersionedTable conformance
        live_tbl = Arrow::Delta::DeltaTable.new(log, pool: pool)
        live_tbl.is_a?(Arrow::Dataset::VersionedTable).should be_true
        vt : Arrow::Dataset::VersionedTable = live_tbl
        vt.current_snapshot_id.should eq(1_i64)
        vt.pinned_snapshot_id.should be_nil
        vt.pinned?.should be_false

        history = vt.snapshot_history
        history.size.should eq(2)
        history[0].id.should eq(0_i64)
        history[0].timestamp_ms.should eq(ts0)
        history[0].parent_id.should be_nil
        history[0].operation.should eq("CREATE TABLE")
        history[1].id.should eq(1_i64)
        history[1].timestamp_ms.should eq(ts1)
        history[1].parent_id.should eq(0_i64)
        history[1].operation.should eq("WRITE")

        # Time-travel via at_snapshot and as_of
        snap0_tbl = live_tbl.at_snapshot(0_i64, pool: pool)
        snap0_tbl.pinned?.should be_true
        snap0_tbl.pinned_snapshot_id.should eq(0_i64)
        snap0_tbl.current_snapshot_id.should eq(0_i64)

        as_of_mid = live_tbl.as_of(ts0 + 5_000_i64, pool: pool)
        as_of_mid.pinned?.should be_true
        as_of_mid.pinned_snapshot_id.should eq(0_i64)

        as_of_latest = live_tbl.as_of(ts1 + 1_000_i64, pool: pool)
        as_of_latest.pinned_snapshot_id.should eq(1_i64)

        expect_raises(Arrow::Delta::VersionNotFoundError) do
          live_tbl.as_of(ts0 - 1_i64, pool: pool)
        end

        # Pinned-handle write guards prevent all mutating operations
        expect_raises(Arrow::Delta::Error, /pinned/) { snap0_tbl.append([b1], pool: pool) }
        expect_raises(Arrow::Delta::Error, /pinned/) do
          stream = Arrow::ArrayBatchStream.new(schema, [b1.retain])
          begin
            snap0_tbl.append_stream(stream, pool: pool)
          ensure
            stream.close
          end
        end
        expect_raises(Arrow::Delta::Error, /pinned/) { snap0_tbl.overwrite([b1], pool: pool) }
        expect_raises(Arrow::Delta::Error, /pinned/) { snap0_tbl.delete(p0, pool: pool) }
        expect_raises(Arrow::Delta::Error, /pinned/) { snap0_tbl.remove(p0, pool: pool) }
        expect_raises(Arrow::Delta::Error, /pinned/) { snap0_tbl.vacuum(retention: 0.seconds, pool: pool) }

        # Reads and refresh on pinned handle continue working cleanly
        snap0_tbl.refresh(pool: pool).version.should eq(0_i64)
        r0 = snap0_tbl.read_batches(pool: pool)
        begin
          r0.flat_map { |b| b["id"].as(Arrow::Int64Array).to_a.compact }.should eq([1_i64])
        ensure
          r0.each(&.release)
        end
      ensure
        b0.release
        b1.release
      end
    end
  end
end
