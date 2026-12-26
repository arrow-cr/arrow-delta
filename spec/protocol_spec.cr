require "./spec_helper"

# Rows 0, 3, and 199999, serialized by pyroaring and accepted by delta-kernel.
private DV_INLINE = %q|^Bg9^0rr910000000000iXQKl0SSi2000310@@r37YTKo8#]%s00093kmEO)|

private LONG_SCHEMA = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64)])

private def long_batch(schema : Arrow::Schema, values : Enumerable(Int64), pool : Arrow::MemoryPool) : Arrow::RecordBatch
  Arrow::RecordBatch.new(schema, [Arrow::Int64Array.from_values(values, pool: pool)] of Arrow::ColumnArray)
end

private def write_parquet(store, path : String, schema : Arrow::Schema, columns : Array(Arrow::ColumnArray), pool) : Int64
  batch = Arrow::RecordBatch.new(schema, columns)
  Arrow::Dataset::ParquetIO.write_batches(store, path, schema, [batch], pool: pool)
ensure
  batch.try(&.release)
end

private def field_json(name : String, type : String, metadata = {} of String => String | Int32)
  {name: name, type: type, nullable: true, metadata: metadata}
end

private def write_log(store, table : String, version : Int, actions) : Nil
  store.put("#{table}/_delta_log/#{version.to_s.rjust(20, '0')}.json", actions.map(&.to_json).join('\n').to_slice)
end

private def metadata_json(fields, partition_columns = [] of String, configuration = {} of String => String)
  {metaData: {
    id: "t", format: {provider: "parquet", options: {} of String => String},
    schemaString: {type: "struct", fields: fields}.to_json, partitionColumns: partition_columns, configuration: configuration, createdTime: 0,
  }}
end

private def int64s(log : Arrow::Delta::DeltaLog, column : String, pool, version : Int64? = nil, predicates = [] of Arrow::Predicate) : Array(Int64?)
  batches = Arrow::Delta::Reader.read_all(log, version: version, predicates: predicates, pool: pool)
  batches.flat_map do |batch|
    values = batch[column].as(Arrow::Int64Array)
    (0...batch.row_count).map do |i|
      row = batch.selection.try(&.[i].to_i32) || i
      values.null?(row) ? nil : values.values_ptr[row]
    end
  end
ensure
  batches.try(&.each(&.release))
end

describe "Delta protocol conformance" do
  it "refuses reader and writer features it does not implement" do
    with_checked_pool do |pool|
      {
        {minReaderVersion: 3, minWriterVersion: 7, readerFeatures: ["futureThing"], writerFeatures: ["futureThing"]},
        {minReaderVersion: 4, minWriterVersion: 7},
      }.each do |protocol|
        store = ObjectStore::InMemoryObjectStore.new
        write_log(store, "t", 0, [{protocol: protocol}])
        write_log(store, "t", 1, [metadata_json([field_json("id", "long")])])
        expect_raises(Arrow::UnsupportedError) { Arrow::Delta::DeltaTable.open(store, "t") }
      end

      store = ObjectStore::InMemoryObjectStore.new
      write_log(store, "t", 0, [{protocol: {minReaderVersion: 1, minWriterVersion: 7, writerFeatures: ["futureWriter"]}}])
      write_log(store, "t", 1, [metadata_json([field_json("id", "long")])])
      table = Arrow::Delta::DeltaTable.open(store, "t", pool: pool)
      batch = long_batch(LONG_SCHEMA, [1_i64], pool)
      begin
        expect_raises(Arrow::UnsupportedError, /futureWriter/) { table.append([batch], pool: pool) }
      ensure
        batch.release
      end
    end
  end

  it "enforces append-only tables and CHECK constraints" do
    with_checked_pool do |pool|
      store = ObjectStore::InMemoryObjectStore.new
      batch = long_batch(LONG_SCHEMA, [1_i64], pool)
      begin
        only = Arrow::Delta::DeltaTable.create(store, "a", LONG_SCHEMA, [batch], configuration: {"delta.appendOnly" => "true"}, pool: pool)
        only.append([batch], pool: pool).should eq(1_i64)
        expect_raises(Arrow::Delta::Error, /append-only/) { only.delete(only.active_files.first.path) }
        expect_raises(Arrow::Delta::Error, /append-only/) { only.overwrite([batch], pool: pool) }

        checked = Arrow::Delta::DeltaTable.create(store, "c", LONG_SCHEMA, configuration: {"delta.constraints.pos" => "id > 0"}, pool: pool)
        checked.append([batch], pool: pool).should eq(1_i64)
        bad = long_batch(LONG_SCHEMA, [3_i64, 0_i64], pool)
        begin
          expect_raises(Arrow::Delta::ConstraintViolationError, /CHECK constraint pos.*id = 0/) { checked.append([bad], pool: pool) }
        ensure
          bad.release
        end
        store.list("c/").count(&.ends_with?(".parquet")).should eq(1)
      ensure
        batch.release
      end
    end
  end

  it "applies inline and on-disk deletion vectors regardless of action order" do
    with_checked_pool do |pool|
      store = ObjectStore::InMemoryObjectStore.new
      size = write_parquet(store, "t/f.parquet", LONG_SCHEMA, [Arrow::Int64Array.from_values((0_i64...200_000_i64), pool: pool)] of Arrow::ColumnArray, pool)
      protocol = {protocol: {minReaderVersion: 3, minWriterVersion: 7, readerFeatures: ["deletionVectors"], writerFeatures: ["deletionVectors"]}}
      add = {path: "f.parquet", partitionValues: {} of String => String, size: size, modificationTime: 0, dataChange: true}
      write_log(store, "t", 0, [protocol, metadata_json([field_json("id", "long")]), {add: add}])

      inline = {storageType: "i", pathOrInlineDv: DV_INLINE, sizeInBytes: 46, cardinality: 3}
      write_log(store, "t", 1, [{add: add.merge({deletionVector: inline})}, {remove: {path: "f.parquet", deletionTimestamp: 1, dataChange: true}}])

      payload = Arrow::Delta::Z85.decode(DV_INLINE)[0, 46]
      file = IO::Memory.new
      file.write_byte(1_u8)
      file.write_bytes(payload.size, IO::ByteFormat::BigEndian)
      file.write(payload)
      file.write_bytes(Digest::CRC32.checksum(payload), IO::ByteFormat::BigEndian)
      # Base85 of the UUID 00010203-0405-0607-0809-0a0b0c0d0e0f.
      store.put("t/ab/deletion_vector_00010203-0405-0607-0809-0a0b0c0d0e0f.bin", file.to_slice)
      on_disk = {storageType: "u", pathOrInlineDv: %q(ab009c61o!#m2NH?C3>iWS), offset: 1, sizeInBytes: 46, cardinality: 3}
      write_log(store, "t", 2, [
        {remove: {path: "f.parquet", deletionTimestamp: 1, dataChange: true, deletionVector: inline}},
        {add: add.merge({deletionVector: on_disk})},
      ])

      log = Arrow::Delta::DeltaLog.new(store, "t")
      expected = (0_i64...200_000_i64).to_a - [0_i64, 3_i64, 199_999_i64]
      int64s(log, "id", pool, 0_i64).size.should eq(200_000)
      int64s(log, "id", pool, 1_i64).should eq(expected)
      int64s(log, "id", pool, 2_i64).should eq(expected)

      # Descriptors survive checkpoints and are attached to remove actions.
      log.checkpoint(pool: pool)
      3.times { |v| store.delete(log.commit_path(v.to_i64)) }
      int64s(log, "id", pool).should eq(expected)
      log.remove_file("f.parquet")
      log.snapshot(pool: pool).active_files.should be_empty

      file.to_slice[30] ^= 1_u8
      store.put("t/ab/deletion_vector_00010203-0405-0607-0809-0a0b0c0d0e0f.bin", file.to_slice)
      expect_raises(Arrow::Delta::Error, /checksum/) { int64s(log, "id", pool, 2_i64) }
    end
  end

  it "resolves name-mode column mapping after renames and re-added columns" do
    with_checked_pool do |pool|
      store = ObjectStore::InMemoryObjectStore.new
      file_schema = Arrow::Schema.new(%w[a b c].map { |n| Arrow::Field.new(n, Arrow::DataType.int64) })
      size = write_parquet(store, "t/f.parquet", file_schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Arrow::Int64Array.from_values([10_i64, 20_i64], pool: pool),
        Arrow::Int64Array.from_values([7_i64, 8_i64], pool: pool),
      ] of Arrow::ColumnArray, pool)
      # `a` and `b` swapped names, and `c` was dropped and added again.
      fields = [{"a", "b"}, {"b", "a"}, {"c", "col-new"}, {"r", "col-r"}].map_with_index do |(name, physical), i|
        field_json(name, name == "r" ? "string" : "long", {"delta.columnMapping.id" => i + 1, "delta.columnMapping.physicalName" => physical})
      end
      write_log(store, "t", 0, [{protocol: {minReaderVersion: 2, minWriterVersion: 5}}, metadata_json(fields, ["r"], {"delta.columnMapping.mode" => "name"})])
      stats = %({"numRecords":2,"minValues":{"a":1,"b":10},"maxValues":{"a":2,"b":20},"nullCount":{"a":0,"b":0}})
      write_log(store, "t", 1, [{add: {path: "f.parquet", partitionValues: {"col-r" => "x"}, size: size, modificationTime: 0, dataChange: true, stats: stats}}])

      log = Arrow::Delta::DeltaLog.new(store, "t")
      int64s(log, "a", pool).should eq([10, 20])
      int64s(log, "b", pool).should eq([1, 2])
      int64s(log, "c", pool).should eq([nil, nil])
      int64s(log, "a", pool, predicates: [Arrow::Predicate.gt("a", 5_i64)]).should eq([10, 20])
      int64s(log, "a", pool, predicates: [Arrow::Predicate.gt("b", 5_i64)]).should be_empty
      int64s(log, "a", pool, predicates: [Arrow::Predicate.eq("r", "y")]).should be_empty
      batches = Arrow::Delta::DeltaTable.open(store, "t", pool: pool).read_batches(columns: ["r", "b"], pool: pool)
      begin
        batches[0].schema.fields.map(&.name).should eq(["r", "b"])
        batches[0]["r"].as(Arrow::Utf8ViewArray)[0].should eq("x")
      ensure
        batches.each(&.release)
      end
    end
  end

  it "raises instead of reading a table whose commit files are incomplete" do
    with_checked_pool do |pool|
      store = ObjectStore::InMemoryObjectStore.new
      log = Arrow::Delta::DeltaLog.new(store, "t")
      batch = long_batch(LONG_SCHEMA, [1_i64], pool)
      begin
        4.times { log.append(LONG_SCHEMA, [batch], pool: pool) }
        store.delete(log.commit_path(1_i64))
        fresh = Arrow::Delta::DeltaLog.new(store, "t")
        expect_raises(Arrow::Delta::VersionNotFoundError, /missing/) { fresh.snapshot(pool: pool) }
        expect_raises(Arrow::Delta::VersionNotFoundError, /cleaned up/) { fresh.changes_since(0_i64) }
        fresh.changes_since(1_i64)[1].size.should eq(2)
        fresh.snapshot(0_i64, pool: pool).active_files.size.should eq(1)
      ensure
        batch.release
      end
    end
  end

  it "looks up commit files that a racing directory listing missed" do
    with_checked_pool do |pool|
      store = PartialListingStore.new
      log = Arrow::Delta::DeltaLog.new(store, "t")
      batch = long_batch(LONG_SCHEMA, [1_i64], pool)
      begin
        4.times { log.append(LONG_SCHEMA, [batch], pool: pool) }
        store.hidden = log.commit_path(1_i64)
        Arrow::Delta::DeltaLog.new(store, "t").snapshot(pool: pool).active_files.size.should eq(4)
      ensure
        batch.release
      end
    end
  end

  it "reads standard checkpoints written by delta-rs when JSON commits are gone" do
    with_checked_pool do |pool|
      store = ObjectStore::InMemoryObjectStore.new
      store.put("t/_delta_log/00000000000000000005.checkpoint.parquet", File.read("#{__DIR__}/fixtures/delta_rs_checkpoint.parquet").to_slice)
      snap = Arrow::Delta::DeltaLog.new(store, "t").snapshot(pool: pool)
      snap.version.should eq(5)
      snap.schema.fields.map(&.name).should eq(["id", "r"])
      snap.metadata.not_nil!.partition_columns.should eq(["r"])
      snap.active_files.map(&.partition_values["r"]).sort_by(&.to_s).should eq(["p0", "p0", "p0", "p1"])
      snap.active_files.each { |f| f.stats.not_nil!.should contain(%("numRecords":1)) }
    end
  end

  it "requires every part of a multi-part checkpoint and follows V2 sidecars" do
    with_checked_pool do |pool|
      bytes = File.read("#{__DIR__}/fixtures/delta_rs_checkpoint.parquet").to_slice
      dir = "t/_delta_log/00000000000000000005.checkpoint"
      store = ObjectStore::InMemoryObjectStore.new
      store.put("#{dir}.0000000001.0000000002.parquet", bytes)
      expect_raises(Arrow::Delta::Error) { Arrow::Delta::DeltaLog.new(store, "t").snapshot(pool: pool) }

      store = ObjectStore::InMemoryObjectStore.new
      top = [
        {checkpointMetadata: {version: 5}},
        {protocol: {minReaderVersion: 3, minWriterVersion: 7, readerFeatures: ["v2Checkpoint"], writerFeatures: ["v2Checkpoint"]}},
        metadata_json([field_json("id", "long")]),
        {sidecar: {path: "s.parquet", sizeInBytes: bytes.size, modificationTime: 0}},
      ]
      store.put("#{dir}.80a083e8-7026-4e79-81be-64bd76c43a11.json", top.map(&.to_json).join('\n').to_slice)
      store.put("t/_delta_log/_sidecars/s.parquet", bytes)
      Arrow::Delta::DeltaLog.new(store, "t").snapshot(pool: pool).active_files.size.should eq(4)
    end
  end

  it "writes checkpoints with the standard nested schema and still reads its previous format" do
    with_checked_pool do |pool|
      store = ObjectStore::InMemoryObjectStore.new
      log = Arrow::Delta::DeltaLog.new(store, "t")
      batch = long_batch(LONG_SCHEMA, [1_i64], pool)
      begin
        log.create(LONG_SCHEMA, [batch], pool: pool, name: "n", configuration: {"k" => "v"})
        log.commit(1_i64, [Arrow::Delta::TxnAction.new("app", 7_i64)] of Arrow::Delta::DeltaAction)
        log.checkpoint(pool: pool)
      ensure
        batch.release
      end
      meta = Arrow::Parquet::Reader.read_metadata(store, log.checkpoint_path(1_i64))
      paths = meta.row_groups[0].columns.map(&.path_in_schema.join('.'))
      paths.should contain("add.partitionValues.key_value.key")
      paths.should contain("metaData.configuration.key_value.value")
      paths.should contain("protocol.readerFeatures.list.element")
      log.read_checkpoint(1_i64, pool: pool).map(&.action_type).tally.should eq({"protocol" => 1, "metaData" => 1, "txn" => 1, "add" => 1})

      # Flat checkpoints from arrow-delta 1.0.0.
      schema = Arrow::Delta::DeltaLog::CHECKPOINT_SCHEMA
      snap = log.snapshot(pool: pool)
      lines = [snap.protocol, snap.metadata, snap.active_files.first].compact_map(&.try(&.to_json_line))
      write_parquet(store, log.checkpoint_path(1_i64), schema, [
        Arrow::Utf8ViewArray.from_values(["protocol", "metaData", "add"], pool: pool),
        Arrow::Utf8ViewArray.from_values(lines, pool: pool),
      ] of Arrow::ColumnArray, pool)
      2.times { |v| store.delete(log.commit_path(v.to_i64)) }
      old = Arrow::Delta::DeltaLog.new(store, "t").snapshot(pool: pool)
      old.active_files.size.should eq(1)
      old.metadata.not_nil!.configuration.should eq({"k" => "v"})
    end
  end

  it "decodes percent-encoded paths and never vacuums the live files behind them" do
    with_checked_pool do |pool|
      store = ObjectStore::InMemoryObjectStore.new
      size = write_parquet(store, "t/r=a%20b/f.parquet", LONG_SCHEMA, [Arrow::Int64Array.from_values([1_i64], pool: pool)] of Arrow::ColumnArray, pool)
      write_log(store, "t", 0, [{protocol: {minReaderVersion: 1, minWriterVersion: 2}}, metadata_json([field_json("id", "long"), field_json("r", "string")], ["r"])])
      write_log(store, "t", 1, [{add: {path: "r=a%2520b/f.parquet", partitionValues: {r: "a b"}, size: size, modificationTime: 0, dataChange: true}}])
      log = Arrow::Delta::DeltaLog.new(store, "t")
      int64s(log, "id", pool).should eq([1])
      log.vacuum(retention: Time::Span.zero, pool: pool).should be_empty
      int64s(log, "id", pool).should eq([1])
      expect_raises(Arrow::UnsupportedError, /outside/) { log.data_file_path("s3://other/f.parquet") }
    end
  end

  it "splits appended batches by partition value and rejects data that contradicts it" do
    with_checked_pool do |pool|
      schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64), Arrow::Field.new("r", Arrow::DataType.utf8_view)])
      store = ObjectStore::InMemoryObjectStore.new
      table = Arrow::Delta::DeltaTable.create(store, "t", schema, partition_columns: ["r"], pool: pool)
      batch = Arrow::RecordBatch.new(schema, [
        Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64], pool: pool),
        Arrow::Utf8ViewArray.from_nullable(["x/50%", nil, "x/50%", ""], pool: pool),
      ] of Arrow::ColumnArray)
      begin
        table.append([batch], pool: pool)
        table.active_files.map(&.partition_values["r"]).should eq(["x/50%", nil])
        table.active_files[0].path.should start_with("r=x%252F50%2525/")
        int64s(table.log, "id", pool, predicates: [Arrow::Predicate.eq("r", "x/50%")]).should eq([1, 3])
        int64s(table.log, "id", pool, predicates: [Arrow::Predicate.is_null("r")]).should eq([2, 4])
        expect_raises(Arrow::Delta::Error, /partition column/) { table.append([batch], pool: pool, partition_values: {"r" => "z"}) }
        expect_raises(Arrow::Delta::Error, /not partitioned/) { table.append([batch], pool: pool, partition_values: {"id" => "1"}) }
      ensure
        batch.release
      end
    end
  end

  it "rejects appended data that does not match the table schema" do
    with_checked_pool do |pool|
      store = ObjectStore::InMemoryObjectStore.new
      table = Arrow::Delta::DeltaTable.create(store, "t", Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int32)]), pool: pool)
      batch = long_batch(LONG_SCHEMA, [1_i64], pool)
      begin
        expect_raises(Arrow::SchemaError, /declares/) { table.append([batch], schema: LONG_SCHEMA, pool: pool) }
      ensure
        batch.release
      end
    end
  end

  it "refuses to remove files that are not active" do
    with_checked_pool do |pool|
      store = ObjectStore::InMemoryObjectStore.new
      batch = long_batch(LONG_SCHEMA, [1_i64], pool)
      begin
        table = Arrow::Delta::DeltaTable.create(store, "t", LONG_SCHEMA, [batch], pool: pool)
        path = table.active_files.first.path
        table.delete(path, pool: pool)
        expect_raises(Arrow::Delta::Error, /not an active file/) { table.delete(path, pool: pool) }
      ensure
        batch.release
      end
    end
  end

  it "defaults timestamps to microseconds and exchanges ISO-8601 statistics soundly" do
    json = {type: "struct", fields: [field_json("t", "timestamp"), field_json("n", "timestamp_ntz"), field_json("d", "decimal(10,2)")]}.to_json
    schema = Arrow::Delta::DeltaSchemaCodec.from_delta_json(json)
    schema[0].data_type.should eq(Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC"))
    schema[1].data_type.should eq(Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond))
    schema[2].data_type.should eq(Arrow::DataType.decimal128(10, 2))

    # The maximum was truncated to milliseconds, so rows up to .123999 may exist.
    raw = %({"numRecords":2,"minValues":{"t":"1960-01-01T00:00:00.000Z","d":1},"maxValues":{"t":"2020-01-01T00:00:00.123Z","d":5},"nullCount":{"t":0,"d":0}})
    add = Arrow::Delta::AddAction.new(path: "f", size: 1_i64, stats: raw)
    stats = Arrow::Delta::DeltaFileStats.parse(raw)
    prunes = ->(pred : Arrow::Predicate) do
      results = {
        Arrow::Delta::DeltaFilePruner.can_prune?(add, schema, [pred], stats),
        Arrow::Delta::DeltaFilePruner.can_prune_raw_stats?(add, raw, schema, Arrow::Predicate.normalize_for_schema([pred], schema)),
      }
      results[0].should eq(results[1]) unless pred.column == "d"
      results[0]
    end
    prunes.call(Arrow::Predicate.gt("t", "2020-01-01T00:00:00.123456Z")).should be_false
    prunes.call(Arrow::Predicate.gt("t", "2020-01-01T00:00:00.124Z")).should be_true
    prunes.call(Arrow::Predicate.lt("t", "1960-01-01T00:00:00Z")).should be_true
    prunes.call(Arrow::Predicate.eq("d", 500_i128)).should be_false
    prunes.call(Arrow::Predicate.eq("d", 501_i128)).should be_true

    with_checked_pool do |pool|
      ns = Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC")
      written = Arrow::Schema.new([Arrow::Field.new("t", ns), Arrow::Field.new("d", Arrow::DataType.date32)])
      batch = Arrow::RecordBatch.new(written, [
        Arrow::Int64Array.from_values([-1_i64, 1_i64], pool: pool, data_type: ns),
        Arrow::Int32Array.from_values([-1, 0], pool: pool, data_type: Arrow::DataType.date32),
      ] of Arrow::ColumnArray)
      begin
        out_stats = Arrow::Delta::DeltaFileStats.from_batches(written, [batch])
        out_stats.min_values["t"].should eq("1969-12-31T23:59:59.999999Z")
        out_stats.max_values["t"].should eq("1970-01-01T00:00:00.000001Z")
        out_stats.min_values["d"].should eq("1969-12-31")
      ensure
        batch.release
      end
    end
  end

  it "never prunes a file whose unrecorded NaN rows may match" do
    schema = Arrow::Schema.new([Arrow::Field.new("f", Arrow::DataType.float64)])
    raw = %({"numRecords":2,"minValues":{"f":1.5},"maxValues":{"f":1.5},"nullCount":{"f":0}})
    add = Arrow::Delta::AddAction.new(path: "a.parquet", size: 1_i64, stats: raw)
    pruner = Arrow::Delta::DeltaFilePruner
    pred = Arrow::Predicate
    prunes = ->(p : Arrow::Predicate) do
      parsed = pruner.can_prune?(add, schema, [p], Arrow::Delta::DeltaFileStats.parse(raw))
      pruner.can_prune_raw_stats?(add, raw, schema, [p]).should eq(parsed)
      parsed
    end

    prunes.call(pred.neq("f", 1.5)).should be_false
    prunes.call(pred.not_in_list("f", [1.5])).should be_false
    prunes.call(pred.gt("f", 0.0).not).should be_false
    prunes.call(pred.eq("f", 1.5).not).should be_false
    prunes.call(pred.gt("f", 0.0).and(pred.lt("f", 9.0)).not).should be_false
    # Predicates no NaN satisfies still prune.
    prunes.call(pred.gt("f", 1.5)).should be_true
    prunes.call(pred.eq("f", 2.0)).should be_true
    prunes.call(pred.neq("f", 1.5).not).should be_false
    prunes.call(pred.neq("f", 2.0).not).should be_true
  end

  it "declares the timestampNtz feature for timestamps without a timezone" do
    schema = Arrow::Schema.new([Arrow::Field.new("t", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond))])
    table = Arrow::Delta::DeltaTable.create(ObjectStore::InMemoryObjectStore.new, "t", schema)
    protocol = table.snapshot.protocol.not_nil!
    protocol.min_reader_version.should eq(3)
    protocol.reader_features.should eq(["timestampNtz"])
  end

  it "reports unknown types and malformed schemas as Arrow errors" do
    [%("interval day"), %({"type":"set","elementType":"long"}), %({"type":"array","elementType":"interval","containsNull":true})].each do |type|
      unknown = %({"type":"struct","fields":[{"name":"l","type":#{type},"nullable":true,"metadata":{}}]})
      expect_raises(Arrow::UnsupportedError, /Unsupported Delta/) { Arrow::Delta::DeltaSchemaCodec.from_delta_json(unknown) }
    end
    ["[]", %({"fields":[1]}), %({"fields":[{"name":1,"type":"long"}]})].each do |bad|
      expect_raises(Arrow::Error) { Arrow::Delta::DeltaSchemaCodec.from_delta_json(bad) }
    end
  end

  it "excludes rewritten files from incremental reads" do
    store = ObjectStore::InMemoryObjectStore.new
    add = {path: "f.parquet", partitionValues: {} of String => String, size: 1, modificationTime: 0, dataChange: true}
    write_log(store, "t", 0, [metadata_json([field_json("id", "long")]), {add: add}])
    write_log(store, "t", 1, [{remove: {path: "f.parquet", dataChange: false}}, {add: add.merge({path: "compacted.parquet", dataChange: false})}])
    Arrow::Delta::DeltaLog.new(store, "t").changes_since(-1_i64)[1].map(&.path).should eq(["f.parquet"])
  end
end

# Store whose listings omit one existing object.
private class PartialListingStore < ObjectStore::InMemoryObjectStore
  property hidden : String?

  def list(prefix : String = "") : Array(String)
    super.reject { |path| path == @hidden }
  end
end
