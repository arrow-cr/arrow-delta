require "file_utils"
require "./spec_helper"

private alias H = TableHelpers
private alias N = NestedHelpers
private alias P = Arrow::Predicate

private MAPPED = {"delta.columnMapping.mode" => "name"}

private def columns_of(table, add) : Array(String)
  Arrow::Parquet::Reader.read_metadata(table.log.store, table.log.data_file_path(add.path)).to_arrow_schema.fields.map(&.name)
end

private def physical(table, name) : String
  Arrow::Delta::ColumnLayout.new(table.schema, table.snapshot.metadata).physical(name)
end

private def record_count(add) : Int64
  JSON.parse(add.stats || "")["numRecords"].as_i64
end

describe "Delta table compatibility with Iceberg" do
  {1, 2}.each do |version|
    it "writes what icebergCompatV#{version} asks for" do
      with_checked_pool do |pool|
        fields = [H.int("id"), H.text("p"), H.text("s")]
        table = N.create(pool, Arrow::Schema.new(fields), MAPPED.merge({"delta.enableIcebergCompatV#{version}" => "true"}), ["p"])
        protocol = table.snapshot.protocol || raise "none"
        protocol.min_writer_version.should eq(7)
        (protocol.writer_features || [] of String).should contain("icebergCompatV#{version}")
        data = H.batch(fields, [[1, "x", "a"], [2, "y", "b"]], pool)
        # Counts of rows are needed even without other statistics.
        table.append([data], pool: pool, write_stats: false)
        data.release
        table.active_files.each do |add|
          record_count(add).should eq(1)
          columns_of(table, add).should eq([physical(table, "id"), physical(table, "s"), physical(table, "p")])
        end
        table.update({"s" => "'new'"}, "id = 1", pool: pool)
        H.rows(table, pool).should eq(["1|x|new", "2|y|b"])
        columns_of(table, table.active_files.last).last.should eq(physical(table, "p"))
        expect_raises(Arrow::Delta::Error, /deletion vectors/) { table.set_properties({"delta.enableDeletionVectors" => "true"}) }
        expect_raises(Arrow::Delta::Error, /deletion vectors/i) { table.delete_where("id = 1", pool: pool, deletion_vectors: true) }
        expect_raises(Arrow::Delta::Error, /void/) { table.add_columns([Arrow::Field.new("v", Arrow::DataType.null)]) }
        other = "delta.enableIcebergCompatV#{3 - version}"
        expect_raises(Arrow::Delta::Error, /both/) { table.set_properties({other => "true"}) }
      end
    end
  end

  it "refuses tables that cannot become Iceberg tables" do
    with_checked_pool do |pool|
      ids = Arrow::Schema.new([H.int("id")])
      expect_raises(Arrow::Delta::Error, /column mapping/) { N.create(pool, ids, {"delta.enableIcebergCompatV2" => "true"}) }
      expect_raises(Arrow::Delta::Error, /deletion vectors/) { N.create(pool, ids, MAPPED.merge({"delta.enableIcebergCompatV1" => "true", "delta.feature.deletionVectors" => "supported"})) }
      expect_raises(Arrow::Delta::Error, /arrays and maps/) { N.create(pool, N.schema, MAPPED.merge({"delta.enableIcebergCompatV1" => "true"})) }
      expect_raises(Arrow::Delta::Error, /variant/) { N.create(pool, N.schema({"v" => %("variant")}), MAPPED.merge({"delta.enableIcebergCompatV2" => "true"})) }
    end
  end

  it "numbers the parts of arrays and maps when icebergCompatV2 is turned on later" do
    with_checked_pool do |pool|
      table = N.create(pool, config: MAPPED)
      N.append(table, N::ROWS, pool)
      table.set_properties({"delta.enableIcebergCompatV2" => "true"})
      N.append(table, [N::ROWS[0].sub(%("id":1), %("id":9))], pool)
      N.rows(table, pool).size.should eq(5)
      fields = JSON.parse((table.snapshot.metadata || raise "none").schema_string)["fields"].as_a
      list = fields.find! { |f| f["name"] == "l" }["metadata"]
      list["delta.columnMapping.nested.ids"].as_h.keys.should eq(["#{list["delta.columnMapping.physicalName"]}.element"])
      tree = Arrow::Parquet::Reader.read_metadata(table.log.store, "t/#{table.active_files.last.path}").tree
      node = tree.fields.find! { |field| field.name == list["delta.columnMapping.physicalName"].as_s }
      node.children[0].field_id.should eq(list["delta.columnMapping.nested.ids"].as_h.first_value.as_i)
    end
  end

  it "allows only type changes that Iceberg has" do
    with_checked_pool do |pool|
      table = N.create(pool, N.schema({"i" => %("integer"), "n" => %("byte"), "d" => %("date")}), MAPPED.merge({"delta.enableIcebergCompatV2" => "true", "delta.enableTypeWidening" => "true"}))
      table.change_column_type("n", Arrow::DataType.int32)
      table.change_column_type("i", Arrow::DataType.int64)
      expect_raises(Arrow::Delta::Error, /Iceberg/) { table.change_column_type("d", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond)) }
      other = N.create(pool, N.schema({"d" => %("date")}), MAPPED.merge({"delta.enableTypeWidening" => "true"}))
      other.change_column_type("d", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond))
      expect_raises(Arrow::Delta::Error, /Iceberg/) { other.set_properties({"delta.enableIcebergCompatV2" => "true"}) }
    end
  end

  it "stores partition columns in data files when told to" do
    with_checked_pool do |pool|
      fields = [H.text("p"), H.int("id")]
      {
        {"delta.writePartitionColumnsToParquet" => "true"} => true,
        {"delta.feature.materializePartitionColumns" => "supported", "delta.writePartitionColumnsToParquet" => "false"} => true,
        {"delta.writePartitionColumnsToParquet" => "false"} => false,
      }.each do |config, expected|
        table = N.create(pool, Arrow::Schema.new(fields), config, ["p"])
        H.append(table, fields, [["a", 1], [nil, 2]], pool)
        table.active_files.each do |add|
          columns_of(table, add).should eq(expected ? %w[id p] : %w[id])
          JSON.parse(add.stats || "")["nullCount"].as_h.keys.should eq(%w[id])
        end
        H.rows(table, pool).should eq(["a|1", "∅|2"])
      end
    end
  end
end

describe "Delta catalog-managed tables" do
  {"catalogManaged", "catalogOwned-preview"}.each do |feature|
    it "refuses paths to tables with #{feature}, which only their catalog knows" do
      with_checked_pool do |pool|
        ids = Arrow::Schema.new([H.int("id")])
        expect_raises(Arrow::UnsupportedError, /only a catalog can create/) { N.create(pool, ids, {"delta.feature.#{feature}" => "supported"}) }
        table = N.create(pool, ids)
        protocol = Arrow::Delta::ProtocolAction.new(3, 7, reader_features: [feature], writer_features: [feature, "inCommitTimestamp"])
        table.log.commit(1_i64, [protocol] of Arrow::Delta::DeltaAction)
        expect_raises(Arrow::UnsupportedError, /managed by a catalog.*Catalog-managed/) { Arrow::Delta::DeltaTable.open(table.log.store, "t", pool: pool) }
        expect_raises(Arrow::UnsupportedError, /managed by a catalog/) { H.append(table, [H.int("id")], [[1]], pool) }
      end
    end
  end
end

describe "Delta scans" do
  it "raises when incremental reads and change feeds are cancelled" do
    with_checked_pool do |pool|
      fields = [H.int("id")]
      table = N.create(pool, Arrow::Schema.new(fields), {"delta.enableChangeDataFeed" => "true"})
      2.times { |i| H.append(table, fields, [[i]], pool) }
      cancel = Arrow::CancellationToken.new
      streams = [table.stream_changes(starting_version: 0_i64, bounded: true, pool: pool, cancellation: cancel), table.change_feed(0_i64, pool: pool, cancellation: cancel)]
      streams.each { |stream| (stream.next_batch || raise "no rows").release }
      cancel.cancel
      streams.each do |stream|
        expect_raises(Arrow::CancelledError) { stream.next_batch }
        stream.next_batch.should be_nil
      end
    end
  end

  it "compares timestamps with literals finer than the column" do
    with_checked_pool do |pool|
      seconds = [H.field("ts", Arrow::DataType.timestamp(Arrow::TimeUnit::Second, "UTC"))]
      table = N.create(pool, Arrow::Schema.new(seconds))
      H.append(table, seconds, [[5_000_000]], pool)
      # No value of the column has a fraction, so all rows differ from the literal.
      {
        P.neq("ts", "1970-01-01T00:00:05.5Z") => 1, P.lt("ts", "1970-01-01T00:00:03.5Z") => 0,
        P.lt("ts", "1970-01-01T00:00:05.5Z") => 1, P.gt("ts", "1970-01-01T00:00:05.5Z") => 0,
        P.lte("ts", "1970-01-01T00:00:04.5Z") => 0, P.gte("ts", "1970-01-01T00:00:04.5Z") => 1,
        P.neq("ts", "1970-01-01T00:00:05Z") => 0, P.eq("ts", "1970-01-01T00:00:05Z") => 1,
      }.each do |pred, expected|
        table.plan_scan(predicates: [pred]).file_count.should eq(expected), pred.to_s
      end
    end
  end

  it "replays logs of many commits in order" do
    with_checked_pool do |pool|
      directory = File.tempname("delta-log")
      begin
        store = ObjectStore::LocalObjectStore.new(root: directory)
        table = N.create(pool, Arrow::Schema.new([H.int("id")]), store: store)
        # Each commit removes the file of the last but one.
        (1..1500).each do |i|
          lines = [%({"add":{"path":"f#{i}.parquet","partitionValues":{},"size":1,"modificationTime":0,"dataChange":true}})]
          lines << %({"remove":{"path":"f#{i - 2}.parquet","dataChange":true,"deletionTimestamp":0}}) if i > 2
          store.put(table.log.commit_path(i.to_i64), lines.join('\n').to_slice)
        end
        fresh = Arrow::Delta::DeltaTable.open(store, "t", pool: pool)
        fresh.snapshot.version.should eq(1500)
        fresh.active_files.map(&.path).should eq(%w[f1499.parquet f1500.parquet])
        fresh.at_version(700_i64).active_files.map(&.path).should eq(%w[f699.parquet f700.parquet])
        store.put(table.log.commit_path(900_i64), "{broken".to_slice)
        expect_raises(Arrow::Error) { Arrow::Delta::DeltaTable.open(store, "t", pool: pool) }
        store.delete(table.log.commit_path(900_i64))
        expect_raises(Arrow::Error, /missing/) { Arrow::Delta::DeltaTable.open(store, "t", pool: pool) }
      ensure
        FileUtils.rm_rf(directory)
      end
    end
  end
end
