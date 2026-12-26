require "./spec_helper"

private alias H = TableHelpers

private FIELDS = [H.int("id"), H.text("s")]

private def create(pool, config = {} of String => String, appends = 0, fields = FIELDS, partition_columns = [] of String)
  table = Arrow::Delta::DeltaTable.create(ObjectStore::MemoryObjectStore.new, "t", Arrow::Schema.new(fields), pool: pool, configuration: config, partition_columns: partition_columns)
  appends.times { |i| H.append(table, fields, [[i, "s#{i}"]], pool) }
  table
end

private def reopen(table, pool, version : Int64? = nil)
  Arrow::Delta::DeltaTable.open(table.log.store, "t", version: version, pool: pool)
end

private def log_files(table) : Array(String)
  table.log.store.list("t/_delta_log/").map(&.lchop("t/_delta_log/"))
end

# Deletes the commits before `version`, so that only a checkpoint can replace them.
private def drop_commits(table, version) : Nil
  (0_i64...version.to_i64).each { |v| table.log.store.delete(table.log.commit_path(v)) }
end

describe "Delta maintenance" do
  {"classic" => {} of String => String, "v2" => {"delta.checkpointPolicy" => "v2"}}.each do |policy, config|
    it "keeps everything in #{policy} checkpoints" do
      with_checked_pool do |pool|
        config = config.merge({"delta.enableDeletionVectors" => "true", "delta.enableRowTracking" => "true", "delta.checkpoint.writeStatsAsStruct" => "true"})
        table = create(pool, config, appends: 4)
        2.times { H.append(table, FIELDS, [[7, "x"], [8, "y"]], pool) }
        table.delete_where("id = 7", pool: pool)
        table.log.commit(table.snapshot.version + 1, [Arrow::Delta::TxnAction.new("app", 3_i64)] of Arrow::Delta::DeltaAction)
        table.refresh
        before = table.snapshot
        rows = H.rows(table, pool)
        table.checkpoint(pool: pool)
        log_files(table).any?(&.starts_with?("_sidecars/")).should eq(policy == "v2")
        drop_commits(table, before.version + 1)
        after = reopen(table, pool)
        H.rows(after, pool).should eq(rows)
        after.snapshot.transactions.should eq({"app" => 3_i64})
        after.snapshot.domains["delta.rowTracking"].configuration.should eq(before.domains["delta.rowTracking"].configuration)
        after.active_files.map { |a| {a.path, a.base_row_id, a.default_row_commit_version, a.deletion_vector.try(&.unique_id)} }.sort_by!(&.[0])
          .should eq(before.active_files.map { |a| {a.path, a.base_row_id, a.default_row_commit_version, a.deletion_vector.try(&.unique_id)} }.sort_by!(&.[0]))
        H.append(after, FIELDS, [[100, "later"]], pool)
        H.rows(reopen(table, pool), pool).size.should eq(rows.size + 1)
      end
    end
  end

  it "stores statistics as typed columns when asked to" do
    with_checked_pool do |pool|
      fields = [H.int("id"), H.field("d", Arrow::DataType.decimal128(30, 3)), H.field("day", Arrow::DataType.date32), H.field("b", Arrow::DataType.boolean), H.int("p")]
      table = create(pool, {"delta.checkpoint.writeStatsAsStruct" => "true", "delta.checkpoint.writeStatsAsJson" => "false"}, fields: fields, partition_columns: ["p"])
      H.append(table, fields, [[1, -5_i128, 19000, true, 4], [2, nil, 19001, false, 4]], pool)
      expected = JSON.parse(table.active_files[0].stats || "")
      table.checkpoint(pool: pool)
      drop_commits(table, 2)
      again = reopen(table, pool)
      restored = JSON.parse(again.active_files[0].stats || "")
      restored["numRecords"].should eq(expected["numRecords"])
      # As in Spark's checkpoints, booleans only have null counts.
      {"minValues", "maxValues"}.each { |section| restored[section].as_h.should eq(expected[section].as_h.reject("b")) }
      restored["nullCount"].should eq(expected["nullCount"])
      again.plan_scan(predicates: [Arrow::Predicate.gt("id", 2_i64)]).file_count.should eq(0)
    end
  end

  it "checkpoints on its own at the configured interval, or every 100 versions" do
    with_checked_pool do |pool|
      table = create(pool, {"delta.checkpointInterval" => "3"}, appends: 7)
      table.log.list_checkpoints.should eq([3, 6])
      reopen(table, pool).snapshot.version.should eq(7)
      off = create(pool, {"delta.checkpointInterval" => "0"})
      default = create(pool)
      {off, default}.each { |t| 100.times { |i| t.set_properties({"n" => i.to_s}) } }
      off.log.list_checkpoints.should be_empty
      default.log.list_checkpoints.should eq([100])
    end
  end

  it "reads log compactions in place of commits" do
    with_checked_pool do |pool|
      table = create(pool, {"delta.enableRowTracking" => "true"}, appends: 6)
      table.delete_where("id = 2", pool: pool)
      rows = H.rows(table, pool)
      path = table.log.compact_log(1_i64, 6_i64)
      File.basename(path).should eq("00000000000000000001.00000000000000000006.compacted.json")
      # Commits covered by the compaction are not needed any more.
      (2_i64..5_i64).each { |v| table.log.store.put(table.log.commit_path(v), "not json".to_slice) }
      again = reopen(table, pool)
      H.rows(again, pool).should eq(rows)
      again.snapshot.domains["delta.rowTracking"].configuration.should eq(table.snapshot.domains["delta.rowTracking"].configuration)
      # The range ends after version 4, so the compaction cannot be used for it.
      expect_raises(Arrow::Error) { reopen(table, pool, 4_i64) }
      reopen(table, pool, 6_i64).active_files.size.should eq(6)
      expect_raises(Arrow::Delta::VersionNotFoundError) { table.log.compact_log(5_i64, 50_i64) }
    end
  end

  it "falls back to the commits if a compaction is damaged" do
    with_checked_pool do |pool|
      table = create(pool, appends: 4)
      path = table.log.compact_log(1_i64, 3_i64)
      table.log.store.put(path, %({"add":{"path":).to_slice)
      H.rows(reopen(table, pool), pool, ["id"]).should eq(%w[0 1 2 3])
    end
  end

  it "optimizes small files within partitions" do
    with_checked_pool do |pool|
      fields = [H.int("id"), H.int("p")]
      table = create(pool, {"delta.enableDeletionVectors" => "true", "delta.appendOnly" => "true"}, fields: fields, partition_columns: ["p"])
      6.times { |i| H.append(table, fields, [[i, i % 2], [i + 10, i % 2]], pool) }
      expected = H.rows(table, pool)
      only = table.optimize(where: "p = 1", pool: pool)
      {only.files_removed, only.files_added}.should eq({3, 1})
      table.optimize(pool: pool).files_removed.should eq(3)
      table.optimize(pool: pool).version.should be_nil
      H.rows(table, pool).should eq(expected)
      table.active_files.size.should eq(2)
      H.commit(table).compact_map(&.["add"]?).each(&.["dataChange"].should(be_false))
      # Appends seen by incremental readers do not include rewritten files.
      table.log.changes_since(6_i64)[1].should be_empty
      expect_raises(ArgumentError, /partition/i) { table.optimize(where: "id = 1", pool: pool) }
      table.unset_properties(["delta.appendOnly"])
      table.delete_where("id = 1", pool: pool)
      table.optimize(pool: pool).files_added.should eq(1)
      table.active_files.all?(&.deletion_vector.nil?).should be_true
    end
  end

  it "restores earlier versions" do
    with_checked_pool do |pool|
      table = create(pool, {"delta.enableDeletionVectors" => "true"}, appends: 3)
      H.append(table, FIELDS, [[7, "x"], [8, "y"]], pool)
      rows = H.rows(table, pool)
      table.delete_where("id = 7", pool: pool)
      table.overwrite([] of Arrow::RecordBatch, pool: pool)
      H.rows(table, pool).should be_empty
      result = table.restore(4_i64, pool: pool)
      {result.version, result.files_restored, result.files_removed}.should eq({7, 4, 0})
      H.rows(table, pool).should eq(rows)
      table.restore(5_i64, pool: pool)
      H.rows(table, pool).size.should eq(rows.size - 1)
      table.restore(5_i64, pool: pool).version.should be_nil
      # Files that are gone cannot come back.
      table.restore(0_i64, pool: pool)
      table.log.store.list("t/").select(&.ends_with?(".parquet")).each { |path| table.log.store.delete(path) }
      expect_raises(Arrow::Error) { table.restore(4_i64, pool: pool) }
      expect_raises(Arrow::Delta::VersionNotFoundError) { table.restore(99_i64, pool: pool) }
    end
  end

  it "vacuums by the table's own retention, including vectors and change data" do
    with_checked_pool do |pool|
      config = {"delta.enableDeletionVectors" => "true", "delta.enableChangeDataFeed" => "true", "delta.deletedFileRetentionDuration" => "interval 2 days"}
      table = create(pool, config)
      H.append(table, FIELDS, [[1, "a"], [2, "b"], [3, "c"]], pool)
      table.update({"s" => "'z'"}, where: "id = 1", pool: pool)
      table.delete_where("id = 2", pool: pool)
      stored = -> { table.log.store.list("t/").reject(&.includes?("_delta_log/")).sort! }
      all = stored.call
      all.count(&.ends_with?(".bin")).should eq(2)
      all.count(&.includes?("_change_data/")).should be > 0
      table.vacuum(pool: pool).should be_empty
      table.vacuum(now: Time.utc + 47.hours, pool: pool).should be_empty
      gone = table.vacuum(now: Time.utc + 49.hours, pool: pool)
      gone.count(&.ends_with?(".bin")).should eq(1)
      stored.call.count(&.includes?("_change_data/")).should eq(0)
      H.rows(table, pool).should eq(["1|z", "3|c"])
      H.rows(reopen(table, pool), pool).should eq(["1|z", "3|c"])
    end
  end

  it "refuses to vacuum or write tables with unknown writer features" do
    with_checked_pool do |pool|
      table = create(pool, appends: 1)
      protocol = Arrow::Delta::ProtocolAction.new(3, 7, reader_features: [] of String, writer_features: ["futureWriter"])
      table.log.commit(2_i64, [protocol] of Arrow::Delta::DeltaAction)
      table.refresh
      H.rows(table, pool).size.should eq(1)
      {-> { table.vacuum(pool: pool); nil }, -> { table.optimize(pool: pool); nil }, -> { table.checkpoint(pool: pool); nil }, -> { table.restore(0_i64, pool: pool); nil }, -> { table.delete_where("id = 0", pool: pool); nil }}.each do |operation|
        expect_raises(Arrow::Error, /futureWriter/) { operation.call }
      end
    end
  end

  it "keeps in-commit timestamps increasing" do
    with_checked_pool do |pool|
      table = create(pool, {"delta.enableInCommitTimestamps" => "true"}, appends: 3)
      times = (0_i64..3_i64).map { |v| H.commit(table, v)[0]["commitInfo"]["inCommitTimestamp"].as_i64 }
      times.should eq(times.uniq.sort!)
      # A clock that goes backwards does not matter.
      ahead = Arrow::Delta::CommitInfo.new("WRITE", timestamp: times.last + 1_000_000, in_commit_timestamp: times.last + 1_000_000)
      table.log.commit(4_i64, [ahead] of Arrow::Delta::DeltaAction)
      table.refresh
      H.append(table, FIELDS, [[1, "a"]], pool)
      H.commit(table)[0]["commitInfo"]["inCommitTimestamp"].as_i64.should eq(times.last + 1_000_001)
      late = create(pool, appends: 1)
      late.set_properties({"delta.enableInCommitTimestamps" => "true"})
      H.configuration(late)["delta.inCommitTimestampEnablementVersion"].should eq("2")
    end
  end

  it "keeps the clustering columns of a table" do
    with_checked_pool do |pool|
      table = create(pool)
      protocol = Arrow::Delta::ProtocolAction.new(1, 7, writer_features: ["clustering", "domainMetadata"])
      domain = Arrow::Delta::DomainMetadataAction.new("delta.clustering", %({"clusteringColumns":[["id"]],"domainName":"delta.clustering"}))
      table.log.commit(1_i64, [protocol, domain] of Arrow::Delta::DeltaAction)
      table.refresh
      2.times { |i| H.append(table, FIELDS, [[i, "s"]], pool) }
      table.optimize(pool: pool)
      table.checkpoint(pool: pool)
      drop_commits(table, table.snapshot.version + 1)
      again = reopen(table, pool)
      again.snapshot.domains["delta.clustering"].configuration.should eq(domain.configuration)
      H.rows(again, pool, ["id"]).should eq(%w[0 1])
    end
  end

  it "orders the rows of clustered tables so that files cover little of each column" do
    with_checked_pool do |pool|
      {[["a"]], [["a"], ["n", "b"]]}.each do |columns|
        fields = [H.int("a"), H.text("s"), H.field("n", Arrow::DataType.struct_type([H.int("b")]))]
        table = Arrow::Delta::DeltaTable.create(ObjectStore::MemoryObjectStore.new, "t", Arrow::Schema.new(fields), pool: pool, configuration: {"delta.feature.clustering" => "supported", "delta.enableRowTracking" => "true"})
        domain = Arrow::Delta::DomainMetadataAction.new("delta.clustering", {clusteringColumns: columns, domainName: "delta.clustering"}.to_json)
        table.log.commit(1_i64, [domain] of Arrow::Delta::DeltaAction)
        table.refresh
        random = Random.new(5)
        rows = Array.new(2000) { |i| {(i * 7919) % 2000, "text #{i}", random.rand(20) == 0 ? nil : Arrow::Delta::Sql::Composite.new([random.rand(1000).to_i64.as(H::Cell)])} }
        rows.each_slice(250) do |slice|
          data = H.batch(fields, slice.map(&.to_a), pool)
          # Clustering columns need statistics even if no others are wanted.
          table.append([data], pool: pool, write_stats: false)
          data.release
        end
        JSON.parse(table.active_files[0].stats || "")["minValues"].as_h.keys.should eq(columns.map(&.[0]))
        before = H.rows(table, pool)
        size = table.active_files.sum(&.size)
        table.optimize(target_size: size // 4 + 1, pool: pool)
        H.rows(table, pool).should eq(before)
        files = table.active_files
        files.size.should be >= 4
        files.map(&.clustering_provider).uniq!.should eq(["arrow-delta"])
        predicate = Arrow::Predicate.eq("a", 1000_i64)
        table.plan_scan(predicates: [predicate]).file_count.should be <= (columns.size == 1 ? 1 : 3)
        table.plan_scan(predicates: [Arrow::Predicate.eq("n.b", 500_i64)]).file_count.should be <= 3 if columns.size == 2
        # There is nothing left to do until rows are added.
        version = table.snapshot.version
        table.optimize(target_size: size // 4 + 1, pool: pool)
        table.snapshot.version.should eq(version)
      end
    end
  end

  it "leaves files alone that another engine has clustered" do
    with_checked_pool do |pool|
      table = create(pool, {"delta.feature.clustering" => "supported", "delta.enableDeletionVectors" => "true"})
      domain = Arrow::Delta::DomainMetadataAction.new("delta.clustering", %({"clusteringColumns":[["id"]],"domainName":"delta.clustering"}))
      table.log.commit(1_i64, [domain] of Arrow::Delta::DeltaAction)
      table.refresh
      H.append(table, FIELDS, [[1, "a"], [2, "b"]], pool)
      theirs = table.active_files[0].copy_with(clustering_provider: "liquid", tags: Arrow::Delta::PartitionValues{"ZCUBE_ID" => "x"})
      table.log.commit(3_i64, [theirs] of Arrow::Delta::DeltaAction)
      table.refresh
      2.times { |i| H.append(table, FIELDS, [[i + 3, "s"]], pool) }
      table.optimize(pool: pool)
      table.active_files.map { |add| {add.path == theirs.path, add.clustering_provider} }.sort_by!(&.[0].to_s).should eq([{false, "arrow-delta"}, {true, "liquid"}])
      table.delete_where("id = 1", pool: pool)
      table.optimize(pool: pool)
      kept = table.active_files.find! { |add| add.clustering_provider == "liquid" }
      kept.deletion_vector.should be_nil
      kept.tags.should eq(theirs.tags)
      H.rows(table, pool, ["id"]).should eq(%w[2 3 4])
    end
  end
end
