require "./spec_helper"

private alias H = TableHelpers
private alias D = Arrow::Delta

private FIELDS = [H.int("id"), H.text("s")]

private def create(pool, config = {} of String => String, appends = 0, store : ObjectStore = ObjectStore::MemoryObjectStore.new)
  table = D::DeltaTable.create(store, "t", Arrow::Schema.new(FIELDS), pool: pool, configuration: config)
  appends.times { |i| H.append(table, FIELDS, [[i, "s#{i}"]], pool) }
  table
end

private def reopen(table, pool, version : Int64? = nil)
  D::DeltaTable.open(table.log.store, "t", version: version, pool: pool)
end

private def with_directory(&)
  directory = File.join(Dir.tempdir, "arrow_delta_rules_#{UUID.random}")
  Dir.mkdir_p(directory)
  yield directory, ObjectStore::LocalObjectStore.new(root: directory)
ensure
  FileUtils.rm_rf(directory) if directory
end

# Commits with `timestamp` in the commit information, which other writers may have taken from
# a clock that is wrong.
private def commit_at(table, version, timestamp : Int64?, actions = [] of D::DeltaAction) : Nil
  info = timestamp ? [D::CommitInfo.new("WRITE", timestamp: timestamp)] of D::DeltaAction : [] of D::DeltaAction
  table.log.commit(version.to_i64, info + actions + [D::TxnAction.new("app", version.to_i64)] of D::DeltaAction)
end

private def log_files(table) : Array(String)
  table.log.store.list("t/_delta_log/").map(&.lchop("t/_delta_log/")).sort!
end

private def adds(table, version = table.snapshot.version)
  H.commit(table, version).compact_map(&.["add"]?)
end

describe "Delta log rules" do
  describe "row tracking" do
    it "does not assign row ids while it is suspended" do
      with_checked_pool do |pool|
        table = create(pool, {"delta.enableRowTracking" => "true"}, appends: 2)
        expect_raises(D::Error, /rowTrackingSuspended/) { table.set_properties({"delta.rowTrackingSuspended" => "true"}) }
        table.set_properties({"delta.enableRowTracking" => "false", "delta.rowTrackingSuspended" => "true"})
        expect_raises(D::Error, /rowTrackingSuspended/) { table.set_properties({"delta.enableRowTracking" => "true"}) }
        H.append(table, FIELDS, [[10, "a"], [11, "b"]], pool)
        adds(table).each { |add| {add["baseRowId"]?, add["defaultRowCommitVersion"]?}.should eq({nil, nil}) }
        H.commit(table).any?(&.["domainMetadata"]?).should be_false

        table.set_properties({"delta.rowTrackingSuspended" => "false", "delta.enableRowTracking" => "true"})
        files = reopen(table, pool).active_files
        files.compact_map(&.base_row_id).sort!.should eq([0, 1, 2])
        files.all?(&.default_row_commit_version).should be_true
      end
      expect_raises(D::Error, /rowTrackingSuspended/) do
        create(Arrow::MemoryPool.default, {"delta.enableRowTracking" => "true", "delta.rowTrackingSuspended" => "true"})
      end
    end

    it "says whether row ids were preserved" do
      with_checked_pool do |pool|
        table = create(pool, {"delta.enableRowTracking" => "true"}, appends: 3)
        tag = -> { H.commit(table).compact_map(&.["commitInfo"]?).first["tags"]?.try(&.["delta.rowTracking.preserved"]?) }
        tag.call.should eq("true")
        table.update({"s" => "'x'"}, where: "id = 1", pool: pool)
        tag.call.should eq("true")
        table.optimize(pool: pool)
        tag.call.should eq("true")
        # Without the hidden columns, rows that move get new ids.
        table.set_properties({"delta.enableRowTracking" => "false"})
        H.append(table, FIELDS, [[20, "a"], [21, "b"]], pool)
        tag.call.should eq("true")
        table.update({"s" => "'y'"}, where: "id = 20", pool: pool)
        tag.call.should be_nil
        untracked = create(pool, appends: 1)
        H.commit(untracked).compact_map(&.["commitInfo"]?).first["tags"]?.should be_nil
      end
    end
  end

  describe "timestamps" do
    it "starts in-commit timestamps after the last commit file was written" do
      with_directory do |directory, store|
        with_checked_pool do |pool|
          table = create(pool, appends: 1, store: store)
          later = Time.utc + 1.hour
          File.utime(later, later, File.join(directory, table.log.commit_path(1_i64)))
          table.set_properties({"delta.enableInCommitTimestamps" => "true"})
          stamp = (table.snapshot.commit_info || raise "no commit info").in_commit_timestamp || 0_i64
          stamp.should be > later.to_unix_ms
          H.configuration(table)["delta.inCommitTimestampEnablementTimestamp"].should eq(stamp.to_s)
        end
      end
    end

    it "finds versions by time although clocks disagreed" do
      with_checked_pool do |pool|
        table = create(pool)
        base = Time.utc.to_unix_ms + 1_000_000
        # Version 3 seems to be older than version 1.
        [base + 1_000, base + 5_000, base + 500, base + 9_000].each_with_index { |ts, i| commit_at(table, i + 1, ts) }
        at = ->(offset : Int32) { table.as_of(base + offset, pool: pool).pinned_snapshot_id }
        at.call(600).should eq(0)
        at.call(1_000).should eq(1)
        at.call(4_999).should eq(1)
        at.call(5_000).should eq(2)
        # Every commit is later than those before it.
        at.call(5_001).should eq(3)
        at.call(9_000).should eq(4)
      end
    end

    it "considers only one side of the switch to in-commit timestamps" do
      with_checked_pool do |pool|
        table = create(pool)
        now = Time.utc.to_unix_ms
        # Written with a clock that was far ahead.
        commit_at(table, 1, now + 10_000_000)
        table.refresh
        metadata = table.snapshot.metadata || raise "no metadata"
        protocol = D::ProtocolAction.new(1, 7, writer_features: ["inCommitTimestamp"])
        config = {
          "delta.enableInCommitTimestamps"             => "true",
          "delta.inCommitTimestampEnablementVersion"   => "2",
          "delta.inCommitTimestampEnablementTimestamp" => (now + 5_000).to_s,
        }
        table.log.commit(2_i64, [D::CommitInfo.new("SET TBLPROPERTIES", timestamp: 1_i64, in_commit_timestamp: now + 5_000), protocol, metadata.copy_with(configuration: config)] of D::DeltaAction)
        table.log.commit(3_i64, [D::CommitInfo.new("WRITE", timestamp: 1_i64, in_commit_timestamp: now + 6_000)] of D::DeltaAction)
        table.refresh
        table.as_of(now + 4_999, pool: pool).pinned_snapshot_id.should eq(0)
        table.as_of(now + 5_000, pool: pool).pinned_snapshot_id.should eq(2)
        table.as_of(now + 5_999, pool: pool).pinned_snapshot_id.should eq(2)
        table.as_of(now + 6_000, pool: pool).pinned_snapshot_id.should eq(3)
      end
    end

    it "takes the time of commits without commit information from their files" do
      with_checked_pool do |pool|
        table = create(pool)
        metadata = table.snapshot.metadata || raise "no metadata"
        # Tables keep their creation time when their properties change.
        commit_at(table, 1, nil, [D::MetadataAction.new(id: metadata.id, schema_string: metadata.schema_string, created_time: 5_i64)] of D::DeltaAction)
        written = table.log.store.head(table.log.commit_path(1_i64)).last_modified.try(&.to_unix_ms)
        table.snapshot_history[1].timestamp_ms.should eq(written)
      end
    end

    it "places versions known from a checkpoint alone before the next commit" do
      with_checked_pool do |pool|
        table = create(pool, appends: 2)
        table.checkpoint(1_i64, pool: pool)
        {0_i64, 1_i64}.each { |v| table.log.store.delete(table.log.commit_path(v)) }
        history = table.snapshot_history
        history.map(&.id).should eq([1, 2])
        stamps = history.compact_map(&.timestamp_ms)
        stamps[0].should be < stamps[1]
        table.as_of(stamps[1], pool: pool).pinned_snapshot_id.should eq(2)
      end
    end
  end

  describe "checkpoints" do
    it "tries every checkpoint of a version" do
      with_checked_pool do |pool|
        table = create(pool, {"delta.checkpointPolicy" => "v2"}, appends: 3)
        3.times { table.checkpoint(pool: pool) }
        store = table.log.store
        manifests = store.list("t/_delta_log/").select(&.includes?(".checkpoint.")).sort!
        manifests.size.should eq(3)
        # The first lost its sidecar, the second was cut off.
        sidecar = String.new(store.get(manifests[0])).lines.compact_map { |line| JSON.parse(line)["sidecar"]? }.first["path"]
        store.delete("t/_delta_log/_sidecars/#{sidecar}")
        content = store.get(manifests[1])
        store.put(manifests[1], content[0, content.size // 2])
        (0_i64..2_i64).each { |v| store.delete(table.log.commit_path(v)) }
        H.rows(reopen(table, pool), pool).should eq(["0|s0", "1|s1", "2|s2"])
        table.log.read_checkpoint(3_i64).count(&.is_a?(D::AddAction)).should eq(3)
        table.log.list_checkpoints.should eq([3])
      end
    end

    it "notices that a commit was cut off within its commit information" do
      with_checked_pool do |pool|
        table = create(pool, appends: 3)
        path = table.log.commit_path(2_i64)
        content = table.log.store.get(path)
        String.new(content).lines.first.should start_with(%({"commitInfo"))
        [40, String.new(content).lines.first.bytesize - 1].each do |size|
          table.log.store.put(path, content[0, size])
          expect_raises(Arrow::Error) { reopen(table, pool) }
        end
        # The last line need not end with a newline.
        table.log.store.put(path, content[0, content.size - 1])
        reopen(table, pool).active_files.size.should eq(3)
      end
    end

    it "leaves no checksums of files that Hadoop wrote and that it replaces" do
      with_directory do |_, store|
        with_checked_pool do |pool|
          table = create(pool, appends: 1, store: store)
          # Hadoop's local file system refuses to read files that do not match these.
          sums = [table.log.checkpoint_path(1_i64), table.log.last_checkpoint_path].map(&.sub(/([^\/]+)\z/, ".\\1.crc"))
          sums.each { |path| store.put(path, "crc".to_slice) }
          table.checkpoint(pool: pool)
          sums.map { |path| store.exists?(path) }.should eq([false, false])
        end
      end
    end

    it "keeps pointing to the latest checkpoint" do
      with_checked_pool do |pool|
        table = create(pool, appends: 4)
        [3_i64, 2_i64].each { |v| table.checkpoint(v, pool: pool).version.should eq(v) }
        table.log.read_last_checkpoint.try(&.version).should eq(3)
        table.log.store.put(table.log.last_checkpoint_path, %({"version":77,"size":1}).to_slice)
        table.checkpoint(2_i64, pool: pool)
        table.log.read_last_checkpoint.try(&.version).should eq(2)
      end
    end

    it "keeps to classic checkpoints unless the table supports others" do
      with_checked_pool do |pool|
        table = create(pool, appends: 1)
        metadata = table.snapshot.metadata || raise "no metadata"
        commit_at(table, 2, 5_i64, [metadata.copy_with(configuration: {"delta.checkpointPolicy" => "v2"})] of D::DeltaAction)
        table.checkpoint(pool: pool)
        table.log.store.list("t/_delta_log/").count(&.ends_with?("#{"2".rjust(20, '0')}.checkpoint.parquet")).should eq(1)
      end
    end

    it "ignores files whose names are not versions" do
      with_checked_pool do |pool|
        table = create(pool, appends: 1)
        store = table.log.store
        nines = "9" * 20
        {"#{nines}.json", "#{nines}.checkpoint.parquet", "#{nines}.checkpoint.x.json", "#{nines}.#{nines}.compacted.json"}.each do |name|
          store.put("t/_delta_log/#{name}", "{}".to_slice)
        end
        reopen(table, pool).snapshot.version.should eq(1)
        table.log.list_versions.should eq([0, 1])
        store.put("t/_delta_log/_last_checkpoint", %({"version":1,"size":3,"parts":99999999999}).to_slice)
        reopen(table, pool).snapshot.version.should eq(1)
        store.put("t/_delta_log/_last_checkpoint", %({"version":9223372036854775807,"size":3}).to_slice)
        reopen(table, pool).snapshot.version.should eq(1)
      end
    end
  end

  describe "cleaning up the log" do
    it "leaves everything that recent versions need" do
      with_checked_pool do |pool|
        {"classic" => "classic", "v2" => "v2"}.each_value do |policy|
          table = create(pool, {"delta.checkpointPolicy" => policy})
          store = table.log.store
          today = Time.utc.at_beginning_of_day
          # One commit per day, the last of them today.
          (1..9).each { |i| H.append(table, FIELDS, [[i, "s"]], pool) }
          (0_i64..9_i64).each do |v|
            path = table.log.commit_path(v)
            store.put(path, String.new(store.get(path)).sub(/"timestamp":\d+/, %("timestamp":#{(today - (9 - v).days + 1.hour).to_unix_ms})).to_slice)
          end
          store.put("t/_delta_log/#{"2".rjust(20, '0')}.crc", "{}".to_slice)
          table.log.clean_up_log(5.days).should be_empty
          {2_i64, 3_i64, 6_i64}.each { |v| table.checkpoint(v, pool: pool) }
          table.log.compact_log(1_i64, 2_i64)
          table.log.compact_log(4_i64, 5_i64)
          store.put("t/_delta_log/_sidecars/unused.parquet", Bytes[1])
          before = log_files(table)
          rows = (4_i64..9_i64).map { |v| H.rows(reopen(table, pool, v), pool) }

          # Version 3 ends the day on which the retention begins.
          planned = table.log.clean_up_log(5.days, dry_run: true)
          log_files(table).should eq(before)
          deleted = table.log.clean_up_log(5.days)
          deleted.should eq(planned)
          (before - log_files(table)).should eq(deleted.sort)
          versions = ->(names : Array(String)) { names.compact_map(&.[0, 20].to_i64?).uniq!.sort! }
          versions.call(deleted).should eq([0, 1, 2])
          deleted.should contain("#{"2".rjust(20, '0')}.crc")
          deleted.any?(&.ends_with?(".compacted.json")).should be_true
          table.log.list_versions.should eq((3_i64..9_i64).to_a)
          (4_i64..9_i64).map { |v| H.rows(reopen(table, pool, v), pool) }.should eq(rows)
          expect_raises(D::VersionNotFoundError) { reopen(table, pool, 2_i64) }

          # Sidecars go once they have been unused for a day.
          store.exists?("t/_delta_log/_sidecars/unused.parquet").should be_true
          later = table.log.clean_up_log(9.days, now: Time.utc + 4.days)
          later.should contain("_sidecars/unused.parquet")
          (4_i64..9_i64).map { |v| H.rows(reopen(table, pool, v), pool) }.should eq(rows)
          H.append(reopen(table, pool), FIELDS, [[10, "s"]], pool)
        end
      end
    end

    it "does nothing without a checkpoint that can be read" do
      with_checked_pool do |pool|
        table = create(pool, {"delta.logRetentionDuration" => "interval 2 days"}, appends: 5)
        [2_i64, 4_i64].each { |v| table.checkpoint(v, pool: pool) }
        path = table.log.checkpoint_path(4_i64)
        table.log.store.put(path, table.log.store.get(path)[0, 100])
        table.log.clean_up_log(dry_run: true).should be_empty
        deleted = table.log.clean_up_log(now: Time.utc + 4.days)
        deleted.map(&.[0, 20].to_i64).should eq([0, 1])
        H.rows(reopen(table, pool), pool).size.should eq(5)
      end
    end
  end

  describe "how files are written" do
    it "follows the table properties for codec and pages" do
      with_checked_pool do |pool|
        table = create(pool, {"delta.parquet.compression.codec" => "SNAPPY", "delta.parquet.format.version" => "2.12.0"}, appends: 1)
        codec = ->(path : String) do
          footer = Arrow::Parquet::Reader.read_metadata(table.log.store, path)
          footer.row_groups[0].columns[0].codec
        end
        codec.call(table.log.data_file_path(table.active_files[0].path)).should eq(Arrow::Parquet::Compression::Snappy)
        table.checkpoint(pool: pool)
        codec.call(table.log.checkpoint_path(1_i64)).should eq(Arrow::Parquet::Compression::Snappy)
        # Options that the caller gives win.
        data = H.batch(FIELDS, [[1, "x"]], pool)
        table.append([data], pool: pool, options: Arrow::Parquet::WriterOptions.new(compression: Arrow::Parquet::Compression::Gzip))
        data.release
        codec.call(table.log.data_file_path(table.active_files.last.path)).should eq(Arrow::Parquet::Compression::Gzip)
        H.rows(reopen(table, pool), pool).should eq(["0|s0", "1|x"])
        {"delta.parquet.compression.codec" => "brotlix", "delta.parquet.format.version" => "3.0.0"}.each do |key, value|
          bad = create(pool, {key => value})
          expect_raises(Arrow::Error, key) { H.append(bad, FIELDS, [[1, "x"]], pool) }
        end
      end
    end
  end

  it "writes partition values for times as the protocol has them" do
    with_checked_pool do |pool|
      types = {"t" => Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC"), "n" => Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond), "d" => Arrow::DataType.date32}
      expected = {"t" => "2020-01-01T01:02:03.456000Z", "n" => "2020-01-01 01:02:03.456000", "d" => "2020-01-01"}
      types.each do |name, type|
        fields = [H.int("id"), H.field(name, type)]
        table = D::DeltaTable.create(ObjectStore::MemoryObjectStore.new, "t", Arrow::Schema.new(fields), pool: pool, partition_columns: [name])
        value = name == "d" ? 18_262_i64 : 1_577_840_523_456_000_i64
        H.append(table, fields, [[1, value]], pool)
        table.active_files[0].partition_values.should eq({name => expected[name]})
        # Files of earlier versions, which had a blank between date and time.
        file = table.active_files[0]
        old = D::AddAction.new(path: file.path, size: file.size, partition_values: {name => expected[name].sub('T', ' ')} of String => String?)
        table.log.commit(2_i64, [D::RemoveAction.new(old.path, 1_i64), old] of D::DeltaAction)
        fresh = reopen(table, pool)
        H.rows(fresh, pool).size.should eq(1)
        fresh.plan_scan(predicates: [Arrow::Predicate.eq(name, name == "d" ? 18_262 : value)]).file_count.should eq(1)
        fresh.plan_scan(predicates: [Arrow::Predicate.gt(name, name == "d" ? 18_262 : value)]).file_count.should eq(0)
        # The year 12024.
        far = name == "d" ? 3_671_000_i64 : 317_000_000_000_000_000_i64
        expect_raises(Arrow::UnsupportedError, /partition/) { H.append(table, fields, [[2, far]], pool) }
        expect_raises(Arrow::UnsupportedError, /partition/) { H.append(table, fields, [[2, name == "d" ? 2_147_483_647_i64 : Int64::MIN]], pool) }
      end
    end
  end

  it "keeps removed files for as long as vacuum is told to" do
    with_directory do |directory, store|
      with_checked_pool do |pool|
        table = create(pool, {"delta.deletedFileRetentionDuration" => "interval 1 second"}, appends: 2, store: store)
        path = table.active_files[0].path
        old = Time.utc - 30.days
        File.utime(old, old, File.join(directory, table.log.data_file_path(path)))
        table.log.remove_file(path)
        sleep 1.1.seconds
        # The checkpoint no longer knows of the removed file.
        table.checkpoint(pool: pool)
        table.vacuum(retention: 7.days).should be_empty
        table.vacuum(retention: 1.second).should eq([path])
      end
    end
  end

  it "only writes deletion vectors where they are enabled" do
    with_checked_pool do |pool|
      table = create(pool, {"delta.feature.deletionVectors" => "supported"}, appends: 1)
      expect_raises(D::Error, /delta.enableDeletionVectors/) { table.delete_where("id = 0", pool: pool, deletion_vectors: true) }
      table.set_properties({"delta.enableDeletionVectors" => "true"})
      H.append(table, FIELDS, [[5, "a"], [6, "b"]], pool)
      table.delete_where("id = 5", pool: pool, deletion_vectors: true).deletion_vectors.should eq(1)
      table.delete_where("id = 6", pool: pool, deletion_vectors: false).deletion_vectors.should eq(0)
    end
  end

  it "follows statistics that change while the file stays" do
    cache = D::DeltaTableCache.new
    first = D::AddAction.new(path: "f", size: 1_i64, stats: %({"numRecords":1}))
    cache.fetch_stats(first).try(&.num_records).should eq(1)
    cache.fetch_stats(first.copy_with(stats: %({"numRecords":2}))).try(&.num_records).should eq(2)
  end

  it "takes paths as relative to the table, also where they start with its name" do
    with_directory do |directory, store|
      with_checked_pool do |pool|
        fields = [H.int("id"), H.int("t")]
        table = D::DeltaTable.create(store, "t=1", Arrow::Schema.new(fields), partition_columns: ["t"], pool: pool)
        H.append(table, fields, [[1, 1]], pool)
        path = table.active_files[0].path
        path.should start_with("t=1/")
        # Another engine looks for it below the table.
        File.exists?(File.join(directory, "t=1", "t=1", File.basename(path))).should be_true

        # A copy like that of Spark, whose random directories may have the name of the table.
        table = create(pool, store: store)
        H.append(table, FIELDS, [[7, "a"]], pool)
        add = table.active_files[0]
        Dir.mkdir_p(File.join(directory, "t", "t"))
        moved = File.join(directory, "t", "t", "part.parquet")
        at = ->(location : String) { D::AddAction.new(path: location, size: add.size, data_change: true, stats: add.stats) }
        File.rename(File.join(directory, "t", add.path), moved)
        table.log.transact(D::CommitInfo.new("WRITE"), 0) { [add.to_remove(1_i64), at.call("t/part.parquet")] of D::DeltaAction }
        fresh = reopen(table, pool)
        H.rows(fresh, pool).should eq(["7|a"])
        fresh.vacuum(retention: 0.seconds).should be_empty
        File.exists?(moved).should be_true
        # An absolute path names the same file.
        fresh.log.transact(D::CommitInfo.new("WRITE"), 0) { [at.call("t/part.parquet").to_remove(1_i64), at.call("file://#{moved}")] of D::DeltaAction }
        H.rows(reopen(table, pool), pool).should eq(["7|a"])
        reopen(table, pool).vacuum(retention: 0.seconds).should be_empty
        # Neither is it removed when the path is one that the store cannot map.
        fresh.log.transact(D::CommitInfo.new("WRITE"), 0) { [at.call("file://#{moved}").to_remove(1_i64), at.call("s3://bucket/t/t/part.parquet")] of D::DeltaAction }
        reopen(table, pool).vacuum(retention: 0.seconds).should be_empty
        fresh.log.transact(D::CommitInfo.new("WRITE"), 0) { [at.call("s3://bucket/t/t/part.parquet").to_remove(1_i64), at.call("file://#{moved}")] of D::DeltaAction }
        # An absolute path may name a file of another table of the same store.
        other = File.join(directory, "other.parquet")
        File.copy(moved, other)
        fresh.log.transact(D::CommitInfo.new("WRITE"), 0) { [at.call("file://#{moved}").to_remove(1_i64), at.call("file://#{other}")] of D::DeltaAction }
        H.rows(reopen(table, pool), pool).should eq(["7|a"])
      end
    end
  end

  it "does not clean up the log in part before the version that checkpoint protection names" do
    with_checked_pool do |pool|
      table = create(pool, {"delta.feature.checkpointProtection" => "supported", "delta.requireCheckpointProtectionBeforeVersion" => "4"}, appends: 3)
      table.checkpoint(pool: pool)
      later = Time.utc + 60.days
      table.log.clean_up_log(now: later).should be_empty
      2.times { |i| H.append(table, FIELDS, [[i, "x"]], pool) }
      table.checkpoint(pool: pool)
      table.log.clean_up_log(now: later).should_not be_empty
      H.rows(reopen(table, pool), pool).size.should eq(5)
    end
  end

  it "does not trust a checkpoint that does not tell the protocol" do
    with_checked_pool do |pool|
      table = create(pool, appends: 2)
      table.checkpoint(pool: pool)
      path = table.log.checkpoint_path(2)
      actions = table.log.read_checkpoint(2).reject(D::ProtocolAction)
      table.log.store.put(path, D::CheckpointCodec.encode(actions, Arrow::Parquet::Compression::Snappy))
      {nil, 2_i64}.each { |version| reopen(table, pool, version).snapshot.protocol.should_not be_nil }
      # Without the commits, the features that the table needs are not known.
      table.log.store.delete(table.log.commit_path(0))
      expect_raises(D::VersionNotFoundError, /no protocol/) { reopen(table, pool) }
    end
  end
end
