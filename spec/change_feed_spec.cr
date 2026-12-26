require "./spec_helper"

private alias H = TableHelpers

private FIELDS = [H.int("id"), H.text("s")]

private def create(pool, config)
  table = Arrow::Delta::DeltaTable.create(ObjectStore::MemoryObjectStore.new, "t", Arrow::Schema.new(FIELDS), pool: pool, configuration: {"delta.enableChangeDataFeed" => "true"}.merge(config))
  H.append(table, FIELDS, [[1, "a"], [2, "b"], [3, "c"]], pool)
  table
end

private def feed(table, first, last, pool) : Array(String)
  H.rows(table.change_feed(first.to_i64, last.try(&.to_i64), pool: pool).collect_batches, ["id", "s", "_change_type", "_commit_version"])
end

describe "Delta change data feed" do
  { {} of String => String, {"delta.enableDeletionVectors" => "true"}, {"delta.columnMapping.mode" => "name", "delta.enableDeletionVectors" => "true"} }.each do |config|
    it "reports every changed row once with #{config.keys}" do
      with_checked_pool do |pool|
        table = create(pool, config)
        table.update({"s" => "upper(s)"}, where: "id = 1", pool: pool)
        table.delete_where("id = 2", pool: pool)
        source = H.batch(FIELDS, [[3, "m"], [4, "n"]], pool)
        table.merge(source, on: "target.id = source.id", pool: pool) { |merge| merge.when_matched_update_all.when_not_matched_insert_all }
        source.release
        table.optimize(pool: pool)
        table.delete_where(pool: pool)
        feed(table, 1, 1, pool).should eq(["1|a|insert|1", "2|b|insert|1", "3|c|insert|1"])
        feed(table, 2, 2, pool).should eq(["1|A|update_postimage|2", "1|a|update_preimage|2"])
        feed(table, 3, 3, pool).should eq(["2|b|delete|3"])
        feed(table, 4, 4, pool).should eq(["3|c|update_preimage|4", "3|m|update_postimage|4", "4|n|insert|4"])
        feed(table, 5, 5, pool).should be_empty
        feed(table, 6, nil, pool).should eq(["1|A|delete|6", "3|m|delete|6", "4|n|delete|6"])
        feed(table, 0, nil, pool).size.should eq(12)
      end
    end
  end

  it "adds commit timestamps and projects columns" do
    with_checked_pool do |pool|
      table = create(pool, {"delta.enableInCommitTimestamps" => "true"})
      stream = table.change_feed(1_i64, columns: ["s"], pool: pool)
      stream.schema.fields.map(&.name).should eq(%w[s _change_type _commit_version _commit_timestamp])
      batches = stream.collect_batches
      time = H.commit(table, 1)[0]["commitInfo"]["inCommitTimestamp"].as_i64
      batches[0]["_commit_timestamp"].as(Arrow::Int64Array).values_ptr[0].should eq(time * 1000)
      H.rows(batches, ["s"]).should eq(%w[a b c])
    end
  end

  it "keeps change data out of ordinary reads" do
    with_checked_pool do |pool|
      table = create(pool, {} of String => String)
      table.update({"s" => "'x'"}, pool: pool)
      table.schema.fields.map(&.name).should eq(%w[id s])
      H.rows(table, pool).should eq(["1|x", "2|x", "3|x"])
    end
  end

  it "refuses ranges without change data" do
    with_checked_pool do |pool|
      table = Arrow::Delta::DeltaTable.create(ObjectStore::MemoryObjectStore.new, "t", Arrow::Schema.new(FIELDS), pool: pool)
      H.append(table, FIELDS, [[1, "a"]], pool)
      table.set_properties({"delta.enableChangeDataFeed" => "true"})
      table.delete_where("id = 1", pool: pool)
      feed(table, 2, nil, pool).should eq(["1|a|delete|3"])
      expect_raises(Arrow::Delta::Error, /change/i) { feed(table, 0, nil, pool) }
      expect_raises(ArgumentError) { feed(table, 3, 2, pool) }
      expect_raises(Arrow::Delta::VersionNotFoundError) { feed(table, 2, 9, pool) }
    end
  end

  it "reads the changes Spark recorded" do
    with_checked_pool do |pool|
      table = Arrow::Delta::DeltaTable.open(ObjectStore::LocalObjectStore.new(root: File.join(__DIR__, "fixtures")), "spark_mapped", pool: pool)
      changes = H.rows(table.change_feed(2_i64, pool: pool).collect_batches, ["id", "label", "_change_type", "_commit_version"])
      changes.should eq(["2|n2|delete|2", "3|n3|update_preimage|7", "3|upd|update_postimage|7", "5|n5|delete|2", "8|new|insert|6"])
    end
  end
end
