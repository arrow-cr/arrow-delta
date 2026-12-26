require "./spec_helper"

private alias H = TableHelpers

private FIELDS = [H.int("id"), H.text("s"), H.int("p")]

private MODES = {
  "copy-on-write"           => {} of String => String,
  "deletion vectors"        => {"delta.enableDeletionVectors" => "true"},
  "tracked, mapped vectors" => {"delta.enableDeletionVectors" => "true", "delta.enableRowTracking" => "true", "delta.enableChangeDataFeed" => "true", "delta.columnMapping.mode" => "id"},
}

private def create(pool, config, rows = (0...6).map { |i| [i, "s#{i}", i % 2] }, partitioned = false)
  store = ObjectStore::MemoryObjectStore.new
  table = Arrow::Delta::DeltaTable.create(store, "t", Arrow::Schema.new(FIELDS), pool: pool, configuration: config, partition_columns: partitioned ? ["p"] : [] of String)
  H.append(table, FIELDS, rows, pool) unless rows.empty?
  table
end

describe "Delta row changes" do
  MODES.each do |mode, config|
    describe mode do
      it "deletes rows by SQL and by predicate" do
        with_checked_pool do |pool|
          table = create(pool, config)
          result = table.delete_where("s = 's1' OR id > 4", pool: pool)
          result.deleted.should eq(2)
          result.version.should eq(2)
          H.rows(table, pool, ["id"]).should eq(%w[0 2 3 4])
          table.delete_where(Arrow::Predicate.eq("id", 2_i64), pool: pool).deleted.should eq(1)
          # Rows deleted before are neither counted nor touched again.
          table.delete_where("id <= 3", pool: pool).deleted.should eq(2)
          H.rows(table, pool, ["id"]).should eq(%w[4])
          table.delete_where("id = 77", pool: pool).version.should be_nil
          table.delete_where(pool: pool).deleted.should eq(1)
          H.rows(table, pool).should be_empty
          H.rows(Arrow::Delta::DeltaTable.open(table.log.store, "t", version: 1_i64), pool, ["id"]).size.should eq(6)
        end
      end

      it "updates rows from their old values" do
        with_checked_pool do |pool|
          table = create(pool, config)
          result = table.update({"id" => "id + 100", "s" => "concat(s, '-', id)"}, where: "id % 2 = 0", pool: pool)
          result.updated.should eq(3)
          H.rows(table, pool).should eq(["100|s0-0|0", "102|s2-2|0", "104|s4-4|0", "1|s1|1", "3|s3|1", "5|s5|1"])
          expect_raises(Arrow::Error, /missing/i) { table.update({"missing" => "1"}, pool: pool) }
          expect_raises(Arrow::Delta::ExpressionError) { table.update({"id" => "1 +"}, pool: pool) }
          expect_raises(Arrow::Delta::ExpressionError, /cast/i) { table.update({"id" => "s"}, pool: pool) }
        end
      end

      it "moves updated rows to other partitions" do
        with_checked_pool do |pool|
          table = create(pool, config, partitioned: true)
          table.update({"p" => "7"}, where: "id IN (1, 2)", pool: pool).updated.should eq(2)
          H.rows(table, pool, ["id", "p"]).should eq(["0|0", "1|7", "2|7", "3|1", "4|0", "5|1"])
          H.rows(table, pool, ["id"], [Arrow::Predicate.eq("p", 7_i64)]).should eq(%w[1 2])
          # Whole partitions go without reading their files.
          result = table.delete_where("p = 7", pool: pool)
          result.deleted.should eq(2)
          result.files_added.should eq(0)
        end
      end

      it "merges by the first clause that applies" do
        with_checked_pool do |pool|
          table = create(pool, config)
          source = H.batch([H.int("id"), H.text("s"), H.text("op")], [[1, "new1", "d"], [2, "new2", "u"], [3, "new3", nil], [50, "new50", "u"], [51, "no", "d"], [nil, "null", "u"]], pool)
          result = table.merge(source, on: "t.id = s.id", target_alias: "t", source_alias: "s", pool: pool) do |merge|
            merge.when_matched_delete("s.op = 'd'")
            merge.when_matched_update({"s" => "concat(t.s, '>', s.s)"}, "s.op = 'u'")
            merge.when_not_matched_insert({"id" => "s.id", "s" => "s.s", "p" => "9"}, "s.op <> 'd'")
            merge.when_not_matched_by_source_update({"p" => "-1"}, "t.id = 5")
            merge.when_not_matched_by_source_delete("t.id = 4")
          end
          source.release
          {result.deleted, result.updated, result.inserted}.should eq({2, 2, 2})
          H.rows(table, pool).should eq(["0|s0|0", "2|s2>new2|0", "3|s3|1", "50|new50|9", "5|s5|-1", "∅|null|9"])
        end
      end

      it "upserts all columns" do
        with_checked_pool do |pool|
          table = create(pool, config)
          source = H.batch(FIELDS, [[5, "five", 1], [6, "six", 0]], pool)
          table.merge(source, on: "target.id = source.id AND target.p = source.p", pool: pool) { |merge| merge.when_matched_update_all.when_not_matched_insert_all }
          source.release
          H.rows(table, pool, ["id", "s"]).last(2).should eq(["5|five", "6|six"])
          table.snapshot.version.should eq(2)
        end
      end

      it "refuses merges in which several source rows change one target row" do
        with_checked_pool do |pool|
          table = create(pool, config)
          source = H.batch(FIELDS, [[5, "a", 1], [5, "b", 1]], pool)
          expect_raises(Arrow::Delta::Error, /rows 0 and 1 both match/) do
            table.merge(source, on: "target.id = source.id", pool: pool, &.when_matched_update_all)
          end
          # Deleting twice is not ambiguous.
          table.merge(source, on: "target.id = source.id", pool: pool, &.when_matched_delete).deleted.should eq(1)
          source.release
        end
      end
    end
  end

  it "stores deletion vectors inline or in files, with intact checksums" do
    with_checked_pool do |pool|
      {false, true}.each do |inline|
        table = create(pool, MODES["deletion vectors"], (0...5000).map { |i| [i, "x", 0] })
        table.delete_where("id % 3 = 0", pool: pool, inline_vectors: inline).deletion_vectors.should eq(1)
        vector = table.active_files[0].deletion_vector || fail("no deletion vector")
        vector.storage_type.should eq(inline ? "i" : "u")
        vector.cardinality.should eq(1667)
        table.delete_where("id % 3 = 1", pool: pool, inline_vectors: inline)
        H.rows(table, pool).size.should eq(1666)
        # Bounds may be wider than the remaining rows now, and say so.
        (table.active_files[0].stats || "").should contain(%("tightBounds":false))
        next if inline
        table.log.store.list("t/").select(&.ends_with?(".bin")).each do |file|
          bytes = table.log.store.get(file)
          bytes[bytes.size - 6] ^= 1
          table.log.store.put(file, bytes)
        end
        expect_raises(Arrow::Error, /checksum/i) { table.read_batches(pool: pool) }
      end
    end
  end

  it "rewrites files on demand although vectors are enabled" do
    with_checked_pool do |pool|
      table = create(pool, MODES["deletion vectors"])
      result = table.delete_where("id = 1", pool: pool, deletion_vectors: false)
      {result.deletion_vectors, result.copied, result.files_added}.should eq({0, 5, 1})
      expect_raises(Arrow::Error, /deletion/i) { create(pool, MODES["copy-on-write"]).delete_where("id = 1", pool: pool, deletion_vectors: true) }
    end
  end

  it "keeps row ids of rows it moves" do
    with_checked_pool do |pool|
      {false, true}.each do |vectors|
        table = create(pool, {"delta.enableRowTracking" => "true", "delta.enableDeletionVectors" => vectors.to_s})
        ids = configuration_columns(table)
        table.update({"s" => "'u'"}, where: "id = 4", pool: pool)
        table.optimize(pool: pool)
        H.append(table, FIELDS, [[6, "s6", 0]], pool)
        add = table.active_files.find! { |a| (a.stats || "").includes?(%("numRecords":6)) }
        stored = Arrow::Parquet::Reader.read_all(table.log.store, "t/#{add.path}", pool: pool)
        # Rows without a stored version have that of their file.
        rows = H.rows(stored, ["id", ids[0], ids[1]]).map(&.sub("∅", add.default_row_commit_version.to_s))
        rows.should eq((0..5).map { |i| i == 4 ? "4|4|2" : "#{i}|#{i}|1" })
        marks = table.snapshot.domains["delta.rowTracking"].configuration
        table.active_files.max_of { |a| a.base_row_id || -1_i64 }.should be > 5
        JSON.parse(marks)["rowIdHighWaterMark"].as_i64.should be >= 6
      end
    end
  end
end

private def configuration_columns(table) : {String, String}
  config = H.configuration(table)
  {config[Arrow::Delta::Alteration::ROW_ID_COLUMN], config[Arrow::Delta::Alteration::ROW_VERSION_COLUMN]}
end
