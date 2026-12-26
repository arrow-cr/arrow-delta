require "./spec_helper"

private alias H = TableHelpers

private FIXTURES = ObjectStore::LocalObjectStore.new(root: File.join(__DIR__, "fixtures"))

# Copy of a fixture that may be written to.
private def copy(name : String) : ObjectStore::MemoryObjectStore
  store = ObjectStore::MemoryObjectStore.new
  FIXTURES.list("#{name}/").each { |path| store.put(path, FIXTURES.get(path)) }
  store
end

private class FailingStream
  include Arrow::BatchStream
  getter schema : Arrow::Schema

  def initialize(@batch : Arrow::RecordBatch)
    @schema = @batch.schema
  end

  def next_batch : Arrow::RecordBatch?
    @batch
  end

  def close : Nil
  end
end

describe "Delta column mapping" do
  it "reads a Spark table that maps columns by Parquet field id" do
    # id mapping, renamed, dropped and re-added columns, INT96 timestamps, deletion vectors.
    with_checked_pool do |pool|
      table = Arrow::Delta::DeltaTable.open(FIXTURES, "spark_mapped", pool: pool)
      table.schema.fields.map(&.name).should eq(%w[id ts label p amount])
      H.rows(table, pool).should eq([
        "0|2024-01-01 00:00:00.123456|n0|0|∅", "1|2024-01-02 00:00:00.123456|n1|1|∅", "3|2024-01-04 00:00:00.123456|upd|1|∅",
        "4|2024-01-05 00:00:00.123456|n4|0|∅", "6|2024-01-07 00:00:00.123456|n6|0|∅", "7|2024-01-08 00:00:00.123456|n7|1|∅",
        "8|2300-01-01 00:00:00|new|1|80",
      ])
      H.rows(table, pool, ["label"], [Arrow::Predicate.gt("id", 7_i64)]).should contain("new")
      old = Arrow::Delta::DeltaTable.open(FIXTURES, "spark_mapped", version: 1_i64, pool: pool)
      H.rows(old, pool, ["name", "amount"]).first(2).should eq(["n0|0.00", "n1|1.25"])
      table.read_batches(projection: [4, 0], pool: pool).tap(&.first.schema.fields.map(&.name).should(eq(%w[amount id]))).each(&.release)
    end
  end

  it "goes on writing a Spark table in id mode" do
    with_checked_pool do |pool|
      store = copy("spark_mapped")
      table = Arrow::Delta::DeltaTable.open(store, "spark_mapped", pool: pool)
      table.delete_where("id < 7 AND ts < timestamp'2024-01-06 00:00:00'", pool: pool).deleted.should eq(4)
      table.update({"amount" => "id * 2"}, where: "label = 'n7'", pool: pool)
      H.append(table, table.schema.fields, [[9, 1, "ours", 1, 5]], pool)
      H.rows(table, pool, ["id", "amount"]).should eq(["6|∅", "7|14", "8|80", "9|5"])
      path = "spark_mapped/#{table.active_files.last.path}"
      ids = Arrow::Parquet::Reader.read_metadata(store, path).tree.fields.map(&.field_id)
      ids.should_not contain(nil)
    end
  end

  it "ignores the names of columns in id mode, and refuses files without ids" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      fields = [H.int("a"), H.int("b")]
      table = Arrow::Delta::DeltaTable.create(store, "t", Arrow::Schema.new(fields), pool: pool, configuration: {"delta.columnMapping.mode" => "id"})
      H.append(table, fields, [[1, 2]], pool)
      add = table.active_files[0]
      # Names that look right must not be used, and nulls would hide data.
      physical = Arrow::Delta::ColumnLayout.new(table.schema, table.snapshot.metadata).stored
      plain = H.batch(physical.fields.map { |f| Arrow::Field.new(f.name, f.data_type) }, [[3, 4]], pool)
      Arrow::Dataset::ParquetIO.write_batches(store, "t/plain.parquet", plain.schema, [plain], pool: pool)
      plain.release
      table.log.commit(2_i64, [Arrow::Delta::AddAction.new(path: "plain.parquet", size: store.head_size("t/plain.parquet"), modification_time: 0_i64, data_change: true)] of Arrow::Delta::DeltaAction)
      table.refresh
      expect_raises(Arrow::Error, /no field IDs/) { H.rows(table, pool) }
      add.path.should_not eq("plain.parquet")
    end
  end

  {"name", "id"}.each do |mode|
    it "renames, drops and adds columns in #{mode} mode" do
      with_checked_pool do |pool|
        store = ObjectStore::MemoryObjectStore.new
        fields = [H.int("a"), H.int("b"), H.text("c")]
        table = Arrow::Delta::DeltaTable.create(store, "t", Arrow::Schema.new(fields), pool: pool, configuration: {"delta.columnMapping.mode" => mode})
        H.append(table, fields, [[1, 10, "x"]], pool)
        table.rename_column("a", "with space, and (more)")
        table.drop_columns(["b"])
        table.add_columns([H.int("b")])
        H.append(table, table.schema.fields, [[2, "y", 20]], pool)
        H.rows(table, pool, ["with space, and (more)", "c", "b"]).should eq(["1|x|∅", "2|y|20"])
        table.rename_column("c", "a")
        H.rows(table, pool, ["a", "b"], [Arrow::Predicate.eq("a", "y")]).should contain("y|20")
        # Older versions keep their columns.
        H.rows(Arrow::Delta::DeltaTable.open(store, "t", version: 1_i64), pool).should eq(["1|10|x"])
        config = H.configuration(table)
        config["delta.columnMapping.maxColumnId"].should eq("4")
      end
    end
  end

  it "turns mapping on for existing tables, whose files stay" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      fields = [H.int("a"), H.int("b")]
      table = Arrow::Delta::DeltaTable.create(store, "t", Arrow::Schema.new(fields), pool: pool, partition_columns: ["b"])
      H.append(table, fields, [[1, 10]], pool)
      expect_raises(Arrow::Error, /mapping/) { table.rename_column("a", "z") }
      expect_raises(Arrow::Error, /mapping/) { table.set_properties({"delta.columnMapping.mode" => "id"}) }
      table.set_properties({"delta.columnMapping.mode" => "name"})
      table.rename_column("a", "z")
      table.rename_column("b", "part")
      H.append(table, table.schema.fields, [[2, 20]], pool)
      H.rows(table, pool, ["z", "part"], [Arrow::Predicate.gte("part", 10_i64)]).should eq(["1|10", "2|20"])
    end
  end

  it "releases a batch that does not fit the table schema" do
    with_checked_pool do |pool|
      column = Arrow::Int64Array.from_nullable([1_i64, nil], pool: pool)
      batch = Arrow::RecordBatch.new(Arrow::Schema.new([H.int("physical")]), [column] of Arrow::ColumnArray)
      stream = Arrow::Delta::ColumnLayout::Stream.new(FailingStream.new(batch), Arrow::Schema.new([H.int("logical", nullable: false)]), pool)
      expect_raises(Arrow::Error) { stream.next_batch }
    end
  end

  it "reads columns whose type was widened" do
    with_checked_pool do |pool|
      table = Arrow::Delta::DeltaTable.open(FIXTURES, "spark_widened", pool: pool)
      expected = ["1|1.5|2024-02-29 00:00:00|12.3400|7.0", "5000000000|2.25|2024-03-01 12:00:00|5.4321|0.5", "∅|∅|∅|∅|∅"]
      H.rows(table, pool).should eq(expected)
      # Predicates in the new type meet statistics and pages in the old one.
      {Arrow::Predicate.eq("a", 1_i64), Arrow::Predicate.eq("b", 1.5), Arrow::Predicate.lt("d", 1_234_567_i128), Arrow::Predicate.gt("e", 6.5)}.each do |pred|
        H.rows(table, pool, predicates: [pred]).should contain(expected[0])
      end
      store = copy("spark_widened")
      table = Arrow::Delta::DeltaTable.open(store, "spark_widened", pool: pool)
      table.optimize(pool: pool).files_added.should eq(1)
      H.rows(table, pool).should eq(expected)
    end
  end
end
