require "./spec_helper"

private alias H = TableHelpers

private def create(pool, fields, config = {} of String => String, partition_columns = [] of String)
  Arrow::Delta::DeltaTable.create(ObjectStore::MemoryObjectStore.new, "t", Arrow::Schema.new(fields), pool: pool, configuration: config, partition_columns: partition_columns)
end

private def violation(constraint : String, &) : Nil
  error = expect_raises(Arrow::Delta::ConstraintViolationError) { yield }
  error.constraint.should eq(constraint)
end

describe "Delta write rules" do
  it "enforces CHECK constraints on every kind of write" do
    with_checked_pool do |pool|
      fields = [H.int("id"), H.text("s")]
      table = create(pool, fields)
      H.append(table, fields, [[1, "a"]], pool)
      table.add_constraint("positive", "id > 0 AND length(s) < 5", pool: pool)
      violation("positive") { H.append(table, fields, [[2, "b"], [-1, "c"]], pool) }
      violation("positive") { table.update({"id" => "id - 1"}, pool: pool) }
      source = H.batch(fields, [[5, "too long"]], pool)
      violation("positive") { table.merge(source, on: "target.id = source.id", pool: pool, &.when_not_matched_insert_all) }
      violation("positive") { table.overwrite([source], pool: pool) }
      source.release
      # A constraint has to hold, so an unknown result violates it.
      violation("positive") { H.append(table, fields, [[nil, "c"]], pool) }
      table.log.store.list("t/").count(&.ends_with?(".parquet")).should eq(1)
      violation("strict") { table.add_constraint("strict", "id > 1", pool: pool) }
      expect_raises(Arrow::Delta::Error, /already has/) { table.add_constraint("POSITIVE", "id > 1", pool: pool) }
      table.drop_constraint("positive")
      H.append(table, fields, [[-1, "long enough"]], pool)
      H.rows(table, pool, ["id"]).should eq(["-1", "1"])
    end
  end

  it "says which stored expression it cannot evaluate" do
    with_checked_pool do |pool|
      fields = [H.int("id")]
      table = create(pool, fields, {"delta.constraints.odd" => "my_udf(id) > 3"})
      error = expect_raises(Arrow::Delta::ExpressionError, /my_udf/) { H.append(table, fields, [[1]], pool) }
      error.expression.should eq("my_udf(id) > 3")
      H.rows(table, pool).should be_empty
    end
  end

  it "enforces column invariants and NOT NULL" do
    with_checked_pool do |pool|
      fields = [H.int("id", nullable: false), H.int("n", metadata: {"delta.invariants" => %({"expression":{"expression":"n < 10"}})})]
      table = create(pool, fields)
      loose = [H.int("id"), H.int("n")]
      H.append(table, loose, [[1, 9]], pool)
      violation("n") { H.append(table, loose, [[1, 10]], pool) }
      expect_raises(Arrow::Error, /null/i) { H.append(table, loose, [[nil, 1]], pool) }
      expect_raises(Arrow::SchemaError, /"id"/) { H.append(table, [loose[1]], [[1]], pool) }
      violation("id") { table.update({"id" => "NULL"}, pool: pool) }
      H.rows(table, pool).should eq(["1|9"])
    end
  end

  it "computes generated columns and checks given values" do
    with_checked_pool do |pool|
      fields = [H.int("id"), H.field("day", Arrow::DataType.date32, {"delta.generationExpression" => "CAST(ts AS DATE)"}), H.field("ts", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC"))]
      table = create(pool, fields, partition_columns: ["day"])
      given = [fields[0], fields[2]]
      H.append(table, given, [[1, 86_400_000_000_i64 * 3 + 5], [2, -1]], pool)
      H.rows(table, pool, ["id", "day"]).should eq(["1|1970-01-04", "2|1969-12-31"])
      H.append(table, fields, [[3, 0, 5]], pool)
      expect_raises(Arrow::Delta::ConstraintViolationError, /day/) { H.append(table, fields, [[3, 1, 5]], pool) }
      # Updates carry generated columns along, here into another partition.
      table.update({"ts" => "timestamp'2024-05-06 07:08:09'"}, where: "id = 1", pool: pool)
      H.rows(table, pool, ["id", "day"]).should eq(["1|2024-05-06", "2|1969-12-31", "3|1970-01-01"])
    end
  end

  it "hands out identity values and records how far it got" do
    with_checked_pool do |pool|
      identity = {"delta.identity.start" => "10", "delta.identity.step" => "5", "delta.identity.allowExplicitInsert" => "false"}
      fields = [H.int("key", metadata: identity), H.text("s")]
      table = create(pool, fields)
      2.times { H.append(table, [fields[1]], [["a"], ["b"]], pool) }
      H.rows(table, pool, ["key"]).should eq(%w[10 15 20 25])
      (table.snapshot.metadata.try(&.schema_string) || "").should match(/"delta\.identity\.highWaterMark":"?25/)
      expect_raises(Arrow::Delta::Error, /key/) { H.append(table, fields, [[1, "c"]], pool) }
      expect_raises(Arrow::Delta::Error, /key/) { table.update({"key" => "1"}, pool: pool) }
      source = H.batch([H.text("s")], [["m"]], pool)
      table.merge(source, on: "target.s = source.s", pool: pool) { |merge| merge.when_not_matched_insert({"s" => "source.s"}) }
      source.release
      H.rows(table, pool, ["key", "s"]).last.should eq("30|m")

      open = create(pool, [H.int("key", metadata: identity.merge({"delta.identity.allowExplicitInsert" => "true"})), fields[1]])
      H.append(open, fields, [[1000, "c"]], pool)
      H.append(open, [fields[1]], [["d"]], pool)
      H.rows(open, pool, ["key"]).should eq(%w[10 1000])
    end
  end

  it "fills in column defaults" do
    with_checked_pool do |pool|
      fields = [H.int("id"), H.int("n"), H.text("s")]
      table = create(pool, fields)
      table.set_column_default("n", "40 + 2")
      H.append(table, [fields[0]], [[1]], pool)
      H.append(table, fields, [[2, nil, "x"]], pool)
      source = H.batch([H.int("id")], [[3]], pool)
      table.merge(source, on: "target.id = source.id", pool: pool) { |merge| merge.when_not_matched_insert({"id" => "source.id", "s" => "'m'"}) }
      source.release
      table.update({"n" => "DEFAULT"}, where: "id = 2", pool: pool)
      H.rows(table, pool).should eq(["1|42|∅", "2|42|x", "3|42|m"])
      expect_raises(Arrow::Delta::ExpressionError) { table.set_column_default("n", "id + 1") }
      table.set_column_default("n", nil)
      H.append(table, [fields[0]], [[4]], pool)
      H.rows(table, pool).last.should eq("4|∅|∅")
    end
  end

  it "stores nanosecond timestamps as microseconds or refuses them" do
    with_checked_pool do |pool|
      nanos = [H.field("t", Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC"))]
      store = ObjectStore::MemoryObjectStore.new
      exact = Arrow::RecordBatch.new(Arrow::Schema.new(nanos), [Arrow::Int64Array.from_values([1_500_000_001_234_567_000_i64], pool: pool, data_type: nanos[0].data_type)] of Arrow::ColumnArray)
      table = Arrow::Delta::DeltaTable.create(store, "t", exact.schema, pool: pool)
      table.append([exact], pool: pool)
      exact.release
      H.rows(table, pool).should eq(["2017-07-14 02:40:01.234567"])
      file = Arrow::Parquet::Reader.read_metadata(store, "t/#{table.active_files[0].path}").to_arrow_schema
      file[0].data_type.time_unit.should eq(Arrow::TimeUnit::Microsecond)
      fine = Arrow::RecordBatch.new(Arrow::Schema.new(nanos), [Arrow::Int64Array.from_values([1_i64], pool: pool, data_type: nanos[0].data_type)] of Arrow::ColumnArray)
      expect_raises(Arrow::Error, /microsecond/i) { table.append([fine], pool: pool) }
      fine.release
    end
  end

  it "refuses the same table changes other engines refuse" do
    with_checked_pool do |pool|
      fields = [H.int("id"), H.int("double", metadata: {"delta.generationExpression" => "id * 2"}), H.text("s")]
      table = create(pool, fields, {"delta.columnMapping.mode" => "name"})
      table.add_constraint("short", "length(s) < 9", pool: pool)
      expect_raises(Arrow::Error, /double/) { table.rename_column("id", "key") }
      expect_raises(Arrow::Error, /short/) { table.drop_columns(["s"]) }
      expect_raises(Arrow::Error) { table.drop_columns(["nope"]) }
      expect_raises(Arrow::Error) { table.add_columns([H.int("S")]) }
      table.set_properties({"delta.appendOnly" => "true"})
      H.append(table, [fields[0], fields[2]], [[1, "a"]], pool)
      expect_raises(Arrow::Error, /append/i) { table.delete_where("id = 1", pool: pool) }
      expect_raises(Arrow::Error, /append/i) { table.update({"id" => "2"}, pool: pool) }
      table.unset_properties(["delta.appendOnly"])
      table.delete_where("double = 2", pool: pool).deleted.should eq(1)
    end
  end
end
