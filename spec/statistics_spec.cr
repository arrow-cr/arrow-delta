require "./spec_helper"

private alias H = TableHelpers
private alias P = Arrow::Predicate

private DECIMAL = H.field("d", Arrow::DataType.decimal128(20, 2))

private def stats(table, index = 0) : JSON::Any
  JSON.parse(table.active_files[index].stats || "null")
end

private def create(pool, fields, rows, partition_columns = [] of String, config = {} of String => String)
  table = Arrow::Delta::DeltaTable.create(ObjectStore::MemoryObjectStore.new, "t", Arrow::Schema.new(fields), pool: pool, partition_columns: partition_columns, configuration: config)
  rows.each { |row| H.append(table, fields, [row], pool) }
  table
end

private def files(table, pred : P) : Int32
  table.plan_scan(predicates: [pred]).file_count
end

describe "Delta file statistics" do
  it "claims no counts that table statistics do not know" do
    type = Arrow::DataType.float64
    schema = Arrow::Schema.new([Arrow::Field.new("x", type), Arrow::Field.new("y", type)])
    known = Arrow::Stats::ColumnStats.new(null_count: 1_i64, min: 1.0, max: 2.0, nan_count: 0_i64)
    unknown = Arrow::Stats::ColumnStats.reported(type, min: 1.0, max: 2.0, null_count: nil)
    stats = JSON.parse(Arrow::Delta::DeltaFileStats.from_table_stats(schema, Arrow::Stats::TableStats.new(5_i64, {"x" => known, "y" => unknown})).to_json)
    stats["nullCount"].should eq({"x" => 1})
    stats["minValues"].should eq({"x" => 1.0, "y" => 1.0})
    stats["maxValues"].should eq({"x" => 2.0})
  end

  it "leaves the maximum out if a column holds NaN" do
    with_checked_pool do |pool|
      fields = [H.int("id"), H.field("f", Arrow::DataType.float64)]
      table = Arrow::Delta::DeltaTable.create(ObjectStore::MemoryObjectStore.new, "t", Arrow::Schema.new(fields), pool: pool)
      H.append(table, fields, [[1, 1.0], [2, Float64::NAN], [3, 2.0]], pool)
      json = stats(table)
      json["minValues"]["f"].as_f.should eq(1.0)
      json["maxValues"]["f"]?.should be_nil
      json["maxValues"]["id"].should eq(3)
      # Engines that order NaN above all numbers have to find the row.
      files(table, P.gt("f", 5.0)).should eq(1)
      files(table, P.lt("f", 0.5)).should eq(0)
      files(table, P.neq("f", 1.0)).should eq(1)
    end
  end

  it "writes exact decimal bounds and compares them by value" do
    with_checked_pool do |pool|
      table = create(pool, [DECIMAL], [[123456789012345678_i128], [-150_i128], [250_i128]])
      raw = table.active_files.map { |add| add.stats || "" }.join
      raw.should contain(%("maxValues":{"d":1234567890123456.78}))
      raw.should contain(%("minValues":{"d":-1.50}))
      # Int128 literals are unscaled, all others plain numbers.
      files(table, P.gt("d", 250_i128)).should eq(1)
      files(table, P.gte("d", 2.5)).should eq(2)
      files(table, P.lt("d", 2_i64)).should eq(1)
      files(table, P.eq("d", -1.5)).should eq(1)
      files(table, P.in_list("d", [2.5_f64, 7.0_f64])).should eq(1)
      H.rows(table, pool, predicates: [P.eq("d", 2.5)]).should eq(["2.50"])
    end
  end

  it "compares decimal partition values with numbers by value" do
    with_checked_pool do |pool|
      table = create(pool, [H.int("id"), DECIMAL], [[1, 150_i128], [2, 250_i128], [3, nil]], ["d"])
      {P.eq("d", 1.5) => 1, P.gt("d", 1.75) => 1, P.lte("d", 2.5) => 2, P.eq("d", 1.0) => 0, P.gt("d", 1_i64) => 2, P.eq("d", 250_i128) => 1, P.is_null("d") => 1}.each do |pred, expected|
        files(table, pred).should eq(expected)
      end
      H.rows(table, pool, ["id"], [P.gt("d", 1.75)]).should eq(["2"])
    end
  end

  it "shortens long strings to valid bounds" do
    with_checked_pool do |pool|
      long = "ß" * 500
      table = create(pool, [H.text("s")], [[long], ["a"]])
      bounds = table.active_files.map { |add| JSON.parse(add.stats || "")["maxValues"]["s"].as_s }.max_by(&.size)
      bounds.size.should be < 200
      (bounds > long).should be_true
      files(table, P.eq("s", long)).should eq(1)
      files(table, P.gt("s", "ß" * 499)).should eq(1)
      files(table, P.lt("s", "ß" * 100)).should eq(1)
    end
  end

  it "widens bounds that writers cut to milliseconds, in JSON and in checkpoints" do
    with_checked_pool do |pool|
      time = H.field("t", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC"))
      config = {"delta.checkpoint.writeStatsAsStruct" => "true", "delta.checkpoint.writeStatsAsJson" => "false"}
      table = create(pool, [time], [[1_700_000_000_123_456_i64]], config: config)
      add = table.active_files[0]
      cut = (add.stats || "").gsub("123456Z", "123Z")
      cut.should_not eq(add.stats)
      table.log.commit(2_i64, [add.copy_with(stats: cut)] of Arrow::Delta::DeltaAction)
      table.refresh
      files(table, P.gte("t", 1_700_000_000_123_400_i64)).should eq(1)
      files(table, P.gte("t", 1_700_000_000_124_000_i64)).should eq(0)
      table.checkpoint(pool: pool)
      again = Arrow::Delta::DeltaTable.open(table.log.store, "t", pool: pool)
      again.active_files[0].stats.should_not eq(cut)
      files(again, P.gte("t", 1_700_000_000_123_400_i64)).should eq(1)
      files(again, P.gte("t", 1_700_000_000_124_000_i64)).should eq(0)
    end
  end

  it "skips no file that holds matching rows" do
    random = Random.new(11)
    with_checked_pool do |pool|
      fields = [H.int("i"), H.field("f", Arrow::DataType.float64), H.text("s"), DECIMAL, H.field("b", Arrow::DataType.boolean), H.int("p"), H.field("n", Arrow::DataType.struct_type([H.int("i"), H.text("s")]))]
      table = create(pool, fields, [] of Array(Int32), ["p"])
      12.times do |n|
        rows = Array.new(random.rand(1..4)) do
          row = [random.rand(10), random.rand(4) == 0 ? Float64::NAN : random.rand(10) / 2, "s#{random.rand(10)}", random.rand(1000).to_i128, random.next_bool, n % 5 == 0 ? nil : n % 5, nested_cell(random)]
          row.map { |cell| random.rand(5) == 0 ? nil : cell }
        end
        H.append(table, fields, rows, pool)
      end
      all = table.read_batches(pool: pool)
      skipped = 0
      300.times do
        pred = random_predicate(random, 2)
        filter = Arrow::Delta::RowFilter.new(pred, table.schema)
        kept = table.read_batches(predicates: [pred], pool: pool)
        count_matches(kept, filter).should eq(count_matches(all, filter)), pred.to_s
        skipped += 1 if files(table, pred) < table.active_files.size
        kept.each(&.release)
      end
      skipped.should be > 50
      all.each(&.release)
    end
  end
end

private def nested_cell(random) : Arrow::Delta::Sql::Composite
  Arrow::Delta::Sql::Composite.new([random.rand(4) == 0 ? nil : random.rand(10).to_i64, random.rand(4) == 0 ? nil : "s#{random.rand(10)}"] of H::Cell)
end

private def count_matches(batches, filter) : Int32
  row = Arrow::Delta::Sql::Row.new([[] of Arrow::ColumnArray])
  batches.sum do |batch|
    row.inputs[0] = batch.columns
    (0...batch.row_count).count do |k|
      row.index[0] = batch.selection.try(&.[k].to_i32) || k
      filter.true?(row)
    end
  end
end

private def random_predicate(random, depth) : P
  if depth > 0
    case random.rand(5)
    when 0 then return P.not(random_predicate(random, depth - 1))
    when 1 then return P.and(random_predicate(random, depth - 1), random_predicate(random, depth - 1))
    when 2 then return P.or(random_predicate(random, depth - 1), random_predicate(random, depth - 1))
    end
  end
  column, value = case random.rand(8)
                  when 6 then {"n.i", random.rand(-1..10).to_i64}
                  when 7 then {"n.s", "s#{random.rand(11)}"}
                  when 0 then {"i", random.rand(-1..10).to_i64}
                  when 1 then {"f", random.rand(9) == 0 ? Float64::NAN : random.rand(10) / 2}
                  when 2 then {"s", "s#{random.rand(11)}"}
                  when 3 then {"d", random.next_bool ? random.rand(1000).to_i128 : random.rand(100) / 10}
                  when 4 then {"b", random.next_bool}
                  else        {"p", random.rand(6).to_i64}
                  end
  case random.rand(10)
  when 0 then P.is_null(column)
  when 1 then P.is_not_null(column)
  when 2 then P.neq(column, value)
  when 3 then P.lt(column, value)
  when 4 then P.lte(column, value)
  when 5 then P.gt(column, value)
  when 6 then P.gte(column, value)
  when 7 then P.in_list(column, [value])
  when 8 then P.not_in_list(column, [value])
  else        P.eq(column, value)
  end
end
