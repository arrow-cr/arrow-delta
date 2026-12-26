require "./spec_helper"

private alias N = NestedHelpers

private HELD = [
  Arrow::Field.new("a", Arrow::DataType.uint8),
  Arrow::Field.new("b", Arrow::DataType.uint16),
  Arrow::Field.new("c", Arrow::DataType.uint32),
  Arrow::Field.new("d", Arrow::DataType.uint64),
  Arrow::Field.new("t", Arrow::DataType.duration(Arrow::TimeUnit::Millisecond)),
  Arrow::Field.new("f", Arrow::DataType.fixed_size_binary(2)),
  Arrow::Field.new("l", Arrow::DataType.list(Arrow::DataType.uint8)),
  Arrow::Field.new("s", Arrow::DataType.struct_type([{"x", Arrow::DataType.uint32}])),
]

private DECLARED = {
  "a" => %("short"), "b" => %("integer"), "c" => %("long"), "d" => %("long"), "t" => %("long"), "f" => %("binary"),
  "l" => %({"type":"array","elementType":"short","containsNull":true}),
  "s" => %({"type":"struct","fields":[{"name":"x","type":"long","nullable":true,"metadata":{}}]}),
}

private OURS    = %({"a":200,"b":60000,"c":4000000000,"d":5,"t":-7,"f":"0a0b","l":[255,null],"s":{"x":4000000000}})
private THEIRS  = %({"a":7,"b":8,"c":9,"d":10,"t":11,"f":"0c0d","l":[1],"s":null})
private NOTHING = %({"a":null,"b":null,"c":null,"d":null,"t":null,"f":null,"l":null,"s":null})

private def entry(version) : String
  "t/_delta_log/#{version.to_s.rjust(20, '0')}.json"
end

# Appends `rows` as an engine would that only knows the types that Delta has.
private def append_plainly(table : Arrow::Delta::DeltaTable, rows : Array(String), types : Hash(String, String), pool) : Nil
  store = table.log.store
  other = Arrow::Delta::DeltaTable.create(store, "other-#{UUID.random}", N.schema(types), pool: pool)
  N.append(other, rows, pool)
  add = other.active_files[0]
  store.put("t/#{add.path}", store.get("#{other.log.table_path}/#{add.path}"))
  version = table.log.snapshot.version + 1
  store.put(entry(version), add.to_json_line.to_slice)
end

private def reopen(table : Arrow::Delta::DeltaTable, pool) : Arrow::Delta::DeltaTable
  Arrow::Delta::DeltaTable.open(table.log.store, "t", pool: pool)
end

describe "Delta columns whose Arrow type Delta has no name for" do
  {"none", "name", "id"}.each do |mode|
    it "reads and changes files that hold them as their Delta type (column mapping #{mode})" do
      with_checked_pool do |pool|
        config = mode == "none" ? {} of String => String : {"delta.columnMapping.mode" => mode}
        table = N.create(pool, Arrow::Schema.new(HELD), config)
        N.append(table, [OURS], pool)
        if mode == "none"
          append_plainly(table, [THEIRS, NOTHING], DECLARED, pool)
        else
          N.append(table, [THEIRS, NOTHING], pool)
        end
        table = reopen(table, pool)
        table.schema.fields.map(&.data_type).should eq(HELD.map(&.data_type))
        N.rows(table, pool).should eq([OURS, THEIRS, NOTHING].sort!)
        N.rows(table, pool, ["c"]).should eq([%({"c":4000000000}), %({"c":9}), %({"c":null})])
        N.rows(table, pool, ["a"], [Arrow::Predicate.gt("a", 100_u64)]).should contain(%({"a":200}))
        table.update({"a" => "a + 1", "s.x" => "3"}, "a = 7", pool: pool)
        table.delete_where("a = 200", pool: pool).deleted.should eq(1)
        N.rows(reopen(table, pool), pool).should eq([THEIRS.sub(%("a":7), %("a":8)).sub(%("s":null), %("s":{"x":3})), NOTHING].sort!)
      end
    end
  end

  it "reads them after another engine has made the column wider" do
    wider = {"a" => %("integer"), "b" => %("long"), "c" => %("decimal(20,0)"), "d" => %("decimal(20,0)")}
    with_checked_pool do |pool|
      table = N.create(pool, Arrow::Schema.new(HELD[0, 4]), {"delta.enableTypeWidening" => "true"})
      N.append(table, [%({"a":200,"b":60000,"c":4000000000,"d":5}), %({"a":null,"b":0,"c":1,"d":null})], pool)
      metadata = table.snapshot.metadata || raise "none"
      schema = JSON.parse(metadata.schema_string)
      schema["fields"].as_a.each do |field|
        name = field["name"].as_s
        change = {"fromType" => field["type"], "toType" => JSON.parse(wider[name])}
        field["metadata"].as_h["delta.typeChanges"] = JSON.parse([change].to_json)
        field.as_h["type"] = change["toType"]
      end
      store = table.log.store
      store.put(entry(2), metadata.copy_with(schema_string: schema.to_json).to_json_line.to_slice)
      table = reopen(table, pool)
      table.schema.fields.map(&.data_type.to_s).should eq(["Int32", "Int64", "Decimal128(20, 0)", "Decimal128(20, 0)"])
      N.append(table, [%({"a":-70000,"b":-5000000000,"c":7,"d":8})], pool)
      N.rows(table, pool).should eq([
        %({"a":-70000,"b":-5000000000,"c":7,"d":8}), %({"a":200,"b":60000,"c":4000000000,"d":5}), %({"a":null,"b":0,"c":1,"d":null}),
      ])
    end
  end

  it "refuses values of other engines that do not fit, rather than to change them" do
    {"a" => "-1", "b" => "65536", "c" => "4294967296", "d" => "-1", "f" => %("0a"), "l" => "[256]"}.each do |name, value|
      with_checked_pool do |pool|
        table = N.create(pool, Arrow::Schema.new(HELD))
        append_plainly(table, [NOTHING.sub(%("#{name}":null), %("#{name}":#{value}))], DECLARED, pool)
        expect_raises(Arrow::Delta::Error, /#{name}.*does not fit/) { N.rows(reopen(table, pool), pool) }
      end
    end
  end

  it "refuses to write unsigned values that the declared type cannot hold" do
    with_checked_pool do |pool|
      items = Arrow::UInt64Array.from_values([1_u64, UInt64::MAX, 2_u64], pool: pool)
      list = Arrow::DataType.list(Arrow::DataType.uint64)
      schema = Arrow::Schema.new([Arrow::Field.new("d", Arrow::DataType.uint64), Arrow::Field.new("l", list)])
      table = N.create(pool, schema)
      offsets = Arrow::AlignedBuffer.allocate(16, pool: pool)
      [0, 0, 2, 3].each_with_index { |offset, i| offsets.as_ptr(Int32)[i] = offset }
      lists = Arrow::ListArray.new(offsets, items.retain.as(Arrow::ColumnArray), 3, nil, 0, list)
      batch = Arrow::RecordBatch.new(schema, [items, lists] of Arrow::ColumnArray, 3)
      begin
        expect_raises(Arrow::Delta::Error, /"d".*above 9223372036854775807/) { table.append([batch], pool: pool) }
        single = Arrow::RecordBatch.new(Arrow::Schema.new([schema[1]]), [lists.retain.as(Arrow::ColumnArray)], 3)
        begin
          expect_raises(Arrow::Delta::Error, /"l.element".*above/) { table.append([single], pool: pool) }
        ensure
          single.release
        end
      ensure
        batch.release
      end
      table.active_files.size.should eq(0)
    end
  end
end
