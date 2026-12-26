require "./spec_helper"

private alias N = NestedHelpers
private alias P = Arrow::Predicate

private FIXTURES = ObjectStore::LocalObjectStore.new(root: File.join(__DIR__, "fixtures"))

private SPARK_ROWS = [
  %({"id":0,"s":{"a":0,"label":"b0","in":{"x":0.0,"t":1704067200000000},"neu":null},"l":[0],"ls":[{"k":"k","v":0,"w":null},null],"m":[["a",0.0],["b",null]]}),
  %({"id":1,"s":{"a":10,"label":"b1","in":{"x":0.5,"t":1704153600000000},"neu":null},"l":null,"ls":[{"k":"k","v":1,"w":null},null],"m":[["a",1.0],["b",null]]}),
  %({"id":3,"s":null,"l":[0,1,null,3],"ls":[{"k":"k","v":3,"w":null},null],"m":[["a",3.0],["b",null]]}),
  %({"id":4,"s":{"a":40,"label":"b4","in":null,"neu":null},"l":[0,1,null,3,4],"ls":[{"k":"k","v":4,"w":null},null],"m":[["a",4.0],["b",null]]}),
  %({"id":5,"s":{"a":50,"label":"b5","in":{"x":2.5,"t":1704499200000000},"neu":"u"},"l":[0,1,null,3,4,5],"ls":[{"k":"k","v":5,"w":null},null],"m":[["z",1.0]]}),
  %({"id":9,"s":{"a":90,"label":"n","in":null,"neu":"x"},"l":[],"ls":[{"k":"q","v":1,"w":5}],"m":[]}),
]

# Copy of a fixture that may be written to, without the files that `skip` matches.
private def copy(name : String, skip : Regex? = nil) : ObjectStore::MemoryObjectStore
  store = ObjectStore::MemoryObjectStore.new
  FIXTURES.list("#{name}/").each { |path| store.put(path, FIXTURES.get(path)) unless skip && path.matches?(skip) }
  store
end

private def files(table, pred : P) : Int32
  table.plan_scan(predicates: [pred]).file_count
end

private def ids(table, pool, predicates = [] of P) : Array(String)
  N.rows(table, pool, ["id"], predicates).map { |row| JSON.parse(row)["id"].to_s }
end

describe "Delta nested columns" do
  it "reads a Spark table with nested fields renamed and added" do
    with_checked_pool do |pool|
      # Without the first commits, everything has to come from the checkpoint.
      {copy("spark_nested"), copy("spark_nested", /0[0-3]\.json$/)}.each do |store|
        table = Arrow::Delta::DeltaTable.open(store, "spark_nested", pool: pool)
        N.rows(table, pool).should eq(SPARK_ROWS)
        {P.gt("s.a", 50_i64) => 1, P.gt("s.a", 90_i64) => 0, P.eq("s.label", "b1") => 1, P.is_null("s.in.x") => 2, P.eq("s.neu", "u") => 2}.each do |pred, expected|
          files(table, pred).should eq(expected)
        end
      end
    end
  end

  it "reads the change data feed of a nested Spark table" do
    with_checked_pool do |pool|
      table = Arrow::Delta::DeltaTable.open(FIXTURES, "spark_nested", pool: pool)
      changes = table.change_feed(5_i64, pool: pool).collect_batches
      N.rows(changes, ["id", "s", "m", "_change_type"]).should eq([
        %({"id":5,"s":{"a":50,"label":"b5","in":{"x":2.5,"t":1704499200000000},"neu":"u"},"m":[["z",1.0]],"_change_type":"update_postimage"}),
        %({"id":5,"s":{"a":50,"label":"b5","in":{"x":2.5,"t":1704499200000000},"neu":null},"m":[["a",5.0],["b",null]],"_change_type":"update_preimage"}),
        %({"id":9,"s":{"a":90,"label":"n","in":null,"neu":"x"},"m":[],"_change_type":"insert"}),
      ].sort)
    end
  end

  it "goes on writing a nested Spark table" do
    with_checked_pool do |pool|
      table = Arrow::Delta::DeltaTable.open(copy("spark_nested"), "spark_nested", pool: pool)
      N.append(table, [%({"id":20,"s":{"a":200,"label":"o","in":{"x":7.0,"t":5},"neu":null},"l":[7],"ls":[{"k":"o","v":2,"w":3}],"m":[["q",2.0]]})], pool)
      table.update({"s.label" => "upper(s.label)", "l" => "array(id)"}, "s.a >= 50", pool: pool)
      table.delete_where("s IS NULL OR try_element_at(ls, 1).v = 0", pool: pool).deleted.should eq(2)
      table.checkpoint(pool: pool)
      table = Arrow::Delta::DeltaTable.open(table.log.store, "spark_nested", pool: pool)
      N.rows(table, pool, ["id", "s", "l"]).should eq([
        %({"id":1,"s":{"a":10,"label":"b1","in":{"x":0.5,"t":1704153600000000},"neu":null},"l":null}),
        %({"id":20,"s":{"a":200,"label":"O","in":{"x":7.0,"t":5},"neu":null},"l":[20]}),
        %({"id":4,"s":{"a":40,"label":"b4","in":null,"neu":null},"l":[0,1,null,3,4]}),
        %({"id":5,"s":{"a":50,"label":"B5","in":{"x":2.5,"t":1704499200000000},"neu":"u"},"l":[5]}),
        %({"id":9,"s":{"a":90,"label":"N","in":null,"neu":"x"},"l":[9]}),
      ])
    end
  end

  {"none", "name", "id"}.each do |mode|
    {true, false}.each do |deletion_vectors|
      it "writes, changes and reads nested tables (column mapping #{mode}, #{deletion_vectors ? "with" : "without"} deletion vectors)" do
        with_checked_pool do |pool|
          config = {"delta.columnMapping.mode" => mode, "delta.enableDeletionVectors" => deletion_vectors.to_s, "delta.enableChangeDataFeed" => "true", "delta.checkpoint.writeStatsAsStruct" => "true"}
          config.delete("delta.columnMapping.mode") if mode == "none"
          table = N.create(pool, config: config, partition_columns: ["p"])
          N.append(table, N::ROWS, pool)
          N.rows(table, pool).should eq(N::ROWS)

          table.update({"s.in.x" => "s.a / 4", "m" => "map('new', size(l))"}, "s.a >= 40", pool: pool)
          fourth = %({"id":4,"p":"y","s":{"a":40,"b":null,"in":{"x":10.0,"t":null}},"l":[4],"ls":[{"k":null,"v":null},{"k":"d","v":4}],"m":[["new",1.0]]})
          N.rows(table, pool).should eq(N::ROWS[0, 3] + [fourth])

          table.delete_where("try_element_at(ls, 1).k = 'a'", pool: pool).deleted.should eq(1)
          source_rows = [
            %({"id":3,"p":"y","s":{"a":3,"b":"m","in":null},"l":[null],"ls":[null],"m":[["q",null]]}),
            %({"id":7,"p":"z","s":{"a":7,"b":"n","in":{"x":null,"t":7}},"l":[7,7],"ls":[],"m":null}),
          ]
          source = N.batch(table.schema, source_rows, pool)
          table.merge(source, "target.id = source.id", pool: pool) { |m| m.when_matched_update_all.when_not_matched_insert_all }
          source.release
          final = [N::ROWS[1], source_rows[0], fourth, source_rows[1]]
          N.rows(table, pool).should eq(final)

          changes = table.change_feed(2_i64, pool: pool).collect_batches
          N.rows(changes, ["id", "s", "_change_type"]).should eq([
            %({"id":4,"s":{"a":40,"b":null,"in":{"x":-2.0,"t":null}},"_change_type":"update_preimage"}),
            %({"id":4,"s":{"a":40,"b":null,"in":{"x":10.0,"t":null}},"_change_type":"update_postimage"}),
            %({"id":1,"s":{"a":10,"b":"one","in":{"x":1.5,"t":1000000}},"_change_type":"delete"}),
            %({"id":3,"s":null,"_change_type":"update_preimage"}),
            %({"id":3,"s":{"a":3,"b":"m","in":null},"_change_type":"update_postimage"}),
            %({"id":7,"s":{"a":7,"b":"n","in":{"x":null,"t":7}},"_change_type":"insert"}),
          ].sort)

          table.checkpoint(pool: pool)
          table.optimize(pool: pool)
          fresh = Arrow::Delta::DeltaTable.open(table.log.store, "t", pool: pool)
          N.rows(fresh, pool).should eq(final)
          N.rows(fresh.at_version(1_i64), pool).should eq(N::ROWS)
          files(fresh, P.lt("s.a", 10_i64)).should eq(2)
        end
      end
    end
  end

  it "gives every level its own field id" do
    with_checked_pool do |pool|
      table = N.create(pool, config: {"delta.columnMapping.mode" => "id"})
      N.append(table, N::ROWS, pool)
      tree = Arrow::Parquet::Reader.read_metadata(table.log.store, "t/#{table.active_files[0].path}").tree
      found = [] of Int32?
      walk = uninitialized Arrow::Parquet::SchemaNode -> Nil
      walk = ->(node : Arrow::Parquet::SchemaNode) do
        found << node.field_id unless node.children.empty? && node.name.in?("element", "key", "value", "list", "key_value")
        node.children.each { |child| walk.call(child) }
      end
      tree.fields.each { |node| walk.call(node) }
      given = found.compact
      given.size.should be >= 13
      given.uniq.size.should eq(given.size)
      maximum = (table.snapshot.metadata || raise "none").configuration["delta.columnMapping.maxColumnId"].to_i
      given.max.should eq(maximum)
    end
  end

  it "keeps statistics of the fields of structs and prunes with them" do
    with_checked_pool do |pool|
      table = N.create(pool)
      N.append(table, N::ROWS[0, 2], pool)
      N.append(table, N::ROWS[2, 2], pool)
      stats = table.active_files.map { |add| JSON.parse(add.stats || "") }.sort_by!(&.["minValues"]["id"].as_i)
      stats[0]["minValues"]["s"].should eq(JSON.parse(%({"a":10,"b":"one","in":{"x":1.5,"t":"1970-01-01T00:00:01.000000Z"}})))
      stats[0]["nullCount"]["s"].should eq(JSON.parse(%({"a":1,"b":0,"in":{"x":1,"t":1}})))
      stats[1]["maxValues"]["s"].should eq(JSON.parse(%({"a":40,"in":{"x":-2.0}})))
      stats[1]["minValues"]["l"]?.should be_nil
      {
        P.gt("s.a", 10_i64) => 1, P.lt("s.in.x", 0.0) => 1, P.eq("s.b", "zzz") => 0, P.is_not_null("s.b") => 1,
        P.eq("s.in.t", 1_000_000_i64) => 1, P.gte("s.a", 10_i64) => 2,
      }.each { |pred, expected| files(table, pred).should eq(expected) }
      ids(table, pool, [P.gt("s.a", 10_i64)]).should eq(%w[3 4])
      files(table, P.is_null("s.in.x")).should eq(2)
    end
  end

  it "keeps statistics only of the nested fields that were asked for" do
    with_checked_pool do |pool|
      table = N.create(pool, config: {"delta.dataSkippingStatsColumns" => "id,s.in"})
      N.append(table, N::ROWS[0, 1], pool)
      JSON.parse(table.active_files[0].stats || "")["minValues"].should eq(JSON.parse(%({"id":1,"s":{"in":{"x":1.5,"t":"1970-01-01T00:00:01.000000Z"}}})))
    end
  end

  it "adds, renames and drops fields of structs" do
    with_checked_pool do |pool|
      table = N.create(pool, config: {"delta.columnMapping.mode" => "name"})
      N.append(table, N::ROWS[0, 1], pool)
      table.add_columns([Arrow::Field.new("n", Arrow::DataType.int64)], to: "s.in")
      table.add_columns([Arrow::Field.new("w", Arrow::DataType.utf8_view)], to: "ls.element")
      table.rename_column("s.in.x", "x y")
      table.rename_column("s", "t")
      table.drop_columns(["t.b", "ls.element.v"])
      N.rows(table, pool, ["id", "t", "ls"]).should eq([%({"id":1,"t":{"a":10,"in":{"x y":1.5,"t":1000000,"n":null}},"ls":[{"k":"a","w":null},null]})])
      # A new field of the same name is another field.
      table.add_columns([Arrow::Field.new("b", Arrow::DataType.int64)], to: "t")
      table.update({"t.in.n" => "5"}, pool: pool)
      N.rows(table, pool, ["t"]).should eq([%({"t":{"a":10,"in":{"x y":1.5,"t":1000000,"n":5},"b":null}})])
      ids(table, pool, [P.eq("t.in.x y", 1.5)]).should eq(%w[1])
    end
  end

  it "refuses changes that others depend on or that cannot work" do
    with_checked_pool do |pool|
      table = N.create(pool, config: {"delta.columnMapping.mode" => "name"})
      N.append(table, N::ROWS[0, 1], pool)
      table.add_constraint("c", "s.in.x > 0", pool: pool)
      expect_raises(Arrow::Delta::Error, /constraint c uses it/) { table.rename_column("s.in.x", "y") }
      expect_raises(Arrow::Delta::Error, /constraint c uses it/) { table.drop_columns(["s"]) }
      expect_raises(Arrow::Delta::Error, /already exists/) { table.rename_column("s.a", "B") }
      expect_raises(Arrow::Error, /s\.nope/) { table.drop_columns(["s.nope"]) }
      expect_raises(Arrow::Delta::Error, /must be nullable/) { table.add_columns([Arrow::Field.new("n", Arrow::DataType.int64, nullable: false)], to: "s") }
      table.rename_column("s.a", "z")
      unmapped = N.create(pool)
      expect_raises(Arrow::Delta::Error, /column mapping/) { unmapped.rename_column("s.a", "z") }
    end
  end

  it "checks constraints and computes generated columns from nested fields" do
    with_checked_pool do |pool|
      fields = N.schema.fields + [Arrow::Field.new("g", Arrow::DataType.int64, metadata: {"delta.generationExpression" => "s.a + element_at(l, 1)"})]
      table = N.create(pool, Arrow::Schema.new(fields))
      N.append(table, N::ROWS, pool, schema: N.schema)
      N.rows(table, pool, ["id", "g"]).should eq([%({"id":1,"g":11}), %({"id":2,"g":null}), %({"id":3,"g":null}), %({"id":4,"g":44})])
      table.add_constraint("small", "s.a IS NULL OR s.a < 100", pool: pool)
      expect_raises(Arrow::Delta::Error, /small/) { table.update({"s.a" => "100"}, "id = 1", pool: pool) }
      expect_raises(Arrow::Delta::Error, /small/) { table.add_constraint("small", "true", pool: pool) }
      table.update({"s.a" => "20"}, "id = 1", pool: pool)
      N.rows(table, pool, ["g"]).should eq([%({"g":21}), %({"g":44}), %({"g":null}), %({"g":null})])
    end
  end

  it "refuses nulls in required fields of structs" do
    with_checked_pool do |pool|
      strict = %({"type":"struct","fields":[{"name":"r","type":"long","nullable":false,"metadata":{}}]})
      schema, loose = N.schema({"s" => strict}), N.schema({"s" => strict.sub("false", "true")})
      table = N.create(pool, schema)
      N.append(table, [%({"s":{"r":1}}), %({"s":null})], pool, schema: loose)
      expect_raises(Arrow::Error, /r/) { N.append(table, [%({"s":{"r":null}})], pool, schema: loose) }
      N.rows(table, pool).should eq([%({"s":null}), %({"s":{"r":1}})])
    end
  end

  it "enforces the lengths of strings that Spark declared inside of nested columns" do
    with_checked_pool do |pool|
      declared = "array<struct<`a:b`:decimal(5,2),code:varchar(3),m:map<char(2),varchar(4)>>>"
      type = %({"type":"array","elementType":{"type":"struct","fields":[{"name":"a:b","type":"decimal(5,2)","nullable":true,"metadata":{}},{"name":"code","type":"string","nullable":true,"metadata":{}},{"name":"m","type":{"type":"map","keyType":"string","valueType":"string","valueContainsNull":true},"nullable":true,"metadata":{}}]},"containsNull":true})
      field = N.schema({"c" => type})[0].with_metadata({"__CHAR_VARCHAR_TYPE_STRING" => declared})
      table = N.create(pool, Arrow::Schema.new([field]))
      N.append(table, [%({"c":[{"a:b":100,"code":"äöü","m":[["ab","abcd"]]},null]})], pool)
      [%({"a:b":1,"code":"abcd","m":[]}), %({"a:b":1,"code":"","m":[["abc",null]]}), %({"a:b":1,"code":"","m":[["a","abcde"]]})].each do |item|
        expect_raises(Arrow::Delta::ConstraintViolationError, /exceeds the [234] characters/) { N.append(table, [%({"c":[null,#{item}]})], pool) }
      end
      limits = Arrow::Delta::CharLimits.parse?("map<decimal(5,2),char(1)>") || raise "none"
      limits.parts[1].max.should eq(1)
      {"array<", "array<string", "struct<a>", "string", "map<int,int>>", "array<" * 1000}.each { |text| Arrow::Delta::CharLimits.parse?(text).should be_nil }
    end
  end

  it "keeps the lengths of the strings that are left when fields next to them are dropped or renamed" do
    with_checked_pool do |pool|
      text = %("type":"string","nullable":true,"metadata":{})
      type = %({"type":"struct","fields":[{"name":"a",#{text}},{"name":"b",#{text}},{"name":"c",#{text}}]})
      field = N.schema({"s" => type})[0].with_metadata({"__CHAR_VARCHAR_TYPE_STRING" => "struct<a:char(1),b:char(3),c:char(2),gone:map<decimal(5,2),char(1)>>"})
      table = N.create(pool, Arrow::Schema.new([field]), {"delta.columnMapping.mode" => "name"})
      table.drop_columns(["s.a"])
      table.rename_column("s.c", "z")
      N.append(table, [%({"s":{"b":"123","z":"12345"}})], pool)
      expect_raises(Arrow::Delta::ConstraintViolationError, /exceeds the 3 characters/) { N.append(table, [%({"s":{"b":"1234","z":null}})], pool) }
    end
  end

  it "widens types inside of structs, arrays and maps" do
    with_checked_pool do |pool|
      schema = N.schema({
        "a" => %("byte"), "l" => %({"type":"array","elementType":"integer","containsNull":true}), "d" => %("date"),
        "s" => %({"type":"struct","fields":[{"name":"f","type":"float","nullable":true,"metadata":{}}]}),
        "m" => %({"type":"map","keyType":"short","valueType":"decimal(5,2)","valueContainsNull":true}),
      })
      table = N.create(pool, schema, {"delta.columnMapping.mode" => "name"})
      N.append(table, [%({"a":1,"l":[1,null],"d":1,"s":{"f":0.5},"m":[[1,100]]})], pool)
      expect_raises(Arrow::Delta::Error, /enableTypeWidening/) { table.change_column_type("a", Arrow::DataType.int64) }
      table.set_properties({"delta.enableTypeWidening" => "true"})
      table.change_column_type("a", Arrow::DataType.int16)
      table.change_column_type("a", Arrow::DataType.int64)
      table.change_column_type("l.element", Arrow::DataType.int64)
      table.change_column_type("d", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond))
      table.change_column_type("s.f", Arrow::DataType.float64)
      table.change_column_type("m.key", Arrow::DataType.int32)
      table.change_column_type("m.value", Arrow::DataType.decimal128(8, 3))
      expect_raises(Arrow::Delta::Error, /not a supported type change/) { table.change_column_type("a", Arrow::DataType.int32) }
      N.append(table, [%({"a":5000000000,"l":[5000000000],"d":2,"s":{"f":0.1},"m":[[70000,1]]})], pool)
      N.rows(table, pool).should eq([
        %({"a":1,"l":[1,null],"d":86400000000,"s":{"f":0.5},"m":[[1,1000]]}),
        %({"a":5000000000,"l":[5000000000],"d":2,"s":{"f":0.1},"m":[[70000,1]]}),
      ])
      fields = JSON.parse((table.snapshot.metadata || raise "none").schema_string)["fields"].as_a
      fields[0]["metadata"]["delta.typeChanges"].should eq(JSON.parse(%([{"fromType":"byte","toType":"short"},{"fromType":"short","toType":"long"}])))
      fields[4]["metadata"]["delta.typeChanges"].should eq(JSON.parse(%([{"fromType":"short","toType":"integer","fieldPath":"key"},{"fromType":"decimal(5,2)","toType":"decimal(8,3)","fieldPath":"value"}])))
    end
  end

  it "keeps void columns out of the files until they get a type" do
    with_checked_pool do |pool|
      table = N.create(pool, N.schema({"id" => %("long"), "v" => %("void")}))
      N.append(table, [%({"id":1,"v":null})], pool)
      Arrow::Parquet::Reader.read_metadata(table.log.store, "t/#{table.active_files[0].path}").to_arrow_schema.fields.map(&.name).should eq(%w[id])
      N.rows(table, pool).should eq([%({"id":1,"v":null})])
      table.change_column_type("v", Arrow::DataType.int64)
      N.append(table, [%({"id":2,"v":7})], pool)
      N.rows(table, pool).should eq([%({"id":1,"v":null}), %({"id":2,"v":7})])
    end
  end

  it "merges with source values finer than the target column" do
    with_checked_pool do |pool|
      micros = Arrow::Schema.new([Arrow::Field.new("t", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC")), Arrow::Field.new("v", Arrow::DataType.int64)])
      nanos = Arrow::Schema.new([Arrow::Field.new("t", Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC")), Arrow::Field.new("v", Arrow::DataType.int64)])
      table = N.create(pool, micros)
      N.append(table, [%({"t":5,"v":1})], pool)
      source = Arrow::RecordBatch.new(nanos, [
        Arrow::Int64Array.from_values([4_999_i64, 5_500_i64], data_type: nanos[0].data_type, pool: pool), Arrow::Int64Array.from_values([10_i64, 20_i64], pool: pool),
      ] of Arrow::ColumnArray)
      begin
        table.merge(source, "target.t = source.t", pool: pool, &.when_matched_update({"v" => "source.v"}))
        # Delta keeps microseconds, to which other values are rounded down.
        N.rows(table, pool).should eq([%({"t":5,"v":20})])
      ensure
        source.release
      end
    end
  end
end

describe "Delta SQL on nested values" do
  # Expected values as computed by Spark 4.3.
  {
    "s.in.x"                                                                       => "1.5",
    "s['a'] + l[2]"                                                                => "13",
    "try_element_at(l, 7)"                                                         => "null",
    "size(l)"                                                                      => "3",
    "m['j'] * 2"                                                                   => "1.0",
    "ls.v"                                                                         => "[1,null]",
    "ls[0].k || '!'"                                                               => %("a!"),
    "array(1, 2) = array(1, 2)"                                                    => "true",
    "named_struct('a', 1, 'b', array('x'))"                                        => %({"a":1,"b":["x"]}),
    "map('b', 2, 'a', 1)"                                                          => %([["a",1],["b",2]]),
    "transform(l, x -> x * s.a)"                                                   => "[10,null,30]",
    "transform(array(5, 6), (x, i) -> x * i)"                                      => "[0,6]",
    "filter(l, x -> x IS NOT NULL)"                                                => "[1,3]",
    "exists(l, x -> x = 3)"                                                        => "true",
    "forall(array(1, 2), x -> x > 1)"                                              => "false",
    "aggregate(array(1, 2, 3), 0, (a, x) -> a + x)"                                => "6",
    "map_filter(m, (k, v) -> v IS NOT NULL)"                                       => %([["j",0.5]]),
    "array_contains(array(1, 2), 2)"                                               => "true",
    "element_at(array(1, 2, 3), -1)"                                               => "3",
    "map_keys(m)"                                                                  => %(["j","k"]),
    "sort_array(array(3, 1, 2))"                                                   => "[1,2,3]",
    "array_distinct(array(1, 1, 2))"                                               => "[1,2]",
    "flatten(array(array(1), array(2, 3)))"                                        => "[1,2,3]",
    "slice(array(1, 2, 3), 2, 2)"                                                  => "[2,3]",
    "split('a,b', ',')"                                                            => %(["a","b"]),
    "cast(array('1', '2') as array<int>)"                                          => "[1,2]",
    "cast(s as struct<q: string, b: string, z: struct<x: int, t: timestamp>>).z.x" => "1",
    "variant_get(parse_json('{\"a\": [1, {\"b\": 7}]}'), '$.a[1].b', 'int')"       => "7",
    "to_json(parse_json('{\"a\": 1.50}'))"                                         => %("{\\"a\\":1.5}"),
    "is_variant_null(parse_json('null'))"                                          => "true",
  }.each do |source, expected|
    it "evaluates #{source}" do
      with_checked_pool do |pool|
        data = N.batch(N.schema, N::ROWS[0, 1], pool)
        expression = Arrow::Delta::Sql::Expression.parse(source, [Arrow::Delta::Sql::Input.new(data.schema, ["t"])])
        value = expression.eval(Arrow::Delta::Sql::Row.new([data.columns]))
        N.json(value, expression.type).should eq(expected)
        data.release
      end
    end
  end

  {
    "s.nope = 1"              => /nope/,
    "l.x"                     => /x/,
    "m = m"                   => /map|compar/i,
    "transform(l, 1)"         => /lambda|function/i,
    "x -> x"                  => /./,
    "cast(l as int)"          => /cast/i,
    "array(1, 'a', s)"        => /./,
    "cast(1 as array<int"     => /./,
    "element_at(array(1), 0)" => /0/,
  }.each do |source, message|
    it "refuses #{source}" do
      with_checked_pool do |pool|
        data = N.batch(N.schema, N::ROWS[0, 1], pool)
        begin
          expect_raises(Arrow::Delta::ExpressionError, message) do
            expression = Arrow::Delta::Sql::Expression.parse(source, [Arrow::Delta::Sql::Input.new(data.schema, ["t"])])
            expression.eval(Arrow::Delta::Sql::Row.new([data.columns]))
          end
        ensure
          data.release
        end
      end
    end
  end
end
