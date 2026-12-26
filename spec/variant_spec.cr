require "./spec_helper"

private alias N = NestedHelpers

private FIXTURES = ObjectStore::LocalObjectStore.new(root: File.join(__DIR__, "fixtures"))

private TYPES = {
  "id" => %("long"), "v" => %("variant"),
  "s" => %({"type":"struct","fields":[{"name":"v","type":"variant","nullable":true,"metadata":{}},{"name":"n","type":"long","nullable":true,"metadata":{}}]}),
  "av" => %({"type":"array","elementType":"variant","containsNull":true}),
}

private ROWS = [
  %({"id":1,"v":{"a":1,"b":"x"},"s":{"v":[1,2.5,null],"n":5},"av":[1,null,"t"]}),
  %({"id":2,"v":{"a":2,"b":"y","c":{"d":true}},"s":null,"av":[]}),
  %({"id":3,"v":null,"s":{"v":null,"n":null},"av":null}),
  %({"id":4,"v":{"a":"text"},"s":{"v":"long enough not to be a short string, which has at most 63 bytes","n":0},"av":[{"k":[]}]}),
]

describe "Delta variant columns" do
  it "reads shredded variants written by Spark" do
    with_checked_pool do |pool|
      table = Arrow::Delta::DeltaTable.open(FIXTURES, "spark_variant", pool: pool)
      N.rows(table, pool).should eq([
        %({"id":0,"v":{"a":1,"b":"x"},"av":[0,null]}),
        %({"id":1,"v":{"a":2,"b":"y","c":[1.0,2.5]},"av":[1,null]}),
        %({"id":2,"v":null,"av":[2,null]}),
        %({"id":3,"v":null,"av":[3,null]}),
        %({"id":4,"v":{"a":"text"},"av":[4,null]}),
      ])
      # A variant that holds null is not a missing variant.
      nulls = table.read_batches(columns: ["id", "v"], pool: pool)
      nulls.flat_map { |batch| (0...batch.row_count).select { |i| batch.columns[1].null?(i) }.to_a }.should eq([3])
      nulls.each(&.release)
    end
  end

  it "releases what it read of a shredded variant that is malformed" do
    with_checked_pool do |pool|
      # The items of `typed_value` must be structs of `value` and `typed_value`.
      items = Arrow::DataType.list(Arrow::DataType.list(Arrow::DataType.int64))
      type = Arrow::DataType.struct_type([{"metadata", Arrow::DataType.binary_view}, {"value", Arrow::DataType.binary_view}, {"typed_value", items}])
      col = Arrow::Dataset::ColumnAdapter.nulls(type, 3, pool)
      begin
        expect_raises(Arrow::Error, /must be a struct/) do
          Arrow::Delta::NestedColumns.unshred(col.as(Arrow::StructArray), Arrow::DataType.struct_type(type.struct_fields[0, 2]), pool)
        end
      ensure
        col.release
      end
    end
  end

  {true, false}.each do |shredding|
    {"none", "id"}.each do |mode|
      it "writes and changes variants (#{shredding ? "" : "not "}shredded, column mapping #{mode})" do
        with_checked_pool do |pool|
          config = {"delta.enableVariantShredding" => shredding.to_s, "delta.enableDeletionVectors" => "true", "delta.enableChangeDataFeed" => "true"}
          config["delta.columnMapping.mode"] = mode unless mode == "none"
          table = N.create(pool, N.schema(TYPES), config)
          N.append(table, ROWS, pool)
          N.rows(table, pool).should eq(ROWS)
          protocol = table.snapshot.protocol || raise "none"
          (protocol.reader_features || [] of String).should contain("variantType")
          (protocol.reader_features || [] of String).includes?("variantShredding").should eq(shredding)
          tree = Arrow::Parquet::Reader.read_metadata(table.log.store, "t/#{table.active_files[0].path}").tree
          tree.fields[1].children.any?(&.name.==("typed_value")).should eq(shredding)

          table.update({"v" => %(parse_json('{"new":[1]}'))}, "try_variant_get(v, '$.a', 'int') = 2", pool: pool)
          table.delete_where("variant_get(v, '$.a', 'string') = 'text'", pool: pool).deleted.should eq(1)
          changes = table.change_feed(2_i64, pool: pool).collect_batches
          N.rows(changes, ["id", "v", "_change_type"]).should eq([
            %({"id":2,"v":{"a":2,"b":"y","c":{"d":true}},"_change_type":"update_preimage"}),
            %({"id":2,"v":{"new":[1]},"_change_type":"update_postimage"}),
            %({"id":4,"v":{"a":"text"},"_change_type":"delete"}),
          ])
          table.checkpoint(pool: pool)
          table.optimize(pool: pool)
          fresh = Arrow::Delta::DeltaTable.open(table.log.store, "t", pool: pool)
          N.rows(fresh, pool).should eq([ROWS[0], %({"id":2,"v":{"new":[1]},"s":null,"av":[]}), ROWS[2]])
        end
      end
    end
  end

  it "only keeps null counts for variants, and never uses them to compare" do
    with_checked_pool do |pool|
      table = N.create(pool, N.schema(TYPES))
      N.append(table, ROWS, pool)
      stats = JSON.parse(table.active_files[0].stats || "")
      stats["minValues"].as_h.keys.should eq(%w[id s])
      stats["nullCount"]["v"].should eq(1)
      stats["nullCount"]["s"].should eq(JSON.parse(%({"v":2,"n":2})))
    end
  end

  it "refuses what variants cannot be used for" do
    with_checked_pool do |pool|
      expect_raises(Arrow::UnsupportedError, /partitioned by "v"/) { N.create(pool, N.schema(TYPES), partition_columns: ["v"]) }
      expect_raises(Arrow::SchemaError, /cannot be a variant/) do
        id, v = N.schema(TYPES).fields[0, 2]
        generated = v.with_metadata((v.metadata || {} of String => String).merge({"delta.generationExpression" => "parse_json('1')"}))
        N.create(pool, Arrow::Schema.new([id, generated]))
      end
      table = N.create(pool, N.schema(TYPES))
      N.append(table, ROWS[0, 1], pool)
      expect_raises(Arrow::Delta::ExpressionError) { table.delete_where("v = v", pool: pool) }
      expect_raises(Arrow::Delta::ExpressionError) { table.delete_where("variant_get(v, 'a', 'int') = 1", pool: pool) }
    end
  end
end
