require "json"

# Builds nested batches from rows written as JSON, and turns batches back into such rows.
# Maps are lists of pairs, sorted by key. Dates and timestamps are their numbers.
module NestedHelpers
  extend self

  alias Sql = Arrow::Delta::Sql

  # Columns that contain structs, lists and maps in each other.
  SCHEMA = <<-JSON
    {"type":"struct","fields":[
      {"name":"id","type":"long","nullable":false,"metadata":{}},
      {"name":"p","type":"string","nullable":true,"metadata":{}},
      {"name":"s","type":{"type":"struct","fields":[
        {"name":"a","type":"long","nullable":true,"metadata":{}},
        {"name":"b","type":"string","nullable":true,"metadata":{}},
        {"name":"in","type":{"type":"struct","fields":[
          {"name":"x","type":"double","nullable":true,"metadata":{}},
          {"name":"t","type":"timestamp","nullable":true,"metadata":{}}]},"nullable":true,"metadata":{}}]},"nullable":true,"metadata":{}},
      {"name":"l","type":{"type":"array","elementType":"integer","containsNull":true},"nullable":true,"metadata":{}},
      {"name":"ls","type":{"type":"array","elementType":{"type":"struct","fields":[
        {"name":"k","type":"string","nullable":true,"metadata":{}},
        {"name":"v","type":"long","nullable":true,"metadata":{}}]},"containsNull":true},"nullable":true,"metadata":{}},
      {"name":"m","type":{"type":"map","keyType":"string","valueType":"double","valueContainsNull":true},"nullable":true,"metadata":{}}]}
    JSON

  ROWS = [
    %({"id":1,"p":"x","s":{"a":10,"b":"one","in":{"x":1.5,"t":1000000}},"l":[1,null,3],"ls":[{"k":"a","v":1},null],"m":[["j",0.5],["k",null]]}),
    %({"id":2,"p":"x","s":{"a":null,"b":"two","in":null},"l":[],"ls":[],"m":[]}),
    %({"id":3,"p":"y","s":null,"l":null,"ls":null,"m":null}),
    %({"id":4,"p":"y","s":{"a":40,"b":null,"in":{"x":-2.0,"t":null}},"l":[4],"ls":[{"k":null,"v":null},{"k":"d","v":4}],"m":[["z",9.0]]}),
  ]

  def schema(json = SCHEMA) : Arrow::Schema
    Arrow::Delta::DeltaSchemaCodec.from_delta_json(json)
  end

  # Schema with one column per entry of `types`, given in Delta's JSON notation.
  def schema(types : Hash(String, String)) : Arrow::Schema
    schema(%({"type":"struct","fields":[#{types.join(',') { |name, type| %({"name":#{name.to_json},"type":#{type},"nullable":true,"metadata":{}}) }}]}))
  end

  def create(pool, schema = schema(), config = {} of String => String, partition_columns = [] of String, store = ObjectStore::MemoryObjectStore.new) : Arrow::Delta::DeltaTable
    Arrow::Delta::DeltaTable.create(store, "t", schema, pool: pool, configuration: config, partition_columns: partition_columns)
  end

  def batch(schema : Arrow::Schema, rows : Array(String), pool) : Arrow::RecordBatch
    parsed = rows.map { |row| JSON.parse(row).as_h }
    columns = schema.fields.map do |field|
      type = Sql::Type.from_field(field)
      cells = parsed.map { |row| value(row[field.name]? || JSON::Any.new(nil), type).as(Sql::Value) }
      Sql::Columns.build(field.data_type, cells, pool).as(Arrow::ColumnArray)
    end
    plain = schema.fields.map { |f| Arrow::Field.new(f.name, f.data_type, nullable: f.nullable?, metadata: f.metadata.try(&.reject { |key, _| key.starts_with?("delta.") })) }
    Arrow::RecordBatch.new(Arrow::Schema.new(plain), columns, rows.size)
  end

  def append(table : Arrow::Delta::DeltaTable, rows : Array(String), pool, schema = table.schema) : Nil
    data = batch(schema, rows, pool)
    table.append([data], pool: pool)
  ensure
    data.try(&.release)
  end

  private def value(json : JSON::Any, type : Sql::Type) : Sql::Value
    return if json.raw.nil?
    case type.kind
    when .struct?  then Sql::Composite.new(type.parts.map { |part| value(json[part.name], part.type).as(Sql::Value) })
    when .array?   then Sql::Composite.new(json.as_a.map { |item| value(item, type.element).as(Sql::Value) })
    when .map?     then Sql::Composite.new(json.as_a.map { |pair| value(pair[1], type.parts[1].type).as(Sql::Value) }, json.as_a.map { |pair| value(pair[0], type.parts[0].type).as(Sql::Value) })
    when .variant? then Sql::Composite.new(Arrow::Variant::VariantEncoder.encode_json(json.to_json).to_a.map(&.as(Sql::Value)))
    when .boolean? then json.as_bool
    when .string?  then json.as_s
    when .binary?  then json.as_s.hexbytes
    when .double?, .float?
      json.as_f? || json.as_i64.to_f
    when .decimal? then json.as_i64.to_i128
    else                json.as_i64
    end
  end

  # Sorted, because files are read in no fixed order.
  def rows(batches : Array(Arrow::RecordBatch), columns : Array(String)? = nil) : Array(String)
    result = [] of String
    batches.each do |batch|
      wanted = columns ? columns.map { |name| batch.schema.index_of(name) } : (0...batch.columns.size).to_a
      batch.row_count.times do |k|
        i = batch.selection.try(&.[k].to_i32) || k
        result << JSON.build do |json|
          json.object do
            wanted.each { |c| json.field(batch.schema[c].name) { write(json, Sql::Columns.get(batch.columns[c], i), Sql::Type.from_field(batch.schema[c])) } }
          end
        end
      end
      batch.release
    end
    result.sort!
  end

  def rows(table : Arrow::Delta::DeltaTable, pool, columns : Array(String)? = nil, predicates = [] of Arrow::Predicate) : Array(String)
    rows(table.read_batches(predicates: predicates, pool: pool), columns)
  end

  def json(value : Sql::Value, type : Sql::Type) : String
    JSON.build { |json| write(json, value, type) }
  end

  private def write(json : JSON::Builder, value : Sql::Value, type : Sql::Type) : Nil
    return json.null if value.nil?
    case type.kind
    when .struct?  then json.object { value.as(Sql::Composite).items.each_with_index { |item, i| json.field(type.parts[i].name) { write(json, item, type.parts[i].type) } } }
    when .array?   then json.array { value.as(Sql::Composite).items.each { |item| write(json, item, type.element) } }
    when .map?     then write_map(json, value.as(Sql::Composite), type)
    when .variant? then json.raw(Sql::Variants.ref(value).to_json)
    when .decimal? then json.number(value.as(Int128))
    when .binary?  then json.string(value.as(Bytes).hexstring)
    else
      case value
      when Bool    then json.bool(value)
      when String  then json.string(value)
      when Float64 then json.number(value)
      when Int64   then json.number(value)
      end
    end
  end

  private def write_map(json : JSON::Builder, value : Sql::Composite, type : Sql::Type) : Nil
    pairs = (value.keys || [] of Sql::Value).map_with_index do |key, i|
      {key, value.items[i]}.map_with_index { |cell, part| JSON.build { |inner| write(inner, cell, type.parts[part].type) } }
    end
    json.array { pairs.sort!.each { |pair| json.array { pair.each { |text| json.raw(text) } } } }
  end
end
