require "json"
require "arrow-array"
require "arrow-parquet"
require "arrow-variant"

module Arrow
  module Delta
    # Encodes and decodes `Arrow::Schema` to/from Delta Lake's Spark StructType
    # JSON format (`metaData.schemaString`), at any level of nesting.
    #
    # Arrow types that Delta has no name for, such as unsigned integers, fixed-size lists
    # or timestamps in nanoseconds, are stored as the closest Delta type along with a hint
    # in the metadata of the nearest field, which other Delta readers ignore.
    #
    # A `variant` column is a struct of the binary columns `metadata` and `value` whose
    # field has the Arrow extension type `arrow.parquet.variant`; see `Arrow::Variant::VariantColumn`.
    #
    # ```
    # schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
    # json = Arrow::Delta::DeltaSchemaCodec.to_delta_json(schema)
    # decoded = Arrow::Delta::DeltaSchemaCodec.from_delta_json(json)
    # ```
    module DeltaSchemaCodec
      extend self

      # Storage type of columns of type `variant`.
      VARIANT = Arrow::DataType.struct_type([
        Arrow::Field.new("metadata", Arrow::DataType.binary_view, nullable: false),
        Arrow::Field.new("value", Arrow::DataType.binary_view, nullable: true),
      ])

      # Field metadata that marks a column as `variant`.
      VARIANT_METADATA = {
        "ARROW:extension:name"     => Arrow::Variant::VariantColumn::EXTENSION_NAME,
        "ARROW:extension:metadata" => "",
      }

      # Field metadata that Delta readers expect as JSON numbers, booleans, or arrays.
      private TYPED_METADATA = {
        "delta.columnMapping.id", "delta.columnMapping.nested.ids", "delta.identity.start", "delta.identity.step",
        "delta.identity.highWaterMark", "delta.identity.allowExplicitInsert", "delta.typeChanges",
        "parquet.field.id", "parquet.field.nested.ids",
      }

      # Hints on how a Delta type is held in Arrow.
      private TYPE     = "arrow_type"
      private UNIT     = "arrow_time_unit"
      private TIMEZONE = "arrow_timezone"

      # Returns `true` if `field` holds Delta's `variant` type.
      def variant?(field : Arrow::Field) : Bool
        field.data_type.struct? && Arrow::Variant::VariantColumn.variant?(field)
      end

      # Encodes an `Arrow::Schema` into Delta Lake's Spark StructType JSON
      # representation (`metaData.schemaString`), preserving field nullability,
      # user metadata, and Arrow-specific type hints (e.g., unsigned integers,
      # timestamp units/timezones, and durations).
      #
      # ```
      # schema = Arrow::Schema.new([
      #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      #   Arrow::Field.new("tags", Arrow::DataType.list(Arrow::DataType.utf8_view)),
      # ])
      # json = Arrow::Delta::DeltaSchemaCodec.to_delta_json(schema)
      # ```
      def to_delta_json(schema : Arrow::Schema) : String
        JSON.build { |json| write_struct(json, schema.fields) }
      end

      # :nodoc:
      # The type of `field` as in `metaData.schemaString`, with the hints it needs.
      def type_json(field : Arrow::Field) : {JSON::Any, Hash(String, String)}
        hints = {} of String => String
        text = JSON.build { |json| write_type(json, field, "", hints) }
        {JSON.parse(text), hints}
      end

      private def write_struct(json : JSON::Builder, fields : Array(Arrow::Field)) : Nil
        json.object do
          json.field "type", "struct"
          json.field "fields" do
            json.array { fields.each { |field| write_field(json, field) } }
          end
        end
      end

      private def write_field(json : JSON::Builder, field : Arrow::Field) : Nil
        hints = {} of String => String
        json.object do
          json.field "name", field.name
          json.field("type") { write_type(json, field, "", hints) }
          json.field "nullable", field.nullable?
          json.field "metadata" do
            json.object do
              field.metadata.try &.each do |key, value|
                next if derived?(key)
                TYPED_METADATA.includes?(key) ? json.field(key) { json.raw(checked_json(key, value)) } : json.field(key, value)
              end
              hints.each { |key, value| json.field key, value }
            end
          end
        end
      end

      # Whether `key` describes a Parquet file or an Arrow type, and not the column.
      private def derived?(key : String) : Bool
        key.starts_with?("PARQUET:") || key.starts_with?("ARROW:extension:") || key.starts_with?("arrow_")
      end

      # `path` leads to the type from the nearest struct field, as in `element.key`.
      private def write_type(json : JSON::Builder, field : Arrow::Field, path : String, hints : Hash(String, String)) : Nil
        type = field.data_type
        return json.string("variant") if variant?(field)
        case type.kind
        when .struct?
          fields = NestedColumns.children(type)
          raise Arrow::UnsupportedError.new("Delta structs need at least one field") if fields.empty?
          write_struct(json, fields)
        when .list?, .list_view?, .fixed_size_list?
          hint(hints, TYPE, path, type.list_view? ? "list_view" : "fixed_size_list(#{type.fixed_list_size})") unless type.list?
          element = type.child_field
          json.object do
            json.field "type", "array"
            json.field("elementType") { write_type(json, element, below(path, "element"), hints) }
            json.field "containsNull", element.nullable?
          end
        when .map?
          json.object do
            json.field "type", "map"
            json.field("keyType") { write_type(json, type.child_field(0), below(path, "key"), hints) }
            json.field("valueType") { write_type(json, type.child_field(1), below(path, "value"), hints) }
            json.field "valueContainsNull", type.child_field(1).nullable?
          end
        else
          json.string(primitive(type, path, hints))
        end
      end

      private def below(path : String, part : String) : String
        path.empty? ? part : "#{path}.#{part}"
      end

      private def hint(hints : Hash(String, String), key : String, path : String, value : String) : Nil
        hints[path.empty? ? key : "#{key}.#{path}"] = value
      end

      private def hint?(meta : Hash(String, String), key : String, path : String) : String?
        meta[path.empty? ? key : "#{key}.#{path}"]?
      end

      # Decodes a Delta Lake Spark StructType JSON string (`metaData.schemaString`)
      # back into an `Arrow::Schema`. Raises `Arrow::SchemaError` on malformed JSON
      # or missing fields, and `Arrow::UnsupportedError` for unsupported types.
      #
      # ```
      # schema = Arrow::Delta::DeltaSchemaCodec.from_delta_json(json)
      # schema.column_names # => ["id", "name"]
      # ```
      def from_delta_json(schema_string : String) : Arrow::Schema
        parsed = JSON.parse(schema_string).as_h
        Arrow::Schema.new(read_fields(parsed, "schemaString"))
      rescue ex : JSON::ParseException | KeyError | TypeCastError
        raise Arrow::SchemaError.new("Failed to parse Delta schemaString: #{ex.message}")
      end

      private def read_fields(struct_type : Hash(String, JSON::Any), at : String) : Array(Arrow::Field)
        raw = struct_type["fields"]?.try(&.as_a?) || raise Arrow::SchemaError.new("Invalid Delta #{at}: missing 'fields'")
        raw.map { |item| read_field(item.as_h) }
      end

      private def read_field(item : Hash(String, JSON::Any)) : Arrow::Field
        name = item["name"].as_s
        nullable = item["nullable"]?.try(&.as_bool?)
        meta = {} of String => String
        item["metadata"]?.try(&.as_h?).try &.each { |key, value| meta[key] = value.as_s? || value.to_json }
        type, extra = read_type(item["type"], name, "", meta)
        kept = meta.reject { |key, _| key.starts_with?("arrow_") }
        kept.merge!(extra) if extra
        Arrow::Field.new(name, type, nullable: nullable.nil? || nullable, metadata: kept.empty? ? nil : kept)
      end

      # Returns the type and the metadata that its field needs for it.
      private def read_type(json : JSON::Any, name : String, path : String, meta : Hash(String, String)) : {Arrow::DataType, Hash(String, String)?}
        if text = json.as_s?
          return {VARIANT, VARIANT_METADATA} if text.compare("variant", case_insensitive: true) == 0
          return {read_primitive(text, path, meta), nil}
        end
        nested = json.as_h
        type = case kind = nested["type"].as_s
               when "struct" then Arrow::DataType.struct_type(read_fields(nested, "struct #{name.inspect}"))
               when "array"
                 element = part("item", nested["elementType"], flag(nested, "containsNull"), name, below(path, "element"), meta)
                 case held = hint?(meta, TYPE, path)
                 when "list_view" then Arrow::DataType.list_view(element)
                 when Nil         then Arrow::DataType.list(element)
                 else
                   size = held.lchop?("fixed_size_list(").try(&.rchop?(")")).try(&.to_i?)
                   size && size >= 0 ? Arrow::DataType.fixed_size_list(element, size) : Arrow::DataType.list(element)
                 end
               when "map"
                 key = part("key", nested["keyType"], false, name, below(path, "key"), meta)
                 value = part("value", nested["valueType"], flag(nested, "valueContainsNull"), name, below(path, "value"), meta)
                 Arrow::DataType.map(key, value)
               else raise Arrow::UnsupportedError.new("Unsupported Delta type #{kind.inspect} of column #{name.inspect}")
               end
        {type, nil}
      end

      private def flag(json : Hash(String, JSON::Any), key : String) : Bool
        json[key]?.try(&.as_bool?) != false
      end

      private def part(label : String, json : JSON::Any, nullable : Bool, name : String, path : String, meta : Hash(String, String)) : Arrow::Field
        type, extra = read_type(json, name, path, meta)
        Arrow::Field.new(label, type, nullable: nullable, metadata: extra)
      end

      private def checked_json(key : String, value : String) : String
        # Only checked and not written anew, which would change large numbers.
        JSON.parse(value)
        value
      rescue JSON::ParseException
        raise Arrow::SchemaError.new("Field metadata #{key.inspect} must be a JSON value, got #{value.inspect}")
      end

      private def primitive(type : Arrow::DataType, path : String, hints : Hash(String, String)) : String
        case type.kind
        when .null?        then "void"
        when .boolean?     then "boolean"
        when .int8?        then "byte"
        when .int16?       then "short"
        when .int32?       then "integer"
        when .int64?       then "long"
        when .float32?     then "float"
        when .float64?     then "double"
        when .utf8_view?   then "string"
        when .binary_view? then "binary"
        when .date32?      then "date"
        when .uint8?       then held(hints, path, "uint8", "short")
        when .uint16?      then held(hints, path, "uint16", "integer")
        when .uint32?      then held(hints, path, "uint32", "long")
        when .uint64?      then held(hints, path, "uint64", "long")
        when .duration?
          type.time_unit.try { |unit| hint(hints, UNIT, path, unit.to_s) }
          held(hints, path, "duration", "long")
        when .timestamp?
          unit, timezone = type.time_unit || Arrow::TimeUnit::Microsecond, type.timezone
          # Inside of other types, only what is unusual is worth a note.
          hint(hints, UNIT, path, unit.to_s) if path.empty? || !unit.microsecond?
          return "timestamp_ntz" unless timezone
          hint(hints, TIMEZONE, path, timezone) if path.empty? || timezone != "UTC"
          "timestamp"
        when .fixed_size_binary? then held(hints, path, "fixed_size_binary(#{type.fixed_byte_width})", "binary")
        when .decimal32?         then held(hints, path, "decimal32", decimal(type))
        when .decimal64?         then held(hints, path, "decimal64", decimal(type))
        when .decimal128?        then decimal(type)
        else
          raise Arrow::UnsupportedError.new("Delta has no type for #{type}")
        end
      end

      private def held(hints : Hash(String, String), path : String, as arrow : String, name : String) : String
        hint(hints, TYPE, path, arrow)
        name
      end

      private def decimal(type : Arrow::DataType) : String
        precision, scale = type.decimal_precision, type.decimal_scale
        raise Arrow::UnsupportedError.new("Delta has no type for #{type}, whose scale is not between 0 and its precision") unless 0 <= scale <= precision
        "decimal(#{precision},#{scale})"
      end

      # :nodoc:
      # The type that the protocol calls `name`.
      def primitive_type(name : String) : Arrow::DataType
        read_primitive(name, "", {} of String => String)
      end

      private def read_primitive(text : String, path : String, meta : Hash(String, String)) : Arrow::DataType
        type = case text.downcase
               when "void", "null"   then Arrow::DataType.null
               when "boolean"        then Arrow::DataType.boolean
               when "byte"           then Arrow::DataType.int8
               when "short"          then Arrow::DataType.int16
               when "integer", "int" then Arrow::DataType.int32
               when "long"           then Arrow::DataType.int64
               when "float"          then Arrow::DataType.float32
               when "double"         then Arrow::DataType.float64
               when "string"         then Arrow::DataType.utf8_view
               when "binary"         then Arrow::DataType.binary_view
               when "date"           then Arrow::DataType.date32
               when "timestamp", "timestamp_ntz"
                 # Delta timestamps have microsecond precision unless arrow-delta recorded another unit.
                 unit = Arrow::TimeUnit.from_name?(hint?(meta, UNIT, path)) || Arrow::TimeUnit::Microsecond
                 zoned = text.compare("timestamp", case_insensitive: true) == 0
                 Arrow::DataType.timestamp(unit, zoned ? hint?(meta, TIMEZONE, path) || "UTC" : nil)
               when "decimal" then Arrow::DataType.decimal128(10, 0)
               else
                 digits = text.match(/\Adecimal\(\s*([0-9]{1,2})\s*,\s*([0-9]{1,2})\s*\)\z/i)
                 unless digits && 1 <= digits[1].to_i <= 38 && digits[2].to_i <= digits[1].to_i
                   raise Arrow::UnsupportedError.new("Unsupported Delta column type: #{text.inspect}")
                 end
                 Arrow::DataType.decimal128(digits[1].to_i, digits[2].to_i)
               end
        apply_hint(type, path, meta)
      end

      # What `type` is held as, if the hint is still about this type: another engine may have
      # changed the column since.
      private def apply_hint(type : Arrow::DataType, path : String, meta : Hash(String, String)) : Arrow::DataType
        held = hint?(meta, TYPE, path) || return type
        case {type.kind, held}
        when {Arrow::TypeKind::Int16, "uint8"}  then Arrow::DataType.uint8
        when {Arrow::TypeKind::Int32, "uint16"} then Arrow::DataType.uint16
        when {Arrow::TypeKind::Int64, "uint32"} then Arrow::DataType.uint32
        when {Arrow::TypeKind::Int64, "uint64"} then Arrow::DataType.uint64
        when {Arrow::TypeKind::Int64, "duration"}
          Arrow::DataType.duration(Arrow::TimeUnit.from_name?(hint?(meta, UNIT, path)) || Arrow::TimeUnit::Nanosecond)
        when {Arrow::TypeKind::Decimal128, "decimal32"}
          type.decimal_precision <= 9 ? Arrow::DataType.decimal32(type.decimal_precision, type.decimal_scale) : type
        when {Arrow::TypeKind::Decimal128, "decimal64"}
          type.decimal_precision <= 18 ? Arrow::DataType.decimal64(type.decimal_precision, type.decimal_scale) : type
        else
          width = held.lchop?("fixed_size_binary(").try(&.rchop?(")")).try(&.to_i?)
          type.binary? && width && width > 0 ? Arrow::DataType.fixed_size_binary(width) : type
        end
      end
    end

    # Convenience alias for `DeltaSchemaCodec`.
    alias DeltaSchema = DeltaSchemaCodec
  end
end
