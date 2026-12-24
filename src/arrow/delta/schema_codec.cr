require "json"

module Arrow
  module Delta
    # Encodes and decodes `Arrow::Schema` to/from Delta Lake's Spark StructType
    # JSON format (`metaData.schemaString`).
    #
    # ```
    # schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
    # json = Arrow::Delta::DeltaSchemaCodec.to_delta_json(schema)
    # decoded = Arrow::Delta::DeltaSchemaCodec.from_delta_json(json)
    # ```
    module DeltaSchemaCodec
      extend self

      # Encodes an `Arrow::Schema` into Delta Lake's Spark StructType JSON
      # representation (`metaData.schemaString`), preserving field nullability,
      # user metadata, and Arrow-specific type hints (e.g., unsigned integers,
      # timestamp units/timezones, and durations).
      #
      # ```
      # schema = Arrow::Schema.new([
      #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
      #   Arrow::Field.new("name", Arrow::DataType.utf8_view, nullable: true),
      # ])
      # json = Arrow::Delta::DeltaSchemaCodec.to_delta_json(schema)
      # ```
      def to_delta_json(schema : Arrow::Schema) : String
        JSON.build do |json|
          json.object do
            json.field "type", "struct"
            json.field "fields" do
              json.array do
                schema.fields.each do |field|
                  json.object do
                    json.field "name", field.name
                    delta_type, extra_meta = arrow_to_delta_type(field.data_type)
                    json.field "type", delta_type
                    json.field "nullable", field.nullable?
                    json.field "metadata" do
                      json.object do
                        if fm = field.metadata
                          fm.each { |k, v| json.field k, v }
                        end
                        extra_meta.each { |k, v| json.field k, v }
                      end
                    end
                  end
                end
              end
            end
          end
        end
      end

      # Decodes a Delta Lake Spark StructType JSON string (`metaData.schemaString`)
      # back into an `Arrow::Schema`. Raises `Arrow::SchemaError` on malformed JSON
      # or missing fields, and `Arrow::UnsupportedError` for unsupported types.
      #
      # ```
      # schema = Arrow::Delta::DeltaSchemaCodec.from_delta_json(json)
      # schema.field_names # => ["id", "name"]
      # ```
      def from_delta_json(schema_string : String) : Arrow::Schema
        parsed = JSON.parse(schema_string)
        raw_fields = parsed["fields"]?.try(&.as_a?) || raise Arrow::SchemaError.new("Invalid Delta schemaString: missing 'fields'")
        fields = raw_fields.map do |item|
          name = item["name"].as_s
          type_str = item["type"].as_s
          nullable = item["nullable"]?.try(&.as_bool?)
          nullable = true if nullable.nil?

          meta = {} of String => String
          if raw_meta = item["metadata"]?.try(&.as_h?)
            raw_meta.each do |k, v|
              meta[k] = v.as_s? || v.to_json
            end
          end

          dt = delta_to_arrow_type(type_str, meta)
          user_meta = meta.reject { |k, _| k.starts_with?("arrow_") }
          Arrow::Field.new(name, dt, nullable: nullable, metadata: user_meta.empty? ? nil : user_meta)
        end
        Arrow::Schema.new(fields)
      rescue ex : JSON::ParseException | KeyError
        raise Arrow::SchemaError.new("Failed to parse Delta schemaString: #{ex.message}")
      end

      private def arrow_to_delta_type(dt : Arrow::DataType) : {String, Hash(String, String)}
        meta = {} of String => String
        type_str = case dt.kind
                   when .boolean? then "boolean"
                   when .int8?    then "byte"
                   when .int16?   then "short"
                   when .int32?   then "integer"
                   when .int64?   then "long"
                   when .uint8?
                     meta["arrow_type"] = "uint8"
                     "short"
                   when .uint16?
                     meta["arrow_type"] = "uint16"
                     "integer"
                   when .uint32?
                     meta["arrow_type"] = "uint32"
                     "long"
                   when .uint64?
                     meta["arrow_type"] = "uint64"
                     "long"
                   when .float32?     then "float"
                   when .float64?     then "double"
                   when .utf8_view?   then "string"
                   when .binary_view? then "binary"
                   when .date32?      then "date"
                   when .timestamp?
                     if tu = dt.time_unit
                       meta["arrow_time_unit"] = tu.to_s
                     end
                     if tz = dt.timezone
                       meta["arrow_timezone"] = tz
                       "timestamp"
                     else
                       "timestamp_ntz"
                     end
                   when .duration?
                     meta["arrow_type"] = "duration"
                     if tu = dt.time_unit
                       meta["arrow_time_unit"] = tu.to_s
                     end
                     "long"
                   else
                     raise Arrow::UnsupportedError.new("Delta schema does not support #{dt}")
                   end
        {type_str, meta}
      end

      private def delta_to_arrow_type(type_str : String, meta : Hash(String, String)) : Arrow::DataType
        case meta["arrow_type"]?
        when "uint8"  then return Arrow::DataType.uint8
        when "uint16" then return Arrow::DataType.uint16
        when "uint32" then return Arrow::DataType.uint32
        when "uint64" then return Arrow::DataType.uint64
        when "duration"
          tu = parse_time_unit(meta["arrow_time_unit"]?)
          return Arrow::DataType.duration(tu)
        end

        case type_str.downcase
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
          tu = parse_time_unit(meta["arrow_time_unit"]?)
          tz = meta["arrow_timezone"]? || (type_str.downcase == "timestamp" ? "UTC" : nil)
          Arrow::DataType.timestamp(tu, tz)
        else
          raise Arrow::UnsupportedError.new("Unsupported Delta column type: #{type_str.inspect}")
        end
      end

      private def parse_time_unit(raw : String?) : Arrow::TimeUnit
        Arrow::TimeUnit.from_name?(raw) || Arrow::TimeUnit::Nanosecond
      end
    end

    # Convenience alias for `DeltaSchemaCodec`.
    alias DeltaSchema = DeltaSchemaCodec
  end
end
