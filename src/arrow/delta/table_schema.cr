require "json"
require "uuid"
require "./errors"
require "./schema_codec"
require "./actions"

module Arrow
  module Delta
    # :nodoc:
    # Edits `metaData.schemaString` in its JSON form, so that field metadata written by
    # other engines survives schema changes with its original types.
    #
    # Fields inside of others are named by their path, with the parts `element`, `key` and
    # `value` for what an array or a map contains: `orders.element.price`.
    class TableSchema
      ID           = "delta.columnMapping.id"
      PHYSICAL     = "delta.columnMapping.physicalName"
      NESTED_IDS   = "delta.columnMapping.nested.ids"
      MODE         = "delta.columnMapping.mode"
      MAX_ID       = "delta.columnMapping.maxColumnId"
      TYPE_CHANGES = "delta.typeChanges"

      alias Item = Hash(String, JSON::Any)

      # A field, and the list of fields that it is one of.
      record Place, siblings : Array(JSON::Any), index : Int32, path : Array(String) do
        def field : JSON::Any
          siblings[index]
        end

        def name : String
          path.last
        end
      end

      getter fields : Array(JSON::Any)

      def initialize(schema_string : String)
        @fields = begin
          parsed = JSON.parse(schema_string)["fields"].as_a
          parsed.each(&.as_h["name"].as_s)
          parsed
        rescue ex : JSON::ParseException | KeyError | TypeCastError
          raise Arrow::SchemaError.new("Failed to parse Delta schemaString: #{ex.message}")
        end
      end

      # Splits a list of column names as in table properties: ``a, b.c, `d.e`.f``.
      def self.split_names(text : String) : Array(Array(String))
        names = [[] of String]
        part = String::Builder.new
        quoted = false
        finish = -> do
          name = part.to_s
          names.last << name.strip unless name.blank?
          part = String::Builder.new
        end
        text.each_char do |char|
          case char
          when '`' then quoted = !quoted
          when '.' then quoted ? part << char : finish.call
          when ','
            next part << char if quoted
            finish.call
            names << [] of String
          else part << char
          end
        end
        finish.call
        names.reject(&.empty?)
      end

      def self.from_arrow(schema : Arrow::Schema) : TableSchema
        new(DeltaSchemaCodec.to_delta_json(schema))
      end

      def to_json : String
        {type: "struct", fields: @fields}.to_json
      end

      def index(name : String) : Int32?
        TableSchema.index(@fields, name)
      end

      def self.index(fields : Array(JSON::Any), name : String) : Int32?
        fields.index { |f| f["name"].as_s == name } ||
          fields.index { |f| f["name"].as_s.compare(name, case_insensitive: true, options: Unicode::CaseOptions::Fold) == 0 }
      end

      # Finds a column, or a field at any level by its dotted path.
      def place?(path : String) : Place?
        index(path).try { |i| return Place.new(@fields, i, [@fields[i]["name"].as_s]) }
        find(@fields, path, [] of String)
      end

      def place(path : String) : Place
        place?(path) || raise Arrow::SchemaError.new("Column #{path.inspect} is not in the Delta table schema")
      end

      def [](name : String) : JSON::Any
        place(name).field
      end

      private def find(fields : Array(JSON::Any), path : String, above : Array(String)) : Place?
        index(path, fields).try { |i| return Place.new(fields, i, above + [fields[i]["name"].as_s]) }
        fields.each do |field|
          name = field["name"].as_s
          next unless rest = after(path, name)
          found = within(field["type"], rest, above + [name]) { |inner, tail, names| find(inner, tail, names) }
          return found if found
        end
      end

      private def index(name : String, fields : Array(JSON::Any)) : Int32?
        TableSchema.index(fields, name)
      end

      private def after(path : String, name : String) : String?
        return unless path.size > name.size && path[name.size] == '.'
        path[(name.size + 1)..] if path[0, name.size].compare(name, case_insensitive: true, options: Unicode::CaseOptions::Fold) == 0
      end

      # Yields the fields of the struct that `path` leads to or through, below `type`.
      private def within(type : JSON::Any, path : String, names : Array(String), &block : Array(JSON::Any), String, Array(String) -> Place?) : Place?
        nested = type.as_h? || return
        case nested["type"].as_s
        when "struct" then block.call(nested["fields"].as_a, path, names)
        when "array"  then after(path, "element").try { |rest| within(nested["elementType"], rest, names + ["element"], &block) }
        when "map"
          {"key", "value"}.each do |part|
            next unless rest = after(path, part)
            return within(nested["#{part}Type"], rest, names + [part], &block)
          end
        end
      end

      # Fields of the struct at `path`, which may be one inside of an array or a map.
      # All columns for an empty path.
      def struct_at(path : String) : Array(JSON::Any)
        return @fields if path.empty?
        type = type_at(path).try(&.as_h?)
        unless type && type["type"].as_s == "struct"
          raise Arrow::SchemaError.new("#{path.inspect} is not a struct in the Delta table schema")
        end
        type["fields"].as_a
      end

      # The type at `path`, which may end with `element`, `key` or `value`.
      def type_at(path : String) : JSON::Any?
        owner, parts = owner_of(path) || return
        type = owner.field["type"]
        parts.each { |part| type = type.as_h["#{part}Type"] }
        type
      end

      # The field nearest to `path`, and the parts that lead on from it.
      def owner_of(path : String) : {Place, Array(String)}?
        place?(path).try { |found| return {found, [] of String} }
        dot = path.rindex('.') || return
        part = path[(dot + 1)..].downcase
        return unless part.in?("element", "key", "value")
        owner, parts = owner_of(path[0, dot]) || return
        type = owner.field["type"]
        parts.each { |step| type = type.as_h["#{step}Type"] }
        return unless type.as_h?.try(&.has_key?("#{part}Type"))
        {owner, parts + [part]}
      end

      # Replaces the type at `parts` below `field`.
      def set_type(field : JSON::Any, parts : Array(String), type : JSON::Any) : Nil
        holder = field.as_h
        return holder["type"] = type if parts.empty?
        (parts.size - 1).times { |i| holder = (i == 0 ? holder["type"] : holder["#{parts[i - 1]}Type"]).as_h }
        holder = parts.size == 1 ? holder["type"].as_h : holder["#{parts[-2]}Type"].as_h
        holder["#{parts.last}Type"] = type
      end

      # Yields all fields at every level, outer ones first.
      def each_field(&block : JSON::Any ->) : Nil
        TableSchema.each_field(@fields, &block)
      end

      protected def self.each_field(fields : Array(JSON::Any), &block : JSON::Any ->) : Nil
        fields.each do |field|
          block.call(field)
          structs_in(field["type"]) { |inner| each_field(inner, &block) }
        end
      end

      # Yields the fields of the structs in `type` that are not inside of other structs.
      protected def self.structs_in(type : JSON::Any, &block : Array(JSON::Any) ->) : Nil
        nested = type.as_h? || return
        case nested["type"].as_s
        when "struct" then block.call(nested["fields"].as_a)
        when "array"  then structs_in(nested["elementType"], &block)
        when "map"
          structs_in(nested["keyType"], &block)
          structs_in(nested["valueType"], &block)
        end
      end

      def metadata(field : JSON::Any) : Item
        field["metadata"]?.try(&.as_h?) || Item.new
      end

      def set(field : JSON::Any, key : String, value : JSON::Any::Type) : Nil
        field.as_h["metadata"] = JSON::Any.new(metadata(field).merge({key => JSON::Any.new(value)}))
      end

      def unset(field : JSON::Any, key : String) : Nil
        field.as_h["metadata"] = JSON::Any.new(metadata(field).reject(key))
      end

      # Raises unless all names within a struct differ, regardless of case.
      def ensure_distinct! : Nil
        check_names(@fields, "")
        each_field { |field| TableSchema.structs_in(field["type"]) { |inner| check_names(inner, " in #{field["name"].as_s.inspect}") } }
      end

      private def check_names(fields : Array(JSON::Any), where : String) : Nil
        seen = Set(String).new
        fields.each do |field|
          name = field["name"].as_s
          raise Arrow::SchemaError.new("Delta column names must be unique regardless of case: #{name.inspect}#{where}") unless seen.add?(name.downcase(Unicode::CaseOptions::Fold))
        end
      end

      # Gives every field at every level an id and a physical name. Columns of a table that
      # had no mapping before keep their names as physical names, which existing files use.
      # What arrays and maps contain has ids as well in tables compatible with Iceberg.
      def assign_mapping(configuration : Hash(String, String), existing : Bool) : Nil
        max = configuration[MAX_ID]?.try(&.to_i64?) || 0_i64
        each_field do |field|
          max = Math.max(max, metadata(field)[ID]?.try(&.as_i64?) || 0_i64)
          metadata(field)[NESTED_IDS]?.try(&.as_h?).try &.each_value { |id| max = Math.max(max, id.as_i64? || 0_i64) }
        end
        each_field do |field|
          set(field, ID, max += 1) unless metadata(field).has_key?(ID)
          set(field, PHYSICAL, existing ? field["name"].as_s : "col-#{UUID.random}") unless metadata(field).has_key?(PHYSICAL)
        end
        if configuration["delta.enableIcebergCompatV2"]?.try(&.downcase) == "true"
          each_field do |field|
            physical = metadata(field)[PHYSICAL].as_s
            known = metadata(field)[NESTED_IDS]?.try(&.as_h?) || Item.new
            ids = Item.new
            nested_paths(field["type"], physical) { |path| ids[path] = known[path]? || JSON::Any.new(max += 1) }
            ids.empty? ? unset(field, NESTED_IDS) : set(field, NESTED_IDS, ids)
          end
        end
        raise Error.new("Delta table has no column IDs left") if max > Int32::MAX
        configuration[MAX_ID] = max.to_s
      end

      # Yields the paths of what the arrays and maps in `type` contain, up to structs.
      private def nested_paths(type : JSON::Any, path : String, &block : String ->) : Nil
        nested = type.as_h? || return
        case nested["type"].as_s
        when "array"
          block.call("#{path}.element")
          nested_paths(nested["elementType"], "#{path}.element", &block)
        when "map"
          {"key", "value"}.each do |part|
            block.call("#{path}.#{part}")
            nested_paths(nested["#{part}Type"], "#{path}.#{part}", &block)
          end
        end
      end

      # Adopts ids, physical names, and other metadata of same-named fields of `previous`.
      def inherit(previous : TableSchema) : Nil
        inherit(@fields, previous.fields)
      end

      private def inherit(fields : Array(JSON::Any), previous : Array(JSON::Any)) : Nil
        fields.each do |field|
          next unless i = TableSchema.index(previous, field["name"].as_s)
          old = metadata(previous[i])
          kept = old.select { |k, _| !k.starts_with?("arrow_") && k != TYPE_CHANGES }
          field.as_h["metadata"] = JSON::Any.new(kept.merge(metadata(field)))
          inherit_type(field["type"], previous[i]["type"])
        end
      end

      private def inherit_type(type : JSON::Any, previous : JSON::Any) : Nil
        mine, theirs = type.as_h?, previous.as_h?
        return unless mine && theirs && mine["type"] == theirs["type"]
        case mine["type"].as_s
        when "struct" then inherit(mine["fields"].as_a, theirs["fields"].as_a)
        when "array"  then inherit_type(mine["elementType"], theirs["elementType"])
        when "map"
          inherit_type(mine["keyType"], theirs["keyType"])
          inherit_type(mine["valueType"], theirs["valueType"])
        end
      end
    end
  end
end
