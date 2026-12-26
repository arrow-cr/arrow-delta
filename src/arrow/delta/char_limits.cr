require "./values"

module Arrow
  module Delta
    # :nodoc:
    # Greatest lengths of the strings in a column that Spark declared as `char(n)` or
    # `varchar(n)`, or that contains such types, as in `array<struct<code:char(2)>>`. Delta
    # itself only knows strings; Spark keeps the declared type in the column's metadata.
    class CharLimits
      private MAX_DEPTH = 100

      # Limit of the value itself, if it is a string.
      getter max : Int32?
      # Limits inside of the fields of a struct, the elements of an array (at 0), or the keys
      # (0) and values (1) of a map.
      getter parts : Hash(Int32, CharLimits)

      def initialize(@max : Int32? = nil, @parts : Hash(Int32, CharLimits) = {} of Int32 => CharLimits)
      end

      # Limits declared by the type `text`. `nil` if there are none or `text` is not a type.
      def self.parse?(text : String) : CharLimits?
        reader = Char::Reader.new(text)
        limits = parse(pointerof(reader), 0) || return
        limits unless reader.has_next? || limits.empty?
      end

      # These limits for a column of `type`. Changes to the column since, such as a dropped or
      # renamed field, need not be in the declared type: parts without a counterpart have no
      # limit.
      def within(type : Arrow::DataType) : CharLimits
        fields = NestedColumns.children(type)
        return CharLimits.new(@max) if fields.empty?
        kept = {} of Int32 => CharLimits
        @parts.each do |i, limits|
          at = struct_type? ? NestedColumns.index(fields, names[i]) : i
          kept[at] = limits.within(fields[at].data_type) if at && at < fields.size
        end
        result = CharLimits.new(parts: kept)
        result.struct_type = struct_type?
        result
      end

      def empty? : Bool
        @max.nil? && @parts.each_value.all?(&.empty?)
      end

      # First string in `value` that is too long, with its limit.
      def exceeded_by(value : Sql::Value) : {String, Int32}?
        case value
        when String
          max = @max
          return {value, max} if max && value.bytesize > max && value.size > max
        when Sql::Composite
          @parts.each do |i, limits|
            # The values of a map are items, as are the elements of an array.
            if keys = value.keys
              cells = i == 0 ? keys : value.items
            elsif struct_type?
              cells = value.items[i, 1]
            else
              cells = value.items
            end
            cells.each { |cell| limits.exceeded_by(cell).try { |found| return found } }
          end
        end
      end

      protected property? struct_type = false
      # Names of the fields of a struct.
      protected getter names = [] of String

      private def self.parse(reader : Char::Reader*, depth : Int32) : CharLimits?
        return if depth > MAX_DEPTH
        name = String.build do |io|
          # The commas in `decimal(5,2)` do not separate types.
          enclosed = false
          while reader.value.has_next? && (enclosed || !reader.value.current_char.in?('<', '>', ','))
            c = reader.value.current_char
            enclosed = c == '(' || (enclosed && c != ')')
            io << c
            reader.value.next_char
          end
        end.strip
        unless reader.value.current_char == '<'
          max = name.match(/\A(?:var)?char\(\s*([0-9]{1,9})\s*\)\z/i).try(&.[1].to_i)
          return new(max)
        end
        result = new
        result.struct_type = name.compare("struct", case_insensitive: true) == 0
        i = 0
        while reader.value.current_char.in?('<', ',')
          reader.value.next_char
          result.names << (field_name(reader) || return) if result.struct_type?
          result.parts[i] = parse(reader, depth + 1) || return
          i += 1
        end
        return unless reader.value.current_char == '>'
        reader.value.next_char
        result
      end

      # Reads the name of a field, which may be in backticks, and the colon after it.
      private def self.field_name(reader : Char::Reader*) : String?
        quoted = false
        name = String::Builder.new
        while reader.value.has_next?
          c = reader.value.current_char
          reader.value.next_char
          if c == '`'
            # Two of them stand for one that is part of the name.
            name << c if !quoted && !name.empty?
            quoted = !quoted
          elsif c == ':' && !quoted
            return name.to_s.strip
          else
            name << c
          end
        end
      end
    end
  end
end
