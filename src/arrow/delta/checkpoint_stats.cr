require "json"
require "./actions"
require "./column_layout"
require "./stats"

module Arrow
  module Delta
    # :nodoc:
    # Form in which checkpoints hold file statistics: the JSON string, typed columns, or both.
    class CheckpointStats
      PARSED     = "stats_parsed"
      PARTITIONS = "partitionValues_parsed"

      getter? json : Bool
      # The typed columns, as members of the `add` struct.
      getter fields = [] of Arrow::Field
      @columns = [] of Arrow::Field
      @bounded = [] of Arrow::Field
      @partitions = [] of Arrow::Field

      def initialize(@json = true)
      end

      # Follows `delta.checkpoint.writeStatsAsJson` and `delta.checkpoint.writeStatsAsStruct`.
      def self.for(metadata : MetadataAction?) : CheckpointStats
        return new unless metadata
        stats = new(json: metadata.configuration["delta.checkpoint.writeStatsAsJson"]?.try(&.downcase) != "false")
        stats.add_struct(metadata) if metadata.enabled?("delta.checkpoint.writeStatsAsStruct")
        stats
      end

      protected def add_struct(metadata : MetadataAction) : Nil
        layout = ColumnLayout.new(metadata.schema, metadata)
        layout.stored.fields.each do |field|
          if metadata.partition_columns.includes?(layout.logical_name(field.name))
            @partitions << Arrow::Field.new(field.name, plain(field.data_type))
          else
            bounds(field).try { |found| @bounded << found }
            @columns << counts(field)
          end
        end
        members = [Arrow::Field.new("numRecords", Arrow::DataType.int64), Arrow::Field.new("tightBounds", Arrow::DataType.boolean)]
        {"minValues", "maxValues"}.each { |name| members << group(name, @bounded) unless @bounded.empty? }
        members << group("nullCount", @columns) unless @columns.empty?
        @fields << group(PARSED, members)
        @fields << group(PARTITIONS, @partitions) unless @partitions.empty?
      end

      private def group(name : String, children : Array(Arrow::Field)) : Arrow::Field
        Arrow::Field.new(name, Arrow::DataType.struct_type(children))
      end

      # The type that Delta has for `type`.
      private def plain(type : Arrow::DataType) : Arrow::DataType
        json, _ = DeltaSchemaCodec.type_json(Arrow::Field.new("value", type))
        DeltaSchemaCodec.primitive_type(json.as_s)
      end

      # The part of `field` that has minimum and maximum values.
      private def bounds(field : Arrow::Field) : Arrow::Field?
        type = field.data_type
        if type.struct? && !DeltaSchemaCodec.variant?(field)
          kept = [] of Arrow::Field
          NestedColumns.children(type).each { |child| bounds(child).try { |found| kept << found } }
          return kept.empty? ? nil : group(field.name, kept)
        end
        return if type.nested? || type.kind.boolean? || type.binary?
        Arrow::Field.new(field.name, plain(type))
      end

      private def counts(field : Arrow::Field) : Arrow::Field
        return Arrow::Field.new(field.name, Arrow::DataType.int64) if !field.data_type.struct? || DeltaSchemaCodec.variant?(field)
        group(field.name, NestedColumns.children(field.data_type).map { |child| counts(child) })
      end

      # Builds typed column `index` for a row group. Rows of other actions are `nil`.
      def column(index : Int32, rows : Array(AddAction?), pool : Arrow::MemoryPool) : Arrow::ColumnArray
        if @fields[index].name == PARTITIONS
          return record(rows, @partitions, pool) do |field|
            values = rows.map { |add| (Arrow::Predicate.parse_partition_value(add.partition_values[field.name]?, field.data_type) if add).as(PredicateValue) }
            leaf(field.data_type, values, pool)
          end
        end
        stats = rows.map { |add| add.try(&.stats).try { |raw| DeltaFileStats.parse(raw) } }
        record(stats, NestedColumns.children(@fields[index].data_type), pool) do |field|
          case field.name
          when "numRecords"  then Arrow::Int64Array.from_nullable(stats.map(&.try(&.num_records)), pool: pool).as(Arrow::ColumnArray)
          when "tightBounds" then Arrow::BooleanArray.from_nullable(stats.map(&.try(&.tight_bounds?)), pool: pool).as(Arrow::ColumnArray)
          when "nullCount"
            section(stats, field, "", pool) { |path, _| Arrow::Int64Array.from_nullable(stats.map(&.try(&.nulls(path))), pool: pool).as(Arrow::ColumnArray) }
          else
            upper = field.name == "maxValues"
            section(stats, field, "", pool) do |path, type|
              leaf(type, stats.map { |found| (found.bound(path, type, upper: upper) if found).as(PredicateValue) }, pool)
            end
          end
        end
      end

      # The struct `field`, whose leaves the block makes for their path and type.
      private def section(rows : Array, field : Arrow::Field, prefix : String, pool : Arrow::MemoryPool, &block : String, Arrow::DataType -> Arrow::ColumnArray) : Arrow::ColumnArray
        record(rows, NestedColumns.children(field.data_type), pool) do |child|
          path = "#{prefix}#{child.name}"
          child.data_type.struct? ? section(rows, child, "#{path}#{ColumnLayout::SEPARATOR}", pool, &block) : block.call(path, child.data_type)
        end
      end

      private def record(rows : Array, fields : Array(Arrow::Field), pool : Arrow::MemoryPool, &block : Arrow::Field -> Arrow::ColumnArray) : Arrow::ColumnArray
        Arrow::Handles.collect do |handles|
          columns = fields.map { |field| handles.add(block.call(field)).as(Arrow::ColumnArray) }
          validity = handles.add(rows.any?(Nil) ? Arrow::ValidityBitmap.from_bools(rows.map { |row| !row.nil? }, pool) : nil)
          Arrow::StructArray.new(fields.map(&.name), columns, rows.size, validity, Arrow::DataType.struct_type(fields)).as(Arrow::ColumnArray)
        end
      end

      private def leaf(type : Arrow::DataType, values : Array(PredicateValue), pool : Arrow::MemoryPool) : Arrow::ColumnArray
        cells = values.map do |value|
          case value
          in Nil, Bool, Int64, Int128, Float64, String, Bytes then value.as(Sql::Value)
          in Float32                                          then value.to_f64.as(Sql::Value)
          in Int8, Int16, Int32, UInt8, UInt16, UInt32, UInt64
            value.to_i64.as(Sql::Value)
          end
        end
        Sql::Columns.build(type, cells, pool)
      end

      # Statistics of row `i` of a `stats_parsed` column in JSON form.
      def self.json(column : Arrow::StructArray, i : Int32) : String?
        return if column.null?(i)
        JSON.build do |json|
          json.object do
            column.field_names.each_with_index do |name, k|
              child = column.children[k]
              case name
              when "numRecords", "tightBounds"           then write(json, name, child, i) unless child.null?(i)
              when "minValues", "maxValues", "nullCount" then write(json, name, child, i) unless child.null?(i)
              end
            end
          end
        end
      end

      private def self.write(json : JSON::Builder, name : String, column : Arrow::ColumnArray, i : Int32) : Nil
        return if column.null?(i)
        type = column.data_type
        case value = column.is_a?(Arrow::StructArray) ? nil : cell(column, i)
        when Nil
          return unless column.is_a?(Arrow::StructArray)
          json.field name do
            json.object { column.field_names.each_with_index { |child, k| write(json, child, column.children[k], i) } }
          end
        when Bool    then json.field name, value
        when Float64 then json.field name, value if value.finite?
        when Int128  then json.field(name) { json.raw(Sql::Decimals.format(value, type.decimal_scale.to_i32)) }
        when String  then json.field name, value if value.valid_encoding?
        when Int64
          case type.kind
          when .date32?    then DeltaFileStats.iso_date(value).try { |text| json.field name, text }
          when .timestamp? then timestamp(column.as(Arrow::Int64Array).values_ptr[i], type).try { |text| json.field name, text }
          else                  json.field name, value
          end
        end
      end

      private def self.cell(column : Arrow::ColumnArray, i : Int32) : Sql::Value
        Sql::Columns.get(column, i)
      rescue Arrow::UnsupportedError
        nil
      end

      # Writers truncate statistics to milliseconds; the text says so, for its readers to widen it.
      private def self.timestamp(value : Int64, type : Arrow::DataType) : String?
        DeltaFileStats.iso_timestamp(value, type, false).try(&.sub(/(\.\d{3})0+(?=\D|\z)/, "\\1"))
      end
    end
  end
end
