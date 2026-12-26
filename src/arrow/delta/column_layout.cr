require "json"
require "arrow-array"
require "arrow-dataset"
require "arrow-predicate"
require "./actions"
require "./errors"
require "./nested_columns"
require "./table_schema"

module Arrow
  module Delta
    # :nodoc:
    # How the columns of one table schema appear in data files, statistics and partition
    # values: under which names and IDs (column mapping, at every level of nesting), and in
    # which types.
    class ColumnLayout
      private alias Mapping = Arrow::Dataset::SchemaMapping

      # Separates the names of a path in `#filters` and `#stats`. No column name has it.
      SEPARATOR = '\u0000'

      # How columns are found in data files.
      enum Mode
        None
        Name
        Id
      end

      # The table schema, as users see it.
      getter logical : Arrow::Schema
      getter mode : Mode
      # The same columns as `ParquetScanPlan` has to be asked for them.
      getter scan : Arrow::Schema
      # The columns as they are written: physical names, field IDs, no void ones. Variants
      # are plain structs, as the protocol describes them: not all readers know their annotation.
      getter stored : Arrow::Schema
      # Like `#logical`, but with the types and columns of `#stored`.
      getter plain : Arrow::Schema
      # Columns, and fields of structs by their dotted path, that predicates may name.
      getter filters : Arrow::Schema
      # The same with the physical names that statistics and partition values have. Paths
      # are joined with `SEPARATOR`.
      getter stats : Arrow::Schema

      @names = {} of Int32 => Array(String)
      @renames = {} of String => String
      # Physical names of the top-level columns, by logical name.
      @physical = {} of String => String
      @partitions = {} of String => String
      @next_id = 0
      @timestamps : Bool
      @variants : Bool

      def self.new(schema : Arrow::Schema, metadata : MetadataAction?) : ColumnLayout
        new(schema, metadata.try(&.configuration) || {} of String => String, held: metadata.try(&.holds_types?) || false)
      end

      def self.new(schema : Arrow::Schema, metadata : MetadataAction, literal : Set(String)) : ColumnLayout
        new(schema, metadata.configuration, literal, metadata.holds_types?)
      end

      # Columns in `literal` are not the table's own and appear in files as they are.
      def initialize(@logical : Arrow::Schema, configuration : Hash(String, String), @literal : Set(String)? = nil, @held : Bool = false)
        @mode = case configuration[TableSchema::MODE]?
                when "name" then Mode::Name
                when "id"   then Mode::Id
                else             Mode::None
                end
        nested = @logical.fields.any? { |field| NestedColumns.children(field.data_type).size > 0 }
        converts = @logical.fields.any? { |field| NestedColumns.any?(field) { |f| f.data_type.null? || stored_unit(f.data_type) != f.data_type || DeltaSchemaCodec.variant?(f) } }
        if @mode.none? && !converts
          @scan = @stored = @plain = @logical
        else
          @scan = Arrow::Schema.new(@logical.fields.map { |field| literal?(field) ? field : scan_field(field) })
          @stored = Arrow::Schema.new(@logical.fields.compact_map { |field| literal?(field) ? field : stored_field(field) })
          @plain = Arrow::Schema.new(@logical.fields.compact_map { |field| plain_field(field) })
        end
        @logical.fields.each { |field| @physical[field.name] = column_name(field) } unless @mode.none?
        if @mode.none? && !nested
          @filters = @stats = @logical
        else
          filters, stats = [] of Arrow::Field, [] of Arrow::Field
          @logical.fields.each { |field| add_filters(field, field.name, column_name(field), filters, stats) }
          # A column of its own goes before the field of a struct with the same path.
          taken = @logical.fields.map(&.name).to_set
          @logical.fields.each { |field| add_filters(field, field.name, column_name(field), filters, stats, taken) }
          @filters, @stats = Arrow::Schema.new(filters), Arrow::Schema.new(stats)
          @filters.fields.each_with_index { |field, i| @renames[field.name] = @stats[i].name }
        end
        @physical.each { |name, physical| @partitions[physical] = name }
        @timestamps = @logical.fields.any? { |field| NestedColumns.any?(field, &.data_type.kind.timestamp?) }
        @variants = nested && @logical.fields.any? { |field| NestedColumns.any?(field) { |f| DeltaSchemaCodec.variant?(f) } }
      end

      private def literal?(field : Arrow::Field) : Bool
        @literal.try(&.includes?(field.name)) || false
      end

      private def column_name(field : Arrow::Field) : String
        literal?(field) ? field.name : physical_name(field)
      end

      # Whether all files hold the columns under names of their own.
      def mapped? : Bool
        !@mode.none?
      end

      # Whether some of the columns are or contain variants.
      getter? variants : Bool

      # Whether what `scan` returns still has to be converted to `#logical`.
      def converts? : Bool
        !@scan.same?(@logical)
      end

      # Whether files have to be looked at one by one before they can be scanned: their
      # timestamps may have another unit, variants more or fewer parts, unsigned integers
      # and the like the type that Delta has for them, and field IDs may be missing.
      def varies?(projection : Array(Int32)? = nil) : Bool
        return true if @mode.id? || @held
        return false unless @timestamps || @variants
        return true unless projection
        projection.any? do |i|
          # Columns beyond the table's own are internal ones.
          i < @logical.size && NestedColumns.any?(@logical[i]) { |f| f.data_type.kind.timestamp? || DeltaSchemaCodec.variant?(f) }
        end
      end

      # How a scan finds the columns.
      def mapping : Mapping?
        case @mode
        in .name? then Mapping.by_mapped_name(@names, variant_reader: NestedColumns::VARIANT_READER)
        in .id?
          Mapping.by_field_id(names: {} of Int32 => Array(String), variant_reader: NestedColumns::VARIANT_READER)
        in .none? then @variants ? Mapping.by_name(variant_reader: NestedColumns::VARIANT_READER) : nil
        end
      end

      # The same for one file, whose field IDs are translated to its own names.
      def mapping_for(tree : Arrow::Parquet::SchemaTree) : Mapping?
        return mapping unless @mode.id? && @variants
        names = {} of Int32 => Array(String)
        @scan.fields.each { |field| NestedColumns.any?(field) { |f| Mapping.field_id(f).try { |id| names[id] = [] of String }; false } }
        tree.fields.each { |node| collect_names(node, names) }
        Mapping.by_mapped_name(names, variant_reader: NestedColumns::VARIANT_READER)
      end

      private def collect_names(node : Arrow::Parquet::SchemaNode, names : Hash(Int32, Array(String))) : Nil
        node.field_id.try { |id| names[id]?.try(&.<<(node.name)) }
        node.children.each { |child| collect_names(child, names) }
      end

      # Physical name of the top-level column `name`.
      def physical(name : String) : String
        @physical[name]? || name
      end

      # Name of the column whose physical name is `physical`.
      def logical_name(physical : String) : String
        @partitions[physical]? || physical
      end

      # Path of physical names for the dotted `path`, or `nil` if there is no such column.
      def physical_path?(path : String) : Array(String)?
        return [physical(path)] if @logical.index_of?(path)
        @renames[path]?.try(&.split(SEPARATOR))
      end

      # Dotted path of logical names for a path of physical ones.
      def logical_path?(path : Array(String)) : String?
        joined = path.join(SEPARATOR)
        @stats.fields.index { |field| field.name == joined }.try { |i| @filters[i].name }
      end

      # Partition values under the logical names of their columns.
      def partition_values(values : PartitionValues) : PartitionValues?
        return if values.empty?
        mapped? ? values.transform_keys { |name| logical_name(name) } : values
      end

      # `predicates`, normalized for `#filters`, in terms of statistics and partition values.
      def for_stats(predicates : Array(Arrow::Predicate)) : Array(Arrow::Predicate)
        @renames.empty? ? predicates : predicates.map { |pred| rename(pred) }
      end

      private def rename(pred : Arrow::Predicate) : Arrow::Predicate
        Arrow::Predicate.new(
          pred.kind,
          column: @renames[pred.column]? || pred.column,
          op: pred.op,
          value: pred.value,
          values: pred.values,
          negated: pred.negated?,
          left: pred.left.try { |p| rename(p) },
          right: pred.right.try { |p| rename(p) },
        )
      end

      # Position in `#logical` of the column that holds what `column` names.
      def root_index?(column : String) : Int32?
        @logical.index_of?(column) || begin
          path = @renames[column]?.try(&.split(SEPARATOR, 2)[0])
          path && @logical.fields.index { |field| physical_name(field) == path }
        end
      end

      # Physical name of `field`, which is its own unless columns are mapped.
      def physical_name(field : Arrow::Field) : String
        return field.name if @mode.none?
        field.metadata.try(&.[TableSchema::PHYSICAL]?) || raise Arrow::SchemaError.new("Delta column #{field.name.inspect} has no physical name")
      end

      private def add_filters(field : Arrow::Field, logical : String, physical : String, filters : Array(Arrow::Field), stats : Array(Arrow::Field), taken : Set(String)? = nil) : Nil
        if taken.nil?
          filters << field
          stats << field.with_name(physical)
        elsif field.data_type.struct? && !DeltaSchemaCodec.variant?(field)
          NestedColumns.children(field.data_type).each do |child|
            path, stored = "#{logical}.#{child.name}", "#{physical}#{SEPARATOR}#{physical_name(child)}"
            if taken.add?(path)
              filters << child.with_name(path)
              stats << child.with_name(stored)
            end
            add_filters(child, path, stored, filters, stats, taken)
          end
        end
      end

      # Field IDs of what `field` contains outside of structs, by their path below it.
      private def nested_ids(field : Arrow::Field) : Hash(String, String)
        ids = {} of String => String
        json = field.metadata.try(&.["delta.columnMapping.nested.ids"]?) || return ids
        prefix = "#{physical_name(field)}."
        JSON.parse(json).as_h.each { |path, id| path.lchop?(prefix).try { |rest| ids[rest] = id.as_i64.to_s } }
        ids
      rescue ex : JSON::ParseException | TypeCastError
        raise Arrow::SchemaError.new("Delta column #{field.name.inspect} has malformed nested field IDs")
      end

      private def field_id(field : Arrow::Field) : String
        id = field.metadata.try(&.[TableSchema::ID]?)
        id && id.to_i32? ? id : raise Arrow::SchemaError.new("Delta column #{field.name.inspect} has no field ID")
      end

      private def scan_field(field : Arrow::Field) : Arrow::Field
        ids = {} of String => String
        id = case @mode
             in .none? then nil
             in .id?
               ids = nested_ids(field)
               field_id(field)
             in .name?
               # Files are searched by name, so these only have to be distinct.
               @names[@next_id += 1] = [physical_name(field)]
               @next_id.to_s
             end
        with_type(field, scan_type(field, "", ids), id)
      end

      private def with_type(field : Arrow::Field, type : Arrow::DataType, id : String?) : Arrow::Field
        metadata = field.metadata
        metadata = (metadata || {} of String => String).merge({Mapping::FIELD_ID_KEY => id}) if id
        Arrow::Field.new(field.name, type, nullable: field.nullable?, metadata: metadata)
      end

      private def scan_type(field : Arrow::Field, path : String, ids : Hash(String, String)) : Arrow::DataType
        type = field.data_type
        return type if DeltaSchemaCodec.variant?(field)
        if type.struct?
          return NestedColumns.with_children(type, NestedColumns.children(type).map { |child| scan_field(child) })
        end
        parts = NestedColumns.children(type)
        return stored_unit(type) if parts.empty?
        NestedColumns.with_children(type, parts.map_with_index { |child, i|
          at = "#{path}#{"." unless path.empty?}#{NestedColumns.part_name(type, i)}"
          with_type(child, scan_type(child, at, ids), ids[at]?)
        })
      end

      # Delta readers expect microseconds, so finer timestamps are stored as such.
      private def stored_unit(type : Arrow::DataType) : Arrow::DataType
        return type unless type.kind.timestamp? && Delta.units_per_second(type) > 1_000_000
        Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, type.timezone)
      end

      # `nil` for a void column, which files do not have.
      private def stored_field(field : Arrow::Field) : Arrow::Field?
        id, ids = mapped? ? {field_id(field), nested_ids(field)} : {nil, {} of String => String}
        type = stored_type(field, "", ids) || return
        Arrow::Field.new(physical_name(field), type, nullable: field.nullable?, metadata: id ? {Mapping::FIELD_ID_KEY => id} : nil)
      end

      private def stored_type(field : Arrow::Field, path : String, ids : Hash(String, String)) : Arrow::DataType?
        type = field.data_type
        return if type.null?
        return type if DeltaSchemaCodec.variant?(field)
        parts = NestedColumns.children(type)
        return stored_unit(type) if parts.empty?
        if type.struct?
          kept = [] of Arrow::Field
          parts.each { |child| stored_field(child).try { |found| kept << found } }
          return kept.empty? ? nil : NestedColumns.with_children(type, kept)
        end
        kept = [] of Arrow::Field
        parts.each_with_index do |child, i|
          at = "#{path}#{"." unless path.empty?}#{NestedColumns.part_name(type, i)}"
          child_type = stored_type(child, at, ids) || return
          kept << Arrow::Field.new(child.name, child_type, nullable: child.nullable?, metadata: ids[at]?.try { |id| {Mapping::FIELD_ID_KEY => id} })
        end
        NestedColumns.with_children(type, kept)
      end

      private def plain_field(field : Arrow::Field) : Arrow::Field?
        type = field.data_type
        return if type.null?
        return field if DeltaSchemaCodec.variant?(field)
        parts = NestedColumns.children(type)
        return field.with_data_type(stored_unit(type)) if parts.empty?
        kept = [] of Arrow::Field
        parts.each { |child| plain_field(child).try { |found| kept << found } }
        return if type.struct? ? kept.empty? : kept.size < parts.size
        field.with_data_type(NestedColumns.with_children(type, kept))
      end

      # Turns batches of `#scan`, projected and extended as `schema` is, into batches of `schema`.
      class Stream
        include Arrow::BatchStream

        getter schema : Arrow::Schema

        def initialize(@inner : Arrow::BatchStream, @schema : Arrow::Schema, @pool : Arrow::MemoryPool)
        end

        def next_batch : Arrow::RecordBatch?
          batch = @inner.next_batch || return
          begin
            Arrow::Handles.collect do |handles|
              columns = batch.columns.map_with_index do |col, i|
                field = @schema[i]
                fitted = if col.data_type == field.data_type
                           # Nested types still have the field IDs of the scan.
                           field.data_type.nested? ? col.with_data_type(field.data_type) : col.retain
                         else
                           NestedColumns.convert(col, field, @pool)
                         end
                handles.add(fitted).as(Arrow::ColumnArray)
              end
              selection = batch.selection.try(&.retain)
              begin
                Arrow::RecordBatch.new(@schema, columns, batch.physical_row_count, selection)
              rescue ex
                selection.try(&.release)
                raise ex
              end
            end
          ensure
            batch.release
          end
        end

        def close : Nil
          @inner.close
        end
      end
    end
  end
end
