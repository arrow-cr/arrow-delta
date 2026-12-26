require "arrow-array"
require "arrow-dataset"
require "arrow-variant"
require "./errors"
require "./schema_codec"
require "./partitioning"

module Arrow
  module Delta
    # :nodoc:
    # Work on columns of any nesting: fitting them to the fields of a table, whose names,
    # order and units may differ, and checking which of their values are null.
    module NestedColumns
      extend self

      # `type` with other child fields.
      def with_children(type : Arrow::DataType, children : Array(Arrow::Field)) : Arrow::DataType
        case type.kind
        when .struct?          then Arrow::DataType.struct_type(children)
        when .list?            then Arrow::DataType.list(children[0])
        when .list_view?       then Arrow::DataType.list_view(children[0])
        when .fixed_size_list? then Arrow::DataType.fixed_size_list(children[0], type.fixed_list_size)
        when .map?             then Arrow::DataType.map(children[0], children[1], type.keys_sorted?)
        else                        type
        end
      end

      # Child fields of `type`, and none if it is not nested.
      def children(type : Arrow::DataType) : Array(Arrow::Field)
        type.struct? || type.list_like? || type.map? ? type.child_fields || [] of Arrow::Field : [] of Arrow::Field
      end

      # Whether `field` or any that it contains fulfils the condition.
      def any?(field : Arrow::Field, &condition : Arrow::Field -> Bool) : Bool
        condition.call(field) || children(field.data_type).any? { |child| any?(child, &condition) }
      end

      # Whether both fields have the same type, regardless of how parts of lists and maps are called.
      def same_type?(a : Arrow::Field, b : Arrow::Field) : Bool
        return true if a.data_type == b.data_type
        mine, theirs = children(a.data_type), children(b.data_type)
        return false if mine.empty? || mine.size != theirs.size || a.data_type.kind != b.data_type.kind || a.data_type.fixed_size != b.data_type.fixed_size
        mine.each_with_index.all? do |child, i|
          other = theirs[i]
          child.nullable? == other.nullable? && (!a.data_type.struct? || child.name == other.name) && same_type?(child, other)
        end
      end

      # Name of child `index` of `type` in a field path.
      def part_name(type : Arrow::DataType, index : Int32) : String
        return type.child_field(index).name if type.struct?
        return index == 0 ? "key" : "value" if type.map?
        "element"
      end

      # Position of the field called `name`, regardless of case if there is no exact match.
      def index(fields : Array(Arrow::Field), name : String) : Int32?
        fields.index { |field| field.name == name } ||
          fields.index { |field| field.name.compare(name, case_insensitive: true, options: Unicode::CaseOptions::Fold) == 0 }
      end

      # Why values of `from` cannot be stored in the table column `to`, or `nil` if they can.
      # They may lack nullable fields of structs, have these in any order, and differ in the
      # labels of list elements.
      def mismatch(from : Arrow::Field, to : Arrow::Field, path : String = to.name) : String?
        given, wanted = from.data_type, to.data_type
        return if given == wanted
        if DeltaSchemaCodec.variant?(to)
          fields = given.struct? ? given.struct_fields.to_h : return "Column #{path.inspect} has type #{given}, but the Delta table declares a variant"
          return if fields["metadata"]?.try(&.binary?) && (fields["value"]?.try(&.binary?) || fields.has_key?("typed_value"))
          return "Column #{path.inspect} has type #{given}, which is not the layout of a variant"
        end
        if given.kind != wanted.kind || !wanted.nested? || given.fixed_size != wanted.fixed_size
          return "Column #{path.inspect} has type #{given}, but the Delta table declares #{wanted}"
        end
        unless wanted.struct?
          children(wanted).each_with_index do |child, i|
            problem = mismatch(given.child_field(i), child, "#{path}.#{part_name(wanted, i)}")
            return problem if problem
          end
          return
        end
        ours, theirs = children(wanted), children(given)
        theirs.each do |child|
          return "Column #{"#{path}.#{child.name}".inspect} is not in the Delta table schema" unless index(ours, child.name)
        end
        ours.each do |child|
          if at = index(theirs, child.name)
            problem = mismatch(theirs[at], child, "#{path}.#{child.name}")
            return problem if problem
          elsif !child.nullable?
            return "Required Delta column #{"#{path}.#{child.name}".inspect} is missing from the appended data"
          end
        end
      end

      # Returns `col` as values of `to`. Fields of structs are matched by name; those that
      # `to` lacks are left out, and those that `col` lacks are null. Timestamps change
      # their unit; with `exact`, one that is finer than the unit of `to` is an error, and
      # otherwise it is rounded down. The caller releases both columns.
      def convert(col : Arrow::ColumnArray, to : Arrow::Field, pool : Arrow::MemoryPool, exact : Bool = false, path : String = to.name) : Arrow::ColumnArray
        from, type = col.data_type, to.data_type
        return col.retain.as(Arrow::ColumnArray) if from == type
        return HeldTypes.convert(col, type, pool, path) if HeldTypes.differ?(from, type)
        return unshred(col.as(Arrow::StructArray), type, pool) if DeltaSchemaCodec.variant?(to) && col.is_a?(Arrow::StructArray)
        Arrow::Handles.collect do |handles|
          part = ->(child : Arrow::ColumnArray, i : Int32) do
            handles.add(convert(child, type.child_field(i), pool, exact, "#{path}.#{part_name(type, i)}")).as(Arrow::ColumnArray)
          end
          case col
          when Arrow::ListArray
            Arrow::ListArray.new(handles.add(col.offsets.retain), part.call(col.values, 0), col.length, handles.add(col.validity.try(&.retain)), col.offset, type)
          when Arrow::ListViewArray
            offsets, sizes = handles.add(col.offsets.retain), handles.add(col.sizes.retain)
            Arrow::ListViewArray.new(offsets, sizes, part.call(col.values, 0), col.length, handles.add(col.validity.try(&.retain)), type)
          when Arrow::FixedSizeListArray
            Arrow::FixedSizeListArray.new(part.call(col.values, 0), type.fixed_list_size, col.length, handles.add(col.validity.try(&.retain)), type)
          when Arrow::MapArray
            columns = [part.call(col.keys, 0), part.call(col.values, 1)] of Arrow::ColumnArray
            entry_type = Arrow::DataType.struct_type([type.child_field(0), type.child_field(1)])
            entries = Arrow::StructArray.new([type.map_key_name, type.map_value_name], columns, columns[0].length, nil, entry_type)
            Arrow::MapArray.new(handles.add(col.offsets.retain), entries, col.length, handles.add(col.validity.try(&.retain)), col.offset, type)
          when Arrow::StructArray
            stored = children(from)
            columns = children(type).map_with_index do |child, i|
              if at = index(stored, child.name)
                part.call(col.child(at), i)
              else
                handles.add(Arrow::Dataset::ColumnAdapter.nulls(child.data_type, col.length, pool)).as(Arrow::ColumnArray)
              end
            end
            Arrow::StructArray.new(type.struct_fields.map(&.[0]), columns, col.length, handles.add(col.validity.try(&.retain)), type)
          when Arrow::Int64Array
            return convert_unit(col, type, pool, exact, path) if from.kind.timestamp? && type.kind.timestamp?
            Arrow::Dataset::ColumnAdapter.convert(col.retain.as(Arrow::ColumnArray), type, pool)
          else
            Arrow::Dataset::ColumnAdapter.convert(col.retain.as(Arrow::ColumnArray), type, pool)
          end
        end
      end

      private def convert_unit(col : Arrow::Int64Array, to : Arrow::DataType, pool : Arrow::MemoryPool, exact : Bool, path : String) : Arrow::ColumnArray
        from_units, to_units = Delta.units_per_second(col.data_type), Delta.units_per_second(to)
        source = col.values_ptr
        buffer = Arrow::AlignedBuffer.allocate(col.length.to_i64 * sizeof(Int64), pool: pool, zero: false)
        begin
          target = buffer.as_ptr(Int64)
          if to_units >= from_units
            factor = to_units // from_units
            col.length.times { |i| target[i] = col.null?(i) ? 0_i64 : source[i] * factor }
          else
            divisor = from_units // to_units
            col.length.times do |i|
              next target[i] = 0_i64 if col.null?(i)
              if exact && !source[i].divisible_by?(divisor)
                raise Error.new("Timestamp #{source[i]} #{col.data_type.time_unit.try(&.short_name)} of column #{path.inspect} is finer than the microseconds that Delta tables can store; round it first")
              end
              target[i] = source[i] // divisor
            end
          end
          Arrow::Int64Array.new(buffer, col.length, col.validity.try(&.retain), to)
        rescue ex : OverflowError
          raise Error.new("Timestamps of column #{path.inspect} do not fit #{to}")
        end
      rescue ex
        buffer.try(&.release)
        raise ex
      ensure
        Arrow.keep_alive(col)
      end

      # The variants in `col`, which the caller releases. `col` stays with its owner.
      def variants(col : Arrow::StructArray) : Arrow::Variant::VariantColumn
        storage = col.retain
        begin
          Arrow::Variant::VariantColumn.new(storage)
        rescue ex
          # Only storage that is accepted changes hands.
          storage.release
          raise ex
        end
      end

      # Variant column of the unshredded layout `type` with the values of `col`.
      def unshred(col : Arrow::StructArray, type : Arrow::DataType, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        shredded = col.data_type.struct_fields.any? { |name, _| name == "typed_value" }
        return Arrow::Dataset::ColumnAdapter.convert(col.retain.as(Arrow::ColumnArray), type, pool) unless shredded
        column = variants(col)
        begin
          whole = column.unshred(pool)
          Arrow::Dataset::ColumnAdapter.convert(whole.storage.as(Arrow::ColumnArray), type, pool)
        ensure
          column.release
        end
      end

      # How `ParquetScanPlan` reads shredded variants.
      VARIANT_READER = Arrow::Dataset::SchemaMapping::VariantReader.new { |col, type, pool| unshred(col, type, pool) }

      # Path of a value in `col` that is null although its field, `field` or one inside of
      # it, does not allow that, among the rows of `selection`. Fields of null structs do
      # not count.
      def missing_value(col : Arrow::ColumnArray, field : Arrow::Field, selection : Arrow::SelectionVector?) : String?
        return unless suspicious?(col, field)
        find_value(col, field, selection) { |values, declared, row| !declared.nullable? && values.null?(row) }
      end

      # Path of the first value in `col`, or inside of its values, among the rows of
      # `selection` for which the block is true. Whatever is in null values does not count.
      def find_value(col : Arrow::ColumnArray, field : Arrow::Field, selection : Arrow::SelectionVector?, &condition : Arrow::ColumnArray, Arrow::Field, Int32 -> Bool) : String?
        rows = selection.try(&.length) || col.length
        rows.times do |i|
          found = find_at(col, field, selection ? selection[i].to_i32 : i, field.name, condition)
          return found if found
        end
      end

      # Whether `col` has nulls at all, in rows of any kind, where they are not allowed.
      private def suspicious?(col : Arrow::ColumnArray, field : Arrow::Field) : Bool
        return true if !field.nullable? && col.null_count > 0
        return false if DeltaSchemaCodec.variant?(field)
        each_child(col) { |child, i| return true if suspicious?(child, field.data_type.child_field(i)) }
        false
      end

      # Yields the columns inside of `col` and their positions in its type.
      def each_child(col : Arrow::ColumnArray, & : Arrow::ColumnArray, Int32 ->) : Nil
        case col
        when Arrow::StructArray then col.children.each_with_index { |child, i| yield child, i }
        when Arrow::MapArray
          yield col.keys, 0
          yield col.values, 1
        when Arrow::ListArray, Arrow::ListViewArray, Arrow::FixedSizeListArray then yield col.values, 0
        end
      end

      private def find_at(col : Arrow::ColumnArray, field : Arrow::Field, row : Int32, path : String, condition : Proc(Arrow::ColumnArray, Arrow::Field, Int32, Bool)) : String?
        return path if condition.call(col, field, row)
        return if col.null?(row) || DeltaSchemaCodec.variant?(field)
        type = field.data_type
        case col
        when Arrow::StructArray
          col.children.each_with_index do |child, i|
            found = find_at(child, type.child_field(i), row, "#{path}.#{type.child_field(i).name}", condition)
            return found if found
          end
        when Arrow::MapArray, Arrow::ListArray, Arrow::ListViewArray, Arrow::FixedSizeListArray
          from, to = col.value_range(row)
          each_child(col) do |child, i|
            (from...to).each do |at|
              found = find_at(child, type.child_field(i), at, "#{path}.#{part_name(type, i)}", condition)
              return found if found
            end
          end
        end
      end
    end
  end
end
