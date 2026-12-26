module Arrow
  module Delta
    # :nodoc:
    # Columns whose Arrow type Delta has no name for, such as unsigned integers, which the
    # table declares as the next larger type of Delta. Other engines know only the
    # declared type: they write files with it, and may change the column to a wider one.
    # Files of the same column can therefore hold it in either way.
    module HeldTypes
      extend self

      # The type that a column of `type` is declared as.
      def declared(type : Arrow::DataType) : Arrow::DataType
        case type.kind
        when .uint8?                        then Arrow::DataType.int16
        when .uint16?                       then Arrow::DataType.int32
        when .uint32?, .uint64?, .duration? then Arrow::DataType.int64
        when .fixed_size_binary?            then Arrow::DataType.binary_view
        else                                     type
        end
      end

      # Whether Delta has another name for `type`.
      def held?(type : Arrow::DataType) : Bool
        type.kind.uint8? || type.kind.uint16? || type.kind.uint32? || type.kind.uint64? || type.kind.duration? || type.kind.fixed_size_binary?
      end

      # Whether values of a file of type `from` belong in a column of type `to` only if both
      # are taken as what they are declared as. `#convert` does so.
      def differ?(from : Arrow::DataType, to : Arrow::DataType) : Bool
        return false if from == to || !(held?(from) || held?(to)) || to.kind.binary_view?
        return false if from.fixed_size_binary? && to.fixed_size_binary?
        before, after = declared(from), declared(to)
        before == after || Arrow::Dataset::SchemaEvolution.can_widen?(before, after, :delta)
      end

      # Returns the values of `col`, for which `#differ?` is true, as `to`. The caller
      # releases both columns. `path` is for messages.
      def convert(col : Arrow::ColumnArray, to : Arrow::DataType, pool : Arrow::MemoryPool, path : String) : Arrow::ColumnArray
        if col.is_a?(Arrow::BinaryViewArray)
          width = to.fixed_byte_width
          values = Array(Bytes?).new(col.length) do |i|
            value = col[i]
            misfit(path, "of #{value.size} bytes", to) if value && value.size != width
            value
          end
          return Arrow::FixedSizeBinaryArray.from_nullable(values, width, pool: pool)
        end
        wide = widened(col, pool, path)
        begin
          case to.kind
          when .int64?, .duration? then relabeled(wide.as(Arrow::Int64Array), to)
          when .int32?             then narrowed(wide, Int32, to, pool, path)
          when .int16?             then narrowed(wide, Int16, to, pool, path)
          when .uint8?             then narrowed(wide, UInt8, to, pool, path)
          when .uint16?            then narrowed(wide, UInt16, to, pool, path)
          when .uint32?            then narrowed(wide, UInt32, to, pool, path)
          when .uint64?            then narrowed(wide, UInt64, to, pool, path)
          else                          Arrow::Dataset::ColumnAdapter.convert(wide.retain.as(Arrow::ColumnArray), to, pool)
          end
        ensure
          wide.release
        end
      end

      # Path of an unsigned value among the rows of `selection` that is too large for the type
      # `long` that the table declares, or `nil`.
      def too_large(col : Arrow::ColumnArray, field : Arrow::Field, selection : Arrow::SelectionVector?) : String?
        return unless large?(col)
        NestedColumns.find_value(col, field, selection) do |values, _field, row|
          values.is_a?(Arrow::UInt64Array) && !values.null?(row) && values.values_ptr[row] > Int64::MAX
        end
      end

      private def large?(col : Arrow::ColumnArray) : Bool
        if col.is_a?(Arrow::UInt64Array)
          values = col.values_ptr
          return (0...col.length).any? { |i| values[i] > Int64::MAX && !col.null?(i) }
        end
        NestedColumns.each_child(col) { |child, _| return true if large?(child) }
        false
      ensure
        Arrow.keep_alive(col)
      end

      # `col` in 64 bits with a sign.
      private def widened(col : Arrow::ColumnArray, pool : Arrow::MemoryPool, path : String) : Arrow::ColumnArray
        case col
        when Arrow::UInt64Array then narrowed(col, Int64, Arrow::DataType.int64, pool, path)
        when Arrow::Int64Array  then relabeled(col, Arrow::DataType.int64)
        else                         Arrow::Dataset::ColumnAdapter.convert(col.retain.as(Arrow::ColumnArray), Arrow::DataType.int64, pool)
        end
      end

      # The same values as another type of 64 bits.
      private def relabeled(col : Arrow::Int64Array, to : Arrow::DataType) : Arrow::ColumnArray
        Arrow::Handles.collect do |handles|
          Arrow::Int64Array.new(handles.add(col.values.retain), col.length, handles.add(col.validity.try(&.retain)), to).as(Arrow::ColumnArray)
        end
      end

      private def narrowed(col : Arrow::ColumnArray, type : T.class, to : Arrow::DataType, pool : Arrow::MemoryPool, path : String) : Arrow::ColumnArray forall T
        buffer = Arrow::AlignedBuffer.allocate(col.length.to_i64 * sizeof(T), pool: pool, zero: false)
        begin
          target = buffer.as_ptr(T)
          case col
          when Arrow::Int64Array, Arrow::UInt64Array
            source = col.values_ptr
            col.length.times do |i|
              next target[i] = T.zero if col.null?(i)
              value = source[i]
              misfit(path, value, to) unless T::MIN <= value <= T::MAX
              target[i] = T.new!(value)
            end
          end
          Arrow::PrimitiveArray(T).new(buffer, col.length, col.validity.try(&.retain), to)
        rescue ex
          buffer.release
          raise ex
        end
      ensure
        Arrow.keep_alive(col)
      end

      private def misfit(path : String, value, to : Arrow::DataType) : NoReturn
        raise Error.new("Column #{path.inspect} has a value #{value} in a data file, which does not fit the type #{to} that the table is read as")
      end
    end
  end
end
