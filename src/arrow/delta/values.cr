require "arrow-array"
require "arrow-select"
require "arrow-dataset"
require "./errors"
require "./schema_codec"

module Arrow
  module Delta
    # :nodoc:
    module Sql
      # Runtime value of a SQL expression. The static `Type` tells dates (days), timestamps
      # (microseconds), and decimals (unscaled `Int128`) apart from plain numbers.
      alias Value = Nil | Bool | Int64 | Int128 | Float64 | String | Bytes | Composite

      # Value of a nested type: the elements of an array, the fields of a struct in the order
      # of its type, or the values of a map along with their keys. A variant has its metadata
      # and its value.
      class Composite
        getter items : Array(Value)
        getter keys : Array(Value)?

        def initialize(@items : Array(Value), @keys : Array(Value)? = nil)
        end

        def_equals_and_hash @items, @keys

        def size : Int32
          @items.size
        end

        # Keys of a map.
        def key_list : Array(Value)
          @keys || raise EvaluationError.new("a value that is not a map has no keys")
        end

        # Shows the parts without regard to their types.
        def inspect(io : IO) : Nil
          keys = @keys
          io << (keys ? '{' : '[')
          @items.each_with_index do |item, i|
            io << ", " if i > 0
            if keys
              keys[i].inspect(io)
              io << " -> "
            end
            item.inspect(io)
          end
          io << (keys ? '}' : ']')
        end

        def to_s(io : IO) : Nil
          inspect(io)
        end
      end

      enum Kind
        Null
        Boolean
        Byte
        Short
        Int
        Long
        Decimal
        Float
        Double
        String
        Binary
        Date
        Timestamp
        TimestampNtz
        Interval
        Array
        Struct
        Map
        Variant

        def nested? : Bool
          array? || struct? || map?
        end

        def integral? : Bool
          byte? || short? || int? || long?
        end

        def fractional? : Bool
          float? || double?
        end

        def numeric? : Bool
          integral? || fractional? || decimal?
        end

        def temporal? : Bool
          date? || timestamp? || timestamp_ntz?
        end
      end

      # Part of a nested type: a field of a struct, the element of an array, or the key or
      # the value of a map.
      record Part, name : String, type : Type, nullable : Bool = true

      # Static SQL type of an expression.
      record Type, kind : Kind, precision : Int32 = 0, scale : Int32 = 0, parts : Array(Part) = NO_PARTS do
        NO_PARTS  = [] of Part
        NULL      = new(Kind::Null)
        BOOLEAN   = new(Kind::Boolean)
        INT       = new(Kind::Int)
        LONG      = new(Kind::Long)
        DOUBLE    = new(Kind::Double)
        STRING    = new(Kind::String)
        BINARY    = new(Kind::Binary)
        DATE      = new(Kind::Date)
        TIMESTAMP = new(Kind::Timestamp)
        INTERVAL  = new(Kind::Interval)
        VARIANT   = new(Kind::Variant)

        def self.decimal(precision : Int32, scale : Int32) : Type
          new(Kind::Decimal, precision, scale)
        end

        def self.array(element : Type, nullable : Bool = true) : Type
          new(Kind::Array, parts: [Part.new("element", element, nullable)])
        end

        def self.map(key : Type, value : Type, nullable : Bool = true) : Type
          new(Kind::Map, parts: [Part.new("key", key, false), Part.new("value", value, nullable)])
        end

        def self.struct_of(parts : Array(Part)) : Type
          new(Kind::Struct, parts: parts)
        end

        # SQL type holding the values of the column `field`.
        def self.from_field(field : Arrow::Field) : Type
          DeltaSchemaCodec.variant?(field) ? VARIANT : from_arrow(field.data_type)
        end

        # SQL type holding the values of an Arrow column.
        def self.from_arrow(dt : Arrow::DataType) : Type
          case dt.kind
          when .boolean?                               then BOOLEAN
          when .int8?                                  then new(Kind::Byte)
          when .int16?, .uint8?                        then new(Kind::Short)
          when .int32?, .uint16?                       then INT
          when .int64?, .uint32?, .uint64?, .duration? then LONG
          when .float32?                               then new(Kind::Float)
          when .float64?                               then DOUBLE
          when .utf8_view?                             then STRING
          when .binary_view?, .fixed_size_binary?      then BINARY
          when .date32?                                then DATE
          when .timestamp?                             then dt.timezone ? TIMESTAMP : new(Kind::TimestampNtz)
          when .decimal32?, .decimal64?, .decimal128?  then decimal(dt.decimal_precision.to_i32, dt.decimal_scale.to_i32)
          when .null?                                  then NULL
          when .struct?                                then struct_of(NestedColumns.children(dt).map { |child| Part.new(child.name, from_field(child), child.nullable?) })
          when .list?, .list_view?, .fixed_size_list?  then array(from_field(dt.child_field), dt.child_field.nullable?)
          when .map?                                   then map(from_field(dt.child_field(0)), from_field(dt.child_field(1)), dt.child_field(1).nullable?)
          else                                              raise Arrow::UnsupportedError.new("SQL expressions cannot use a column of type #{dt}")
          end
        end

        # Type of the elements of an array.
        def element : Type
          parts[0].type
        end

        # Position of the struct field `name`.
        def part_index?(name : String) : Int32?
          parts.index { |part| part.name == name } ||
            parts.index { |part| part.name.compare(name, case_insensitive: true, options: Unicode::CaseOptions::Fold) == 0 }
        end

        # Whether values can be ordered and compared: maps and variants cannot.
        def comparable? : Bool
          !kind.map? && !kind.variant? && parts.all?(&.type.comparable?)
        end

        def to_s(io : IO) : Nil
          case kind
          when .decimal?       then io << "DECIMAL(" << precision << ',' << scale << ')'
          when .long?          then io << "BIGINT"
          when .byte?          then io << "TINYINT"
          when .short?         then io << "SMALLINT"
          when .timestamp_ntz? then io << "TIMESTAMP_NTZ"
          when .array?         then io << "ARRAY<" << element << '>'
          when .map?           then io << "MAP<" << parts[0].type << ", " << parts[1].type << '>'
          when .struct?
            io << "STRUCT<"
            parts.join(io, ", ") { |part, target| target << part.name << ": " << part.type }
            io << '>'
          else io << kind.to_s.upcase
          end
        end
      end

      # Exact decimal arithmetic on unscaled 128-bit integers.
      module Decimals
        extend self

        def pow10(n : Int32) : Int128
          raise Error.new("Decimal scale #{n} is out of range") unless 0 <= n <= 38
          10_i128 ** n
        end

        # Changes the scale of `value`, rounding half away from zero.
        def rescale(value : Int128, from : Int32, to : Int32) : Int128
          return value if from == to
          return value * pow10(to - from) if to > from
          return 0_i128 if from - to > 38
          round_div(value, pow10(from - to))
        end

        def round_div(value : Int128, divisor : Int128) : Int128
          q, r = value.abs.divmod(divisor)
          q += 1 if r >= divisor - r
          value < 0 ? -q : q
        end

        def fits?(value : Int128, precision : Int32) : Bool
          value.abs < pow10(precision)
        end

        # `a * b / 10**drop`, rounded, with a 256-bit intermediate product.
        def multiply(a : Int128, b : Int128, drop : Int32) : Int128
          wide = Wide.new(a.abs.to_u128)
          wide.multiply(b.abs.to_u128)
          wide.to_i128(drop, (a < 0) != (b < 0))
        end

        # `a / 10**from + b / 10**to`, rounded to `scale`. The operands may have more than 38
        # digits at a common scale, though the sum has not.
        def add(a : Int128, from : Int32, b : Int128, to : Int32, scale : Int32) : Int128
          common = Math.max(from, to)
          x, y = Wide.new(a.abs.to_u128), Wide.new(b.abs.to_u128)
          x.multiply(10_u128 ** (common - from))
          y.multiply(10_u128 ** (common - to))
          return x.add(y).to_i128(common - scale, a < 0) if (a < 0) == (b < 0)
          x < y ? y.subtract(x).to_i128(common - scale, b < 0) : x.subtract(y).to_i128(common - scale, a < 0)
        end

        # Remainder of `a / 10**from` by `b / 10**to` at the greater of both scales, with the
        # sign of `a`.
        def remainder(a : Int128, from : Int32, b : Int128, to : Int32) : Int128
          divisor = b.abs.to_u128
          rest = a.abs.to_u128
          if from > to
            wide = Wide.new(divisor)
            wide.multiply(10_u128 ** (from - to))
            # A divisor of more than 128 bits is greater than any dividend.
            wide.to_u128?.try { |d| rest %= d }
          else
            rest %= divisor
            (to - from).times do
              # Ten times the rest, which could take more than 128 bits.
              sum = 0_u128
              10.times { sum = sum >= divisor - rest ? sum - (divisor - rest) : sum + rest }
              rest = sum
            end
          end
          a < 0 ? -(rest.to_i128) : rest.to_i128
        end

        # Integer part of `a / 10**from` divided by `b / 10**to`.
        def quotient(a : Int128, from : Int32, b : Int128, to : Int32) : Int128
          digits = to - from
          return a.tdiv(b * pow10(-digits)) if digits < 0
          q, r = a.abs.to_u128.divmod(b.abs.to_u128)
          digits.times do
            digit = 0_u128
            acc = 0_u128
            10.times do
              acc += r
              next if acc < b.abs
              acc -= b.abs.to_u128
              digit += 1
            end
            q = q * 10 + digit
            r = acc
          end
          (a < 0) != (b < 0) ? -(q.to_i128) : q.to_i128
        end

        # Unsigned integer of 256 bits.
        private struct Wide
          include Comparable(Wide)

          protected getter limbs : StaticArray(UInt128, 4)

          private MASK = UInt64::MAX.to_u128

          def initialize(value : UInt128)
            @limbs = StaticArray(UInt128, 4).new(0_u128)
            @limbs[0] = value & MASK
            @limbs[1] = value >> 64
          end

          # The value must have less than 128 bits so far.
          def multiply(factor : UInt128) : Nil
            xs = @limbs
            ys = {factor & MASK, factor >> 64}
            result = StaticArray(UInt128, 4).new(0_u128)
            2.times do |i|
              carry = 0_u128
              2.times do |j|
                t = xs[i] * ys[j] + result[i + j] + carry
                result[i + j] = t & MASK
                carry = t >> 64
              end
              result[i + 2] += carry
            end
            @limbs = result
          end

          def add(other : Wide) : self
            carry = 0_u128
            4.times do |i|
              t = @limbs[i] + other.limbs[i] + carry
              @limbs[i] = t & MASK
              carry = t >> 64
            end
            self
          end

          # `other` must not be greater.
          def subtract(other : Wide) : self
            borrow = 0_u128
            4.times do |i|
              t = (1_u128 << 64) + @limbs[i] - other.limbs[i] - borrow
              @limbs[i] = t & MASK
              borrow = 1_u128 - (t >> 64)
            end
            self
          end

          def <=>(other : Wide) : Int32
            3.downto(0) do |i|
              order = @limbs[i] <=> other.limbs[i]
              return order unless order == 0
            end
            0
          end

          def to_u128? : UInt128?
            (@limbs[1] << 64) | @limbs[0] if @limbs[2] == 0 && @limbs[3] == 0
          end

          # The value without its last `drop` digits, rounded half away from zero.
          def to_i128(drop : Int32, negative : Bool) : Int128
            digit = 0_u128
            drop.times do
              digit = 0_u128
              3.downto(0) do |i|
                @limbs[i], digit = ((digit << 64) | @limbs[i]).divmod(10_u128)
              end
            end
            result = (to_u128? || raise OverflowError.new).to_i128
            result += 1 if digit >= 5
            negative ? -result : result
          end
        end

        # `a / b * 10**digits`, rounded half away from zero.
        def divide(a : Int128, b : Int128, digits : Int32) : Int128
          negative = (a < 0) != (b < 0)
          divisor = b.abs.to_u128
          q, r = a.abs.to_u128.divmod(divisor)
          digits.times do
            digit = 0_u128
            acc = 0_u128
            10.times do
              acc += r
              if acc >= divisor
                acc -= divisor
                digit += 1
              end
            end
            q = q * 10 + digit
            r = acc
          end
          q += 1 if r >= divisor - r
          negative ? -(q.to_i128) : q.to_i128
        end

        def to_f64(value : Int128, scale : Int32) : Float64
          format(value, scale).to_f64
        end

        def format(value : Int128, scale : Int32) : String
          return value.to_s if scale <= 0
          digits = value.abs.to_s.rjust(scale + 1, '0')
          "#{"-" if value < 0}#{digits[0...-scale]}.#{digits[-scale..]}"
        end

        # Parses `text` at `scale`, rounding further digits; `nil` when it is not a number.
        def parse?(text : String, scale : Int32) : Int128?
          m = text.match(/\A([+-]?)([0-9]*)(?:\.([0-9]*))?(?:[eE]([+-]?[0-9]{1,8}))?\z/) || return
          whole = m[2]
          fraction = m[3]? || ""
          return if whole.empty? && fraction.empty?
          digits = "#{whole}#{fraction}"
          exponent = (m[4]?.try(&.to_i) || 0) - fraction.size + scale
          trimmed = digits.lstrip('0')
          return 0_i128 if trimmed.empty? || trimmed.size + exponent < 0
          value = if exponent >= 0
                    raise OverflowError.new if trimmed.size + exponent > 38
                    trimmed.to_i128 * pow10(exponent)
                  else
                    kept = trimmed[0, Math.max(0, trimmed.size + exponent)]
                    raise OverflowError.new if kept.size > 38
                    base = kept.empty? ? 0_i128 : kept.to_i128
                    trimmed[kept.size] >= '5' ? base + 1 : base
                  end
          m[1] == "-" ? -value : value
        end
      end

      # Conversion between Arrow columns and SQL values.
      module Columns
        extend self

        # Reads physical row `i` of `col`.
        def get(col : Arrow::ColumnArray, i : Int32) : Value
          return nil if col.null?(i)
          case col
          when Arrow::Int64Array
            v = col.values_ptr[i]
            case col.data_type.kind
            when .timestamp? then to_micros(v, col.data_type)
            when .decimal64? then v.to_i128
            else                  v
            end
          when Arrow::Int32Array
            v = col.values_ptr[i]
            col.data_type.kind.decimal32? ? v.to_i128 : v.to_i64
          when Arrow::Float64Array    then col.values_ptr[i]
          when Arrow::Utf8ViewArray   then String.new(col.raw_bytes(i))
          when Arrow::BooleanArray    then col.raw_value(i)
          when Arrow::Decimal128Array then col.values_ptr[i]
          when Arrow::Float32Array    then col.values_ptr[i].to_f64
          when Arrow::BinaryViewArray then col.raw_bytes(i).dup
          when Arrow::Int16Array      then col.values_ptr[i].to_i64
          when Arrow::Int8Array       then col.values_ptr[i].to_i64
          when Arrow::UInt8Array      then col.values_ptr[i].to_i64
          when Arrow::UInt16Array     then col.values_ptr[i].to_i64
          when Arrow::UInt32Array     then col.values_ptr[i].to_i64
          when Arrow::UInt64Array     then col.values_ptr[i].to_i64
          when Arrow::NullColumnArray then nil
          when Arrow::StructArray     then Composite.new(col.children.map { |child| get(child, i).as(Value) })
          when Arrow::MapArray
            from, to = col.value_range(i)
            Composite.new(range(col.values, from, to), range(col.keys, from, to))
          when Arrow::ListArray, Arrow::ListViewArray, Arrow::FixedSizeListArray
            from, to = col.value_range(i)
            Composite.new(range(col.values, from, to))
          when Arrow::FixedSizeBinaryArray then col.raw_bytes(i).dup
          else                                  raise Arrow::UnsupportedError.new("SQL expressions cannot use a column of type #{col.data_type}")
          end
        ensure
          Arrow.keep_alive(col)
        end

        private def range(col : Arrow::ColumnArray, from : Int, to : Int) : Array(Value)
          result = Array(Value).new((to - from).to_i32)
          (from.to_i32...to.to_i32).each { |i| result << get(col, i) }
          result
        end

        def to_micros(value : Int64, dt : Arrow::DataType) : Int64
          per_second = Delta.units_per_second(dt)
          return value // (per_second // 1_000_000) if per_second > 1_000_000
          value * (1_000_000_i64 // per_second)
        end

        def from_micros(value : Int64, dt : Arrow::DataType) : Int64
          per_second = Delta.units_per_second(dt)
          return value * (per_second // 1_000_000) if per_second > 1_000_000
          factor = 1_000_000_i64 // per_second
          raise Error.new("Timestamp is too precise for #{dt}") unless value.divisible_by?(factor)
          value // factor
        end

        # Builds a column of type `dt` from values already converted to the matching SQL type.
        def build(dt : Arrow::DataType, values : Array(Value), pool : Arrow::MemoryPool) : Arrow::ColumnArray
          case dt.kind
          when .boolean?     then Arrow::BooleanArray.from_nullable(values.map(&.as(Bool?)), pool: pool)
          when .int8?        then Arrow::Int8Array.from_nullable(ints(values, &.to_i8), pool: pool)
          when .int16?       then Arrow::Int16Array.from_nullable(ints(values, &.to_i16), pool: pool)
          when .int32?       then Arrow::Int32Array.from_nullable(ints(values, &.to_i32), pool: pool)
          when .date32?      then Arrow::Int32Array.from_nullable(ints(values, &.to_i32), pool: pool, data_type: dt)
          when .int64?       then Arrow::Int64Array.from_nullable(ints(values, &.itself), pool: pool)
          when .duration?    then Arrow::Int64Array.from_nullable(ints(values, &.itself), pool: pool, data_type: dt)
          when .timestamp?   then Arrow::Int64Array.from_nullable(ints(values) { |v| from_micros(v, dt) }, pool: pool, data_type: dt)
          when .uint8?       then Arrow::UInt8Array.from_nullable(ints(values, &.to_u8), pool: pool)
          when .uint16?      then Arrow::UInt16Array.from_nullable(ints(values, &.to_u16), pool: pool)
          when .uint32?      then Arrow::UInt32Array.from_nullable(ints(values, &.to_u32), pool: pool)
          when .uint64?      then Arrow::UInt64Array.from_nullable(ints(values, &.to_u64), pool: pool)
          when .float32?     then Arrow::Float32Array.from_nullable(values.map { |v| v.as(Float64?).try(&.to_f32!) }, pool: pool)
          when .float64?     then Arrow::Float64Array.from_nullable(values.map(&.as(Float64?)), pool: pool)
          when .utf8_view?   then Arrow::Utf8ViewArray.from_nullable(values.map(&.as(String?)), pool: pool)
          when .binary_view? then Arrow::BinaryViewArray.from_nullable(values.map(&.as(Bytes?)), pool: pool)
          when .decimal128?  then Arrow::Decimal128Array.from_nullable(values.map(&.as(Int128?)), pool: pool, data_type: dt)
          when .null?        then Arrow::NullColumnArray.new(values.size)
          when .decimal32?   then Arrow::Int32Array.from_nullable(values.map(&.as(Int128?).try(&.to_i32)), pool: pool, data_type: dt)
          when .decimal64?   then Arrow::Int64Array.from_nullable(values.map(&.as(Int128?).try(&.to_i64)), pool: pool, data_type: dt)
          when .struct?, .list?, .list_view?, .fixed_size_list?, .map?, .fixed_size_binary?
            nested(dt, values, pool)
          else raise Arrow::UnsupportedError.new("Delta cannot build a column of type #{dt}")
          end
        end

        private def nested(dt : Arrow::DataType, values : Array(Value), pool : Arrow::MemoryPool) : Arrow::ColumnArray
          if dt.fixed_size_binary?
            width = dt.fixed_byte_width
            values.each { |v| raise EvaluationError.new("a value of #{v.size} bytes does not fit #{dt}") if v.is_a?(Bytes) && v.size != width }
            return Arrow::FixedSizeBinaryArray.from_nullable(values.map(&.as(Bytes?)), width, pool: pool)
          end
          rows = values.map(&.as(Composite?))
          fields = NestedColumns.children(dt)
          Arrow::Handles.collect do |handles|
            validity = handles.add(rows.any?(Nil) ? Arrow::ValidityBitmap.from_bools(rows.map { |row| !row.nil? }) : nil)
            child = ->(field : Arrow::Field, items : Array(Value)) { handles.add(build(field.data_type, items, pool)).as(Arrow::ColumnArray) }
            next Arrow::StructArray.new(fields.map(&.name), fields.map_with_index { |field, i| child.call(field, rows.map { |row| row.try(&.items[i]).as(Value) }) }, rows.size, validity, dt) if dt.struct?
            size = dt.fixed_size_list? ? dt.fixed_list_size : 0
            # Rows of a fixed-size list have their elements even if they are null.
            filler = Array(Value).new(size, nil)
            flat = Array(Value).new
            rows.each do |row|
              items = row.try(&.items) || filler
              raise EvaluationError.new("an array of #{items.size} elements does not fit #{dt}") if dt.fixed_size_list? && items.size != size
              flat.concat(items)
            end
            next Arrow::FixedSizeListArray.new(child.call(fields[0], flat), size, rows.size, validity, dt) if dt.fixed_size_list?
            offsets = handles.add(Arrow::AlignedBuffer.allocate((rows.size.to_i64 + 1) * sizeof(Int32), pool: pool, zero: true))
            at = 0
            rows.each_with_index { |row, i| offsets.as_ptr(Int32)[i + 1] = at += row.try(&.size) || 0 }
            if dt.map?
              keys = rows.flat_map { |row| row.try(&.keys) || [] of Value }
              columns = [child.call(fields[0], keys), child.call(fields[1], flat)] of Arrow::ColumnArray
              entries = Arrow::StructArray.new([dt.map_key_name, dt.map_value_name], columns, at, nil, Arrow::DataType.struct_type(fields))
              next Arrow::MapArray.new(offsets, entries, rows.size, validity, 0, dt)
            end
            items = child.call(fields[0], flat)
            next Arrow::ListArray.new(offsets, items, rows.size, validity, 0, dt) unless dt.list_view?
            sizes = handles.add(Arrow::AlignedBuffer.allocate(Math.max(rows.size.to_i64, 1_i64) * sizeof(Int32), pool: pool))
            rows.each_with_index { |row, i| sizes.as_ptr(Int32)[i] = row.try(&.size) || 0 }
            Arrow::ListViewArray.new(offsets, sizes, items, rows.size, validity, dt)
          end
        end

        private def ints(values : Array(Value), & : Int64 -> T) : Array(T?) forall T
          values.map { |v| v.nil? ? nil.as(T?) : (yield v.as(Int64)).as(T?) }
        end

        # Column of `length` copies of `value`.
        def constant(dt : Arrow::DataType, value : Value, length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
          return Arrow::Dataset::ColumnAdapter.nulls(dt, length, pool) if value.nil? && (dt.nested? || dt.fixed_size_binary?)
          build(dt, Array(Value).new(length, value), pool)
        end
      end
    end
  end
end
