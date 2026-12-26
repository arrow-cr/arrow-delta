require "digest/md5"
require "digest/sha1"
require "digest/sha256"
require "digest/sha512"
require "digest/crc32"
require "uuid"
require "arrow-predicate"
require "./sql_parser"
require "./sql_temporal"

module Arrow
  module Delta
    module Sql
      # Raised while evaluating one row; reported as an `ExpressionError` with the source text.
      class EvaluationError < Exception
      end

      # Row under evaluation. Expressions address one or two inputs (`merge` reads a
      # target and a source row); an index of -1 stands for a missing row.
      class Row
        getter inputs : Array(Array(Arrow::ColumnArray))
        getter index : Array(Int32)

        # Values of the parameters of lambdas.
        getter locals = [] of Value

        def initialize(@inputs)
          @index = Array(Int32).new(@inputs.size, 0)
        end

        def self.empty : Row
          new([] of Array(Arrow::ColumnArray))
        end

        def set_local(slot : Int32, value : Value) : Nil
          while @locals.size <= slot
            @locals << nil
          end
          @locals[slot] = value
        end
      end

      # Table visible to an expression under any of `names`.
      record Input, schema : Arrow::Schema, names : Array(::String) = [] of ::String

      alias Eval = Proc(Row, Value)

      # Expression with a static type, ready to be evaluated.
      record Typed, type : Type, eval : Eval

      # Type-checked expression bound to its inputs.
      class Expression
        getter source : ::String
        getter ast : Ast
        getter type : Type
        getter inputs : Array(Input)
        getter now : Time
        @eval : Eval

        def initialize(@source, @ast, @inputs, @now = Time.utc, target : Type? = nil)
          binder = Binder.new(@inputs, @now)
          begin
            typed = binder.bind(@ast)
            typed = binder.cast(typed, target, assign: true) if target
          rescue ex : EvaluationError | OverflowError
            raise ExpressionError.new(@source, ex.message || "overflow")
          end
          @type = typed.type
          @eval = typed.eval
        end

        def self.parse(source : ::String, inputs : Array(Input), now : Time = Time.utc, target : Type? = nil) : Expression
          new(source, Parser.parse(source), inputs, now, target)
        end

        # Expression that must yield a boolean.
        def self.condition(source : ::String, inputs : Array(Input), now : Time = Time.utc) : Expression
          expr = parse(source, inputs, now)
          unless expr.type.kind.in?(Kind::Boolean, Kind::Null)
            raise ExpressionError.new(source, "expected a boolean condition, but it is of type #{expr.type}")
          end
          expr
        end

        def eval(row : Row) : Value
          @eval.call(row)
        rescue ex : EvaluationError
          raise ExpressionError.new(@source, ex.message || "evaluation failed")
        rescue OverflowError
          raise ExpressionError.new(@source, "value is out of range")
        end

        def true?(row : Row) : Bool
          eval(row) == true
        end

        # Columns of input `side` that the expression reads.
        def columns(side : Int32 = 0) : Set(Int32)
          result = Set(Int32).new
          binder = Binder.new(@inputs, @now)
          @ast.each_column do |parts|
            found = binder.resolve(parts, 0)
            result << found[1] if found[0] == side
          end
          result
        end

        # Predicate on input `side` implied by this condition, used to skip files.
        # `nil` when nothing can be derived.
        def to_predicate(side : Int32 = 0) : Arrow::Predicate?
          Binder.new(@inputs, @now).predicate(@ast, side, false)
        end
      end

      # The remainder of C and Java, which `Float64#remainder` only comes near.
      lib LibArrowDelta
        fun fmod(x : Float64, y : Float64) : Float64
      end

      class Binder
        # Names, types and slots of the lambda parameters in scope.
        @scope = [] of {::String, Type, Int32}
        @slots = 0

        def initialize(@inputs : Array(Input), @now : Time)
        end

        private def fail(message : ::String) : NoReturn
          raise EvaluationError.new(message)
        end

        # Finds `{input, column, path below the column}` for a possibly qualified name.
        def resolve(parts : Array(::String), pos : Int32) : {Int32, Int32, Array(::String)}
          matches = [] of {Int32, Int32, Array(::String)}
          if parts.size > 1
            @inputs.each_with_index do |input, side|
              next unless input.names.any? { |n| n.compare(parts[0], case_insensitive: true) == 0 }
              NestedColumns.index(input.schema.fields, parts[1]).try { |idx| matches << {side, idx, parts[2..]} }
            end
          end
          if matches.empty?
            @inputs.each_with_index do |input, side|
              NestedColumns.index(input.schema.fields, parts[0]).try { |idx| matches << {side, idx, parts[1..]} }
            end
          end
          fail("column #{parts.join('.').inspect} does not exist") if matches.empty?
          fail("column #{parts.join('.').inspect} is ambiguous") if matches.size > 1
          matches.first
        end

        def bind(ast : Ast) : Typed
          case ast.kind
          in .literal?
            value = ast.value
            Typed.new(ast.type, ->(_row : Row) { value.as(Value) })
          in .column? then column(ast)
          in .lambda? then fail("a lambda is only allowed as the argument of a function that takes one")
          in .cast?
            cast(bind(ast.args[0]), ast.type, try: ast.name == "try_cast")
          in .call?
            call(ast)
          end
        end

        private def column(ast : Ast) : Typed
          parts = ast.parts
          if local = @scope.reverse_each.find { |name, _, _| name.compare(parts[0], case_insensitive: true) == 0 }
            slot = local[2]
            value = typed(local[1]) { |row| row.locals[slot] }
            return parts.skip(1).reduce(value) { |inner, name| field(inner, name) }
          end
          side, idx, path = resolve(parts, ast.pos)
          type = Type.from_field(@inputs[side].schema[idx])
          # Fields of structs are read without the rest of the struct.
          steps = [] of Int32
          while type.kind.struct? && (wanted = path[steps.size]?)
            steps << (type.part_index?(wanted) || fail("field #{wanted.inspect} does not exist in #{type}"))
            type = type.parts[steps.last].type
          end
          value = typed(type) do |row|
            i = row.index[side]
            next nil.as(Value) if i < 0
            col = row.inputs[side][idx]
            missing = steps.any? do |step|
              next true if col.null?(i)
              col = col.as(Arrow::StructArray).children[step]
              false
            end
            missing ? nil.as(Value) : Columns.get(col, i).as(Value)
          end
          path.skip(steps.size).reduce(value) { |inner, name| field(inner, name) }
        end

        # Field `name` of a struct, or of all the structs in an array.
        def field(value : Typed, name : ::String) : Typed
          type = value.type
          if type.kind.array? && type.element.kind.struct?
            step = type.element.part_index?(name) || fail("field #{name.inspect} does not exist in #{type.element}")
            return strict1(Type.array(type.element.parts[step].type), value) do |v|
              Composite.new(v.as(Composite).items.map { |item| item.as(Composite?).try(&.items[step]).as(Value) })
            end
          end
          return entry(value, Typed.new(Type::STRING, ->(_row : Row) { name.as(Value) })) if type.kind.map?
          fail("cannot take field #{name.inspect} of #{type}") unless type.kind.struct?
          step = type.part_index?(name) || fail("field #{name.inspect} does not exist in #{type}")
          strict1(type.parts[step].type, value) { |v| v.as(Composite).items[step] }
        end

        # Element of an array, counted from 0, or value of a map.
        def entry(value : Typed, key : Typed) : Typed
          type = value.type
          case type.kind
          when .array?
            fail("array elements are numbered, got #{key.type}") unless key.type.kind.integral? || key.type.kind.null?
            strict(type.element, [value, key]) do |v|
              items, at = v[0].as(Composite).items, v[1].as(Int64)
              fail("index #{at} is outside of an array of #{items.size} elements") unless 0 <= at < items.size
              items[at]
            end
          when .map?
            strict(type.parts[1].type, [value, cast(key, type.parts[0].type)]) { |v| Binder.lookup(v[0].as(Composite), v[1]) }
          when .struct?
            fail("struct fields are taken by name")
          else fail("cannot take an element of #{type}")
          end
        end

        def self.lookup(map : Composite, key : Value) : Value
          keys = map.keys || return
          keys.index { |k| compare(k, key) == 0 }.try { |i| map.items[i] }
        end

        # Binds the body of the lambda `ast` for parameters of the given types. The result
        # takes the row and the arguments.
        def lambda(ast : Ast, types : Array(Type)) : {Type, Proc(Row, Array(Value), Value)}
          fail("expected a lambda such as x -> x > 0") unless ast.kind.lambda?
          fail("the lambda takes #{ast.parts.size} parameters instead of #{types.size}") if ast.parts.size != types.size
          first = @slots
          @slots += types.size
          ast.parts.each_with_index { |name, i| @scope << {name, types[i], first + i} }
          begin
            body = bind(ast.args[0])
          ensure
            @scope.pop(types.size)
          end
          eval = body.eval
          {body.type, ->(row : Row, values : Array(Value)) {
            values.each_with_index { |v, i| row.set_local(first + i, v) }
            eval.call(row).as(Value)
          }}
        end

        private def typed(type : Type, &block : Row -> Value) : Typed
          Typed.new(type, block)
        end

        # Applies `block` to non-null operands.
        def strict(type : Type, args : Array(Typed), &block : Array(Value) -> Value) : Typed
          evals = args.map(&.eval)
          typed(type) do |row|
            values = Array(Value).new(evals.size)
            null = false
            evals.each do |e|
              v = e.call(row)
              if v.nil?
                null = true
                break
              end
              values << v
            end
            null ? nil.as(Value) : block.call(values).as(Value)
          end
        end

        def strict1(type : Type, arg : Typed, &block : Value -> Value) : Typed
          eval = arg.eval
          typed(type) do |row|
            v = eval.call(row)
            v.nil? ? nil.as(Value) : block.call(v).as(Value)
          end
        end

        # -------------------------------------------------------------- casts

        # With `assign`, fields of structs are matched by name as for table columns, and not
        # by position.
        def cast(arg : Typed, to : Type, try : Bool = false, assign : Bool = false) : Typed
          from = arg.type
          return arg if from == to
          return Typed.new(to, arg.eval) if from.kind.null?
          converter = converter(from, to, assign) || fail("cannot cast #{from} to #{to}")
          eval = arg.eval
          typed(to) do |row|
            v = eval.call(row)
            if v.nil?
              nil.as(Value)
            elsif try
              begin
                converter.call(v)
              rescue EvaluationError | OverflowError
                nil.as(Value)
              end
            else
              converter.call(v)
            end
          end
        end

        private LIMITS = {
          Kind::Byte  => {-128_i64, 127_i64},
          Kind::Short => {-32_768_i64, 32_767_i64},
          Kind::Int   => {Int32::MIN.to_i64, Int32::MAX.to_i64},
          Kind::Long  => {Int64::MIN, Int64::MAX},
        }

        def self.fit(value : Int64 | Int128, type : Type) : Int64
          low, high = LIMITS[type.kind]
          raise EvaluationError.new("value #{value} does not fit #{type}") unless low <= value <= high
          value.to_i64
        end

        # The integer part, and zero for NaN as in Java.
        def self.truncate(value : Float64) : Int64
          value.nan? ? 0_i64 : value.to_i64
        end

        def self.fit_decimal(value : Int128, type : Type) : Int128
          raise EvaluationError.new("value #{Decimals.format(value, type.scale)} does not fit #{type}") unless Decimals.fits?(value, type.precision)
          value
        end

        # ameba:disable Metrics/CyclomaticComplexity
        def converter(from : Type, to : Type, assign : Bool = false) : Proc(Value, Value)?
          f, t = from.kind, to.kind
          return Variants.converter(self, from, to) if f.variant? || t.variant?
          return nested_converter(from, to, assign) if t.nested?
          return if f.nested? && !t.string?
          case t
          when .byte?, .short?, .int?, .long?
            if f.integral?
              ->(v : Value) { Binder.fit(v.as(Int64), to).as(Value) }
            elsif f.timestamp?
              ->(v : Value) { Binder.fit(v.as(Int64) // 1_000_000, to).as(Value) }
            elsif f.decimal?
              ->(v : Value) { Binder.fit(v.as(Int128).tdiv(Decimals.pow10(from.scale)), to).as(Value) }
            elsif f.fractional?
              ->(v : Value) {
                d = v.as(Float64)
                # Java compares with the limits as doubles, so that 2^63 is the greatest BIGINT.
                raise EvaluationError.new("value #{d} does not fit #{to}") unless d.abs <= 2.0**63
                Binder.fit(t.long? && d == 2.0**63 ? Int64::MAX.to_i128 : d.trunc.to_i128, to).as(Value)
              }
            elsif f.boolean?
              ->(v : Value) { (v == true ? 1_i64 : 0_i64).as(Value) }
            elsif f.string?
              ->(v : Value) {
                text = v.as(::String).strip
                raise EvaluationError.new("cannot cast #{v.inspect} to #{to}") unless text.matches?(/\A[+-]?[0-9]+\z/)
                parsed = text.to_i128? || raise EvaluationError.new("value #{text} does not fit #{to}")
                Binder.fit(parsed, to).as(Value)
              }
            end
          when .decimal?
            if f.integral?
              ->(v : Value) { Binder.fit_decimal(v.as(Int64).to_i128 * Decimals.pow10(to.scale), to).as(Value) }
            elsif f.decimal?
              ->(v : Value) { Binder.fit_decimal(Decimals.rescale(v.as(Int128), from.scale, to.scale), to).as(Value) }
            elsif f.fractional?
              ->(v : Value) {
                d = v.as(Float64)
                # Spark has null for NaN and infinity, even in ANSI mode.
                (d.finite? ? Binder.fit_decimal(Decimals.parse?(d.to_s, to.scale) || raise(OverflowError.new), to) : nil).as(Value)
              }
            elsif f.timestamp?
              ->(v : Value) { Binder.fit_decimal(Decimals.rescale(v.as(Int64).to_i128, 6, to.scale), to).as(Value) }
            elsif f.string?
              ->(v : Value) { Binder.fit_decimal(Decimals.parse?(v.as(::String).strip, to.scale) || raise(EvaluationError.new("cannot cast #{v.inspect} to #{to}")), to).as(Value) }
            elsif f.boolean?
              ->(v : Value) { Binder.fit_decimal(v == true ? Decimals.pow10(to.scale) : 0_i128, to).as(Value) }
            end
          when .float?, .double?
            single = t.float?
            to_double =
              if f.integral?
                ->(v : Value) { single ? v.as(Int64).to_f32.to_f64 : v.as(Int64).to_f64 }
              elsif f.decimal?
                ->(v : Value) { Decimals.to_f64(v.as(Int128), from.scale) }
              elsif f.fractional?
                ->(v : Value) { v.as(Float64) }
              elsif f.timestamp?
                ->(v : Value) { v.as(Int64) / 1e6 }
              elsif f.boolean?
                ->(v : Value) { v == true ? 1.0 : 0.0 }
              elsif f.string?
                ->(v : Value) { Binder.parse_double(v.as(::String), single) }
              end
            to_double.try { |convert| ->(v : Value) { (single ? convert.call(v).to_f32!.to_f64 : convert.call(v)).as(Value) } }
          when .string? then ->(v : Value) { Binder.stringify(v, from).as(Value) }
          when .boolean?
            if f.numeric?
              ->(v : Value) { (v != 0).as(Value) }
            elsif f.string?
              ->(v : Value) {
                case v.as(::String).strip.downcase
                when "t", "true", "y", "yes", "1" then true.as(Value)
                when "f", "false", "n", "no", "0" then false.as(Value)
                else                                   raise EvaluationError.new("cannot cast #{v.inspect} to BOOLEAN")
                end
              }
            end
          when .date?
            if f.timestamp? || f.timestamp_ntz?
              ->(v : Value) { (v.as(Int64) // Temporal::MICROS_PER_DAY).as(Value) }
            elsif f.string?
              ->(v : Value) { (Temporal.parse_date?(v.as(::String)) || raise(EvaluationError.new("cannot cast #{v.inspect} to DATE"))).as(Value) }
            end
          when .timestamp?, .timestamp_ntz?
            if f.date?
              ->(v : Value) { (v.as(Int64) * Temporal::MICROS_PER_DAY).as(Value) }
            elsif f.timestamp? || f.timestamp_ntz?
              ->(v : Value) { v }
            elsif t.timestamp_ntz? && !f.string?
              # Only instants can be counted.
              nil
            elsif f.string?
              ->(v : Value) { (Temporal.parse_timestamp?(v.as(::String), t.timestamp?) || raise(EvaluationError.new("cannot cast #{v.inspect} to #{to}"))).as(Value) }
            elsif f.integral?
              # Spark takes the nearest timestamp there is for large integers.
              ->(v : Value) { (v.as(Int64).to_i128 * 1_000_000).clamp(Int64::MIN.to_i128, Int64::MAX.to_i128).to_i64.as(Value) }
            elsif f.fractional?
              ->(v : Value) {
                raise EvaluationError.new("cannot cast #{v} to #{to}") unless v.as(Float64).finite?
                (v.as(Float64) * 1_000_000).to_i64.as(Value)
              }
            elsif f.decimal?
              ->(v : Value) { (from.scale > 6 ? v.as(Int128).tdiv(Decimals.pow10(from.scale - 6)) : v.as(Int128) * Decimals.pow10(6 - from.scale)).to_i64.as(Value) }
            end
          when .binary?
            ->(v : Value) { v.as(::String).to_slice.as(Value) } if f.string?
          end
        end

        private def nested_converter(from : Type, to : Type, assign : Bool) : Proc(Value, Value)?
          return if from.kind != to.kind
          order = (0...to.parts.size).to_a
          if to.kind.struct?
            if assign
              order = to.parts.map { |part| from.part_index?(part.name) || fail("#{from} has no field #{part.name.inspect}, which #{to} needs") }
            end
            return if from.parts.size != to.parts.size
          end
          converters = to.parts.map_with_index do |part, i|
            given = from.parts[order[i]].type
            next if given == part.type || given.kind.null?
            converter(given, part.type, assign) || return
          end
          each = ->(items : Array(Value), convert : Proc(Value, Value)?) do
            convert ? items.map { |item| item.nil? ? nil.as(Value) : convert.call(item) } : items
          end
          if to.kind.struct?
            ->(v : Value) {
              items = v.as(Composite).items
              Composite.new(order.map_with_index { |at, i|
                item, convert = items[at], converters[i]
                item.nil? || convert.nil? ? item : convert.call(item)
              }).as(Value)
            }
          elsif to.kind.map?
            ->(v : Value) {
              map = v.as(Composite)
              Composite.new(each.call(map.items, converters[1]), each.call(map.key_list, converters[0])).as(Value)
            }
          else
            ->(v : Value) { Composite.new(each.call(v.as(Composite).items, converters[0])).as(Value) }
          end
        end

        def self.parse_double(text : ::String, single : Bool = false) : Float64
          stripped = text.strip
          case stripped.downcase
          when "nan"                                  then Float64::NAN
          when "inf", "+inf", "infinity", "+infinity" then Float64::INFINITY
          when "-inf", "-infinity"                    then -Float64::INFINITY
          else
            # Infinite if it is too large, unlike `to_f64?`, which fails.
            unless stripped.matches?(/\A[+-]?([0-9]+\.?[0-9]*|\.[0-9]+)([eE][+-]?[0-9]+)?[dDfF]?\z/)
              raise EvaluationError.new("cannot cast #{text.inspect} to DOUBLE")
            end
            digits = stripped.rstrip("dDfF")
            single ? LibC.strtof(digits, nil).to_f64 : LibC.strtod(digits, nil)
          end
        end

        # String form of a value, following Spark's cast to STRING.
        def self.stringify(v : Value, type : Type) : ::String
          case type.kind
          when .date?                       then Temporal.format_date(v.as(Int64))
          when .timestamp?, .timestamp_ntz? then Temporal.format_timestamp(v.as(Int64))
          when .decimal?                    then Decimals.format(v.as(Int128), type.scale)
          when .float?                      then java_double(v.as(Float64), v.as(Float64).to_f32.to_s)
          when .double?                     then java_double(v.as(Float64), v.as(Float64).to_s)
          when .binary?                     then ::String.new(v.as(Bytes)).scrub
          when .variant?                    then Variants.text(v)
          when .array?, .struct?, .map?     then stringify_parts(v.as(Composite), type)
          else                                   v.to_s
          end
        end

        private def self.stringify_parts(v : Composite, type : Type) : ::String
          keys = v.keys
          text = v.items.map_with_index do |item, i|
            part = type.kind.struct? ? type.parts[i].type : type.parts.last.type
            shown = item.nil? ? "null" : stringify(item, part)
            keys ? "#{stringify(keys[i], type.parts[0].type)} -> #{shown}" : shown
          end.join(", ")
          type.kind.array? ? "[#{text}]" : "{#{text}}"
        end

        # Java's `Double.toString`: scientific notation outside of [1e-3, 1e7).
        private def self.java_double(value : Float64, text : ::String) : ::String
          return "NaN" if value.nan?
          return value > 0 ? "Infinity" : "-Infinity" if value.infinite?
          return value.sign_bit < 0 ? "-0.0" : "0.0" if value == 0
          mantissa, _, exp = text.lchop('-').downcase.partition('e')
          whole, _, fraction = mantissa.partition('.')
          digits = "#{whole}#{fraction}"
          leading = digits.size - digits.lstrip('0').size
          exponent = whole.size - leading - 1 + (exp.to_i? || 0)
          digits = digits.strip('0')
          sign = value < 0 ? "-" : ""
          if value.abs >= 1e-3 && value.abs < 1e7
            return "#{sign}0.#{"0" * (-exponent - 1)}#{digits}" if exponent < 0
            digits = digits.ljust(exponent + 2, '0')
            "#{sign}#{digits[0..exponent]}.#{digits[(exponent + 1)..]}"
          else
            "#{sign}#{digits[0]}.#{digits.size > 1 ? digits[1..] : "0"}E#{exponent}"
          end
        end

        # ---------------------------------------------------- type resolution

        def self.decimal_of(type : Type) : Type
          case type.kind
          when .byte?  then Type.decimal(3, 0)
          when .short? then Type.decimal(5, 0)
          when .int?   then Type.decimal(10, 0)
          when .long?  then Type.decimal(20, 0)
          else              type
          end
        end

        private def bounded_decimal(precision : Int32, scale : Int32) : Type
          return Type.decimal(precision, scale) if precision <= 38
          Type.decimal(38, Math.max(38 - (precision - scale), Math.min(scale, 6)))
        end

        # Decimal type for values of both types. If it would need more than 38 digits, those
        # before the point matter more.
        private def wider_decimal(a : Type, b : Type) : Type
          scale, whole = Math.max(a.scale, b.scale), Math.max(a.precision - a.scale, b.precision - b.scale)
          Type.decimal(Math.min(38, whole + scale), Math.max(0, Math.min(scale, 38 - whole)))
        end

        # Type both operands are converted to before they are compared or merged.
        def common(a : Type, b : Type) : Type
          return a if a == b
          x, y = a.kind, b.kind
          return b if x.null?
          return a if y.null?
          if x.nested? && x == y && a.parts.size == b.parts.size
            return Type.new(x, parts: a.parts.map_with_index { |part, i|
              Part.new(part.name, common(part.type, b.parts[i].type), part.nullable || b.parts[i].nullable)
            })
          end
          fail("types #{a} and #{b} do not match") if x.nested? || y.nested? || x.variant? || y.variant?
          if x.string? || y.string?
            other = x.string? ? b : a
            return other.kind.integral? ? Type::LONG : (other.kind.decimal? || other.kind.fractional? ? Type::DOUBLE : other)
          end
          if x.numeric? && y.numeric?
            return x.value > y.value ? a : b if x.integral? && y.integral?
            return Type::DOUBLE if x.fractional? || y.fractional?
            return wider_decimal(Binder.decimal_of(a), Binder.decimal_of(b))
          end
          if x.temporal? && y.temporal?
            return x.date? ? b : a if x.date? || y.date?
            return Type::TIMESTAMP
          end
          fail("types #{a} and #{b} do not match")
        end

        def unify(args : Array(Typed)) : {Type, Array(Typed)}
          type = args.map(&.type).reduce { |a, b| common(a, b) }
          {type, args.map { |a| cast(a, type) }}
        end

        # Like `unify`, for operands that are going to be compared.
        private def unify_comparable(args : Array(Typed)) : {Type, Array(Typed)}
          type, both = unify(args)
          fail("values of type #{type} cannot be compared") unless type.comparable?
          {type, both}
        end

        # Total order used by SQL comparisons: NaN equals itself and exceeds every number.
        def self.compare(a : Value, b : Value) : Int32
          case a
          when Int64 then a <=> b.as(Int64)
          when Float64
            y = b.as(Float64)
            return a.nan? ? (y.nan? ? 0 : 1) : -1 if a.nan? || y.nan?
            (a <=> y) || 0
          when ::String then a.to_slice <=> b.as(::String).to_slice
          when Int128   then a <=> b.as(Int128)
          when Bool     then (a ? 1 : 0) <=> (b.as(Bool) ? 1 : 0)
          when Bytes    then a <=> b.as(Bytes)
          when Composite
            mine, theirs = a.items, b.as(Composite).items
            mine.each_with_index do |x, i|
              break if i >= theirs.size
              y = theirs[i]
              # Nulls inside of other values are equal and come first.
              order = x.nil? || y.nil? ? (x.nil? ? 0 : 1) <=> (y.nil? ? 0 : 1) : compare(x, y)
              return order unless order == 0
            end
            mine.size <=> theirs.size
          else 0
          end
        end

        # ---------------------------------------------------------------- calls

        private def arity(ast : Ast, range) : Nil
          expected = range.is_a?(Int32) ? range == ast.args.size : range.includes?(ast.args.size)
          fail("function #{ast.name.upcase} takes #{range} arguments, got #{ast.args.size}") unless expected
        end

        # ameba:disable Metrics/CyclomaticComplexity
        private def call(ast : Ast) : Typed
          name = ast.name
          case name
          when "and", "or"
            arity(ast, 2)
            left, right = ast.args.map { |a| bool(bind(a)) }
            return logical(left.eval, right.eval, name == "or")
          when "not"
            arity(ast, 1)
            return strict1(Type::BOOLEAN, bool(bind(ast.args[0]))) { |v| !v.as(Bool) }
          when "case"
            return case_when(ast)
          when "if"
            arity(ast, 3)
            return case_when(ast)
          when "=", "!=", "<", "<=", ">", ">=", "<=>"
            return comparison(name, ast)
          when "in" then return in_list(ast)
          when "current_date", "curdate"
            arity(ast, 0)
            today = Temporal.days(@now)
            return typed(Type::DATE) { |_| today.as(Value) }
          when "current_timestamp", "now", "localtimestamp"
            arity(ast, 0)
            now = Temporal.micros(@now)
            return typed(name == "localtimestamp" ? Type.new(Kind::TimestampNtz) : Type::TIMESTAMP) { |_| now.as(Value) }
          when "uuid"
            arity(ast, 0)
            return typed(Type::STRING) { |_| UUID.random.to_s.as(Value) }
          when "typeof"
            arity(ast, 1)
            text = bind(ast.args[0]).type.to_s.downcase
            return typed(Type::STRING) { |_| text.as(Value) }
          end

          return Variants.get(self, ast) if name.in?("variant_get", "try_variant_get")
          if special = Nested.syntax(self, ast)
            return special
          end
          args = ast.args.map { |a| bind(a) }
          case name
          when "isnull", "isnotnull"
            arity(ast, 1)
            eval = args[0].eval
            expected = name == "isnull"
            typed(Type::BOOLEAN) { |row| (eval.call(row).nil? == expected).as(Value) }
          when "coalesce", "nvl", "ifnull"
            fail("function #{name.upcase} needs arguments") if args.empty?
            type, cast_args = unify(args)
            evals = cast_args.map(&.eval)
            typed(type) do |row|
              result = nil.as(Value)
              evals.each do |e|
                result = e.call(row)
                break unless result.nil?
              end
              result
            end
          when "nvl2"
            arity(ast, 3)
            type, rest = unify(args[1..])
            typed(type) { |row| args[0].eval.call(row).nil? ? rest[1].eval.call(row) : rest[0].eval.call(row) }
          when "nullif"
            arity(ast, 2)
            type, both = unify_comparable(args)
            typed(args[0].type) do |row|
              v = args[0].eval.call(row)
              next v if v.nil?
              a, b = both[0].eval.call(row), both[1].eval.call(row)
              !a.nil? && !b.nil? && Binder.compare(a, b) == 0 ? nil.as(Value) : v
            end
          when "greatest", "least"
            arity(ast, 1..)
            type, both = unify_comparable(args)
            sign = name == "greatest" ? 1 : -1
            typed(type) do |row|
              best = nil.as(Value)
              both.each do |arg|
                v = arg.eval.call(row)
                next if v.nil?
                best = v if best.nil? || Binder.compare(v, best) * sign > 0
              end
              best
            end
          when "+", "-", "*", "/", "%", "mod", "div", "pmod" then arithmetic(name == "mod" ? "%" : name, ast, args)
          when "negative"
            arity(ast, 1)
            negate(args[0])
          when "&", "|", "^", "<<", ">>", "shiftleft", "shiftright", "~"
            arity(ast, name == "~" ? 1 : 2)
            bitwise(name, args)
          else
            Nested.bind(self, name, args) || Variants.bind(self, name, args) || Functions.bind(self, ast, args) || fail("unknown function #{name.upcase}")
          end
        end

        def bool(arg : Typed) : Typed
          return arg if arg.type.kind.boolean?
          fail("expected a boolean, got #{arg.type}") unless arg.type.kind.null? || arg.type.kind.string?
          cast(arg, Type::BOOLEAN)
        end

        private def logical(left : Eval, right : Eval, stop : Bool) : Typed
          typed(Type::BOOLEAN) do |row|
            a = left.call(row)
            if a == stop
              stop.as(Value)
            else
              b = right.call(row)
              if b == stop
                stop.as(Value)
              else
                a.nil? || b.nil? ? nil.as(Value) : (!stop).as(Value)
              end
            end
          end
        end

        private def case_when(ast : Ast) : Typed
          conditions = [] of Eval
          results = [] of Typed
          ast.args.each_slice(2) do |pair|
            if pair.size == 2
              conditions << bool(bind(pair[0])).eval
              results << bind(pair[1])
            else
              results << bind(pair[0])
            end
          end
          type, results = unify(results)
          evals = results.map(&.eval)
          typed(type) do |row|
            hit = conditions.index { |c| c.call(row) == true } || conditions.size
            (e = evals[hit]?) ? e.call(row) : nil.as(Value)
          end
        end

        private def comparison(op : ::String, ast : Ast) : Typed
          args = ast.args.map { |a| bind(a) }
          _, both = unify_comparable(args)
          left, right = both[0].eval, both[1].eval
          if op == "<=>"
            return typed(Type::BOOLEAN) do |row|
              a, b = left.call(row), right.call(row)
              (a.nil? || b.nil? ? a.nil? && b.nil? : Binder.compare(a, b) == 0).as(Value)
            end
          end
          test = case op
                 when "="  then ->(c : Int32) { c == 0 }
                 when "!=" then ->(c : Int32) { c != 0 }
                 when "<"  then ->(c : Int32) { c < 0 }
                 when "<=" then ->(c : Int32) { c <= 0 }
                 when ">"  then ->(c : Int32) { c > 0 }
                 else           ->(c : Int32) { c >= 0 }
                 end
          typed(Type::BOOLEAN) do |row|
            a = left.call(row)
            b = a.nil? ? nil : right.call(row)
            (a.nil? || b.nil? ? nil : test.call(Binder.compare(a, b))).as(Value)
          end
        end

        private def in_list(ast : Ast) : Typed
          fail("IN needs at least one value") if ast.args.size < 2
          _, args = unify_comparable(ast.args.map { |a| bind(a) })
          evals = args.map(&.eval)
          typed(Type::BOOLEAN) do |row|
            needle = evals[0].call(row)
            result = needle.nil? ? nil.as(Value) : false.as(Value)
            unless needle.nil?
              evals.each_with_index do |e, i|
                next if i == 0
                v = e.call(row)
                if v.nil?
                  result = nil.as(Value)
                elsif Binder.compare(needle, v) == 0
                  result = true.as(Value)
                  break
                end
              end
            end
            result
          end
        end

        private def negate(arg : Typed) : Typed
          case arg.type.kind
          when .null?       then cast(arg, Type::DOUBLE)
          when .decimal?    then strict1(arg.type, arg) { |v| -(v.as(Int128)) }
          when .fractional? then strict1(arg.type, arg) { |v| -(v.as(Float64)) }
          when .integral?
            type = arg.type
            strict1(type, arg) { |v| Binder.fit(-(v.as(Int64)), type) }
          else fail("cannot negate #{arg.type}")
          end
        end

        private def bitwise(name : ::String, args : Array(Typed)) : Typed
          fail("bitwise operator #{name} needs integers") unless args.all? { |a| a.type.kind.integral? || a.type.kind.null? }
          return strict1(args[0].type.kind.null? ? Type::INT : args[0].type, args[0]) { |v| ~(v.as(Int64)) } if name == "~"
          fail("function #{name.upcase} takes 2 arguments") unless args.size == 2
          if name.in?("<<", ">>", "shiftleft", "shiftright")
            left = name.in?("<<", "shiftleft")
            wide = args[0].type.kind.long?
            return strict(wide ? Type::LONG : Type::INT, args) do |v|
              n = v[1].as(Int64) & (wide ? 63 : 31)
              value = v[0].as(Int64)
              (left ? (wide ? value << n : (value.to_i32! << n).to_i64) : value >> n)
            end
          end
          type, both = unify(args)
          strict(type, both) do |v|
            a, b = v[0].as(Int64), v[1].as(Int64)
            case name
            when "&" then a & b
            when "|" then a | b
            else          a ^ b
            end
          end
        end

        private def interval_of(ast : Ast) : {Int64, Int64, Int64}
          fail("intervals are only supported as literals") unless ast.kind.literal?
          months, days, micros = ast.value.as(::String).split.map(&.to_i64)
          {months, days, micros}
        end

        private def date_arithmetic(op : ::String, ast : Ast, args : Array(Typed)) : Typed?
          a, b = args[0].type.kind, args[1].type.kind
          return unless op.in?("+", "-") && (a.temporal? || b.temporal? || a.interval? || b.interval?)
          sign = op == "-" ? -1_i64 : 1_i64
          if a.interval? && op == "+"
            return date_arithmetic(op, Ast.call(op, ast.args.reverse), args.reverse) unless b.interval?
          elsif b.interval?
            months, days, micros = interval_of(ast.args[1])
            if a.date? && micros == 0
              return strict1(Type::DATE, args[0]) { |v| Temporal.add_months(v.as(Int64), months * sign) + days * sign }
            end
            base = a.timestamp_ntz? ? args[0] : cast(args[0], Type::TIMESTAMP)
            return strict1(base.type, base) do |v|
              day, rest = v.as(Int64).divmod(Temporal::MICROS_PER_DAY)
              (Temporal.add_months(day, months * sign) + days * sign) * Temporal::MICROS_PER_DAY + rest + micros * sign
            end
          elsif (a.date? && b.null?) || (a.null? && b.date? && op == "+")
            return cast(Typed.new(Type::NULL, args[a.null? ? 0 : 1].eval), Type::DATE)
          elsif a.date? && b.integral?
            return strict(Type::DATE, args) { |v| v[0].as(Int64) + v[1].as(Int64) * sign }
          end
          fail("cannot apply #{op} to #{args[0].type} and #{args[1].type}")
        end

        private def arithmetic(op : ::String, ast : Ast, args : Array(Typed)) : Typed
          arity(ast, 2)
          if special = date_arithmetic(op, ast, args)
            return special
          end
          # A string takes part as the widest number of the other side's kind.
          text = args.none? { |a| a.type.kind.decimal? || a.type.kind.fractional? } && (op == "div" || args.any?(&.type.kind.integral?)) ? Type::LONG : Type::DOUBLE
          args = args.map { |a| a.type.kind.string? ? cast(a, text) : a }
          a, b = args[0].type, args[1].type
          fail("cannot apply #{op} to #{a} and #{b}") unless {a, b}.all? { |t| t.kind.numeric? || t.kind.null? }
          return typed(op == "div" ? Type::LONG : Type::DOUBLE) { |_| nil.as(Value) } if a.kind.null? && b.kind.null?
          # A null has the type of the other side.
          args = [cast(args[0], op == "/" ? Type::DOUBLE : b), args[1]] if a.kind.null?
          args = [args[0], cast(args[1], a)] if b.kind.null?
          a, b = args[0].type, args[1].type
          if op == "div"
            # As in Spark, which could not read a table with such an expression otherwise.
            fail("DIV needs integers or decimals, not #{a} and #{b}") if a.kind.fractional? || b.kind.fractional?
            both = a.kind.decimal? || b.kind.decimal? ? [decimal_operand(ast.args[0], args[0]), decimal_operand(ast.args[1], args[1])] : unify(args)[1]
            s1, s2 = both.map(&.type.scale)
            return divided(Type::LONG, both) do |v|
              case x = v[0]
              when Int64 then Binder.nonzero(v[1].as(Int64)) { |d| d == -1 ? 0_i64 - x : x.tdiv(d) }
              else            Binder.nonzero(v[1].as(Int128)) { |d| Decimals.quotient(x.as(Int128), s1, d, s2).to_i64 }
              end.as(Value)
            end
          end
          if (a.kind.decimal? || b.kind.decimal?) && !a.kind.fractional? && !b.kind.fractional?
            return decimal_arithmetic(op, ast, args, a, b)
          end
          type = op == "/" ? Type::DOUBLE : common(a, b)
          both = args.map { |x| cast(x, type) }
          if type.kind.fractional?
            single = type.kind.float?
            return operands(op, type, both) do |v|
              x, y = v[0].as(Float64), v[1].as(Float64)
              r = case op
                  when "+" then x + y
                  when "-" then x - y
                  when "*" then x * y
                  when "/" then Binder.nonzero(y) { |d| x / d }
                  when "%" then Binder.nonzero(y) { |d| LibArrowDelta.fmod(x, d) }
                  else
                    Binder.nonzero(y) do |d|
                      m = LibArrowDelta.fmod(x, d)
                      next m unless m < 0
                      sum = m + d
                      LibArrowDelta.fmod(single ? sum.to_f32!.to_f64 : sum, d)
                    end
                  end
              single ? r.to_f32!.to_f64 : r
            end
          end
          operands(op, type, both) do |v|
            x, y = v[0].as(Int64), v[1].as(Int64)
            r = case op
                when "+" then x + y
                when "-" then x - y
                when "*" then x * y
                when "%" then Binder.nonzero(y) { |d| d == -1 ? 0_i64 : x.remainder(d) }
                else          Binder.nonzero(y) { |d| d == -1 ? 0_i64 : (m = x.remainder(d); m < 0 ? wrap(m &+ d, type).remainder(d) : m) }
                end
            Binder.fit(r, type)
          end
        end

        # Applies `block` to non-null operands of a division, of which Spark evaluates the
        # second one first: with a null there, the first one cannot fail.
        private def divided(type : Type, args : Array(Typed), &block : Array(Value) -> Value) : Typed
          left, right = args[0].eval, args[1].eval
          typed(type) do |row|
            d = right.call(row)
            v = d.nil? ? nil : left.call(row)
            (d.nil? || v.nil? ? nil : block.call([v, d] of Value)).as(Value)
          end
        end

        private def operands(op : ::String, type : Type, args : Array(Typed), &block : Array(Value) -> Value) : Typed
          op.in?("+", "-", "*") ? strict(type, args, &block) : divided(type, args, &block)
        end

        # Java's sum of two numbers of `type` in `pmod`.
        private def wrap(sum : Int64, type : Type) : Int64
          type.kind.int? ? sum.to_i32!.to_i64 : sum
        end

        def self.nonzero(divisor : T, & : T -> U) : U forall T, U
          raise EvaluationError.new("division by zero") if divisor == 0
          yield divisor
        end

        private def decimal_operand(ast : Ast, arg : Typed) : Typed
          return arg if arg.type.kind.decimal?
          # Integer literals only take the digits they need.
          if ast.kind.literal? && !arg.type.kind.byte? && (v = ast.value.as?(Int64))
            return cast(arg, Type.decimal(v.to_i128.abs.to_s.size, 0))
          end
          cast(arg, Binder.decimal_of(arg.type.kind.null? ? Type::INT : arg.type))
        end

        private def decimal_arithmetic(op : ::String, ast : Ast, args : Array(Typed), a : Type, b : Type) : Typed
          left, right = decimal_operand(ast.args[0], args[0]), decimal_operand(ast.args[1], args[1])
          p1, s1, p2, s2 = left.type.precision, left.type.scale, right.type.precision, right.type.scale
          case op
          when "+", "-"
            scale = Math.max(s1, s2)
            type = bounded_decimal(Math.max(p1 - s1, p2 - s2) + scale + 1, scale)
            strict(type, [left, right]) do |v|
              y = v[1].as(Int128)
              Binder.fit_decimal(Decimals.add(v[0].as(Int128), s1, op == "+" ? y : -y, s2, type.scale), type)
            end
          when "*"
            type = bounded_decimal(p1 + p2 + 1, s1 + s2)
            strict(type, [left, right]) { |v| Binder.fit_decimal(Decimals.multiply(v[0].as(Int128), v[1].as(Int128), s1 + s2 - type.scale), type) }
          when "/"
            scale = Math.max(6, s1 + p2 + 1)
            type = bounded_decimal(p1 - s1 + s2 + scale, scale)
            divided(type, [left, right]) do |v|
              digits = type.scale - s1 + s2
              Binder.nonzero(v[1].as(Int128)) do |d|
                r = digits >= 0 ? Decimals.divide(v[0].as(Int128), d, digits) : Decimals.divide(v[0].as(Int128), d * Decimals.pow10(-digits), 0)
                Binder.fit_decimal(r, type)
              end
            end
          else
            scale = Math.max(s1, s2)
            type = bounded_decimal(Math.min(p1 - s1, p2 - s2) + scale, scale)
            divided(type, [left, right]) do |v|
              Binder.nonzero(v[1].as(Int128)) do |d|
                m = Decimals.remainder(v[0].as(Int128), s1, d, s2)
                m = Decimals.add(m, scale, d, s2, scale) if op == "pmod" && m < 0 && d > 0
                Binder.fit_decimal(Decimals.rescale(m, scale, type.scale), type)
              end
            end
          end
        end

        # ---------------------------------------------------- file predicates

        private FLIP   = {"=" => "=", "!=" => "!=", "<" => ">", "<=" => ">=", ">" => "<", ">=" => "<=", "<=>" => "<=>"}
        private NEGATE = {"=" => "!=", "!=" => "=", "<" => ">=", "<=" => ">", ">" => "<=", ">=" => "<"}

        # Predicate that every row satisfying `ast` (or its negation) satisfies as well.
        def predicate(ast : Ast, side : Int32, negated : Bool) : Arrow::Predicate?
          return column_test(ast, side, negated) if ast.kind.column?
          return unless ast.kind.call?
          case ast.name
          when "not" then predicate(ast.args[0], side, !negated)
          when "and", "or"
            left = predicate(ast.args[0], side, negated)
            right = predicate(ast.args[1], side, negated)
            if (ast.name == "and") != negated
              left && right ? Arrow::Predicate.and(left, right) : (left || right)
            else
              left && right ? Arrow::Predicate.or(left, right) : nil
            end
          when "isnull", "isnotnull"
            return unless col = column_of(ast.args[0], side)
            (ast.name == "isnull") != negated ? Arrow::Predicate.is_null(col.name) : Arrow::Predicate.is_not_null(col.name)
          when "=", "!=", "<", "<=", ">", ">=", "<=>"
            comparison_predicate(ast, side, negated)
          when "in"
            return unless col = column_of(ast.args[0], side)
            return if negated && col.data_type.kind.in?(Arrow::TypeKind::Float32, Arrow::TypeKind::Float64)
            values = [] of Arrow::PredicateValue
            ast.args.each_with_index do |arg, i|
              next if i == 0
              constant = constant_of(arg) || return
              return negated ? Arrow::Predicate.always_false : nil if constant[0].nil?
              converted = literal(constant[0], constant[1], col.data_type, "=")
              return if converted.nil?
              values << converted
            end
            Arrow::Predicate.in_list(col.name, values, negated: negated)
          end
        rescue EvaluationError | OverflowError | ExpressionError
          nil
        end

        private def column_test(ast : Ast, side : Int32, negated : Bool) : Arrow::Predicate?
          col = column_of(ast, side)
          Arrow::Predicate.eq(col.name, !negated) if col && col.data_type.kind.boolean?
        end

        def column_of(ast : Ast, side : Int32) : Arrow::Field?
          return unless ast.kind.column?
          found, idx, path = resolve(ast.parts, ast.pos)
          return unless found == side
          schema = @inputs[found].schema
          field = schema[idx]
          return field if path.empty?
          # Predicates name fields of structs by their dotted path.
          names = [field.name]
          path.each do |name|
            return if !field.data_type.struct? || DeltaSchemaCodec.variant?(field)
            fields = NestedColumns.children(field.data_type)
            field = fields[NestedColumns.index(fields, name) || return]
            names << field.name
          end
          dotted = names.join('.')
          field.with_name(dotted) if names.none?(&.includes?('.')) && !schema.index_of?(dotted)
        end

        private def constant_of(ast : Ast) : {Value, Type}?
          constant = true
          ast.each_column { constant = false }
          return unless constant
          typed = bind(ast)
          {typed.eval.call(Row.empty), typed.type}
        end

        private def comparison_predicate(ast : Ast, side : Int32, negated : Bool) : Arrow::Predicate?
          op = ast.name
          col = column_of(ast.args[0], side)
          other = ast.args[1]
          unless col
            col = column_of(ast.args[1], side) || return
            other = ast.args[0]
            op = FLIP[op]
          end
          value, type = constant_of(other) || return
          if op == "<=>"
            return if negated
            return Arrow::Predicate.is_null(col.name) if value.nil?
            op = "="
          end
          return Arrow::Predicate.always_false if value.nil?
          op = NEGATE[op] if negated
          # NaN rows are missing from the statistics, but SQL orders them above all numbers.
          return if col.data_type.kind.in?(Arrow::TypeKind::Float32, Arrow::TypeKind::Float64) && op.in?("!=", ">", ">=")
          converted = literal(value, type, col.data_type, op)
          return if converted.nil?
          case op
          when "="  then Arrow::Predicate.eq(col.name, converted)
          when "!=" then Arrow::Predicate.neq(col.name, converted)
          when "<"  then Arrow::Predicate.lt(col.name, converted)
          when "<=" then Arrow::Predicate.lte(col.name, converted)
          when ">"  then Arrow::Predicate.gt(col.name, converted)
          else           Arrow::Predicate.gte(col.name, converted)
          end
        end

        # Literal in the representation that predicates on a `dt` column expect, or `nil`
        # when it cannot be compared with the column exactly.
        private def literal(value : Value, type : Type, dt : Arrow::DataType, op : ::String) : Arrow::PredicateValue
          column = Type.from_arrow(dt)
          case column.kind
          when .integral?
            case value
            when Int64    then value
            when Int128   then type.scale == 0 ? value : nil
            when Float64  then value.nan? ? nil : value
            when ::String then nil
            end if type.kind.numeric?
          when .fractional?
            return unless type.kind.numeric?
            v = cast(Typed.new(type, ->(_r : Row) { value.as(Value) }), Type::DOUBLE).eval.call(Row.empty).as(Float64)
            v.nan? || (type.kind.integral? && v.abs > 2.0**53) || (type.kind.decimal? && column.kind.double?.!) ? nil : v
          when .decimal?
            source = Binder.decimal_of(type)
            unscaled = value.is_a?(Int64) ? value.to_i128 : value.as?(Int128)
            return if unscaled.nil? || !source.kind.decimal? || source.scale > column.scale
            Decimals.rescale(unscaled, source.scale, column.scale)
          when .string?  then value.as?(::String)
          when .boolean? then value.as?(Bool)
          when .binary?  then value.as?(Bytes)
          when .date?
            return Temporal.parse_date?(value.as(::String)).try(&.to_i32) if type.kind.string?
            value.as(Int64).to_i32 if type.kind.date?
          when .timestamp?, .timestamp_ntz?
            micros = case type.kind
                     when .string?                     then Temporal.parse_timestamp?(value.as(::String), column.kind.timestamp?)
                     when .date?                       then value.as(Int64) * Temporal::MICROS_PER_DAY
                     when .timestamp?, .timestamp_ntz? then value.as(Int64)
                     end
            return if micros.nil?
            per_second = Delta.units_per_second(dt)
            if per_second > 1_000_000
              op.in?("<", ">=") ? micros * (per_second // 1_000_000) : nil
            else
              factor = 1_000_000_i64 // per_second
              micros.divisible_by?(factor) ? micros // factor : nil
            end
          end
        end
      end

      # Scalar functions beyond operators and conditionals.
      module Functions
        extend self

        # Parts of a date, given as days since 1970.
        private DATE_PARTS = {
          "year"          => ->(days : Int64) { Temporal.date(days).year },
          "quarter"       => ->(days : Int64) { (Temporal.date(days).month.to_i64 - 1) // 3 + 1 },
          "month"         => ->(days : Int64) { Temporal.date(days).month.to_i64 },
          "day"           => ->(days : Int64) { Temporal.date(days).day.to_i64 },
          "dayofmonth"    => ->(days : Int64) { Temporal.date(days).day.to_i64 },
          "dayofyear"     => ->(days : Int64) { Temporal.day_of_year(Temporal.date(days)).to_i64 },
          "dayofweek"     => ->(days : Int64) { Temporal.weekday(days).to_i64 % 7 + 1 },
          "weekday"       => ->(days : Int64) { Temporal.weekday(days).to_i64 - 1 },
          "dayofweek_iso" => ->(days : Int64) { Temporal.weekday(days).to_i64 },
          "weekofyear"    => ->(days : Int64) { Temporal.week(days).to_i64 },
        }
        private TIME_PARTS = {
          "hour"   => ->(t : Temporal::Clock) { t.hour },
          "minute" => ->(t : Temporal::Clock) { t.minute },
          "second" => ->(t : Temporal::Clock) { t.second },
        }
        # Types whose names are functions that convert to them.
        private CONVERSIONS = {
          "boolean" => Type::BOOLEAN, "tinyint" => Type.new(Kind::Byte), "smallint" => Type.new(Kind::Short), "int" => Type::INT,
          "bigint" => Type::LONG, "float" => Type.new(Kind::Float), "double" => Type::DOUBLE, "decimal" => Type.decimal(10, 0),
          "string" => Type::STRING, "binary" => Type::BINARY, "date" => Type::DATE, "timestamp" => Type::TIMESTAMP,
        }
        private MATH = {
          "sqrt"    => ->(x : Float64) { Math.sqrt(x) },
          "cbrt"    => ->(x : Float64) { Math.cbrt(x) },
          "exp"     => ->(x : Float64) { Math.exp(x) },
          "sin"     => ->(x : Float64) { Math.sin(x) },
          "cos"     => ->(x : Float64) { Math.cos(x) },
          "tan"     => ->(x : Float64) { Math.tan(x) },
          "degrees" => ->(x : Float64) { x * 57.29577951308232 },
          "radians" => ->(x : Float64) { x * 0.017453292519943295 },
        }
        private LOGS = {
          "ln"    => ->(x : Float64) { Math.log(x) },
          "log10" => ->(x : Float64) { Math.log10(x) },
          "log2"  => ->(x : Float64) { Math.log2(x) },
        }
        private MAX_TEXT = 16 * 1024 * 1024

        private def fail(message : ::String) : NoReturn
          raise EvaluationError.new(message)
        end

        # Function over non-null arguments converted to `types`; missing trailing arguments are allowed from `min`.
        private def fn(b : Binder, name : ::String, args : Array(Typed), result : Type, types : Array(Type), min : Int32 = types.size, &block : Array(Value) -> Value) : Typed
          fail("function #{name.upcase} takes #{min == types.size ? min : "#{min} to #{types.size}"} arguments, got #{args.size}") unless min <= args.size <= types.size
          evals = args.map_with_index { |a, i| b.cast(a, types[i]).eval }
          Typed.new(result, ->(row : Row) {
            values = Array(Value).new(evals.size)
            evals.each do |e|
              v = e.call(row)
              break if v.nil?
              values << v
            end
            values.size == evals.size ? block.call(values).as(Value) : nil.as(Value)
          })
        end

        private def bounded(text : ::String) : ::String
          text.bytesize > MAX_TEXT ? fail("string result is too long") : text
        end

        def bind(b : Binder, ast : Ast, args : Array(Typed)) : Typed?
          name = ast.name
          if type = CONVERSIONS[name]?
            return fn(b, name, args, type, [type]) { |v| v[0] }
          end
          strings(b, name, args) || dates(b, name, args) || math(b, name, args)
        end

        # ameba:disable Metrics/CyclomaticComplexity
        private def strings(b : Binder, name : ::String, args : Array(Typed)) : Typed?
          s, i = Type::STRING, Type::INT
          # What is not binary already is the text of it.
          bytes = Type::BINARY
          case name
          when "length", "char_length", "character_length", "len"
            if args[0]?.try(&.type.kind.binary?)
              return fn(b, name, args, i, [Type::BINARY]) { |v| v[0].as(Bytes).size.to_i64 }
            end
            fn(b, name, args, i, [s]) { |v| v[0].as(::String).size.to_i64 }
          when "octet_length", "bit_length"
            factor = name == "bit_length" ? 8_i64 : 1_i64
            return fn(b, name, args, i, [bytes]) { |v| v[0].as(Bytes).size.to_i64 * factor } if args[0]?.try(&.type.kind.binary?)
            fn(b, name, args, i, [s]) { |v| v[0].as(::String).bytesize.to_i64 * factor }
          when "upper", "ucase" then fn(b, name, args, s, [s]) { |v| v[0].as(::String).upcase }
          when "lower", "lcase" then fn(b, name, args, s, [s]) { |v| v[0].as(::String).downcase }
          when "initcap"        then fn(b, name, args, s, [s]) { |v| v[0].as(::String).split(' ').map(&.capitalize).join(' ') }
          when "reverse"        then fn(b, name, args, s, [s]) { |v| v[0].as(::String).reverse }
          when "trim", "btrim"  then fn(b, name, args, s, [s, s], 1) { |v| (c = v[1]?) ? v[0].as(::String).strip { |ch| c.as(::String).includes?(ch) } : v[0].as(::String).strip(' ') }
          when "ltrim"          then fn(b, name, args, s, [s, s], 1) { |v| (c = v[1]?) ? v[0].as(::String).lstrip { |ch| c.as(::String).includes?(ch) } : v[0].as(::String).lstrip(' ') }
          when "rtrim"          then fn(b, name, args, s, [s, s], 1) { |v| (c = v[1]?) ? v[0].as(::String).rstrip { |ch| c.as(::String).includes?(ch) } : v[0].as(::String).rstrip(' ') }
          when "concat", "||"   then fn(b, name, args, s, args.map { s }) { |v| bounded(v.join(&.as(::String))) }
          when "concat_ws"
            return if args.empty?
            evals = args.map { |a| b.cast(a, s).eval }
            Typed.new(s, ->(row : Row) {
              sep = evals[0].call(row)
              sep.nil? ? nil.as(Value) : bounded(evals.skip(1).compact_map(&.call(row).as(::String?)).join(sep)).as(Value)
            })
          when "substring" then fn(b, name, args, s, [s, i, i], 2) { |v| substring(v[0].as(::String), v[1].as(Int64), v[2]?.as(Int64?)) }
          when "left"      then fn(b, name, args, s, [s, i]) { |v| v[0].as(::String)[0, Math.max(0_i64, v[1].as(Int64))] }
          when "right"
            fn(b, name, args, s, [s, i]) do |v|
              text, n = v[0].as(::String), v[1].as(Int64)
              n <= 0 ? "" : text[Math.max(0_i64, text.size - n)..]
            end
          when "replace" then fn(b, name, args, s, [s, s, s], 2) { |v| v[1].as(::String).empty? ? v[0] : bounded(v[0].as(::String).gsub(v[1].as(::String), v[2]?.as(::String?) || "")) }
          when "repeat"
            fn(b, name, args, s, [s, i]) do |v|
              n = Math.max(0_i64, v[1].as(Int64))
              fail("string result is too long") if n * v[0].as(::String).bytesize > MAX_TEXT
              v[0].as(::String) * n
            end
          when "lpad", "rpad"
            fn(b, name, args, s, [s, i, s], 2) do |v|
              text, size, fill = v[0].as(::String), Math.max(0_i64, v[1].as(Int64)), v[2]?.as(::String?) || " "
              fail("string result is too long") if size > MAX_TEXT
              if text.size >= size || fill.empty?
                text[0, size]
              else
                missing = (size - text.size).to_i
                padding = (fill * (missing // fill.size + 1))[0, missing]
                name == "lpad" ? padding + text : text + padding
              end
            end
          when "instr"              then fn(b, name, args, i, [s, s]) { |v| (v[0].as(::String).index(v[1].as(::String)) || -1).to_i64 + 1 }
          when "locate", "position" then fn(b, name, args, i, [s, s, i], 2) { |v| (from = v[2]?.as(Int64?) || 1_i64) < 1 ? 0_i64 : (v[1].as(::String).index(v[0].as(::String), Math.min(from - 1, Int32::MAX).to_i) || -1).to_i64 + 1 }
          when "startswith"         then fn(b, name, args, Type::BOOLEAN, [s, s]) { |v| v[0].as(::String).starts_with?(v[1].as(::String)) }
          when "endswith"           then fn(b, name, args, Type::BOOLEAN, [s, s]) { |v| v[0].as(::String).ends_with?(v[1].as(::String)) }
          when "contains"           then fn(b, name, args, Type::BOOLEAN, [s, s]) { |v| v[0].as(::String).includes?(v[1].as(::String)) }
          when "like", "ilike"      then like(b, name, args)
          when "rlike", "regexp_like", "regexp"
            cache = Hash(::String, Regex).new
            fn(b, name, args, Type::BOOLEAN, [s, s]) do |v|
              cache.clear if cache.size > 64
              regex = cache[v[1].as(::String)] ||= compile(v[1].as(::String))
              regex.matches?(v[0].as(::String))
            end
          when "regexp_replace"
            fn(b, name, args, s, [s, s, s]) do |v|
              bounded(v[0].as(::String).gsub(compile(v[1].as(::String))) { |_, match| replacement(v[2].as(::String), match) })
            end
          when "md5"         then fn(b, name, args, s, [bytes]) { |v| Digest::MD5.hexdigest(v[0].as(Bytes)) }
          when "sha", "sha1" then fn(b, name, args, s, [bytes]) { |v| Digest::SHA1.hexdigest(v[0].as(Bytes)) }
          when "crc32"       then fn(b, name, args, Type::LONG, [bytes]) { |v| Digest::CRC32.checksum(v[0].as(Bytes)).to_i64 }
          when "ascii"       then fn(b, name, args, i, [s]) { |v| (v[0].as(::String)[0]?.try(&.ord) || 0).to_i64 }
          when "sha2"
            fn(b, name, args, s, [bytes, i]) do |v|
              case v[1].as(Int64)
              when 0, 256   then Digest::SHA256.hexdigest(v[0].as(Bytes))
              when 512      then Digest::SHA512.hexdigest(v[0].as(Bytes))
              when 224, 384 then fail("SHA2 supports 256 and 512 bits")
              end
            end
          end
        end

        private def substring(text : ::String, pos : Int64, len : Int64?) : ::String
          size = text.size.to_i64
          start = pos > 0 ? pos - 1 : (pos < 0 ? size + pos : 0_i64)
          stop = len ? start + len : size
          start = Math.max(0_i64, start)
          stop = Math.min(size, stop)
          start < stop ? text[start...stop] : ""
        end

        def compile(pattern : ::String) : Regex
          Regex.new(pattern)
        rescue ex : ArgumentError
          fail("invalid regular expression #{pattern.inspect}")
        end

        # `text` with the groups of `match` for `$1` and so on, by the rules of Java.
        private def replacement(text : ::String, match : Regex::MatchData) : ::String
          return text unless text.includes?('$') || text.includes?('\\')
          chars = Char::Reader.new(text)
          ::String.build do |io|
            while chars.has_next?
              c = chars.current_char
              chars.next_char
              next io << c unless c == '$' || c == '\\'
              fail("incomplete replacement #{text.inspect}") unless chars.has_next?
              if c == '\\'
                io << chars.current_char
                next chars.next_char
              end
              group = chars.current_char.to_i? || fail("invalid group in replacement #{text.inspect}")
              fail("no group #{group} in the regular expression") if group >= match.size
              chars.next_char
              while (digit = chars.current_char.to_i?) && group * 10 + digit < match.size
                group = group * 10 + digit
                chars.next_char
              end
              io << match[group]?
            end
          end
        end

        private def like(b : Binder, name : ::String, args : Array(Typed)) : Typed
          s = Type::STRING
          fold = name == "ilike"
          cache = Hash({::String, ::String}, Array(Char | Symbol)).new
          fn(b, name, args, Type::BOOLEAN, [s, s, s], 2) do |v|
            pattern, escape = v[1].as(::String), v[2]?.as(::String?) || "\\"
            fail("ESCAPE must be a single character") unless escape.size == 1
            pattern = pattern.downcase if fold
            cache.clear if cache.size > 64
            tokens = cache[{pattern, escape}] ||= like_tokens(pattern, escape[0])
            text = v[0].as(::String)
            like?((fold ? text.downcase : text).chars, tokens)
          end
        end

        private def like_tokens(pattern : ::String, escape : Char) : Array(Char | Symbol)
          tokens = [] of Char | Symbol
          chars = pattern.chars
          i = 0
          while c = chars[i]?
            if c == escape
              literal = chars[i + 1]? || fail("LIKE pattern ends with the escape character")
              fail("the escape character of LIKE cannot precede #{literal.inspect}") unless literal.in?('%', '_', escape)
              tokens << literal
              i += 1
            elsif c == '%'
              tokens << :any unless tokens.last? == :any
            elsif c == '_'
              tokens << :one
            else
              tokens << c
            end
            i += 1
          end
          tokens
        end

        # Greedy matching with a single backtracking point: linear in practice, never exponential.
        private def like?(text : Array(Char), tokens : Array(Char | Symbol)) : Bool
          t = p = 0
          star = mark = -1
          while t < text.size
            tok = tokens[p]?
            if tok == :any
              star = p
              mark = t
              p += 1
            elsif tok == :one || (tok.is_a?(Char) && tok == text[t])
              t += 1
              p += 1
            elsif star >= 0
              p = star + 1
              mark += 1
              t = mark
            else
              return false
            end
          end
          while tokens[p]? == :any
            p += 1
          end
          p == tokens.size
        end

        # ameba:disable Metrics/CyclomaticComplexity
        private def dates(b : Binder, name : ::String, args : Array(Typed)) : Typed?
          s, i, l, date, ts = Type::STRING, Type::INT, Type::LONG, Type::DATE, Type::TIMESTAMP
          if part = DATE_PARTS[name]?
            return fn(b, name, args, i, [date]) { |v| part.call(v[0].as(Int64)) }
          elsif time_part = TIME_PARTS[name]?
            return fn(b, name, args, i, [local(args)]) { |v| time_part.call(Temporal.clock(v[0].as(Int64))).to_i64 }
          end
          case name
          when "second fraction"
            fn(b, "extract", args, Type.decimal(8, 6), [local(args)]) { |v| (v[0].as(Int64) % 60_000_000).to_i128 }
          when "last_day"
            fn(b, name, args, date, [date]) do |v|
              d = Temporal.date(v[0].as(Int64))
              v[0].as(Int64) - d.day + Temporal.days_in_month(d.year, d.month)
            end
          when "date_add", "dateadd"   then fn(b, name, args, date, [date, i]) { |v| v[0].as(Int64) + v[1].as(Int64) }
          when "date_sub"              then fn(b, name, args, date, [date, i]) { |v| v[0].as(Int64) - v[1].as(Int64) }
          when "datediff", "date_diff" then fn(b, name, args, i, [date, date]) { |v| v[0].as(Int64) - v[1].as(Int64) }
          when "add_months"            then fn(b, name, args, date, [date, i]) { |v| Temporal.add_months(v[0].as(Int64), v[1].as(Int64)) }
          when "make_date"             then fn(b, name, args, date, [i, i, i]) { |v| Temporal.parse_date?("#{v[0].to_s.rjust(4, '0')}-#{v[1]}-#{v[2]}") || fail("invalid date") }
          when "timestampadd"
            fn(b, name, args, local(args.skip(2)), [s, l, local(args.skip(2))]) { |v| add_unit(v[2].as(Int64), v[0].as(::String), v[1].as(Int64)) }
          when "timestampdiff"
            fn(b, name, args, l, [s, ts, ts]) { |v| diff_unit(v[1].as(Int64), v[2].as(Int64), v[0].as(::String)) }
          when "to_date", "to_timestamp"
            type = name == "to_date" ? date : ts
            return fn(b, name, args, type, [type]) { |v| v[0] } if args.size == 1
            fn(b, name, args, type, [s, s]) do |v|
              micros = Temporal.parse?(v[0].as(::String), v[1].as(::String)) || fail("cannot parse #{v[0].inspect} with pattern #{v[1].inspect}")
              type.kind.date? ? micros // Temporal::MICROS_PER_DAY : micros
            end
          when "date_trunc" then fn(b, name, args, ts, [s, ts]) { |v| Temporal.truncate(v[1].as(Int64), v[0].as(::String)) }
          when "trunc"      then fn(b, name, args, date, [date, s]) { |v| Temporal.truncate_date(v[0].as(Int64), v[1].as(::String)) }
          when "date_format"
            fn(b, name, args, s, [local(args), s]) { |v| Temporal.format(v[0].as(Int64), v[1].as(::String)) || fail("unsupported date pattern #{v[1].inspect}") }
          when "unix_timestamp", "to_unix_timestamp" then args.size == 1 ? fn(b, name, args, l, [ts]) { |v| v[0].as(Int64) // 1_000_000 } : nil
          when "from_unixtime"
            fn(b, name, args, s, [l, s], 1) { |v| Temporal.format(v[0].as(Int64) * 1_000_000, v[1]?.as(::String?) || "yyyy-MM-dd HH:mm:ss") || fail("unsupported date pattern #{v[1]?.inspect}") }
          when "unix_seconds"        then fn(b, name, args, l, [ts]) { |v| v[0].as(Int64) // 1_000_000 }
          when "unix_millis"         then fn(b, name, args, l, [ts]) { |v| v[0].as(Int64) // 1_000 }
          when "unix_micros"         then fn(b, name, args, l, [ts]) { |v| v[0] }
          when "unix_date"           then fn(b, name, args, i, [date]) { |v| v[0] }
          when "date_from_unix_date" then fn(b, name, args, date, [i]) { |v| v[0] }
          when "timestamp_seconds"
            number = args[0]?.try(&.type) || l
            fn(b, name, args, ts, [number.kind.numeric? ? number : l]) do |v|
              case x = v[0]
              when Int64 then x * 1_000_000
              when Int128
                fail("TIMESTAMP_SECONDS takes at most 6 digits after the point") if number.scale > 6
                Decimals.rescale(x, number.scale, 6).to_i64
              else (x.as(Float64) * 1_000_000).to_i64
              end.as(Value)
            end
          when "timestamp_millis" then fn(b, name, args, ts, [l]) { |v| v[0].as(Int64) * 1_000 }
          when "timestamp_micros" then fn(b, name, args, ts, [l]) { |v| v[0] }
          end
        end

        # Timestamps without time zone stay so; everything else is read as a timestamp.
        private def local(args : Array(Typed)) : Type
          args[0]?.try(&.type.kind.timestamp_ntz?) ? args[0].type : Type::TIMESTAMP
        end

        private UNIT_MICROS = {
          "microsecond" => 1_i64, "millisecond" => 1_000_i64, "second" => 1_000_000_i64, "minute" => 60_000_000_i64,
          "hour" => 3_600_000_000_i64, "day" => Temporal::MICROS_PER_DAY, "week" => Temporal::MICROS_PER_DAY * 7,
        }
        private UNIT_MONTHS = {"month" => 1_i64, "quarter" => 3_i64, "year" => 12_i64}

        private def unit_months(unit : ::String) : Int64
          UNIT_MONTHS[unit]? || fail("unknown unit of time #{unit.inspect}")
        end

        private def add_unit(micros : Int64, unit : ::String, amount : Int64) : Int64
          if size = UNIT_MICROS[unit]?
            return micros + size * amount
          end
          day, rest = micros.divmod(Temporal::MICROS_PER_DAY)
          Temporal.add_months(day, unit_months(unit) * amount) * Temporal::MICROS_PER_DAY + rest
        end

        private def diff_unit(from : Int64, to : Int64, unit : ::String) : Int64
          if size = UNIT_MICROS[unit]?
            return (to - from).tdiv(size)
          end
          a, b = Temporal.date(from // Temporal::MICROS_PER_DAY), Temporal.date(to // Temporal::MICROS_PER_DAY)
          months = (b.year - a.year) * 12 + b.month - a.month
          # Only whole months count: from the last day of one to the last of a shorter one is less.
          start, stop = {a.day, from % Temporal::MICROS_PER_DAY}, {b.day, to % Temporal::MICROS_PER_DAY}
          months -= 1 if months > 0 && stop < start
          months += 1 if months < 0 && stop > start
          months.tdiv(unit_months(unit))
        end

        # ameba:disable Metrics/CyclomaticComplexity
        private def math(b : Binder, name : ::String, args : Array(Typed)) : Typed?
          d = Type::DOUBLE
          if op = MATH[name]?
            return fn(b, name, args, d, [d]) { |v| op.call(v[0].as(Float64)) }
          elsif log = LOGS[name]?
            return fn(b, name, args, d, [d]) { |v| v[0].as(Float64) <= 0 ? nil : log.call(v[0].as(Float64)) }
          end
          case name
          when "abs"
            type = numeric(name, args)
            fn(b, name, args, type, [type]) do |v|
              case x = v[0]
              when Int64  then Binder.fit(x.abs, type)
              when Int128 then x.abs
              else             x.as(Float64).abs
              end.as(Value)
            end
          when "sign", "signum" then fn(b, name, args, d, [d]) { |v| x = v[0].as(Float64); x.nan? || x == 0 ? x : x.sign.to_f64 }
          when "isnan"
            fail("function ISNAN takes 1 arguments, got #{args.size}") unless args.size == 1
            eval = b.cast(args[0], d).eval
            Typed.new(Type::BOOLEAN, ->(row : Row) { (eval.call(row).as(Float64?).try(&.nan?) || false).as(Value) })
          when "pow", "power" then fn(b, name, args, d, [d, d]) { |v| v[0].as(Float64) ** v[1].as(Float64) }
          when "log"          then args.size == 1 ? math(b, "ln", args) : fn(b, name, args, d, [d, d]) { |v| v[0].as(Float64) > 0 && v[1].as(Float64) > 0 ? Math.log(v[1].as(Float64)) / Math.log(v[0].as(Float64)) : nil }
          when "ceil", "ceiling", "floor"
            type = numeric(name, args)
            up = name != "floor"
            return fn(b, name, args, Type::LONG, [Type::LONG]) { |v| v[0] } if type.kind.integral?
            if type.kind.decimal?
              return fn(b, name, args, type, [type]) { |v| v[0] } if type.scale == 0
              return fn(b, name, args, Type.decimal(Math.max(1, Math.min(38, type.precision - type.scale + 1)), 0), [type]) do |v|
                unit = Decimals.pow10(type.scale)
                up ? -((-v[0].as(Int128)) // unit) : v[0].as(Int128) // unit
              end
            end
            fn(b, name, args, Type::LONG, [d]) { |v| Binder.truncate(up ? v[0].as(Float64).ceil : v[0].as(Float64).floor) }
          when "round" then round(b, name, args)
          end
        end

        private def numeric(name : ::String, args : Array(Typed)) : Type
          type = args[0]?.try(&.type) || fail("function #{name.upcase} needs an argument")
          return Type::DOUBLE if type.kind.string? || type.kind.null?
          type.kind.numeric? ? type : fail("function #{name.upcase} needs a number, got #{type}")
        end

        private def round(b : Binder, name : ::String, args : Array(Typed)) : Typed
          type = numeric(name, args)
          return fn(b, name, args, type, [type, Type::INT], 1) { |v| Binder.fit(round_decimal(v[0].as(Int64).to_i128, 0, v[1]?.as(Int64?) || 0_i64), type) } if type.kind.integral?
          if type.kind.decimal?
            digits = constant_digits(b, args)
            scale = digits.clamp(0_i64, type.scale.to_i64).to_i32
            whole = Math.max(type.precision - type.scale + 1, digits < 0 ? Math.min(-digits + 1, 38_i64).to_i32 : 1)
            result = Type.decimal(Math.min(38, whole + scale), scale)
            return fn(b, name, args, result, [type, Type::INT], 1) { |v| Decimals.rescale(round_decimal(v[0].as(Int128), type.scale, digits), type.scale, scale) }
          end
          fn(b, name, args, type, [type, Type::INT], 1) do |v|
            x, digits = v[0].as(Float64), v[1]?.as(Int64?) || 0_i64
            next x unless x.finite? && -18 <= digits <= 18 && x.abs < 1e18
            # Rounds the shortest decimal form half up, like Java's BigDecimal.
            single = type.kind.float?
            parsed = Decimals.parse?(x.to_s, 18) || next x
            rounded = Decimals.to_f64(round_decimal(parsed, 18, digits), 18)
            single ? rounded.to_f32!.to_f64 : rounded
          end
        end

        # Number of digits to round a decimal to. The type of the result depends on it.
        private def constant_digits(b : Binder, args : Array(Typed)) : Int64
          return 0_i64 unless digits = args[1]?
          b.cast(digits, Type::INT).eval.call(Row.empty).as?(Int64) || 0_i64
        rescue IndexError
          fail("function ROUND needs a constant number of digits for a decimal")
        end

        private def round_decimal(value : Int128, scale : Int32, digits : Int64) : Int128
          drop = scale - digits
          return value if drop <= 0
          return 0_i128 if drop > 38
          unit = Decimals.pow10(drop.to_i32)
          Decimals.round_div(value, unit) * unit
        end
      end
    end
  end
end
