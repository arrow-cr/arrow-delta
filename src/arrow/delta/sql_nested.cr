require "arrow-variant"
require "./sql_binder"

module Arrow
  module Delta
    module Sql
      # Functions on arrays, maps and structs.
      module Nested
        extend self

        private MAX_ITEMS = 16 * 1024 * 1024

        private def fail(message : ::String) : NoReturn
          raise EvaluationError.new(message)
        end

        # What has to see its arguments before they are bound.
        def syntax(b : Binder, ast : Ast) : Typed?
          args = ast.args
          case ast.name
          when "." then b.field(b.bind(args[0]), args[1].value.as(::String))
          when "[]"
            value = b.bind(args[0])
            # `address['city']` is another way to write `address.city`.
            if value.type.kind.struct? && args[1].kind.literal? && (field = args[1].value.as?(String))
              return b.field(value, field)
            end
            b.entry(value, b.bind(args[1]))
          when "struct"
            names = args.map_with_index { |arg, i| arg.kind.column? ? arg.parts.last : field_name?(arg) || "col#{i + 1}" }
            struct_of(names, args.map { |arg| b.bind(arg) })
          when "named_struct"
            fail("function NAMED_STRUCT takes pairs of a name and a value") if args.empty? || args.size.odd?
            names = args.each_slice(2).map { |pair| pair[0].value.as?(::String) || fail("names of struct fields must be string literals") }.to_a
            struct_of(names, args.each_slice(2).map { |pair| b.bind(pair[1]) }.to_a)
          when "exists", "forall", "filter", "transform", "map_filter", "aggregate", "reduce" then higher_order(b, ast)
          end
        end

        private def field_name?(ast : Ast) : ::String?
          ast.args[1].value.as?(::String) if ast.call?(".")
        end

        private def struct_of(names : Array(::String), values : Array(Typed)) : Typed
          fail("a struct needs at least one field") if names.empty?
          type = Type.struct_of(names.map_with_index { |name, i| Part.new(name, values[i].type) })
          evals = values.map(&.eval)
          Typed.new(type, ->(row : Row) { Composite.new(evals.map { |e| e.call(row).as(Value) }).as(Value) })
        end

        private def higher_order(b : Binder, ast : Ast) : Typed
          name = ast.name
          accumulates = name.in?("aggregate", "reduce")
          unless accumulates ? ast.args.size.in?(3, 4) : ast.args.size == 2
            fail("function #{name.upcase} takes #{accumulates ? "3 or 4" : 2} arguments, got #{ast.args.size}")
          end
          source = b.bind(ast.args[0])
          type = source.type
          if name == "map_filter"
            fail("function MAP_FILTER needs a map, got #{type}") unless type.kind.map?
            _, test = b.lambda(ast.args[1], [type.parts[0].type, type.parts[1].type])
            return per_row(type, source) do |row, map|
              keys = map.key_list
              kept = (0...map.size).select { |i| test.call(row, [keys[i], map.items[i]]) == true }
              Composite.new(kept.map { |i| map.items[i] }, kept.map { |i| keys[i] })
            end
          end
          fail("function #{name.upcase} needs an array, got #{type}") unless type.kind.array? || type.kind.null?
          element = type.kind.null? ? Type::NULL : type.element
          return aggregate(b, ast, source, element) if accumulates
          # The position is a second parameter that lambdas may leave out.
          given = ast.args[1].parts.size == 2 && name.in?("filter", "transform") ? [element, Type::INT] : [element]
          result, body = b.lambda(ast.args[1], given)
          unless name == "transform" || result.kind.boolean? || result.kind.null?
            fail("the lambda of #{name.upcase} must return a boolean, not #{result}")
          end
          call = ->(row : Row, item : Value, i : Int32) { body.call(row, given.size == 2 ? [item, i.to_i64.as(Value)] : [item]) }
          case name
          when "transform"
            per_row(Type.array(result), source) { |row, v| Composite.new(v.items.map_with_index { |item, i| call.call(row, item, i).as(Value) }) }
          when "filter"
            per_row(type, source) do |row, v|
              kept = [] of Value
              v.items.each_with_index { |item, i| kept << item if call.call(row, item, i) == true }
              Composite.new(kept)
            end
          else
            # Decided by the first element that does, and unknown if only nulls might.
            decisive = name == "exists"
            per_row(Type::BOOLEAN, source) do |row, v|
              unknown = false
              decided = v.items.any? do |item|
                answer = call.call(row, item, 0)
                unknown ||= answer.nil?
                answer == decisive
              end
              decided ? decisive : (unknown ? nil : !decisive)
            end
          end
        end

        private def aggregate(b : Binder, ast : Ast, source : Typed, element : Type) : Typed
          zero = b.bind(ast.args[1])
          # The lambda decides which type the sum needs, as an INT zero with DOUBLE elements.
          merged, _ = b.lambda(ast.args[2], [zero.type, element])
          zero = b.cast(zero, b.common(zero.type, merged))
          merged, merge = b.lambda(ast.args[2], [zero.type, element])
          convert = merged == zero.type || merged.kind.null? ? nil : (b.converter(merged, zero.type) || fail("cannot cast #{merged} to #{zero.type}"))
          result, finish = (last = ast.args[3]?) ? b.lambda(last, [zero.type]) : {zero.type, nil}
          per_row(result, source) do |row, v|
            sum = zero.eval.call(row)
            v.items.each do |item|
              sum = merge.call(row, [sum, item])
              sum = convert.call(sum) if convert && !sum.nil?
            end
            finish ? finish.call(row, [sum]) : sum
          end
        end

        private def per_row(type : Type, source : Typed, &block : Row, Composite -> Value) : Typed
          eval = source.eval
          Typed.new(type, ->(row : Row) {
            v = eval.call(row)
            v.nil? ? nil.as(Value) : block.call(row, v.as(Composite)).as(Value)
          })
        end

        private def arity(name : ::String, args : Array(Typed), range : Range(Int32, Int32)) : Nil
          return if range.includes?(args.size)
          fail("function #{name.upcase} takes #{range.size == 1 ? range.begin : "#{range.begin} to #{range.end}"} arguments, got #{args.size}")
        end

        # `nil` if there is no such function, or it is about strings with these arguments.
        # ameba:disable Metrics/CyclomaticComplexity
        def bind(b : Binder, name : ::String, args : Array(Typed)) : Typed?
          case name
          when "array"
            return Typed.new(Type.array(Type::NULL), ->(_row : Row) { Composite.new([] of Value).as(Value) }) if args.empty?
            type, items = b.unify(args)
            return struct_like(Type.array(type), items) { |values| Composite.new(values) }
          when "map"
            fail("function MAP takes pairs of a key and a value") if args.size.odd?
            return Typed.new(Type.map(Type::NULL, Type::NULL), ->(_row : Row) { Composite.new([] of Value, [] of Value).as(Value) }) if args.empty?
            key, keys = b.unify(args.each_slice(2).map(&.[0]).to_a)
            value, values = b.unify(args.each_slice(2).map(&.[1]).to_a)
            size = keys.size
            return struct_like(Type.map(key, value), keys + values) { |all| map_of(all[0, size], all[size..]) }
          when "split"
            arity(name, args, 2..3)
            parts = args.map_with_index { |arg, i| b.cast(arg, i < 2 ? Type::STRING : Type::INT) }
            return b.strict(Type.array(Type::STRING), parts) do |v|
              regex = Functions.compile(v[1].as(::String))
              limit = v[2]?.as(Int64?)
              found = limit && limit > 0 ? v[0].as(::String).split(regex, limit.to_i32) : v[0].as(::String).split(regex)
              Composite.new(found.map(&.as(Value)))
            end
          end
          first = args[0]?.try(&.type) || return
          return on_map(b, name, args, first) if first.kind.map?
          on_array(b, name, args, first) if first.kind.array?
        end

        private def struct_like(type : Type, items : Array(Typed), &block : Array(Value) -> Value) : Typed
          evals = items.map(&.eval)
          Typed.new(type, ->(row : Row) { block.call(evals.map { |e| e.call(row).as(Value) }).as(Value) })
        end

        private def map_of(keys : Array(Value), values : Array(Value)) : Composite
          fail("keys of a map cannot be null") if keys.any?(Nil)
          fail("a map has the same key more than once") if keys.uniq.size != keys.size
          Composite.new(values, keys)
        end

        private def on_map(b : Binder, name : ::String, args : Array(Typed), type : Type) : Typed?
          key, value = type.parts[0].type, type.parts[1].type
          case name
          when "size", "cardinality" then arity(name, args, 1..1); b.strict1(Type::INT, args[0]) { |v| v.as(Composite).size.to_i64 }
          when "map_keys"            then arity(name, args, 1..1); b.strict1(Type.array(key, false), args[0]) { |v| Composite.new(v.as(Composite).key_list) }
          when "map_values"          then arity(name, args, 1..1); b.strict1(Type.array(value), args[0]) { |v| Composite.new(v.as(Composite).items) }
          when "map_entries"
            arity(name, args, 1..1)
            b.strict1(Type.array(Type.struct_of([Part.new("key", key, false), Part.new("value", value)]), false), args[0]) do |v|
              map = v.as(Composite)
              keys = map.key_list
              Composite.new(map.items.map_with_index { |item, i| Composite.new([keys[i], item]).as(Value) })
            end
          when "map_contains_key"
            arity(name, args, 2..2)
            b.strict(Type::BOOLEAN, [args[0], b.cast(args[1], key)]) { |v| v[0].as(Composite).key_list.any? { |k| Binder.compare(k, v[1]) == 0 } }
          when "element_at" then arity(name, args, 2..2); b.entry(args[0], args[1])
          end
        end

        # ameba:disable Metrics/CyclomaticComplexity
        private def on_array(b : Binder, name : ::String, args : Array(Typed), type : Type) : Typed?
          element = type.element
          one = ->(result : Type, block : Array(Value) -> Value) do
            arity(name, args, 1..1)
            b.strict1(result, args[0]) { |v| block.call(v.as(Composite).items) }
          end
          case name
          when "size", "cardinality", "array_size" then one.call(Type::INT, ->(v : Array(Value)) { v.size.to_i64.as(Value) })
          when "reverse"                           then one.call(type, ->(v : Array(Value)) { Composite.new(v.reverse).as(Value) })
          when "array_min", "array_max"
            comparable!(name, type)
            sign = name == "array_max" ? 1 : -1
            one.call(element, ->(v : Array(Value)) { v.reduce { |x, y| x.nil? || (!y.nil? && Binder.compare(y, x) * sign > 0) ? y : x } unless v.empty? })
          when "array_distinct"
            one.call(type, ->(v : Array(Value)) { Composite.new(v.uniq).as(Value) })
          when "flatten"
            fail("function FLATTEN needs an array of arrays, got #{type}") unless element.kind.array?
            one.call(element, ->(v : Array(Value)) { v.any?(Nil) ? nil.as(Value) : Composite.new(v.flat_map(&.as(Composite).items)).as(Value) })
          when "array_sort", "sort_array"
            arity(name, args, 1..(name == "sort_array" ? 2 : 1))
            comparable!(name, type)
            b.strict(type, args) do |v|
              # `sort_array` has nulls where the smallest values are, `array_sort` last.
              descending = v[1]? == false
              nulls, rest = v[0].as(Composite).items.partition(&.nil?)
              rest.sort! { |x, y| Binder.compare(x, y) * (descending ? -1 : 1) }
              Composite.new(name == "array_sort" || descending ? rest + nulls : nulls + rest)
            end
          when "array_contains", "array_position"
            arity(name, args, 2..2)
            comparable!(name, type)
            common = b.common(element, args[1].type)
            both = [b.cast(args[0], Type.array(common)), b.cast(args[1], common)]
            contains = name == "array_contains"
            b.strict(contains ? Type::BOOLEAN : Type::LONG, both) do |v|
              items = v[0].as(Composite).items
              at = items.index { |item| !item.nil? && Binder.compare(item, v[1]) == 0 }
              next at.try(&.to_i64.+(1)) || 0_i64 unless contains
              at ? true : (items.any?(Nil) ? nil : false)
            end
          when "element_at", "get", "try_element_at"
            arity(name, args, 2..2)
            b.strict(element, [args[0], b.cast(args[1], Type::INT)]) do |v|
              items, at = v[0].as(Composite).items, v[1].as(Int64)
              if name != "get"
                fail("elements are numbered from 1") if at == 0
                at = at > 0 ? at - 1 : items.size + at
                fail("index #{v[1]} is outside of an array of #{items.size} elements") if name == "element_at" && !(0 <= at < items.size)
              end
              0 <= at < items.size ? items[at] : nil
            end
          when "slice"
            arity(name, args, 3..3)
            b.strict(type, [args[0], b.cast(args[1], Type::INT), b.cast(args[2], Type::INT)]) do |v|
              items, from, size = v[0].as(Composite).items, v[1].as(Int64), v[2].as(Int64)
              fail("elements are numbered from 1") if from == 0
              fail("function SLICE needs a length that is not negative") if size < 0
              from = from > 0 ? from - 1 : items.size + from
              Composite.new(0 <= from < items.size ? items[from, size] : [] of Value)
            end
          when "array_join"
            arity(name, args, 2..3)
            texts = [b.cast(args[0], Type.array(Type::STRING))] + args.skip(1).map { |arg| b.cast(arg, Type::STRING) }
            b.strict(Type::STRING, texts) do |v|
              filler = v[2]?.as(::String?)
              v[0].as(Composite).items.compact_map { |item| item.as(::String?) || filler }.join(v[1].as(::String))
            end
          when "concat"
            common, all = b.unify(args)
            b.strict(common, all) do |v|
              fail("array is too long") if v.sum(&.as(Composite).size.to_i64) > MAX_ITEMS
              Composite.new(v.flat_map(&.as(Composite).items))
            end
          when "map_from_arrays"
            arity(name, args, 2..2)
            fail("function MAP_FROM_ARRAYS needs two arrays") unless args[1].type.kind.array?
            b.strict(Type.map(element, args[1].type.element), args) do |v|
              keys, values = v[0].as(Composite).items, v[1].as(Composite).items
              fail("a map needs as many keys as values") if keys.size != values.size
              map_of(keys, values)
            end
          end
        end

        private def comparable!(name : ::String, type : Type) : Nil
          fail("function #{name.upcase} cannot compare elements of #{type}") unless type.comparable?
        end
      end

      # Values of type VARIANT, which are composites of their two binary parts.
      module Variants
        extend self

        private alias Ref = Arrow::Variant::VariantRef
        private alias Encoded = Arrow::Variant::VariantValue

        private def fail(message : ::String) : NoReturn
          raise EvaluationError.new(message)
        end

        def ref(value : Value) : Ref
          metadata, bytes = value.as(Composite).items[0].as(Bytes?), value.as(Composite).items[1].as(Bytes?)
          fail("variant lacks one of its parts") unless metadata && bytes
          Ref.new(metadata, bytes)
        end

        private def variant(parts : {Bytes, Bytes}) : Value
          Composite.new([parts[0].as(Value), parts[1].as(Value)]).as(Value)
        end

        def text(value : Value) : ::String
          ref = ref(value)
          ref.type.string? ? ref.as_str || "" : ref.to_json
        rescue ex : Arrow::Error
          fail(ex.message || "malformed variant")
        end

        def bind(b : Binder, name : ::String, args : Array(Typed)) : Typed?
          case name
          when "parse_json", "try_parse_json"
            fail("function #{name.upcase} takes 1 argument, got #{args.size}") if args.size != 1
            b.strict1(Type::VARIANT, b.cast(args[0], Type::STRING)) do |v|
              variant(Arrow::Variant::VariantEncoder.encode_json(v.as(::String)))
            rescue ex : Arrow::Error | JSON::ParseException
              next nil.as(Value) if name == "try_parse_json"
              fail("malformed JSON: #{ex.message}")
            end
          when "to_json", "is_variant_null"
            return unless args.size == 1 && args[0].type.kind.variant?
            json = name == "to_json"
            b.strict1(json ? Type::STRING : Type::BOOLEAN, args[0]) do |v|
              json ? ref(v).to_json : ref(v).null?
            rescue ex : Arrow::Error
              fail(ex.message || "malformed variant")
            end
          end
        end

        # `variant_get(v, path[, type])`, whose type is a literal.
        def get(b : Binder, ast : Ast) : Typed
          fail("function #{ast.name.upcase} takes 2 or 3 arguments, got #{ast.args.size}") unless ast.args.size.in?(2, 3)
          name = ast.args[2]?.try { |arg| arg.value.as?(::String) || fail("the type of #{ast.name.upcase} must be a string literal") }
          type = name ? Parser.new(name).parse_type : Type::VARIANT
          source = b.bind(ast.args[0])
          fail("function #{ast.name.upcase} needs a variant, got #{source.type}") unless source.type.kind.variant? || source.type.kind.null?
          convert = type.kind.variant? ? nil : from_variant(b, type)
          lenient = ast.name.starts_with?("try_")
          b.strict(type, [source, b.cast(b.bind(ast.args[1]), Type::STRING)]) do |v|
            path = v[1].as(::String)
            fail("#{path.inspect} is not a path such as $.a[0]") unless path.starts_with?('$')
            found = ref(v[0]).get_path(path)
            next nil.as(Value) unless found
            convert ? convert.call(found) : variant({found.metadata.bytes, found.value_bytes.dup})
          rescue ex : EvaluationError | OverflowError | Arrow::Error
            next nil.as(Value) if lenient
            fail(ex.message || "malformed variant")
          end
        end

        def converter(b : Binder, from : Type, to : Type) : Proc(Value, Value)?
          if from.kind.variant?
            return ->(v : Value) { text(v).as(Value) } if to.kind.string?
            convert = from_variant(b, to)
            ->(v : Value) {
              begin
                convert.call(ref(v))
              rescue ex : Arrow::Error
                fail(ex.message || "malformed variant")
              end
            }
          else
            return if from.kind.interval?
            ->(v : Value) { variant(Arrow::Variant::VariantEncoder.encode(to_variant(v, from))) }
          end
        end

        private def to_variant(v : Value, type : Type) : Encoded
          raw = case v
                in Nil, Bool, Float64, ::String, Bytes
                  type.kind.float? && v.is_a?(Float64) ? v.to_f32! : v
                in Int128 then Arrow::Variant::VariantDecimal.new(v, type.scale.to_u8)
                in Int64
                  case type.kind
                  when .date?          then Arrow::Variant::VariantDate.new(v.to_i32)
                  when .timestamp?     then Arrow::Variant::VariantTimestamp.new(v)
                  when .timestamp_ntz? then Arrow::Variant::VariantTimestampNTZ.new(v)
                  else                      v
                  end
                in Composite
                  case type.kind
                  when .variant? then fail("a variant inside of another value cannot be converted")
                  when .array?   then v.items.map { |item| to_variant(item, type.element) }
                  when .struct?  then v.items.map_with_index { |item, i| {type.parts[i].name, to_variant(item, type.parts[i].type)} }.to_h
                  else
                    fail("only maps with keys of type STRING can be variants, not #{type}") unless type.parts[0].type.kind.string?
                    v.key_list.map_with_index { |key, i| {key.as(::String), to_variant(v.items[i], type.parts[1].type)} }.to_h
                  end
                end
          Encoded.new(raw)
        end

        # Conversion of a value inside of a variant. SQL null for a variant null.
        private def from_variant(b : Binder, to : Type) : Proc(Ref, Value)
          case to.kind
          when .variant? then ->(ref : Ref) { variant({ref.metadata.bytes, ref.value_bytes.dup}) }
          when .array?
            inner = from_variant(b, to.element)
            ->(ref : Ref) {
              return nil.as(Value) if ref.null?
              fail("cannot cast #{ref.to_json} to #{to}") unless ref.type.array?
              items = [] of Value
              ref.each_element { |item| items << inner.call(item) }
              Composite.new(items).as(Value)
            }
          when .struct?
            inners = to.parts.map { |part| from_variant(b, part.type) }
            ->(ref : Ref) {
              return nil.as(Value) if ref.null?
              fail("cannot cast #{ref.to_json} to #{to}") unless ref.type.object?
              Composite.new(to.parts.map_with_index { |part, i| ref.get(part.name).try { |found| inners[i].call(found) }.as(Value) }).as(Value)
            }
          when .map?
            fail("variants only convert to maps with keys of type STRING, not #{to}") unless to.parts[0].type.kind.string?
            inner = from_variant(b, to.parts[1].type)
            ->(ref : Ref) {
              return nil.as(Value) if ref.null?
              fail("cannot cast #{ref.to_json} to #{to}") unless ref.type.object?
              keys, items = [] of Value, [] of Value
              ref.each_field do |name, item|
                keys << name
                items << inner.call(item)
              end
              Composite.new(items, keys).as(Value)
            }
          else
            # By the type of the value, whose conversions are found once.
            known = {} of Type => Proc(Value, Value)?
            ->(ref : Ref) {
              return nil.as(Value) if ref.null?
              value, type = scalar(ref) || (to.kind.string? ? return(ref.to_json.as(Value)) : fail("cannot cast #{ref.to_json} to #{to}"))
              return value if type == to
              convert = known.fetch(type) { known[type] = b.converter(type, to) } || fail("cannot cast #{ref.to_json} to #{to}")
              convert.call(value)
            }
          end
        end

        private def micros(ref : Ref) : Int64?
          ref.as_timestamp_us || ref.as_timestamp_ns.try(&.//(1000))
        end

        private def scalar(ref : Ref) : {Value, Type}?
          case ref.type
          when .boolean?                         then {ref.as_bool.as(Value), Type::BOOLEAN}
          when .int8?, .int16?, .int32?, .int64? then {ref.as_i64.as(Value), Type::LONG}
          when .float32?                         then {ref.as_f32.try(&.to_f64).as(Value), Type.new(Kind::Float)}
          when .float64?                         then {ref.as_f64.as(Value), Type::DOUBLE}
          when .decimal?
            number = ref.as_decimal || fail("variant has no decimal")
            {number.unscaled.as(Value), Type.decimal(38, number.scale.to_i32)}
          when .date?                                 then {(ref.as_date_days || fail("variant has no date")).to_i64.as(Value), Type::DATE}
          when .timestamp?, .timestamp_nanos?         then {micros(ref).as(Value), Type::TIMESTAMP}
          when .timestamp_ntz?, .timestamp_ntz_nanos? then {micros(ref).as(Value), Type.new(Kind::TimestampNtz)}
          when .binary?                               then {ref.as_bytes.try(&.dup).as(Value), Type::BINARY}
          when .string?                               then {ref.as_str.as(Value), Type::STRING}
          when .uuid?                                 then {ref.as_uuid.to_s.as(Value), Type::STRING}
          when .time?                                 then {ref.as_time_of_day.to_s.as(Value), Type::STRING}
          end
        end
      end
    end
  end
end
