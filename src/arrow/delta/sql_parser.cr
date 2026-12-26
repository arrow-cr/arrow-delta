require "./values"

module Arrow
  module Delta
    # :nodoc:
    module Sql
      # Untyped expression tree. Operators are calls named after their symbol.
      class Ast
        enum Kind
          Literal
          Column
          Call
          Cast
          # Its parameters are `parts`, and its body is the only argument.
          Lambda
        end

        getter kind : Kind
        # Function name of a call.
        getter name : String
        # Identifier parts of a column reference.
        getter parts : Array(String)
        getter args : Array(Ast)
        # Type of a literal or target type of a cast.
        getter type : Type
        getter value : Value
        # Position in the source text, for messages.
        getter pos : Int32

        def initialize(@kind, @name = "", @parts = [] of String, @args = [] of Ast, @type = Type::NULL, @value = nil, @pos = 0)
        end

        def self.literal(value : Value, type : Type, pos : Int32 = 0) : Ast
          new(Kind::Literal, value: value, type: type, pos: pos)
        end

        def self.call(name : String, args : Array(Ast), pos : Int32 = 0) : Ast
          new(Kind::Call, name: name, args: args, pos: pos)
        end

        # Yields the column references, without those to the `bound` parameters of lambdas.
        def each_column(bound : Array(String) = [] of String, &block : Array(String) ->) : Nil
          if @kind.column?
            block.call(@parts) if bound.none? { |name| name.compare(@parts[0], case_insensitive: true) == 0 }
          end
          bound += @parts if @kind.lambda?
          @args.each(&.each_column(bound, &block))
        end

        def self.column(parts : Array(String), pos : Int32 = 0) : Ast
          new(Kind::Column, parts: parts, pos: pos)
        end

        def call?(name : String) : Bool
          @kind.call? && @name == name
        end

        # Splits a conjunction into its terms.
        def conjuncts : Array(Ast)
          call?("and") ? @args.flat_map(&.conjuncts) : [self]
        end
      end

      # Parser for the SQL expression subset that Delta tables store in constraints,
      # generated columns, and column defaults.
      class Parser
        private enum Token
          Word
          Quoted
          Number
          String
          Symbol
          End
        end

        private record Tok, type : Token, text : ::String, pos : Int32

        private SYMBOLS       = {"<=>", "::", "->", "<>", "!=", ">=", "<=", "==", "||", "<<", ">>", "=", "<", ">", "+", "-", "*", "/", "%", "(", ")", ",", ".", "|", "&", "^", "~", "!", ":", "[", "]"}
        private MAX_DEPTH     =    200
        private MAX_TOKENS    = 20_000
        private RESERVED      = Set{"and", "or", "not", "is", "in", "like", "rlike", "regexp", "ilike", "between", "then", "when", "else", "end", "from", "as", "for", "div", "escape", "select", "where"}
        private EXTRACT_FIELD = {"dow_iso" => "dayofweek_iso", "dow" => "dayofweek", "doy" => "dayofyear", "week" => "weekofyear", "days" => "day", "years" => "year", "months" => "month", "hours" => "hour", "minutes" => "minute"}

        @depth = 0

        def self.parse(text : ::String) : Ast
          new(text).parse
        end

        def initialize(@source : ::String)
          @tokens = [] of Tok
          @i = 0
          tokenize
        end

        def parse : Ast
          result = expression
          fail("unexpected #{describe(peek)}") unless peek.type.end?
          result
        end

        def parse_type : Type
          result = type_name
          fail("unexpected #{describe(peek)}") unless peek.type.end?
          result
        end

        private def fail(message : ::String, pos : Int32 = peek.pos) : NoReturn
          raise ExpressionError.new(@source, "#{message} at position #{pos + 1}")
        end

        private def describe(tok : Tok) : ::String
          tok.type.end? ? "end of expression" : tok.text.inspect
        end

        private def tokenize : Nil
          src = @source
          i = 0
          chars = src.chars
          while i < chars.size
            c = chars[i]
            if c.whitespace?
              i += 1
            elsif c == '-' && chars[i + 1]? == '-'
              while i < chars.size && chars[i] != '\n'
                i += 1
              end
            elsif c == '/' && chars[i + 1]? == '*'
              start = i
              i += 2
              until chars[i]? == '*' && chars[i + 1]? == '/'
                raise ExpressionError.new(src, "unterminated comment at position #{start + 1}") if i >= chars.size
                i += 1
              end
              i += 2
            elsif c.ascii_letter? || c == '_' || (!c.ascii? && c.letter?)
              j = i
              while (k = chars[j]?) && (k.alphanumeric? || k == '_')
                j += 1
              end
              @tokens << Tok.new(Token::Word, chars[i...j].join, i)
              i = j
            elsif c.ascii_number? || (c == '.' && chars[i + 1]?.try(&.ascii_number?))
              i = number(chars, i)
            elsif c == '\'' || c == '"'
              i = string(chars, i, c)
            elsif c == '`'
              i = quoted(chars, i)
            else
              symbol = SYMBOLS.find { |s| s.each_char.with_index.all? { |ch, offset| chars[i + offset]? == ch } }
              raise ExpressionError.new(src, "unexpected character #{c.inspect} at position #{i + 1}") unless symbol
              @tokens << Tok.new(Token::Symbol, symbol, i)
              i += symbol.size
            end
            raise ExpressionError.new(src[0, 80], "expression is too long") if @tokens.size > MAX_TOKENS
          end
          @tokens << Tok.new(Token::End, "", chars.size)
        end

        private def number(chars : Array(Char), start : Int32) : Int32
          i = start
          while chars[i]?.try(&.ascii_number?)
            i += 1
          end
          if chars[i]? == '.'
            i += 1
            while chars[i]?.try(&.ascii_number?)
              i += 1
            end
          end
          if chars[i]?.in?('e', 'E')
            j = i + 1
            j += 1 if chars[j]?.in?('+', '-')
            if chars[j]?.try(&.ascii_number?)
              i = j
              while chars[i]?.try(&.ascii_number?)
                i += 1
              end
            end
          end
          while (c = chars[i]?) && c.ascii_letter?
            i += 1
          end
          @tokens << Tok.new(Token::Number, chars[start...i].join, start)
          i
        end

        private def string(chars : Array(Char), start : Int32, quote : Char) : Int32
          i = start + 1
          text = ::String.build do |io|
            loop do
              c = chars[i]? || raise ExpressionError.new(@source, "unterminated string at position #{start + 1}")
              if c == quote
                break unless chars[i + 1]? == quote
                io << quote
                i += 2
              elsif c == '\\'
                i = escape(chars, i, io)
              else
                io << c
                i += 1
              end
            end
          end
          @tokens << Tok.new(Token::String, text, start)
          i + 1
        end

        private def escape(chars : Array(Char), i : Int32, io : IO) : Int32
          case c = chars[i + 1]?
          when nil then return i + 1
          when 'n' then io << '\n'
          when 't' then io << '\t'
          when 'r' then io << '\r'
          when 'b' then io << '\b'
          when '0' then io << '\0'
          when 'Z' then io << '\u{1a}'
          when '%' then io << "\\%"
          when '_' then io << "\\_"
          when 'u'
            hex = chars[i + 2, 4].join
            code = hex.size == 4 ? hex.to_i?(16) : nil
            if code && !(0xD800 <= code <= 0xDFFF)
              io << code.chr
              return i + 6
            end
            io << 'u'
          else io << c
          end
          i + 2
        end

        private def quoted(chars : Array(Char), start : Int32) : Int32
          i = start + 1
          text = ::String.build do |io|
            loop do
              c = chars[i]? || raise ExpressionError.new(@source, "unterminated identifier at position #{start + 1}")
              if c == '`'
                break unless chars[i + 1]? == '`'
                i += 1
              end
              io << c
              i += 1
            end
          end
          @tokens << Tok.new(Token::Quoted, text, start)
          i + 1
        end

        private def peek(ahead : Int32 = 0) : Tok
          @tokens[@i + ahead]? || @tokens.last
        end

        private def advance : Tok
          tok = peek
          @i += 1 unless tok.type.end?
          tok
        end

        private def word?(text : ::String, ahead : Int32 = 0) : Bool
          tok = peek(ahead)
          tok.type.word? && tok.text.compare(text, case_insensitive: true) == 0
        end

        private def accept_word(text : ::String) : Bool
          word?(text) ? (advance; true) : false
        end

        private def expect_word(text : ::String) : Nil
          fail("expected #{text.upcase} but found #{describe(peek)}") unless accept_word(text)
        end

        private def symbol?(text : ::String, ahead : Int32 = 0) : Bool
          tok = peek(ahead)
          tok.type.symbol? && tok.text == text
        end

        private def accept(text : ::String) : Bool
          symbol?(text) ? (advance; true) : false
        end

        private def expect(text : ::String) : Nil
          fail("expected #{text.inspect} but found #{describe(peek)}") unless accept(text)
        end

        private def expression : Ast
          @depth += 1
          fail("expression is nested too deeply") if @depth > MAX_DEPTH
          left = conjunction
          while word?("or")
            pos = advance.pos
            left = Ast.call("or", [left, conjunction], pos)
          end
          @depth -= 1
          left
        end

        private def conjunction : Ast
          left = negation
          while word?("and")
            pos = advance.pos
            left = Ast.call("and", [left, negation], pos)
          end
          left
        end

        private def negation : Ast
          count = 0
          pos = peek.pos
          while word?("not") || symbol?("!")
            advance
            count += 1
          end
          result = predicate
          count.odd? ? Ast.call("not", [result], pos) : (count > 0 ? Ast.call("not", [Ast.call("not", [result], pos)], pos) : result)
        end

        private def predicate : Ast
          left = bit_or
          loop do
            pos = peek.pos
            if peek.type.symbol? && peek.text.in?("=", "==", "<=>", "<>", "!=", "<", "<=", ">", ">=")
              op = advance.text
              op = "=" if op == "=="
              op = "!=" if op == "<>"
              left = Ast.call(op, [left, bit_or], pos)
              next
            end
            if accept_word("is")
              negated = accept_word("not")
              left = null_test(left, pos)
              left = Ast.call("not", [left], pos) if negated
              next
            end
            negated = word?("not") && {"in", "between", "like", "ilike", "rlike", "regexp"}.any? { |w| word?(w, 1) }
            advance if negated
            result = if accept_word("in")
                       expect("(")
                       args = [left] + list
                       Ast.call("in", args, pos)
                     elsif accept_word("between")
                       low = bit_or
                       expect_word("and")
                       high = bit_or
                       Ast.call("and", [Ast.call(">=", [left, low], pos), Ast.call("<=", [left, high], pos)], pos)
                     elsif word?("like") || word?("ilike")
                       name = advance.text.downcase
                       args = [left, bit_or]
                       args << bit_or if accept_word("escape")
                       Ast.call(name, args, pos)
                     elsif accept_word("rlike") || accept_word("regexp")
                       Ast.call("rlike", [left, bit_or], pos)
                     else
                       return left
                     end
            left = negated ? Ast.call("not", [result], pos) : result
          end
        end

        private def null_test(left : Ast, pos : Int32) : Ast
          if accept_word("null")
            Ast.call("isnull", [left], pos)
          elsif accept_word("true")
            Ast.call("<=>", [left, Ast.literal(true, Type::BOOLEAN)], pos)
          elsif accept_word("false")
            Ast.call("<=>", [left, Ast.literal(false, Type::BOOLEAN)], pos)
          elsif accept_word("unknown")
            Ast.call("isnull", [left], pos)
          elsif accept_word("distinct")
            expect_word("from")
            Ast.call("not", [Ast.call("<=>", [left, bit_or], pos)], pos)
          else
            fail("expected NULL, TRUE, FALSE, UNKNOWN or DISTINCT FROM but found #{describe(peek)}")
          end
        end

        private def bit_or : Ast
          binary({"|"}) { binary({"^"}) { binary({"&"}) { binary({"<<", ">>"}) { binary({"+", "-", "||"}) { product } } } } }
        end

        private def binary(ops, & : -> Ast) : Ast
          left = yield
          while peek.type.symbol? && ops.includes?(peek.text)
            tok = advance
            left = Ast.call(tok.text, [left, yield], tok.pos)
          end
          left
        end

        private def product : Ast
          left = unary
          loop do
            tok = peek
            if tok.type.symbol? && tok.text.in?("*", "/", "%")
              advance
              left = Ast.call(tok.text, [left, unary], tok.pos)
            elsif word?("div")
              advance
              left = Ast.call("div", [left, unary], tok.pos)
            else
              return left
            end
          end
        end

        private def unary : Ast
          tok = peek
          return postfix(primary) unless tok.type.symbol? && tok.text.in?("-", "+", "~")
          advance
          if tok.text == "-" && peek.type.number? && !symbol?(".", 1)
            return numeric_literal(advance, negative: true)
          end
          @depth += 1
          fail("expression is nested too deeply") if @depth > MAX_DEPTH
          operand = unary
          @depth -= 1
          tok.text == "+" ? operand : Ast.call(tok.text == "-" ? "negative" : "~", [operand], tok.pos)
        end

        # Elements of arrays, values of maps, and fields of structs.
        private def postfix(value : Ast) : Ast
          loop do
            pos = peek.pos
            if accept("::")
              value = Ast.new(Ast::Kind::Cast, name: "cast", args: [value], type: type_name, pos: pos)
            elsif accept("[")
              value = Ast.call("[]", [value, expression], pos)
              expect("]")
            elsif symbol?(".") && !value.kind.literal?
              advance
              tok = advance
              fail("expected a name but found #{describe(tok)}", tok.pos) unless tok.type.word? || tok.type.quoted?
              value = Ast.call(".", [value, Ast.literal(tok.text, Type::STRING, tok.pos)], pos)
            else
              return value
            end
          end
        end

        # The parameters of a lambda, if one starts here: `x -> …` or `(k, v) -> …`.
        private def lambda? : Ast?
          names = [] of ::String
          ahead = 0
          name = -> { (tok = peek(ahead)).type.word? || tok.type.quoted? ? tok.text : nil }
          if symbol?("(")
            loop do
              ahead += 1
              names << (name.call || return)
              ahead += 1
              break unless symbol?(",", ahead)
            end
            return unless symbol?(")", ahead)
          else
            names << (name.call || return)
          end
          return unless symbol?("->", ahead + 1)
          pos = peek.pos
          (ahead + 2).times { advance }
          Ast.new(Ast::Kind::Lambda, parts: names, args: [expression], pos: pos)
        end

        private def list : Array(Ast)
          args = [] of Ast
          return args if accept(")")
          loop do
            args << (lambda? || expression)
            break unless accept(",")
          end
          expect(")")
          args
        end

        private def primary : Ast
          tok = advance
          case tok.type
          in .number? then numeric_literal(tok)
          in .string? then adjacent_strings(tok)
          in .quoted? then column([tok.text], tok.pos)
          in .word?   then word(tok)
          in .symbol?
            fail("unexpected #{describe(tok)}", tok.pos) unless tok.text == "("
            inner = expression
            expect(")")
            inner
          in .end? then fail("unexpected end of expression", tok.pos)
          end
        end

        private def adjacent_strings(tok : Tok) : Ast
          text = tok.text
          while peek.type.string?
            text += advance.text
          end
          Ast.literal(text, Type::STRING, tok.pos)
        end

        private def column(parts : Array(::String), pos : Int32) : Ast
          while symbol?(".")
            advance
            tok = advance
            fail("expected a name but found #{describe(tok)}", tok.pos) unless tok.type.word? || tok.type.quoted?
            parts << tok.text
          end
          Ast.new(Ast::Kind::Column, parts: parts, pos: pos)
        end

        private def word(tok : Tok) : Ast
          name = tok.text.downcase
          case name
          when "null"  then return Ast.literal(nil, Type::NULL, tok.pos)
          when "true"  then return Ast.literal(true, Type::BOOLEAN, tok.pos)
          when "false" then return Ast.literal(false, Type::BOOLEAN, tok.pos)
          when "case"  then return case_expression(tok.pos)
          when "date", "timestamp", "timestamp_ntz", "timestamp_ltz", "x"
            return typed_literal(name, tok.pos) if peek.type.string?
          when "interval"
            return interval(tok.pos) if peek.type.string? || peek.type.number? || symbol?("-")
          when "current_date", "current_timestamp", "current_user", "localtimestamp"
            return Ast.call(name, [] of Ast, tok.pos) unless symbol?("(")
          end
          return call(name, tok.pos) if symbol?("(")
          fail("unexpected keyword #{tok.text.upcase}", tok.pos) if RESERVED.includes?(name)
          column([tok.text], tok.pos)
        end

        private def call(name : ::String, pos : Int32) : Ast
          expect("(")
          case name
          when "cast", "try_cast"
            arg = expression
            expect_word("as")
            type = type_name
            expect(")")
            return Ast.new(Ast::Kind::Cast, name: name, args: [arg], type: type, pos: pos)
          when "extract", "date_part", "datepart"
            field = advance
            fail("expected a date field", field.pos) unless field.type.word? || field.type.string?
            name == "extract" ? expect_word("from") : expect(",")
            arg = expression
            expect(")")
            function = field.text.downcase
            # Here, seconds have a fraction.
            function = "second fraction" if function.in?("second", "seconds", "sec", "s")
            return Ast.call(EXTRACT_FIELD[function]? || function, [arg], pos)
          when "substring", "substr"
            args = [expression]
            if accept_word("from")
              args << expression
              args << expression if accept_word("for")
              expect(")")
            elsif accept(",")
              args.concat(list)
            else
              expect(")")
            end
            return Ast.call("substring", args, pos)
          when "trim"
            side = {"both", "leading", "trailing"}.find { |w| word?(w) }
            advance if side
            first = word?("from") ? nil : expression
            if accept_word("from")
              arg = expression
              expect(")")
              function = {"leading" => "ltrim", "trailing" => "rtrim"}[side]? || "trim"
              return Ast.call(function, [arg, first].compact, pos)
            end
            fail("expected FROM") if side || first.nil?
            args = [first]
            args.concat(accept(",") ? list : (expect(")"); [] of Ast))
            # The characters to remove come first here, unlike in BTRIM.
            return Ast.call("trim", args.reverse, pos)
          when "ltrim", "rtrim"
            return Ast.call(name, list.reverse, pos)
          when "date_add", "date_diff", "dateadd", "datediff", "timestampadd", "timestampdiff"
            # The three-argument forms take an unquoted unit first.
            if peek.type.word? && symbol?(",", 1)
              unit = peek.text.downcase.chomp('s')
              if unit.in?("microsecond", "millisecond", "second", "minute", "hour", "day", "week", "month", "quarter", "year")
                mark = @i
                advance
                expect(",")
                args = list
                if args.size == 2
                  return Ast.call(name.ends_with?("add") ? "timestampadd" : "timestampdiff", [Ast.literal(unit, Type::STRING)] + args, pos)
                end
                @i = mark
              end
            end
          end
          Ast.call(name, list, pos)
        end

        private def case_expression(pos : Int32) : Ast
          operand = word?("when") ? nil : expression
          args = [] of Ast
          fail("expected WHEN but found #{describe(peek)}") unless word?("when")
          while accept_word("when")
            condition = expression
            condition = Ast.call("=", [operand, condition], pos) if operand
            expect_word("then")
            args << condition << expression
          end
          args << expression if accept_word("else")
          expect_word("end")
          Ast.call("case", args, pos)
        end

        private def typed_literal(name : ::String, pos : Int32) : Ast
          text = advance.text
          case name
          when "date"
            days = Temporal.parse_date?(text) || fail("invalid DATE literal #{text.inspect}", pos)
            Ast.literal(days, Type::DATE, pos)
          when "x"
            padded = text.size.odd? ? "0#{text}" : text
            Ast.literal(padded.hexbytes? || fail("invalid binary literal", pos), Type::BINARY, pos)
          else
            ntz = name == "timestamp_ntz"
            micros = Temporal.parse_timestamp?(text, !ntz) || fail("invalid TIMESTAMP literal #{text.inspect}", pos)
            Ast.literal(micros, ntz ? Type.new(Kind::TimestampNtz) : Type::TIMESTAMP, pos)
          end
        end

        # Intervals are only usable in date arithmetic: the literal keeps months, days and
        # microseconds packed as text.
        private def interval(pos : Int32) : Ast
          months = days = micros = 0_i64
          negative = accept("-")
          first = advance
          text = first.text
          words = text.split
          if first.type.string? && words.size > 1
            fail("invalid interval #{text.inspect}", pos) if words.size.odd?
          else
            unit = advance
            fail("expected an interval unit but found #{describe(unit)}", unit.pos) unless unit.type.word?
            words = [text, unit.text]
            while peek.type.number? && peek(1).type.word?
              words << advance.text << advance.text
            end
          end
          words.each_slice(2) do |(amount, unit)|
            n = amount.to_i64? || fail("invalid interval amount #{amount.inspect}", pos)
            case unit.downcase.chomp('s')
            when "year"        then months += n * 12
            when "month"       then months += n
            when "week"        then days += n * 7
            when "day"         then days += n
            when "hour"        then micros += n * 3_600_000_000
            when "minute"      then micros += n * 60_000_000
            when "second"      then micros += n * 1_000_000
            when "millisecond" then micros += n * 1_000
            when "microsecond" then micros += n
            else                    fail("unknown interval unit #{unit.inspect}", pos)
            end
          end
          sign = negative ? -1 : 1
          Ast.literal("#{months * sign} #{days * sign} #{micros * sign}", Type::INTERVAL, pos)
        rescue OverflowError
          fail("interval is out of range", pos)
        end

        private def numeric_literal(tok : Tok, negative : Bool = false) : Ast
          m = tok.text.match(/\A([0-9]*(?:\.[0-9]*)?(?:[eE][+-]?[0-9]+)?)(BD|[LSYDF]?)\z/i) || fail("invalid number #{tok.text.inspect}", tok.pos)
          text = negative ? "-#{m[1]}" : m[1]
          suffix = m[2].upcase
          exponent = m[1].downcase.includes?('e')
          case suffix
          when "L", "S", "Y"
            value = text.to_i64? || fail("number #{text} is out of range", tok.pos)
            type, limit = {"L" => {Type::LONG, Int64::MAX}, "S" => {Type.new(Kind::Short), 32_767_i64}, "Y" => {Type.new(Kind::Byte), 127_i64}}[suffix]
            fail("number #{text} is out of range", tok.pos) unless -limit - 1 <= value <= limit
            Ast.literal(value, type, tok.pos)
          when "D", "F"
            double = text.to_f64? || fail("invalid number #{text}", tok.pos)
            Ast.literal(suffix == "F" ? double.to_f32.to_f64 : double, suffix == "F" ? Type.new(Kind::Float) : Type::DOUBLE, tok.pos)
          else
            return Ast.literal(text.to_f64? || fail("invalid number #{text}", tok.pos), Type::DOUBLE, tok.pos) if exponent && suffix.empty?
            if suffix.empty? && !m[1].includes?('.') && (value = text.to_i64?)
              return Ast.literal(value, Int32::MIN <= value <= Int32::MAX ? Type::INT : Type::LONG, tok.pos)
            end
            decimal_literal(text, tok.pos)
          end
        rescue OverflowError
          fail("number #{tok.text} is out of range", tok.pos)
        end

        private def decimal_literal(text : ::String, pos : Int32) : Ast
          mantissa, _, exponent = text.downcase.partition('e')
          scale = Math.max(0, (mantissa.partition('.')[2]).size - (exponent.to_i? || 0))
          fail("number #{text} is out of range", pos) if scale > 38
          value = Decimals.parse?(text, scale) || fail("invalid number #{text}", pos)
          fail("number #{text} is out of range", pos) unless Decimals.fits?(value, 38)
          digits = value.abs.to_s.size
          Ast.literal(value, Type.decimal(Math.max(digits, scale), scale), pos)
        end

        private def struct_type : Type
          expect("<")
          parts = [] of Part
          loop do
            tok = advance
            fail("expected a name but found #{describe(tok)}", tok.pos) unless tok.type.word? || tok.type.quoted?
            accept(":")
            parts << Part.new(tok.text, type_name)
            break unless accept(",")
          end
          close_type
          Type.struct_of(parts)
        end

        # The end of a nested type. Two in a row look like a shift operator.
        private def close_type : Nil
          if symbol?(">>")
            tok = peek
            @tokens[@i] = Tok.new(Token::Symbol, ">", tok.pos + 1)
          else
            expect(">")
          end
        end

        private def type_name : Type
          @depth += 1
          fail("type is nested too deeply") if @depth > MAX_DEPTH
          read_type_name
        ensure
          @depth -= 1
        end

        private def read_type_name : Type
          tok = advance
          fail("expected a type but found #{describe(tok)}", tok.pos) unless tok.type.word?
          case tok.text.downcase
          when "boolean"           then Type::BOOLEAN
          when "tinyint", "byte"   then Type.new(Kind::Byte)
          when "smallint", "short" then Type.new(Kind::Short)
          when "int", "integer"    then Type::INT
          when "bigint", "long"    then Type::LONG
          when "float", "real"     then Type.new(Kind::Float)
          when "double"            then Type::DOUBLE
          when "string"            then Type::STRING
          when "varchar", "char"   then expect("("); advance; expect(")"); Type::STRING
          when "binary"            then Type::BINARY
          when "variant"           then Type::VARIANT
          when "array"
            expect("<")
            element = type_name
            close_type
            Type.array(element)
          when "map"
            expect("<")
            key = type_name
            expect(",")
            value = type_name
            close_type
            Type.map(key, value)
          when "struct"                     then struct_type
          when "date"                       then Type::DATE
          when "timestamp", "timestamp_ltz" then Type::TIMESTAMP
          when "timestamp_ntz"              then Type.new(Kind::TimestampNtz)
          when "decimal", "numeric", "dec"
            return Type.decimal(10, 0) unless accept("(")
            precision = advance.text.to_i? || 0
            scale = accept(",") ? (advance.text.to_i? || -1) : 0
            expect(")")
            fail("invalid decimal type", tok.pos) unless 1 <= precision <= 38 && 0 <= scale <= precision
            Type.decimal(precision, scale)
          else fail("unsupported type #{tok.text.inspect}", tok.pos)
          end
        end
      end
    end
  end
end
