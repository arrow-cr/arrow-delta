require "sync"
require "arrow-dataset"
require "arrow-predicate"
require "arrow-stats"
require "./actions"
require "./stats"
require "./values"

module Arrow
  module Delta
    # :nodoc:
    # Bounds of the active files of a snapshot, extracted from the log once per column and
    # shared by all scans that filter on it.
    class FileIndex
      private alias Json = Arrow::Dataset::FastJson

      # What is known about one column of one file. `nulls` is -1 if unknown.
      private record Bounds, min : Arrow::PredicateValue = nil, max : Arrow::PredicateValue = nil, nulls : Int64 = -1_i64

      # One column of all files.
      private class Column
        getter type : Arrow::DataType
        getter bounds : Array(Bounds)

        def initialize(@type, @bounds)
        end
      end

      @columns = {} of {String, Arrow::DataType} => Column
      @rows : Array(Int64)? = nil

      def initialize(@files : Array(AddAction))
        @lock = Sync::Mutex.new
      end

      # Files that may hold rows satisfying all `predicates`, which have to be normalized for
      # `schema`. Returns `files` itself if none can be skipped.
      def select(predicates : Array(Arrow::Predicate), schema : Arrow::Schema) : Array(AddAction)
        tests = predicates.map { |pred| compile(pred, schema, false) }
        skipped = 0
        kept = Array(AddAction).new(@files.size)
        @files.each_with_index do |add, i|
          if tests.any?(&.excludes?(i))
            skipped += 1
          else
            kept << add
          end
        end
        skipped == 0 ? @files : kept
      end

      # Condition that no row of a file satisfies.
      private abstract class Test
        abstract def excludes?(file : Int32) : Bool
      end

      private class Constant < Test
        def initialize(@excludes : Bool)
        end

        def excludes?(file : Int32) : Bool
          @excludes
        end
      end

      private class Both < Test
        def initialize(@left : Test, @right : Test)
        end

        def excludes?(file : Int32) : Bool
          @left.excludes?(file) && @right.excludes?(file)
        end
      end

      private class Either < Test
        def initialize(@tests : Array(Test))
        end

        def excludes?(file : Int32) : Bool
          @tests.any?(&.excludes?(file))
        end
      end

      private class Nulls < Test
        def initialize(@column : Column, @rows : Array(Int64), @wanted : Bool)
        end

        def excludes?(file : Int32) : Bool
          nulls = @column.bounds[file].nulls
          @wanted ? nulls == 0 : nulls >= 0 && @rows[file] > 0 && nulls >= @rows[file]
        end
      end

      # Comparison with any of several values.
      private class Compare < Test
        def initialize(@column : Column, @rows : Array(Int64), @op : Arrow::PredicateOp, @values : Array(Arrow::PredicateValue), @floats : Bool)
        end

        def excludes?(file : Int32) : Bool
          bounds = @column.bounds[file]
          return true if bounds.nulls >= 0 && @rows[file] > 0 && bounds.nulls >= @rows[file]
          min, max = bounds.min, bounds.max
          if @floats
            # Decimals compare with fractional numbers by value, rounded outwards.
            scale = @column.type.decimal_scale.to_i32
            min = Sql::Decimals.to_f64(min, scale).prev_float if min.is_a?(Int128)
            max = Sql::Decimals.to_f64(max, scale).next_float if max.is_a?(Int128)
          end
          @values.all? { |value| outside?(value, min, max) }
        end

        private def outside?(value : Arrow::PredicateValue, min : Arrow::PredicateValue, max : Arrow::PredicateValue) : Bool
          case @op
          in .eq?  then above?(min, value) || below?(max, value)
          in .neq? then Arrow::Predicate.compare_values(min, value) == 0 && Arrow::Predicate.compare_values(max, value) == 0
          in .lt?  then (order = Arrow::Predicate.compare_values(min, value)) ? order >= 0 : false
          in .lte? then above?(min, value)
          in .gt?  then (order = Arrow::Predicate.compare_values(max, value)) ? order <= 0 : false
          in .gte? then below?(max, value)
          end
        end

        private def above?(bound : Arrow::PredicateValue, value : Arrow::PredicateValue) : Bool
          (order = Arrow::Predicate.compare_values(bound, value)) ? order > 0 : false
        end

        private def below?(bound : Arrow::PredicateValue, value : Arrow::PredicateValue) : Bool
          (order = Arrow::Predicate.compare_values(bound, value)) ? order < 0 : false
        end
      end

      private NEVER = Constant.new(false)

      private def compile(pred : Arrow::Predicate, schema : Arrow::Schema, negated : Bool) : Test
        case pred.kind
        in .always_false? then Constant.new(!negated)
        in .not?
          (inner = pred.left) ? compile(inner, schema, !negated) : NEVER
        in .and?, .or?
          return NEVER unless (left = pred.left) && (right = pred.right)
          tests = [compile(left, schema, negated), compile(right, schema, negated)] of Test
          pred.kind.and? != negated ? Either.new(tests) : Both.new(tests[0], tests[1])
        in .is_null?, .is_not_null?
          return NEVER unless column = column?(pred.column, schema)
          Nulls.new(column, rows, pred.kind.is_null? != negated)
        in .compare?
          return NEVER if pred.value.nil?
          comparison(pred.column, schema, negated ? pred.op.negate : pred.op, [pred.value], pred.op.neq? != negated)
        in .in_list?
          values = [] of Arrow::PredicateValue
          pred.values.try &.each { |value| values << value unless value.nil? }
          if pred.negated? == negated
            comparison(pred.column, schema, Arrow::PredicateOp::Eq, values, false)
          elsif values.empty?
            NEVER
          else
            Either.new(values.map { |value| comparison(pred.column, schema, Arrow::PredicateOp::Neq, [value] of Arrow::PredicateValue, true).as(Test) })
          end
        end
      end

      # `nan` tells whether NaN satisfies the comparison. Statistics do not mention NaN, so
      # such comparisons cannot exclude files of floating-point columns.
      private def comparison(name : String, schema : Arrow::Schema, op : Arrow::PredicateOp, values : Array(Arrow::PredicateValue), nan : Bool) : Test
        return Constant.new(true) if values.empty?
        return NEVER unless column = column?(name, schema)
        kind = column.type.kind
        return NEVER if nan && (kind.float32? || kind.float64?)
        floats = false
        if column.type.decimal?
          floats = values.any?(Float32 | Float64)
          scale = column.type.decimal_scale.to_i32
          values = values.map do |value|
            case value
            when Int128 then floats ? Sql::Decimals.to_f64(value, scale).as(Arrow::PredicateValue) : value.as(Arrow::PredicateValue)
            when Int    then floats ? value.to_f64.as(Arrow::PredicateValue) : (value.to_i128 * Sql::Decimals.pow10(scale)).as(Arrow::PredicateValue)
            when Float  then value.to_f64.as(Arrow::PredicateValue)
            else             return NEVER
            end
          end
        end
        Compare.new(column, rows, op, values, floats)
      rescue OverflowError
        NEVER
      end

      private def rows : Array(Int64)
        @lock.synchronize do
          @rows ||= @files.map do |add|
            raw = add.stats
            raw ? (field_i64(raw.to_unsafe, 0, raw.bytesize, "numRecords") || 0_i64) : 0_i64
          end
        end
      end

      private def column?(name : String, schema : Arrow::Schema) : Column?
        type = schema.index_of?(name).try { |idx| schema[idx].data_type } || return
        @lock.synchronize { @columns[{name, type}] ||= build(name, type) }
      end

      private def build(name : String, type : Arrow::DataType) : Column
        bounds = @files.map do |add|
          values = add.partition_values
          if !values.empty? && values.has_key?(name)
            raw = values[name]
            value = Arrow::Predicate.parse_partition_value(raw, type)
            # An unreadable value says nothing. A partition holds one value or only nulls.
            next Bounds.new(value, value, raw.nil? ? Int64::MAX : 0_i64)
          end
          (stats = add.stats) ? extract(stats, name, type) : Bounds.new
        end
        Column.new(type, bounds)
      end

      private def extract(raw : String, name : String, type : Arrow::DataType) : Bounds
        ptr, size = raw.to_unsafe, raw.bytesize
        min = Json.find_object_section(ptr, size, "minValues").try { |s| bound(ptr, s, name, type, false) }
        max = Json.find_object_section(ptr, size, "maxValues").try { |s| bound(ptr, s, name, type, true) }
        nulls = Json.find_object_section(ptr, size, "nullCount").try { |s| field_i64(ptr, s[0], s[1], name) }
        Bounds.new(min, max, nulls || -1_i64)
      end

      private def field_i64(ptr : Pointer(UInt8), from : Int32, to : Int32, name : String) : Int64?
        token = DeltaFileStats.find_value(ptr, {from, to}, name) || return
        value = Json.read_i64(ptr, token[0], token[1])
        value[0] if value && value[1] == token[1] && value[0] >= 0
      end

      private def bound(ptr : Pointer(UInt8), section : {Int32, Int32}, name : String, type : Arrow::DataType, upper : Bool) : Arrow::PredicateValue
        token = DeltaFileStats.find_value(ptr, section, name) || return
        first, last = token
        return if first >= last
        DeltaFileStats.parse_bound(ptr, first, last, type, upper)
      end
    end
  end
end
