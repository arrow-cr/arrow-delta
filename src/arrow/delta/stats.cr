require "json"
require "arrow-predicate"
require "arrow-stats"
require "./actions"

module Arrow
  module Delta
    # Reuse canonical `Arrow::Predicate` directly so a single predicate tree
    # prunes both Delta files (via partition values & JSON stats) and Parquet
    # row groups (via min/max statistics & Split-Block Bloom Filters).
    alias FilePredicate = Arrow::Predicate

    # Canonical comparison operator enum (`Arrow::PredicateOp`) used by `FilePredicate`.
    alias PredicateOp = Arrow::PredicateOp

    # Canonical scalar literal union (`Arrow::PredicateValue`) used in `FilePredicate`
    # comparisons and `DeltaFileStats` bounds.
    alias PredicateValue = Arrow::PredicateValue

    # Parsed per-file statistics from a Delta `add.stats` JSON payload
    # (`numRecords`, `minValues`, `maxValues`, and `nullCount`).
    #
    # ```
    # stats = Arrow::Delta::DeltaFileStats.from_batches(schema, [batch])
    # json = stats.to_json
    # parsed = Arrow::Delta::DeltaFileStats.parse(json)
    # parsed.try(&.num_records) # => total rows in batch
    # ```
    struct DeltaFileStats
      # Total number of rows in the data file, if recorded in `numRecords`.
      getter num_records : Int64?

      # Per-column minimum values keyed by column name (`minValues`). That of a struct is
      # an object with those of its fields.
      getter min_values : Hash(String, JSON::Any)

      # Per-column maximum values keyed by column name (`maxValues`), like `#min_values`.
      getter max_values : Hash(String, JSON::Any)

      # Per-column null value counts keyed by column name (`nullCount`).
      getter null_count : Hash(String, Int64)

      # Null counts of the fields of structs, as objects keyed by column name (`nullCount`).
      getter nested_null_count : Hash(String, JSON::Any)

      # `false` if the bounds enclose the values but may not be reached, as in files with
      # deleted rows (`tightBounds`).
      getter? tight_bounds : Bool

      # Columns whose bounds are decimal numbers, kept as text to stay exact. Paths into
      # structs are joined with `ColumnLayout::SEPARATOR`.
      @decimals : Set(String)? = nil

      # Creates a new `DeltaFileStats` container from explicit column bounds,
      # record count, and null counts.
      def initialize(
        @min_values : Hash(String, JSON::Any) = {} of String => JSON::Any,
        @max_values : Hash(String, JSON::Any) = {} of String => JSON::Any,
        @num_records : Int64? = nil,
        @null_count : Hash(String, Int64) = {} of String => Int64,
        @tight_bounds : Bool = true,
        @decimals : Set(String)? = nil,
        @nested_null_count : Hash(String, JSON::Any) = {} of String => JSON::Any,
      )
      end

      # Parses a Delta `add.stats` JSON string into a `DeltaFileStats` instance.
      # Returns `nil` if the payload is malformed JSON or contains no recognized
      # statistics fields.
      #
      # ```
      # raw = %({"numRecords":10,"minValues":{"id":1},"maxValues":{"id":10},"nullCount":{"id":0}})
      # stats = Arrow::Delta::DeltaFileStats.parse(raw)
      # stats.try(&.num_records) # => 10_i64
      # ```
      def self.parse(raw : String) : DeltaFileStats?
        parser = JSON::PullParser.new(raw)
        return nil unless parser.kind.begin_object?

        mins : Hash(String, JSON::Any)? = nil
        maxs : Hash(String, JSON::Any)? = nil
        num_rec : Int64? = nil
        nc : Hash(String, Int64)? = nil
        nested : Hash(String, JSON::Any)? = nil
        tight = true

        parser.read_object do |key|
          case key
          when "numRecords"
            num_rec = parser.kind.int? ? parser.read_int : (parser.skip; nil)
          when "tightBounds"
            parser.kind.bool? ? (tight = parser.read_bool) : parser.skip
          when "minValues"
            if parser.kind.begin_object?
              mins = read_scalar_map(parser)
            else
              parser.skip
            end
          when "maxValues"
            if parser.kind.begin_object?
              maxs = read_scalar_map(parser)
            else
              parser.skip
            end
          when "nullCount"
            if parser.kind.begin_object?
              map = Hash(String, Int64).new
              parser.read_object do |col|
                if parser.kind.int?
                  map[col] = parser.read_int
                elsif parser.kind.begin_object?
                  (nested ||= {} of String => JSON::Any)[col] = JSON::Any.new(parser)
                else
                  parser.skip
                end
              end
              nc = map
            else
              parser.skip
            end
          else
            parser.skip
          end
        end

        m_min = mins || {} of String => JSON::Any
        m_max = maxs || {} of String => JSON::Any
        return nil if m_min.empty? && m_max.empty? && num_rec.nil?
        new(m_min, m_max, num_rec, nc || {} of String => Int64, tight, nested_null_count: nested || {} of String => JSON::Any)
      rescue JSON::ParseException
        nil
      end

      # :nodoc:
      # Overrides top-level members of a statistics document, keeping all others.
      def self.set_fields(raw : String?, fields : Hash(String, JSON::Any)) : String
        # Members are copied verbatim, since numbers may exceed the precision of a float.
        kept = {} of String => String
        begin
          parser = JSON::PullParser.new(raw || "{}")
          parser.read_object { |key| kept[key] = parser.read_raw }
        rescue JSON::ParseException
          kept.clear
        end
        fields.each { |key, value| kept[key] = value.to_json }
        JSON.build { |json| json.object { kept.each { |key, value| json.field(key) { json.raw(value) } } } }
      end

      # Bound of a column in the representation of predicates on type `dt`, or `nil` if unknown.
      def bound(name : String, dt : Arrow::DataType, *, upper : Bool) : PredicateValue
        json_to_predicate_value(DeltaFileStats.dig(upper ? @max_values : @min_values, name), dt, upper: upper)
      end

      # :nodoc:
      # Null count of a column, or of a field at a path joined with `ColumnLayout::SEPARATOR`.
      def nulls(name : String) : Int64?
        @null_count[name]? || (DeltaFileStats.dig(@nested_null_count, name).try(&.as_i64?) if name.includes?(ColumnLayout::SEPARATOR))
      end

      # :nodoc:
      # Entry of a column, or of a field at a path joined with `ColumnLayout::SEPARATOR`.
      def self.dig(values : Hash(String, JSON::Any), name : String) : JSON::Any?
        return values[name]? unless name.includes?(ColumnLayout::SEPARATOR)
        found : JSON::Any? = nil
        name.split(ColumnLayout::SEPARATOR).each_with_index do |part, i|
          found = i == 0 ? values[part]? : found.try(&.as_h?).try(&.[part]?)
        end
        found
      end

      private def self.read_scalar_map(parser : JSON::PullParser) : Hash(String, JSON::Any)
        map = Hash(String, JSON::Any).new
        parser.read_object do |col|
          if val = read_json_scalar(parser)
            map[col] = val
          end
        end
        map
      end

      @[AlwaysInline]
      private def self.read_json_scalar(parser : JSON::PullParser) : JSON::Any?
        case parser.kind
        when .int?
          JSON::Any.new(parser.read_int)
        when .float?
          JSON::Any.new(parser.read_float)
        when .string?
          JSON::Any.new(parser.read_string)
        when .bool?
          JSON::Any.new(parser.read_bool)
        when .null?
          parser.read_null
          JSON::Any.new(nil)
        when .begin_object?
          JSON::Any.new(parser)
        else
          parser.skip
          nil
        end
      end

      # Serializes these file statistics into a Delta `add.stats` JSON string.
      #
      # ```
      # json = stats.to_json
      # ```
      def to_json : String
        JSON.build do |json|
          json.object do
            if nr = @num_records
              json.field "numRecords", nr
            end
            json.field "minValues" do
              json.object do
                @min_values.each { |k, v| bound_field(json, k, v) }
              end
            end
            json.field "maxValues" do
              json.object do
                @max_values.each { |k, v| bound_field(json, k, v) }
              end
            end
            unless @null_count.empty? && @nested_null_count.empty?
              json.field "nullCount" do
                json.object do
                  @null_count.each { |k, v| json.field k, v }
                  @nested_null_count.each { |k, v| json.field k, v }
                end
              end
            end
          end
        end
      end

      private def bound_field(json : JSON::Builder, name : String, value : JSON::Any, path : String = name) : Nil
        if fields = value.as_h?
          json.field(name) do
            json.object { fields.each { |key, inner| bound_field(json, key, inner, "#{path}#{ColumnLayout::SEPARATOR}#{key}") } }
          end
          return
        end
        text = @decimals.try(&.includes?(path)) ? value.as_s? : nil
        text ? json.field(name) { json.raw(text) } : json.field(name, value)
      end

      # Converts this Delta JSON stats payload into `Arrow::Stats::ColumnStats`
      # entries keyed by column name (optionally restricted to `only_columns`).
      def to_column_stats(
        schema : Arrow::Schema,
        only_columns : Set(String)? = nil,
      ) : Hash(String, Arrow::Stats::ColumnStats)
        cap = only_columns ? only_columns.size : schema.size
        cols = Hash(String, Arrow::Stats::ColumnStats).new(initial_capacity: cap)
        nr = @num_records

        if target = only_columns
          target.each do |col_name|
            idx = schema.index_of?(col_name)
            next unless idx
            if cs = build_column_stats(col_name, schema[idx].data_type, nr)
              cols[col_name] = cs
            end
          end
        else
          schema.fields.each do |field|
            if cs = build_column_stats(field.name, field.data_type, nr)
              cols[field.name] = cs
            end
          end
        end

        cols
      end

      private def build_column_stats(
        col_name : String,
        dt : Arrow::DataType,
        num_records : Int64?,
      ) : Arrow::Stats::ColumnStats?
        nulls = nulls(col_name)
        has_nc = !nulls.nil?
        lo = json_to_predicate_value(DeltaFileStats.dig(@min_values, col_name), dt)
        hi = json_to_predicate_value(DeltaFileStats.dig(@max_values, col_name), dt, upper: true)
        return nil if !has_nc && (lo.nil? || hi.nil?)

        # Preserve soundness when Delta JSON omits nullCount: if bounds exist, at
        # least one row is non-null (so null_count == 0 when num_records == 1;
        # otherwise null_count = 1 prevents unsound IS NULL or all-null pruning).
        nc = if nulls
               nulls
             elsif num_records == 1_i64
               0_i64
             else
               1_i64
             end
        # Delta statistics leave NaN out of the bounds and do not count it.
        Arrow::Stats::ColumnStats.reported(dt, min: lo, max: hi, null_count: nc)
      end

      # :nodoc:
      # Parses an ISO-8601 timestamp statistic. Writers truncate statistics to
      # milli- or microseconds, so an upper bound covers the whole truncated unit.
      def self.timestamp_bound(raw : String, dt : Arrow::DataType, upper : Bool) : Int64?
        value = Arrow::Predicate.parse_partition_value(raw, dt).as?(Int64)
        return value unless value && upper
        per_second = Delta.units_per_second(dt)
        dot = raw.index('.')
        digits = dot ? raw[(dot + 1)..].each_char.take_while(&.ascii_number?).size : 0
        resolution = digits <= 3 ? 1_000_i64 : 1_000_000_i64
        per_second > resolution ? value + per_second // resolution - 1 : value
      rescue OverflowError
        nil
      end

      private def json_to_predicate_value(any : JSON::Any?, dt : Arrow::DataType, upper : Bool = false) : PredicateValue
        return nil if any.nil? || any.raw.nil?
        case dt.kind
        when .int8?, .int16?, .int32?, .int64?, .duration?
          any.as_i64?
        when .timestamp?
          any.as_i64? || any.as_s?.try { |sv| DeltaFileStats.timestamp_bound(sv, dt, upper) }
        when .date32?
          if iv = any.as_i64?
            iv >= Int32::MIN && iv <= Int32::MAX ? iv.to_i32 : iv
          elsif sv = any.as_s?
            Arrow::Predicate.parse_partition_value(sv, dt)
          end
        when .uint8?, .uint16?, .uint32?, .uint64?
          if iv = any.as_i64?
            iv >= 0_i64 ? iv.to_u64 : nil
          end
        when .float32?, .float64?
          if fv = any.as_f?
            fv.nan? ? nil : fv
          elsif iv = any.as_i64?
            iv.to_f64
          end
        when .boolean?
          any.as_bool?
        when .utf8_view?
          any.as_s?
        when .decimal32?, .decimal64?, .decimal128?
          if sv = any.as_s? || any.as_i64?.try(&.to_s)
            Arrow::Predicate.parse_partition_value(sv, dt)
          elsif fv = any.as_f?
            DeltaFileStats.decimal_bound(fv, dt, upper)
          end
        else
          nil
        end
      end

      # :nodoc:
      # Where the value of a column, or of a field at a path joined with
      # `ColumnLayout::SEPARATOR`, is in the object at `section` of a JSON document.
      def self.find_value(ptr : Pointer(UInt8), section : {Int32, Int32}, name : String) : {Int32, Int32}?
        return Arrow::Dataset::FastJson.find_field_value(ptr, section[0], section[1], name) unless name.includes?(ColumnLayout::SEPARATOR)
        name.split(ColumnLayout::SEPARATOR) do |part|
          section = Arrow::Dataset::FastJson.find_field_value(ptr, section[0], section[1], part) || return
        end
        section
      end

      # :nodoc:
      # Reads the bound written at `first...last` of a JSON document without building its tree.
      def self.parse_bound(ptr : Pointer(UInt8), first : Int32, last : Int32, dt : Arrow::DataType, upper : Bool) : PredicateValue
        json = Arrow::Dataset::FastJson
        if ptr[first] == '"'.ord.to_u8
          text = json.read_string(ptr, first, last)
          return unless text && text[1] == last
          case dt.kind
          when .utf8_view? then text[0]
          when .timestamp? then timestamp_bound(text[0], dt, upper)
          when .date32?, .decimal32?, .decimal64?, .decimal128?
            Arrow::Predicate.parse_partition_value(text[0], dt)
          end
        else
          case dt.kind
          when .boolean?
            value = json.read_bool(ptr, first, last)
            value[0] if value && value[1] == last
          when .float32?, .float64?
            value = json.read_f64(ptr, first, last)
            value[0] if value && value[1] == last
          when .decimal32?, .decimal64?, .decimal128?
            text = String.new(ptr + first, last - first)
            if dt.decimal_precision > 15 && text.count(&.ascii_number?) <= 17
              # Some writers convert decimals to floats first, which have up to 17 digits.
              text.to_f64?.try { |number| decimal_bound(number, dt, upper) }
            else
              Arrow::Predicate.parse_partition_value(text, dt)
            end
          when .int8?, .int16?, .int32?, .int64?, .uint8?, .uint16?, .uint32?, .uint64?, .duration?, .timestamp?, .date32?
            value = json.read_i64(ptr, first, last)
            value[0] if value && value[1] == last
          end
        end
      rescue OverflowError
        nil
      end

      # The decimal that `value` was made from, if it has so few digits that floats keep it.
      private def self.exact_decimal?(value : Float64, dt : Arrow::DataType) : Int128?
        scale = dt.decimal_scale.to_i32
        exact = Sql::Decimals.parse?(value.to_s, scale) || return
        exact if exact.abs < 1_000_000_000_000_000_i128 && Sql::Decimals.to_f64(exact, scale) == value
      end

      # :nodoc:
      # Bound of a decimal column whose JSON number was read as a float. The number is within
      # half a unit in the last place, so the neighbouring float is certainly beyond it.
      def self.decimal_bound(value : Float64, dt : Arrow::DataType, upper : Bool) : Int128?
        return unless value.finite?
        scale = dt.decimal_scale.to_i32
        exact_decimal?(value, dt).try { |exact| return exact }
        outer = upper ? value.next_float : value.prev_float
        rounded = Sql::Decimals.parse?(outer.to_s, scale) || return
        upper ? rounded + 1 : rounded - 1
      rescue OverflowError
        nil
      end

      # Computes standard Delta JSON statistics (`numRecords`, `minValues`,
      # `maxValues`, `nullCount`) directly from `batches`, which have the columns of
      # `schema`, by delegating to `Arrow::Stats::Collector`. Structs have statistics for
      # each of their fields; arrays, maps and variants only have a null count.
      #
      # ```
      # stats = Arrow::Delta::DeltaFileStats.from_batches(schema, [batch])
      # stats.to_json
      # ```
      def self.from_batches(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : DeltaFileStats
        builder = Builder.new
        rows = batches.sum(0_i64, &.row_count.to_i64)
        schema.fields.each do |field|
          parts = batches.compact_map do |batch|
            batch.schema.index_of?(field.name).try { |i| {batch.columns[i], batch.selection, batch.row_count.to_i64} } unless batch.row_count == 0
          end
          builder.collect(field, [field.name], parts, 0)
        end
        builder.finish(rows)
      end

      # Converts pre-collected `Arrow::Stats::TableStats` into standard Delta JSON
      # statistics (`numRecords`, `minValues`, `maxValues`, `nullCount`).
      def self.from_table_stats(schema : Arrow::Schema, table_stats : Arrow::Stats::TableStats) : DeltaFileStats
        builder = Builder.new
        schema.fields.each { |field| builder.add([field.name], field.data_type, table_stats[field.name]) }
        builder.finish(table_stats.row_count)
      end

      # Puts together the nested objects of a statistics document.
      private class Builder
        @mins = {} of String => JSON::Any
        @maxs = {} of String => JSON::Any
        @nulls = {} of String => Int64
        @nested_nulls = {} of String => JSON::Any
        @decimals : Set(String)? = nil

        def finish(rows : Int64) : DeltaFileStats
          DeltaFileStats.new(@mins, @maxs, rows, @nulls, decimals: @decimals, nested_null_count: @nested_nulls)
        end

        # `parts` are columns with the rows that count, and the number of rows of the batch
        # that each belongs to, which has more if a struct around it is null.
        def collect(field : Arrow::Field, path : Array(String), parts : Array({Arrow::ColumnArray, Arrow::SelectionVector?, Int64}), depth : Int32) : Nil
          if field.data_type.struct? && !DeltaSchemaCodec.variant?(field)
            NestedColumns.children(field.data_type).each do |child|
              owned = [] of Arrow::SelectionVector
              begin
                inner = parts.map do |col, selection, rows|
                  if col.null_count > 0
                    owned << (selection = valid_rows(col, selection))
                  end
                  # `field` may leave out some of the fields that the column has.
                  i = NestedColumns.children(col.data_type).index!(&.name.== child.name)
                  {col.as(Arrow::StructArray).child(i), selection, rows}
                end
                collect(child, path + [child.name], inner, depth + 1)
              ensure
                owned.each(&.release)
              end
            end
            return
          end
          merged = Arrow::Stats::ColumnStats.new
          total = 0_i64
          parts.each do |col, selection, rows|
            stats = Arrow::Stats::Collector.collect_column(col, selection)
            hidden = rows - (selection.try(&.length) || col.length)
            if hidden > 0
              stats = Arrow::Stats::ColumnStats.new(stats.null_count + hidden, stats.min, stats.max, nil, stats.nan_count)
            end
            merged = merged.merge(stats, total, rows)
            total += rows
          end
          add(path, field.data_type, merged)
        end

        private def valid_rows(col : Arrow::ColumnArray, selection : Arrow::SelectionVector?) : Arrow::SelectionVector
          rows = [] of UInt32
          (selection.try(&.length) || col.length).times do |i|
            row = selection ? selection[i] : i.to_u32
            rows << row unless col.null?(row.to_i32)
          end
          Arrow::SelectionVector.from_indices(rows)
        end

        def add(path : Array(String), type : Arrow::DataType, stats : Arrow::Stats::ColumnStats) : Nil
          if !stats.null_count_known?
            # Zero would claim that there are none.
          elsif path.size == 1
            @nulls[path[0]] = stats.null_count
          else
            put(@nested_nulls, path, JSON::Any.new(stats.null_count))
          end
          return if stats.min.nil? || stats.max.nil?
          min, max = bounds(type, stats)
          put(@mins, path, min) if min
          put(@maxs, path, max) if max
          (@decimals ||= Set(String).new) << path.join(ColumnLayout::SEPARATOR) if type.decimal?
        end

        private def put(into : Hash(String, JSON::Any), path : Array(String), value : JSON::Any) : Nil
          path.each_with_index do |name, i|
            return into[name] = value if i == path.size - 1
            into = (into[name] ||= JSON::Any.new({} of String => JSON::Any)).as_h
          end
        end

        private def bounds(type : Arrow::DataType, stats : Arrow::Stats::ColumnStats) : {JSON::Any?, JSON::Any?}
          low, high = stats.min, stats.max
          case type.kind
          when .date32?
            both(low.as?(Int32).try { |v| DeltaFileStats.iso_date(v) }, high.as?(Int32).try { |v| DeltaFileStats.iso_date(v) })
          when .timestamp?
            both(low.as?(Int64).try { |v| DeltaFileStats.iso_timestamp(v, type, false) }, high.as?(Int64).try { |v| DeltaFileStats.iso_timestamp(v, type, true) })
          when .int8?, .int16?, .int32?, .int64?, .duration?, .uint8?, .uint16?, .uint32?, .uint64?
            both(int(low), int(high))
          when .float32?, .float64?
            # Delta readers rank NaN above all numbers, so a file holding it has no upper bound.
            {float(low), stats.nan_count_known? && stats.nan_count == 0 ? float(high) : nil}
          when .decimal32?, .decimal64?, .decimal128?
            scale = type.decimal_scale.to_i32
            both(low.as?(Int128).try { |v| Sql::Decimals.format(v, scale) }, high.as?(Int128).try { |v| Sql::Decimals.format(v, scale) })
          when .boolean?   then both(low.as?(Bool), high.as?(Bool))
          when .utf8_view? then {low.as?(String).try { |v| JSON::Any.new(truncate_min(v)) }, high.as?(String).try { |v| truncate_max(v) }.try { |v| JSON::Any.new(v) }}
          else                  {nil, nil}
          end
        end

        private def both(low, high) : {JSON::Any?, JSON::Any?}
          low.nil? || high.nil? ? {nil, nil} : {JSON::Any.new(low), JSON::Any.new(high)}
        end

        private def int(value : PredicateValue) : Int64?
          value.to_i64 if value.is_a?(Int) && Int64::MIN <= value <= Int64::MAX
        end

        private def float(value : PredicateValue) : JSON::Any?
          JSON::Any.new(value.to_f64) if value.is_a?(Float) && value.finite?
        end

        # Longest string bound written; longer ones would bloat the log.
        private MAX_BOUND_CHARS = 128

        private def truncate_min(text : String) : String
          text.bytesize > MAX_BOUND_CHARS ? text[0, MAX_BOUND_CHARS] : text
        end

        # Shortest bound with the prefix of `text` that is not below it.
        private def truncate_max(text : String) : String?
          return text if text.bytesize <= MAX_BOUND_CHARS || text.size <= MAX_BOUND_CHARS
          bound = "#{text[0, MAX_BOUND_CHARS]}\u{10FFFF}"
          bound if (bound.to_slice <=> text.to_slice) >= 0
        end
      end

      # :nodoc:
      def self.iso_date(days : Int) : String?
        (Time.unix(0) + days.days).to_s("%Y-%m-%d")
      rescue ArgumentError | OverflowError
        nil
      end

      # Formats a timestamp bound with microsecond precision, rounding outwards.
      # :nodoc:
      def self.iso_timestamp(value : Int64, dt : Arrow::DataType, upper : Bool) : String?
        per_second = Delta.units_per_second(dt)
        micros = if per_second > 1_000_000_i64
                   per_micro = per_second // 1_000_000_i64
                   upper ? -(-value // per_micro) : value // per_micro
                 else
                   value * (1_000_000_i64 // per_second)
                 end
        time = Time.unix(micros // 1_000_000_i64)
        "#{time.to_s("%Y-%m-%dT%H:%M:%S")}.#{(micros % 1_000_000_i64).to_s.rjust(6, '0')}#{dt.timezone ? "Z" : ""}"
      rescue ArgumentError | OverflowError
        nil
      end
    end

    # Evaluates `Arrow::Predicate` (`FilePredicate`) trees against Delta Lake
    # `AddAction` partition values and JSON `stats` (`minValues`/`maxValues`/`nullCount`)
    # to prune entire Parquet files before opening any file footers.
    #
    # ```
    # preds = [Arrow::Predicate.gte("id", 100_i64)]
    # stats = add_action.stats.try { |s| Arrow::Delta::DeltaFileStats.parse(s) }
    # skipped = Arrow::Delta::DeltaFilePruner.can_prune?(add_action, schema, preds, stats)
    # ```
    module DeltaFilePruner
      extend self

      # Returns `true` if `add` is guaranteed to contain no rows matching all
      # `predicates` given `schema`, `add.partition_values`, and optional parsed
      # `stats`. Pass `pred_columns` and `normalized: true` when reusing
      # pre-normalized predicates across many files.
      #
      # ```
      # preds = [Arrow::Predicate.gt("id", 500_i64)]
      # stats = add.stats.try { |raw| Arrow::Delta::DeltaFileStats.parse(raw) }
      # Arrow::Delta::DeltaFilePruner.can_prune?(add, schema, preds, stats)
      # ```
      def can_prune?(
        add : AddAction,
        schema : Arrow::Schema,
        predicates : Array(FilePredicate),
        stats : DeltaFileStats?,
        pred_columns : Set(String)? = nil,
        normalized : Bool = false,
      ) : Bool
        return false if predicates.empty?

        predicates, schema = normalize(predicates, schema) unless normalized
        norm_preds = predicates
        pvals : PartitionValues? = add.partition_values.empty? ? nil : add.partition_values

        cols = if st = stats
                 st.to_column_stats(schema, pred_columns || Arrow::Predicate.collect_columns(norm_preds))
               else
                 {} of String => Arrow::Stats::ColumnStats
               end
        row_count = stats.try(&.num_records) || 0_i64

        Arrow::Stats::Pruner.can_prune_all?(
          norm_preds,
          row_count,
          cols,
          partition_values: pvals,
          schema: schema,
        )
      end

      # Predicates with their literals converted to the types of the columns, and the schema
      # for them, which also has the fields of structs if any of these are named.
      private def normalize(predicates : Array(FilePredicate), schema : Arrow::Schema) : {Array(FilePredicate), Arrow::Schema}
        return {Arrow::Predicate.normalize_for_schema(predicates, schema), schema} unless predicates.any? { |pred| names_field?(pred, schema) }
        layout = ColumnLayout.new(schema, nil)
        {layout.for_stats(Arrow::Predicate.normalize_for_schema(predicates, layout.filters)), layout.stats}
      end

      private def names_field?(pred : FilePredicate, schema : Arrow::Schema) : Bool
        return true if pred.column.includes?('.') && schema.index_of?(pred.column).nil?
        (pred.left.try { |inner| names_field?(inner, schema) } || pred.right.try { |inner| names_field?(inner, schema) }) == true
      end

      # Zero-allocation byte-scanner fast path for evaluating `predicates` against
      # raw Delta `add.stats` JSON strings without allocating `JSON::Lexer`, `Hash`,
      # `String` keys, or `JSON::Any`. Falls back to parsed stats + `Arrow::Stats::Pruner`
      # on `IS NULL` / `IS NOT NULL` / `NOT`.
      def can_prune_raw_stats?(
        add : AddAction,
        raw_stats : String,
        schema : Arrow::Schema,
        predicates : Array(FilePredicate),
        normalized : Bool = false,
      ) : Bool
        return false if predicates.empty?
        predicates, schema = normalize(predicates, schema) unless normalized
        bytes = raw_stats.to_slice
        ptr = bytes.to_unsafe
        n = bytes.size
        min_range = Arrow::Dataset::FastJson.find_object_section(ptr, n, "minValues")
        max_range = Arrow::Dataset::FastJson.find_object_section(ptr, n, "maxValues")

        predicates.any? do |pred|
          raw_predicate_prunes?(add, raw_stats, bytes, min_range, max_range, schema, pred)
        end
      end

      private def raw_predicate_prunes?(
        add : AddAction,
        raw_stats : String,
        bytes : Bytes,
        min_range : {Int32, Int32}?,
        max_range : {Int32, Int32}?,
        schema : Arrow::Schema,
        pred : FilePredicate,
      ) : Bool
        case pred.kind
        when .always_false?
          true
        when .and?
          l = pred.left
          r = pred.right
          (l ? raw_predicate_prunes?(add, raw_stats, bytes, min_range, max_range, schema, l) : false) ||
            (r ? raw_predicate_prunes?(add, raw_stats, bytes, min_range, max_range, schema, r) : false)
        when .or?
          l = pred.left
          r = pred.right
          return false unless l && r
          raw_predicate_prunes?(add, raw_stats, bytes, min_range, max_range, schema, l) &&
            raw_predicate_prunes?(add, raw_stats, bytes, min_range, max_range, schema, r)
        when .compare?
          val = pred.value
          return false if val.nil?
          raw_compare_prunes?(add, bytes, min_range, max_range, schema, pred.column, val, pred.op)
        when .in_list?
          vals = pred.values
          if pred.negated?
            return false if vals.nil? || vals.empty?
            vals.any? { |v| !v.nil? && raw_compare_prunes?(add, bytes, min_range, max_range, schema, pred.column, v, PredicateOp::Neq) }
          else
            return true if vals.nil? || vals.empty?
            vals.all? { |v| v.nil? || raw_compare_prunes?(add, bytes, min_range, max_range, schema, pred.column, v, PredicateOp::Eq) }
          end
        when .is_null?, .is_not_null?, .not?
          can_prune?(add, schema, [pred], DeltaFileStats.parse(raw_stats), normalized: true)
        else
          false
        end
      end

      private def raw_compare_prunes?(
        add : AddAction,
        bytes : Bytes,
        min_range : {Int32, Int32}?,
        max_range : {Int32, Int32}?,
        schema : Arrow::Schema,
        col_name : String,
        val : PredicateValue,
        op : PredicateOp,
      ) : Bool
        col_idx = schema.index_of?(col_name)
        dt = col_idx ? schema[col_idx].data_type : nil

        if add.partition_values.has_key?(col_name)
          pval = add.partition_values[col_name]
          return true if pval.nil?
          pv_val : PredicateValue = dt ? Arrow::Predicate.parse_partition_value(pval, dt) : pval
          target = dt ? stored_comparison?(val, dt, op) : {val, op}
          # Decimals are held unscaled and only compare with literals of that form.
          comparable = target && (target[0].is_a?(Int128) || !dt.try(&.decimal?))
          if target && !pv_val.nil? && comparable && Arrow::Stats::Pruner.can_prune_bounds?(target[1], target[0], pv_val, pv_val, null_count: 0_i64, row_count: 1_i64)
            return true
          end
        end

        return false unless dt && min_range && max_range
        stored = stored_comparison?(val, dt, op) || return false
        val, op = stored
        # NaN rows satisfy `!=` but are not part of the bounds.
        return false if op.neq? && dt.kind.in?(Arrow::TypeKind::Float32, Arrow::TypeKind::Float64)
        ptr = bytes.to_unsafe
        min_tok = DeltaFileStats.find_value(ptr, min_range, col_name)
        return false unless min_tok
        max_tok = DeltaFileStats.find_value(ptr, max_range, col_name)
        return false unless max_tok

        pruned_by_raw_json_tokens?(bytes, min_tok, max_tok, dt, op, val)
      end

      # A comparison of the values that a column of type `dt` holds which is as good as
      # `op` with `val`. `nil` if there is none, as for `=` with half a microsecond.
      private def stored_comparison?(val : PredicateValue, dt : Arrow::DataType, op : PredicateOp) : {PredicateValue, PredicateOp}?
        value = val.as(PredicateValue)
        if literal = Arrow::Predicate::Literal.convert?(val, dt)
          value = literal.value.as(PredicateValue)
          op = literal.range_op?(op) || return unless literal.exact?
        elsif val.is_a?(String) && Arrow::Predicate::Literal.converts?(dt)
          return
        end
        {value, op}
      end

      private def pruned_by_raw_json_tokens?(
        bytes : Bytes,
        min_tok : {Int32, Int32},
        max_tok : {Int32, Int32},
        dt : Arrow::DataType,
        op : PredicateOp,
        val : PredicateValue,
      ) : Bool
        ms, me = min_tok
        xs, xe = max_tok
        return false if ms >= me || xs >= xe
        # Null literal
        return false if bytes[ms] == 'n'.ord.to_u8 || bytes[xs] == 'n'.ord.to_u8

        ptr = bytes.to_unsafe
        fj = Arrow::Dataset::FastJson

        case dt.kind
        when .timestamp?
          lo_ts = parse_timestamp_token(ptr, ms, me, dt, false)
          hi_ts = parse_timestamp_token(ptr, xs, xe, dt, true)
          return false unless lo_ts && hi_ts
          Arrow::Stats::Pruner.can_prune_bounds?(op, val, lo_ts, hi_ts)
        when .int8?, .int16?, .int32?, .int64?, .duration?
          lo_res = fj.read_i64(ptr, ms, me)
          hi_res = fj.read_i64(ptr, xs, xe)
          return false unless lo_res && lo_res[1] == me && hi_res && hi_res[1] == xe
          Arrow::Stats::Pruner.can_prune_bounds?(op, val, lo_res[0], hi_res[0])
        when .uint8?, .uint16?, .uint32?, .uint64?
          lo_res = fj.read_i64(ptr, ms, me)
          hi_res = fj.read_i64(ptr, xs, xe)
          return false unless lo_res && lo_res[1] == me && hi_res && hi_res[1] == xe
          return false if lo_res[0] < 0_i64 || hi_res[0] < 0_i64
          Arrow::Stats::Pruner.can_prune_bounds?(op, val, lo_res[0].to_u64, hi_res[0].to_u64)
        when .float32?, .float64?
          lo_res = fj.read_f64(ptr, ms, me)
          hi_res = fj.read_f64(ptr, xs, xe)
          return false unless lo_res && lo_res[1] == me && hi_res && hi_res[1] == xe
          Arrow::Stats::Pruner.can_prune_bounds?(op, val, lo_res[0], hi_res[0])
        when .boolean?
          lo_res = fj.read_bool(ptr, ms, me)
          hi_res = fj.read_bool(ptr, xs, xe)
          return false unless lo_res && lo_res[1] == me && hi_res && hi_res[1] == xe
          Arrow::Stats::Pruner.can_prune_bounds?(op, val, lo_res[0], hi_res[0])
        when .utf8_view?
          sv = val.as?(String)
          return false unless sv
          return false unless bytes[ms] == '"'.ord.to_u8 && bytes[me - 1] == '"'.ord.to_u8 &&
                              bytes[xs] == '"'.ord.to_u8 && bytes[xe - 1] == '"'.ord.to_u8
          lo_slice = bytes[ms + 1, me - ms - 2]
          hi_slice = bytes[xs + 1, xe - xs - 2]
          if lo_slice.includes?('\\'.ord.to_u8) || hi_slice.includes?('\\'.ord.to_u8)
            lo_res = fj.read_string(ptr, ms, me)
            hi_res = fj.read_string(ptr, xs, xe)
            return false unless lo_res && lo_res[1] == me && hi_res && hi_res[1] == xe
            return Arrow::Stats::Pruner.can_prune_bounds?(op, sv, lo_res[0], hi_res[0])
          end
          Arrow::Stats::Pruner.can_prune_bounds?(op, sv, lo_slice, hi_slice)
        when .date32?
          lo : PredicateValue = parse_date32_token(bytes, ptr, ms, me, dt)
          hi : PredicateValue = parse_date32_token(bytes, ptr, xs, xe, dt)
          return false if lo.nil? || hi.nil?
          Arrow::Stats::Pruner.can_prune_bounds?(op, val, lo, hi)
        else
          false
        end
      end

      private def parse_timestamp_token(ptr : Pointer(UInt8), s : Int32, e : Int32, dt : Arrow::DataType, upper : Bool) : Int64?
        if ptr[s] == '"'.ord.to_u8
          text = Arrow::Dataset::FastJson.read_string(ptr, s, e)
          return text && text[1] == e ? DeltaFileStats.timestamp_bound(text[0], dt, upper) : nil
        end
        num = Arrow::Dataset::FastJson.read_i64(ptr, s, e)
        num && num[1] == e ? num[0] : nil
      end

      private def parse_date32_token(
        bytes : Bytes,
        ptr : Pointer(UInt8),
        s : Int32,
        e : Int32,
        dt : Arrow::DataType,
      ) : PredicateValue
        if res = Arrow::Dataset::FastJson.read_i64(ptr, s, e)
          return res[0] if res[1] == e
        end
        if bytes[s] == '"'.ord.to_u8 && bytes[e - 1] == '"'.ord.to_u8
          if sres = Arrow::Dataset::FastJson.read_string(ptr, s, e)
            return Arrow::Predicate.parse_partition_value(sres[0], dt) if sres[1] == e
          end
        end
        nil
      end
    end
  end
end
