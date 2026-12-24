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

      # Per-column minimum values keyed by column name (`minValues`).
      getter min_values : Hash(String, JSON::Any)

      # Per-column maximum values keyed by column name (`maxValues`).
      getter max_values : Hash(String, JSON::Any)

      # Per-column null value counts keyed by column name (`nullCount`).
      getter null_count : Hash(String, Int64)

      # Creates a new `DeltaFileStats` container from explicit column bounds,
      # record count, and null counts.
      def initialize(
        @min_values : Hash(String, JSON::Any) = {} of String => JSON::Any,
        @max_values : Hash(String, JSON::Any) = {} of String => JSON::Any,
        @num_records : Int64? = nil,
        @null_count : Hash(String, Int64) = {} of String => Int64,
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

        parser.read_object do |key|
          case key
          when "numRecords"
            num_rec = parser.kind.int? ? parser.read_int : (parser.skip; nil)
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
        new(m_min, m_max, num_rec, nc || {} of String => Int64)
      rescue JSON::ParseException
        nil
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
                @min_values.each { |k, v| json.field k, v }
              end
            end
            json.field "maxValues" do
              json.object do
                @max_values.each { |k, v| json.field k, v }
              end
            end
            unless @null_count.empty?
              json.field "nullCount" do
                json.object do
                  @null_count.each { |k, v| json.field k, v }
                end
              end
            end
          end
        end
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
        has_nc = @null_count.has_key?(col_name)
        lo = json_to_predicate_value(@min_values[col_name]?, dt)
        hi = json_to_predicate_value(@max_values[col_name]?, dt)
        return nil if !has_nc && (lo.nil? || hi.nil?)

        # Preserve soundness when Delta JSON omits nullCount: if bounds exist, at
        # least one row is non-null (so null_count == 0 when num_records == 1;
        # otherwise null_count = 1 prevents unsound IS NULL or all-null pruning).
        nc = if has_nc
               @null_count[col_name]
             elsif num_records == 1_i64
               0_i64
             else
               1_i64
             end
        Arrow::Stats::ColumnStats.new(null_count: nc, min: lo, max: hi)
      end

      private def json_to_predicate_value(any : JSON::Any?, dt : Arrow::DataType) : PredicateValue
        return nil if any.nil? || any.raw.nil?
        case dt.kind
        when .int8?, .int16?, .int32?, .int64?, .timestamp?, .duration?
          any.as_i64?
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
        when .decimal128?
          if sv = any.as_s?
            Arrow::Predicate.parse_partition_value(sv, dt)
          elsif iv = any.as_i64?
            iv.to_i128
          end
        else
          nil
        end
      end

      # Computes standard Delta JSON statistics (`numRecords`, `minValues`,
      # `maxValues`, `nullCount`) directly from `batches` by delegating to
      # `Arrow::Stats::Collector.collect` (zero `MemoryPool` allocations and
      # zero per-row heap allocations).
      #
      # ```
      # stats = Arrow::Delta::DeltaFileStats.from_batches(schema, [batch])
      # stats.to_json
      # ```
      def self.from_batches(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : DeltaFileStats
        from_table_stats(schema, Arrow::Stats::Collector.collect(schema, batches))
      end

      # Converts pre-collected `Arrow::Stats::TableStats` into standard Delta JSON
      # statistics (`numRecords`, `minValues`, `maxValues`, `nullCount`).
      def self.from_table_stats(schema : Arrow::Schema, table_stats : Arrow::Stats::TableStats) : DeltaFileStats
        mins = Hash(String, JSON::Any).new(initial_capacity: schema.size)
        maxs = Hash(String, JSON::Any).new(initial_capacity: schema.size)
        nulls = Hash(String, Int64).new(initial_capacity: schema.size)

        schema.fields.each do |field|
          cs = table_stats[field.name]
          nulls[field.name] = cs.null_count
          next unless cs.has_bounds?

          case field.data_type.kind
          when .int8?, .int16?, .int32?, .int64?, .date32?, .timestamp?, .duration?
            if (lo = to_json_int(cs.min)) && (hi = to_json_int(cs.max))
              mins[field.name] = lo
              maxs[field.name] = hi
            end
          when .uint8?, .uint16?, .uint32?, .uint64?
            if (lo = to_json_uint(cs.min)) && (hi = to_json_uint(cs.max))
              mins[field.name] = lo
              maxs[field.name] = hi
            end
          when .float32?, .float64?
            if (lo = to_json_float(cs.min)) && (hi = to_json_float(cs.max))
              mins[field.name] = lo
              maxs[field.name] = hi
            end
          when .boolean?
            lo_b = cs.min.as?(Bool)
            hi_b = cs.max.as?(Bool)
            if !lo_b.nil? && !hi_b.nil?
              mins[field.name] = JSON::Any.new(lo_b)
              maxs[field.name] = JSON::Any.new(hi_b)
            end
          when .utf8_view?
            if (lo_s = cs.min.as?(String)) && (hi_s = cs.max.as?(String))
              mins[field.name] = JSON::Any.new(lo_s)
              maxs[field.name] = JSON::Any.new(hi_s)
            end
          end
        end

        new(mins, maxs, table_stats.row_count, nulls)
      end

      private def self.to_json_int(v : PredicateValue) : JSON::Any?
        case v
        when Int8, Int16, Int32, Int64 then JSON::Any.new(v.to_i64)
        else                                nil
        end
      end

      private def self.to_json_uint(v : PredicateValue) : JSON::Any?
        case v
        when UInt8, UInt16, UInt32, UInt64
          u = v.to_u64
          u <= Int64::MAX.to_u64 ? JSON::Any.new(u.to_i64) : nil
        else
          nil
        end
      end

      private def self.to_json_float(v : PredicateValue) : JSON::Any?
        case v
        when Float32, Float64
          f = v.to_f64
          f.finite? ? JSON::Any.new(f) : nil
        else
          nil
        end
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

        norm_preds = normalized ? predicates : Arrow::Predicate.normalize_for_schema(predicates, schema)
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

      # Zero-allocation byte-scanner fast path for evaluating `predicates` against
      # raw Delta `add.stats` JSON strings without allocating `JSON::Lexer`, `Hash`,
      # `String` keys, or `JSON::Any`. Falls back to parsed stats + `Arrow::Stats::Pruner`
      # on `IS NULL` / `IS NOT NULL` / `NOT`.
      def can_prune_raw_stats?(
        add : AddAction,
        raw_stats : String,
        schema : Arrow::Schema,
        predicates : Array(FilePredicate),
      ) : Bool
        return false if predicates.empty?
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
          can_prune?(add, schema, [pred], DeltaFileStats.parse(raw_stats))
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
          target_val : PredicateValue = if val.is_a?(String) && dt && (dt.kind.date32? || dt.kind.timestamp?)
            Arrow::Predicate.parse_partition_value(val, dt) || val
          else
            val
          end
          if !pv_val.nil? && Arrow::Stats::Pruner.can_prune_bounds?(op, target_val, pv_val, pv_val, null_count: 0_i64, row_count: 1_i64)
            return true
          end
        end

        return false unless dt && min_range && max_range
        ptr = bytes.to_unsafe
        min_tok = Arrow::Dataset::FastJson.find_field_value(ptr, min_range[0], min_range[1], col_name)
        return false unless min_tok
        max_tok = Arrow::Dataset::FastJson.find_field_value(ptr, max_range[0], max_range[1], col_name)
        return false unless max_tok

        pruned_by_raw_json_tokens?(bytes, min_tok, max_tok, dt, op, val)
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
        when .int8?, .int16?, .int32?, .int64?, .timestamp?, .duration?
          lo_res = fj.read_i64(ptr, ms, me)
          hi_res = fj.read_i64(ptr, xs, xe)
          return false unless lo_res && lo_res[1] == me && hi_res && hi_res[1] == xe
          target : PredicateValue = if val.is_a?(String) && dt.kind.timestamp?
            Arrow::Predicate.parse_partition_value(val, dt) || return false
          else
            val
          end
          Arrow::Stats::Pruner.can_prune_bounds?(op, target, lo_res[0], hi_res[0])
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
          target = val.is_a?(String) ? (Arrow::Predicate.parse_partition_value(val, dt) || return false) : val
          Arrow::Stats::Pruner.can_prune_bounds?(op, target, lo, hi)
        else
          false
        end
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
