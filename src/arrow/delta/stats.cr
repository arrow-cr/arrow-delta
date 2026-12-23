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
    alias PredicateOp = Arrow::PredicateOp
    alias PredicateValue = Arrow::PredicateValue

    # Parsed per-file statistics from a Delta `add.stats` JSON payload.
    struct DeltaFileStats
      getter num_records : Int64?
      getter min_values : Hash(String, JSON::Any)
      getter max_values : Hash(String, JSON::Any)
      getter null_count : Hash(String, Int64)

      def initialize(
        @min_values : Hash(String, JSON::Any) = {} of String => JSON::Any,
        @max_values : Hash(String, JSON::Any) = {} of String => JSON::Any,
        @num_records : Int64? = nil,
        @null_count : Hash(String, Int64) = {} of String => Int64,
      )
      end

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
      def self.from_batches(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : DeltaFileStats
        table_stats = Arrow::Stats::Collector.collect(schema, batches)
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

    # Evaluates `FilePredicate`s against Delta Lake `AddAction` partition values
    # and JSON `stats` (`minValues`/`maxValues`/`nullCount`) to prune entire
    # Parquet files before opening any file footers.
    module DeltaFilePruner
      extend self

      def collect_predicate_columns(predicates : Array(FilePredicate)) : Set(String)
        cols = Set(String).new
        predicates.each(&.collect_columns(cols))
        cols
      end

      # Coerces ISO-string literals targeting `Date32` or `Timestamp` columns
      # into their canonical integer representations so `Arrow::Stats::Pruner`
      # and `Arrow::Parquet::RowGroupPruner` can prune both partition values and
      # statistics uniformly. Zero-alloc fast path when no rewrite is needed.
      def normalize_predicates(
        predicates : Array(FilePredicate),
        schema : Arrow::Schema,
      ) : Array(FilePredicate)
        return predicates if predicates.empty?
        rewritten : Array(FilePredicate)? = nil
        predicates.each_with_index do |p, idx|
          np = normalize_predicate(p, schema)
          if rewritten
            rewritten << np
          elsif !np.same?(p)
            arr = Array(FilePredicate).new(predicates.size)
            idx.times { |j| arr << predicates[j] }
            arr << np
            rewritten = arr
          end
        end
        rewritten || predicates
      end

      private def normalize_predicate(pred : FilePredicate, schema : Arrow::Schema) : FilePredicate
        case pred.kind
        when .compare?
          val = pred.value
          return pred unless val.is_a?(String)
          idx = schema.index_of?(pred.column)
          return pred unless idx
          dt = schema[idx].data_type
          return pred unless dt.kind.date32? || dt.kind.timestamp?
          parsed = Arrow::Predicate.parse_partition_value(val, dt)
          return pred if parsed.nil?
          FilePredicate.new(pred.kind, column: pred.column, op: pred.op, value: parsed)
        when .in_list?
          vals = pred.values
          return pred unless vals && !vals.empty?
          idx = schema.index_of?(pred.column)
          return pred unless idx
          dt = schema[idx].data_type
          return pred unless dt.kind.date32? || dt.kind.timestamp?
          any_changed = false
          new_vals = vals.map do |v|
            if v.is_a?(String)
              parsed = Arrow::Predicate.parse_partition_value(v, dt)
              if !parsed.nil?
                any_changed = true
                next parsed
              end
            end
            v
          end
          return pred unless any_changed
          FilePredicate.new(pred.kind, column: pred.column, values: new_vals, negated: pred.negated?)
        when .and?
          l = pred.left
          r = pred.right
          return pred unless l && r
          nl = normalize_predicate(l, schema)
          nr = normalize_predicate(r, schema)
          (nl.same?(l) && nr.same?(r)) ? pred : FilePredicate.and(nl, nr)
        when .or?
          l = pred.left
          r = pred.right
          return pred unless l && r
          nl = normalize_predicate(l, schema)
          nr = normalize_predicate(r, schema)
          (nl.same?(l) && nr.same?(r)) ? pred : FilePredicate.or(nl, nr)
        when .not?
          inner = pred.left
          return pred unless inner
          ni = normalize_predicate(inner, schema)
          ni.same?(inner) ? pred : FilePredicate.not(ni)
        else
          pred
        end
      end

      def can_prune?(
        add : AddAction,
        schema : Arrow::Schema,
        predicates : Array(FilePredicate),
        stats : DeltaFileStats?,
        pred_columns : Set(String)? = nil,
        normalized : Bool = false,
      ) : Bool
        return false if predicates.empty?

        norm_preds = normalized ? predicates : normalize_predicates(predicates, schema)
        pvals : Hash(String, String?)? = if add.partition_values.empty?
          nil
        else
          h = Hash(String, String?).new(initial_capacity: add.partition_values.size)
          add.partition_values.each { |k, v| h[k] = v }
          h
        end

        cols = if st = stats
                 st.to_column_stats(schema, pred_columns || collect_predicate_columns(norm_preds))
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
      # on `IS NULL` / `IS NOT NULL` / `NOT` or escaped JSON constructs.
      def can_prune_raw_stats?(
        add : AddAction,
        raw_stats : String,
        schema : Arrow::Schema,
        predicates : Array(FilePredicate),
      ) : Bool
        return false if predicates.empty?
        bytes = raw_stats.to_slice
        min_range = find_json_object_section(bytes, "minValues".to_slice)
        max_range = find_json_object_section(bytes, "maxValues".to_slice)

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

        if pval = add.partition_values[col_name]?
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
        col_bytes = col_name.to_slice
        min_tok = find_json_field_value(bytes, min_range[0], min_range[1], col_bytes)
        return false unless min_tok
        max_tok = find_json_field_value(bytes, max_range[0], max_range[1], col_bytes)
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

        case dt.kind
        when .int8?, .int16?, .int32?, .int64?, .timestamp?, .duration?
          lo = parse_i64_slice(bytes, ms, me) || return false
          hi = parse_i64_slice(bytes, xs, xe) || return false
          iv = to_i64?(val) || (val.is_a?(String) && dt.kind.timestamp? ? Arrow::Predicate.parse_partition_value(val, dt).as?(Int64) : nil) || return false
          prune_range?(lo, hi, iv, op)
        when .uint8?, .uint16?, .uint32?, .uint64?
          lo = parse_i64_slice(bytes, ms, me) || return false
          hi = parse_i64_slice(bytes, xs, xe) || return false
          return false if lo < 0_i64 || hi < 0_i64
          uv = to_u64?(val) || return false
          prune_range?(lo.to_u64, hi.to_u64, uv, op)
        when .float32?, .float64?
          lo = parse_f64_slice(bytes, ms, me) || return false
          hi = parse_f64_slice(bytes, xs, xe) || return false
          fv = to_f64?(val) || return false
          return false if lo.nan? || hi.nan? || fv.nan?
          prune_range?(lo, hi, fv, op)
        when .boolean?
          b_lo = parse_bool_slice(bytes, ms, me)
          b_hi = parse_bool_slice(bytes, xs, xe)
          vb = val.as?(Bool)
          return false if b_lo.nil? || b_hi.nil? || vb.nil?
          prune_range?(b_lo ? 1 : 0, b_hi ? 1 : 0, vb ? 1 : 0, op)
        when .utf8_view?
          sv = val.as?(String)
          return false unless sv
          return false unless bytes[ms] == '"'.ord.to_u8 && bytes[me - 1] == '"'.ord.to_u8 &&
                              bytes[xs] == '"'.ord.to_u8 && bytes[xe - 1] == '"'.ord.to_u8
          lo_slice = bytes[ms + 1, me - ms - 2]
          hi_slice = bytes[xs + 1, xe - xs - 2]
          if lo_slice.includes?('\\'.ord.to_u8) || hi_slice.includes?('\\'.ord.to_u8)
            lo_s = String.from_json(String.new(bytes[ms, me - ms]))
            hi_s = String.from_json(String.new(bytes[xs, xe - xs]))
            return prune_range?(lo_s, hi_s, sv, op)
          end
          val_slice = sv.to_slice
          cmp_lo = compare_slices(val_slice, lo_slice)
          cmp_hi = compare_slices(val_slice, hi_slice)
          case op
          when .eq?  then cmp_lo < 0 || cmp_hi > 0
          when .neq? then cmp_lo == 0 && cmp_hi == 0
          when .lt?  then cmp_lo <= 0
          when .lte? then cmp_lo < 0
          when .gt?  then cmp_hi >= 0
          when .gte? then cmp_hi > 0
          else            false
          end
        when .date32?
          lo = parse_i64_slice(bytes, ms, me) || begin
            if bytes[ms] == '"'.ord.to_u8 && bytes[me - 1] == '"'.ord.to_u8
              Arrow::Predicate.parse_partition_value(String.new(bytes[ms + 1, me - ms - 2]), dt).as?(Int32).try(&.to_i64)
            end
          end
          hi = parse_i64_slice(bytes, xs, xe) || begin
            if bytes[xs] == '"'.ord.to_u8 && bytes[xe - 1] == '"'.ord.to_u8
              Arrow::Predicate.parse_partition_value(String.new(bytes[xs + 1, xe - xs - 2]), dt).as?(Int32).try(&.to_i64)
            end
          end
          return false unless lo && hi
          iv = to_i64?(val) || (val.is_a?(String) ? Arrow::Predicate.parse_partition_value(val, dt).as?(Int32).try(&.to_i64) : nil)
          return false unless iv
          prune_range?(lo, hi, iv, op)
        else
          false
        end
      rescue JSON::ParseException
        false
      end

      @[AlwaysInline]
      private def compare_slices(a : Bytes, b : Bytes) : Int32
        min_len = a.size < b.size ? a.size : b.size
        if min_len > 0
          c = Arrow::AlignedLibC.memcmp(a.to_unsafe.as(Void*), b.to_unsafe.as(Void*), min_len.to_u64)
          return c if c != 0
        end
        a.size <=> b.size
      end

      private def parse_i64_slice(bytes : Bytes, s : Int32, e : Int32) : Int64?
        return nil if s >= e
        ptr = bytes.to_unsafe
        i = s
        neg = false
        if ptr[i] == '-'.ord.to_u8
          neg = true
          i += 1
          return nil if i >= e
        end
        acc = 0_u64
        while i < e
          b = ptr[i]
          return nil if b < '0'.ord.to_u8 || b > '9'.ord.to_u8
          d = (b - '0'.ord.to_u8).to_u64
          return nil if acc > 922337203685477580_u64
          acc = acc * 10_u64 + d
          i += 1
        end
        if neg
          return Int64::MIN if acc == 9223372036854775808_u64
          return nil if acc > 9223372036854775807_u64
          -(acc.to_i64)
        else
          return nil if acc > 9223372036854775807_u64
          acc.to_i64
        end
      end

      private def parse_f64_slice(bytes : Bytes, s : Int32, e : Int32) : Float64?
        return nil if s >= e
        if iv = parse_i64_slice(bytes, s, e)
          return iv.to_f64
        end
        String.new(bytes[s, e - s]).to_f64?
      end

      private def parse_bool_slice(bytes : Bytes, s : Int32, e : Int32) : Bool?
        len = e - s
        if len == 4 && bytes[s] == 't'.ord.to_u8 && bytes[s + 1] == 'r'.ord.to_u8 &&
           bytes[s + 2] == 'u'.ord.to_u8 && bytes[s + 3] == 'e'.ord.to_u8
          true
        elsif len == 5 && bytes[s] == 'f'.ord.to_u8 && bytes[s + 1] == 'a'.ord.to_u8 &&
              bytes[s + 2] == 'l'.ord.to_u8 && bytes[s + 3] == 's'.ord.to_u8 && bytes[s + 4] == 'e'.ord.to_u8
          false
        else
          nil
        end
      end

      # Finds the `{...}` byte range of a top-level object key (e.g. "minValues" or "maxValues").
      private def find_json_object_section(bytes : Bytes, key : Bytes) : {Int32, Int32}?
        ptr = bytes.to_unsafe
        len = bytes.size
        i = skip_ws(ptr, 0, len)
        return nil unless i < len && ptr[i] == '{'.ord.to_u8
        i += 1

        while i < len
          i = skip_ws(ptr, i, len)
          return nil if i >= len || ptr[i] == '}'.ord.to_u8
          i += 1 if ptr[i] == ','.ord.to_u8
          i = skip_ws(ptr, i, len)
          return nil unless i < len && ptr[i] == '"'.ord.to_u8

          ks = i + 1
          ke = skip_json_string_end(ptr, i, len)
          return nil if ke < 0
          klen = ke - ks

          i = skip_ws(ptr, ke + 1, len)
          return nil unless i < len && ptr[i] == ':'.ord.to_u8
          i = skip_ws(ptr, i + 1, len)
          return nil if i >= len

          vs = i
          ve = skip_json_value_end(ptr, vs, len)
          return nil if ve < 0

          if klen == key.size && Arrow::AlignedLibC.memcmp((ptr + ks).as(Void*), key.to_unsafe.as(Void*), klen.to_u64) == 0
            return {vs, ve} if ptr[vs] == '{'.ord.to_u8
            return nil
          end

          i = ve
        end
        nil
      end

      # Finds the raw value token `{start, end}` for `key` inside a JSON object slice `[obj_s, obj_e)`.
      private def find_json_field_value(bytes : Bytes, obj_s : Int32, obj_e : Int32, key : Bytes) : {Int32, Int32}?
        ptr = bytes.to_unsafe
        i = obj_s + 1
        while i < obj_e
          i = skip_ws(ptr, i, obj_e)
          return nil if i >= obj_e || ptr[i] == '}'.ord.to_u8
          i += 1 if ptr[i] == ','.ord.to_u8
          i = skip_ws(ptr, i, obj_e)
          return nil unless i < obj_e && ptr[i] == '"'.ord.to_u8

          ks = i + 1
          ke = skip_json_string_end(ptr, i, obj_e)
          return nil if ke < 0
          klen = ke - ks

          i = skip_ws(ptr, ke + 1, obj_e)
          return nil unless i < obj_e && ptr[i] == ':'.ord.to_u8
          i = skip_ws(ptr, i + 1, obj_e)
          return nil if i >= obj_e

          vs = i
          ve = skip_json_value_end(ptr, vs, obj_e)
          return nil if ve < 0

          if klen == key.size && Arrow::AlignedLibC.memcmp((ptr + ks).as(Void*), key.to_unsafe.as(Void*), klen.to_u64) == 0
            return {vs, ve}
          end

          i = ve
        end
        nil
      end

      @[AlwaysInline]
      private def skip_ws(ptr : Pointer(UInt8), i : Int32, limit : Int32) : Int32
        while i < limit
          b = ptr[i]
          break unless b == ' '.ord.to_u8 || b == '\t'.ord.to_u8 || b == '\n'.ord.to_u8 || b == '\r'.ord.to_u8
          i += 1
        end
        i
      end

      # Given `ptr[quote_pos] == '"'`, returns index of closing `'"'` or -1.
      @[AlwaysInline]
      private def skip_json_string_end(ptr : Pointer(UInt8), quote_pos : Int32, limit : Int32) : Int32
        i = quote_pos + 1
        while i < limit
          b = ptr[i]
          if b == '"'.ord.to_u8
            return i
          elsif b == '\\'.ord.to_u8
            i += 2
          else
            i += 1
          end
        end
        -1
      end

      private def skip_json_value_end(ptr : Pointer(UInt8), start : Int32, limit : Int32) : Int32
        return -1 if start >= limit
        b = ptr[start]
        if b == '"'.ord.to_u8
          ke = skip_json_string_end(ptr, start, limit)
          return ke < 0 ? -1 : ke + 1
        elsif b == '{'.ord.to_u8 || b == '['.ord.to_u8
          depth = 1
          i = start + 1
          while i < limit && depth > 0
            c = ptr[i]
            if c == '"'.ord.to_u8
              ke = skip_json_string_end(ptr, i, limit)
              return -1 if ke < 0
              i = ke + 1
            elsif c == '{'.ord.to_u8 || c == '['.ord.to_u8
              depth += 1
              i += 1
            elsif c == '}'.ord.to_u8 || c == ']'.ord.to_u8
              depth -= 1
              i += 1
            else
              i += 1
            end
          end
          depth == 0 ? i : -1
        else
          i = start
          while i < limit
            c = ptr[i]
            break if c == ','.ord.to_u8 || c == '}'.ord.to_u8 || c == ']'.ord.to_u8 ||
                     c == ' '.ord.to_u8 || c == '\t'.ord.to_u8 || c == '\n'.ord.to_u8 || c == '\r'.ord.to_u8
            i += 1
          end
          i
        end
      end

      private def to_i64?(val : PredicateValue) : Int64?
        case val
        when Int8   then val.to_i64
        when Int16  then val.to_i64
        when Int32  then val.to_i64
        when Int64  then val
        when UInt8  then val.to_i64
        when UInt16 then val.to_i64
        when UInt32 then val.to_i64
        when UInt64 then val <= Int64::MAX.to_u64 ? val.to_i64 : nil
        else             nil
        end
      end

      private def to_u64?(val : PredicateValue) : UInt64?
        case val
        when UInt8  then val.to_u64
        when UInt16 then val.to_u64
        when UInt32 then val.to_u64
        when UInt64 then val
        when Int8   then val >= 0 ? val.to_u64 : nil
        when Int16  then val >= 0 ? val.to_u64 : nil
        when Int32  then val >= 0 ? val.to_u64 : nil
        when Int64  then val >= 0 ? val.to_u64 : nil
        else             nil
        end
      end

      private def to_f64?(val : PredicateValue) : Float64?
        case val
        when Float32 then val.to_f64
        when Float64 then val
        when Int8    then val.to_f64
        when Int16   then val.to_f64
        when Int32   then val.to_f64
        when Int64   then val.to_f64
        when UInt8   then val.to_f64
        when UInt16  then val.to_f64
        when UInt32  then val.to_f64
        when UInt64  then val.to_f64
        else              nil
        end
      end

      private def prune_range?(lo, hi, val, op : PredicateOp) : Bool
        case op
        when .eq?  then val < lo || val > hi
        when .neq? then lo == val && hi == val
        when .lt?  then lo >= val
        when .lte? then lo > val
        when .gt?  then hi <= val
        when .gte? then hi < val
        else            false
        end
      end
    end
  end
end
