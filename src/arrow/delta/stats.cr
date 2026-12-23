require "json"
require "arrow-parquet"
require "./actions"

module Arrow
  module Delta
    # Reuse `Arrow::Parquet::RowGroupPredicate` directly so a single predicate
    # tree prunes both Delta files (via partition values & JSON stats) and
    # Parquet row groups (via min/max statistics & Split-Block Bloom Filters).
    alias FilePredicate = Arrow::Parquet::RowGroupPredicate
    alias PredicateOp = Arrow::Parquet::PredicateOp
    alias PredicateValue = Arrow::Parquet::PredicateValue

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

      # Fast targeted stats parser used during uncached file pruning: only reads
      # `minValues`/`maxValues` for `target_columns`, skipping `nullCount` and
      # all unreferenced columns without allocating `JSON::Any` for skipped fields.
      protected def self.parse_for_columns(raw : String, target_columns : Set(String)) : DeltaFileStats?
        return nil if target_columns.empty?
        parser = JSON::PullParser.new(raw)
        return nil unless parser.kind.begin_object?

        mins : Hash(String, JSON::Any)? = nil
        maxs : Hash(String, JSON::Any)? = nil

        parser.read_object do |key|
          case key
          when "minValues"
            if parser.kind.begin_object?
              map = Hash(String, JSON::Any).new(initial_capacity: target_columns.size)
              parser.read_object do |col|
                if target_columns.includes?(col)
                  if val = read_json_scalar(parser)
                    map[col] = val
                  end
                else
                  parser.skip
                end
              end
              mins = map
            else
              parser.skip
            end
          when "maxValues"
            if parser.kind.begin_object?
              map = Hash(String, JSON::Any).new(initial_capacity: target_columns.size)
              parser.read_object do |col|
                if target_columns.includes?(col)
                  if val = read_json_scalar(parser)
                    map[col] = val
                  end
                else
                  parser.skip
                end
              end
              maxs = map
            else
              parser.skip
            end
          else
            parser.skip
          end
        end

        m_min = mins || {} of String => JSON::Any
        m_max = maxs || {} of String => JSON::Any
        return nil if m_min.empty? && m_max.empty?
        new(m_min, m_max, nil, {} of String => Int64)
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

      @[AlwaysInline]
      private def self.compare_raw_bytes(p1 : Pointer(UInt8), l1 : Int32, p2 : Pointer(UInt8), l2 : Int32) : Int32
        min_len = l1 < l2 ? l1 : l2
        if min_len > 0
          b1 = p1[0]
          b2 = p2[0]
          return b1.to_i32 - b2.to_i32 if b1 != b2
          if min_len > 1
            c = Arrow::AlignedLibC.memcmp((p1 + 1).as(Void*), (p2 + 1).as(Void*), (min_len - 1).to_u64)
            return c if c != 0
          end
        end
        l1 <=> l2
      end

      # Computes standard Delta JSON statistics (`numRecords`, `minValues`,
      # `maxValues`, `nullCount`) directly from `batches` with zero `MemoryPool`
      # allocations and zero per-row heap allocations.
      def self.from_batches(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : DeltaFileStats
        total_rows = 0_i64
        batches.each { |b| total_rows += b.row_count.to_i64 }

        mins = Hash(String, JSON::Any).new(initial_capacity: schema.size)
        maxs = Hash(String, JSON::Any).new(initial_capacity: schema.size)
        nulls = Hash(String, Int64).new(initial_capacity: schema.size)

        schema.fields.each_with_index do |field, col_idx|
          col_nulls = 0_i64
          case field.data_type.kind
          when .int8?, .int16?, .int32?, .int64?, .date32?, .timestamp?, .duration?
            has_v = false
            lo = 0_i64
            hi = 0_i64
            batches.each do |batch|
              rows = batch.row_count
              next if rows == 0
              col = batch[col_idx]
              sel = batch.selection
              has_nulls = !col.validity.nil? && col.null_count > 0
              mn, mx, found, nc = case col
                                  when Arrow::Int64Array then scan_int_col(col, rows, sel, has_nulls)
                                  when Arrow::Int32Array then scan_int_col(col, rows, sel, has_nulls)
                                  when Arrow::Int16Array then scan_int_col(col, rows, sel, has_nulls)
                                  when Arrow::Int8Array  then scan_int_col(col, rows, sel, has_nulls)
                                  else                        {0_i64, 0_i64, false, 0_i64}
                                  end
              col_nulls += nc
              if found
                if !has_v
                  lo = mn; hi = mx; has_v = true
                else
                  lo = mn if mn < lo
                  hi = mx if mx > hi
                end
              end
            end
            if has_v
              mins[field.name] = JSON::Any.new(lo)
              maxs[field.name] = JSON::Any.new(hi)
            end
          when .uint8?, .uint16?, .uint32?, .uint64?
            has_v = false
            lo_u = 0_u64
            hi_u = 0_u64
            batches.each do |batch|
              rows = batch.row_count
              next if rows == 0
              col = batch[col_idx]
              sel = batch.selection
              has_nulls = !col.validity.nil? && col.null_count > 0
              mn, mx, found, nc = case col
                                  when Arrow::UInt64Array then scan_uint_col(col, rows, sel, has_nulls)
                                  when Arrow::UInt32Array then scan_uint_col(col, rows, sel, has_nulls)
                                  when Arrow::UInt16Array then scan_uint_col(col, rows, sel, has_nulls)
                                  when Arrow::UInt8Array  then scan_uint_col(col, rows, sel, has_nulls)
                                  else                         {0_u64, 0_u64, false, 0_i64}
                                  end
              col_nulls += nc
              if found
                if !has_v
                  lo_u = mn; hi_u = mx; has_v = true
                else
                  lo_u = mn if mn < lo_u
                  hi_u = mx if mx > hi_u
                end
              end
            end
            if has_v && lo_u <= Int64::MAX.to_u64 && hi_u <= Int64::MAX.to_u64
              mins[field.name] = JSON::Any.new(lo_u.to_i64)
              maxs[field.name] = JSON::Any.new(hi_u.to_i64)
            end
          when .float32?, .float64?
            has_v = false
            lo_f = 0.0
            hi_f = 0.0
            batches.each do |batch|
              rows = batch.row_count
              next if rows == 0
              col = batch[col_idx]
              sel = batch.selection
              has_nulls = !col.validity.nil? && col.null_count > 0
              mn, mx, found, nc = case col
                                  when Arrow::Float64Array then scan_float_col(col, rows, sel, has_nulls)
                                  when Arrow::Float32Array then scan_float_col(col, rows, sel, has_nulls)
                                  else                          {0.0, 0.0, false, 0_i64}
                                  end
              col_nulls += nc
              if found
                if !has_v
                  lo_f = mn; hi_f = mx; has_v = true
                else
                  lo_f = mn if mn < lo_f
                  hi_f = mx if mx > hi_f
                end
              end
            end
            if has_v && lo_f.finite? && hi_f.finite?
              mins[field.name] = JSON::Any.new(lo_f)
              maxs[field.name] = JSON::Any.new(hi_f)
            end
          when .boolean?
            has_t = false
            has_f = false
            batches.each do |batch|
              rows = batch.row_count
              next if rows == 0
              col = batch[col_idx].as(Arrow::BooleanArray)
              sel = batch.selection
              has_nulls = !col.validity.nil? && col.null_count > 0
              if sel.nil? && !has_nulls
                tc = col.true_count
                has_t = true if tc > 0
                has_f = true if tc < rows
              else
                rows.times do |r|
                  idx = sel ? sel[r].to_i32 : r
                  if has_nulls && col.null?(idx)
                    col_nulls += 1_i64
                  elsif col.raw_value(idx)
                    has_t = true
                  else
                    has_f = true
                  end
                end
              end
            end
            if has_f || has_t
              mins[field.name] = JSON::Any.new(!has_f)
              maxs[field.name] = JSON::Any.new(has_t)
            end
          when .utf8_view?
            lo_s : String? = nil
            hi_s : String? = nil
            batches.each do |batch|
              rows = batch.row_count
              next if rows == 0
              col = batch[col_idx].as(Arrow::Utf8ViewArray)
              sel = batch.selection
              has_nulls = !col.validity.nil? && col.null_count > 0

              has_v = false
              min_ptr = Pointer(UInt8).null
              min_len = 0
              max_ptr = Pointer(UInt8).null
              max_len = 0
              vptr = col.views_ptr
              buf_ptrs = col.data_buffers.map(&.data_ptr)
              bptrs = buf_ptrs.to_unsafe

              if sel.nil? && !has_nulls
                i = 0
                while i < rows
                  vp = vptr + i
                  slen = vp.value.length
                  src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                          vp.as(Pointer(UInt8)) + 4
                        else
                          bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                        end
                  if !has_v
                    min_ptr = src; min_len = slen
                    max_ptr = src; max_len = slen
                    has_v = true
                  elsif compare_raw_bytes(src, slen, min_ptr, min_len) < 0
                    min_ptr = src; min_len = slen
                  elsif compare_raw_bytes(src, slen, max_ptr, max_len) > 0
                    max_ptr = src; max_len = slen
                  end
                  i += 1
                end
              else
                rows.times do |r|
                  idx = sel ? sel[r].to_i32 : r
                  if has_nulls && col.null?(idx)
                    col_nulls += 1_i64
                    next
                  end
                  vp = vptr + idx
                  slen = vp.value.length
                  src = if slen <= Arrow::StringView::INLINE_MAX_LEN
                          vp.as(Pointer(UInt8)) + 4
                        else
                          bptrs[vp.value.buffer_index] + vp.value.buffer_offset
                        end
                  if !has_v
                    min_ptr = src; min_len = slen
                    max_ptr = src; max_len = slen
                    has_v = true
                  elsif compare_raw_bytes(src, slen, min_ptr, min_len) < 0
                    min_ptr = src; min_len = slen
                  elsif compare_raw_bytes(src, slen, max_ptr, max_len) > 0
                    max_ptr = src; max_len = slen
                  end
                end
              end

              if has_v
                b_min = String.new(Bytes.new(min_ptr, min_len))
                b_max = (max_ptr == min_ptr && max_len == min_len) ? b_min : String.new(Bytes.new(max_ptr, max_len))
                lo_s = b_min if lo_s.nil? || b_min < lo_s
                hi_s = b_max if hi_s.nil? || b_max > hi_s
              end
            end
            if lo_s && hi_s
              mins[field.name] = JSON::Any.new(lo_s)
              maxs[field.name] = JSON::Any.new(hi_s)
            end
          else
            batches.each do |batch|
              col = batch[col_idx]
              has_nulls = !col.validity.nil? && col.null_count > 0
              next unless has_nulls
              sel = batch.selection
              if sel.nil?
                col_nulls += col.null_count.to_i64
              else
                batch.row_count.times do |r|
                  col_nulls += 1_i64 if col.null?(sel[r].to_i32)
                end
              end
            end
          end
          nulls[field.name] = col_nulls
        end

        new(mins, maxs, total_rows, nulls)
      end

      private def self.scan_int_col(col, rows : Int32, sel : Arrow::SelectionVector?, has_nulls : Bool) : {Int64, Int64, Bool, Int64}
        ptr = col.values_ptr
        if sel.nil? && !has_nulls
          return {0_i64, 0_i64, false, 0_i64} if rows == 0
          mn = ptr[0].to_i64
          mx = mn
          i = 1
          while i < rows
            v = ptr[i].to_i64
            if v < mn
              mn = v
            elsif v > mx
              mx = v
            end
            i += 1
          end
          return {mn, mx, true, 0_i64}
        end

        has_v = false
        mn = 0_i64
        mx = 0_i64
        nc = 0_i64
        rows.times do |li|
          pi = sel ? sel[li].to_i32 : li
          if has_nulls && col.null?(pi)
            nc += 1_i64
            next
          end
          v = ptr[pi].to_i64
          if !has_v
            mn = v; mx = v; has_v = true
          elsif v < mn
            mn = v
          elsif v > mx
            mx = v
          end
        end
        {mn, mx, has_v, nc}
      end

      private def self.scan_uint_col(col, rows : Int32, sel : Arrow::SelectionVector?, has_nulls : Bool) : {UInt64, UInt64, Bool, Int64}
        ptr = col.values_ptr
        if sel.nil? && !has_nulls
          return {0_u64, 0_u64, false, 0_i64} if rows == 0
          mn = ptr[0].to_u64
          mx = mn
          i = 1
          while i < rows
            v = ptr[i].to_u64
            if v < mn
              mn = v
            elsif v > mx
              mx = v
            end
            i += 1
          end
          return {mn, mx, true, 0_i64}
        end

        has_v = false
        mn = 0_u64
        mx = 0_u64
        nc = 0_i64
        rows.times do |li|
          pi = sel ? sel[li].to_i32 : li
          if has_nulls && col.null?(pi)
            nc += 1_i64
            next
          end
          v = ptr[pi].to_u64
          if !has_v
            mn = v; mx = v; has_v = true
          elsif v < mn
            mn = v
          elsif v > mx
            mx = v
          end
        end
        {mn, mx, has_v, nc}
      end

      private def self.scan_float_col(col, rows : Int32, sel : Arrow::SelectionVector?, has_nulls : Bool) : {Float64, Float64, Bool, Int64}
        ptr = col.values_ptr
        has_v = false
        mn = 0.0
        mx = 0.0
        nc = 0_i64
        if sel.nil? && !has_nulls
          i = 0
          while i < rows
            v = ptr[i].to_f64
            unless v.nan?
              if !has_v
                mn = v; mx = v; has_v = true
              elsif v < mn
                mn = v
              elsif v > mx
                mx = v
              end
            end
            i += 1
          end
          return {mn, mx, has_v, 0_i64}
        end

        rows.times do |li|
          pi = sel ? sel[li].to_i32 : li
          if has_nulls && col.null?(pi)
            nc += 1_i64
            next
          end
          v = ptr[pi].to_f64
          next if v.nan?
          if !has_v
            mn = v; mx = v; has_v = true
          elsif v < mn
            mn = v
          elsif v > mx
            mx = v
          end
        end
        {mn, mx, has_v, nc}
      end
    end

    # Evaluates `FilePredicate`s against Delta Lake `AddAction` partition values
    # and JSON `stats` (`minValues`/`maxValues`) to prune entire Parquet files
    # before opening any file footers.
    module DeltaFilePruner
      extend self

      def collect_predicate_columns(predicates : Array(FilePredicate)) : Set(String)
        cols = Set(String).new
        predicates.each { |p| collect_cols_rec(p, cols) }
        cols
      end

      private def collect_cols_rec(pred : FilePredicate, cols : Set(String)) : Nil
        case pred.kind
        when .and?, .or?
          pred.left.try { |l| collect_cols_rec(l, cols) }
          pred.right.try { |r| collect_cols_rec(r, cols) }
        when .compare?, .in_list?
          cols << pred.column unless pred.column.empty?
        end
      end

      def can_prune?(
        add : AddAction,
        schema : Arrow::Schema,
        predicates : Array(FilePredicate),
        stats : DeltaFileStats?,
      ) : Bool
        return false if predicates.empty?
        predicates.any? { |pred| predicate_prunes?(add, schema, pred, stats) }
      end

      # Zero-allocation byte-scanner fast path for evaluating `predicates` against
      # raw Delta `add.stats` JSON strings without allocating `JSON::Lexer`, `Hash`,
      # `String` keys, or `JSON::Any`. Falls back to `DeltaFileStats.parse_for_columns`
      # on any escaped/unusual JSON construct.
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
        return false if min_range.nil? && max_range.nil?

        predicates.any? do |pred|
          raw_predicate_prunes?(add, bytes, min_range, max_range, schema, pred)
        end
      end

      private def raw_predicate_prunes?(
        add : AddAction,
        bytes : Bytes,
        min_range : {Int32, Int32}?,
        max_range : {Int32, Int32}?,
        schema : Arrow::Schema,
        pred : FilePredicate,
      ) : Bool
        case pred.kind
        when .and?
          l = pred.left
          r = pred.right
          return false unless l && r
          raw_predicate_prunes?(add, bytes, min_range, max_range, schema, l) ||
            raw_predicate_prunes?(add, bytes, min_range, max_range, schema, r)
        when .or?
          l = pred.left
          r = pred.right
          return false unless l && r
          raw_predicate_prunes?(add, bytes, min_range, max_range, schema, l) &&
            raw_predicate_prunes?(add, bytes, min_range, max_range, schema, r)
        when .compare?
          val = pred.value
          return false if val.nil?
          raw_compare_prunes?(add, bytes, min_range, max_range, schema, pred.column, val, pred.op)
        when .in_list?
          vals = pred.values
          return false if vals.nil? || vals.empty?
          vals.all? { |v| raw_compare_prunes?(add, bytes, min_range, max_range, schema, pred.column, v, PredicateOp::Eq) }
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
          if dt
            return true if pruned_by_string_bound?(pval, pval, dt, op, val)
          elsif sv = val.as?(String)
            return true if prune_range?(pval, pval, sv, op)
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
          iv = to_i64?(val) || return false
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
          # Fall back if strings contain backslash escapes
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
          when .lt?  then cmp_lo <= 0
          when .lte? then cmp_lo < 0
          when .gt?  then cmp_hi >= 0
          when .gte? then cmp_hi > 0
          else            false
          end
        when .date32?
          lo = parse_i64_slice(bytes, ms, me) || begin
            if bytes[ms] == '"'.ord.to_u8 && bytes[me - 1] == '"'.ord.to_u8
              parse_date32_string?(String.new(bytes[ms + 1, me - ms - 2]))
            end
          end
          hi = parse_i64_slice(bytes, xs, xe) || begin
            if bytes[xs] == '"'.ord.to_u8 && bytes[xe - 1] == '"'.ord.to_u8
              parse_date32_string?(String.new(bytes[xs + 1, xe - xs - 2]))
            end
          end
          return false unless lo && hi
          iv = to_i64?(val) || (val.is_a?(String) ? parse_date32_string?(val) : nil)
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
        # Fast int check first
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
        i = obj_s + 1 # skip '{'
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

      private def predicate_prunes?(
        add : AddAction,
        schema : Arrow::Schema,
        pred : FilePredicate,
        stats : DeltaFileStats?,
      ) : Bool
        case pred.kind
        when .and?
          l = pred.left
          r = pred.right
          return false unless l && r
          predicate_prunes?(add, schema, l, stats) || predicate_prunes?(add, schema, r, stats)
        when .or?
          l = pred.left
          r = pred.right
          return false unless l && r
          predicate_prunes?(add, schema, l, stats) && predicate_prunes?(add, schema, r, stats)
        when .compare?
          val = pred.value
          return false if val.nil?
          compare_prunes?(add, schema, pred.column, val, pred.op, stats)
        when .in_list?
          vals = pred.values
          return false if vals.nil? || vals.empty?
          vals.all? { |v| compare_prunes?(add, schema, pred.column, v, PredicateOp::Eq, stats) }
        else
          false
        end
      end

      private def compare_prunes?(
        add : AddAction,
        schema : Arrow::Schema,
        col_name : String,
        val : PredicateValue,
        op : PredicateOp,
        stats : DeltaFileStats?,
      ) : Bool
        col_idx = schema.index_of?(col_name)
        dt = col_idx ? schema[col_idx].data_type : nil

        if pval = add.partition_values[col_name]?
          if dt
            return true if pruned_by_string_bound?(pval, pval, dt, op, val)
          elsif sv = val.as?(String)
            return true if prune_range?(pval, pval, sv, op)
          end
        end

        return false unless dt

        if st = stats
          min_any = st.min_values[col_name]?
          max_any = st.max_values[col_name]?
          if min_any && max_any && !min_any.raw.nil? && !max_any.raw.nil?
            return pruned_by_json_bounds?(min_any, max_any, dt, op, val)
          end
        end

        false
      end

      private def pruned_by_string_bound?(
        min_s : String,
        max_s : String,
        dt : Arrow::DataType,
        op : PredicateOp,
        val : PredicateValue,
      ) : Bool
        case dt.kind
        when .int8?, .int16?, .int32?, .int64?, .timestamp?, .duration?
          lo = min_s.to_i64? || return false
          hi = max_s.to_i64? || return false
          iv = to_i64?(val) || return false
          prune_range?(lo, hi, iv, op)
        when .date32?
          lo = parse_date32_string?(min_s) || return false
          hi = parse_date32_string?(max_s) || return false
          iv = to_i64?(val) || (val.is_a?(String) ? parse_date32_string?(val) : nil)
          return false unless iv
          prune_range?(lo, hi, iv, op)
        when .uint8?, .uint16?, .uint32?, .uint64?
          lo = min_s.to_u64? || return false
          hi = max_s.to_u64? || return false
          uv = to_u64?(val) || return false
          prune_range?(lo, hi, uv, op)
        when .float32?, .float64?
          lo = min_s.to_f64? || return false
          hi = max_s.to_f64? || return false
          fv = to_f64?(val) || return false
          return false if lo.nan? || hi.nan? || fv.nan?
          prune_range?(lo, hi, fv, op)
        when .boolean?
          lo = min_s.downcase == "true" ? 1 : 0
          hi = max_s.downcase == "true" ? 1 : 0
          vb = val.as?(Bool)
          return false if vb.nil?
          prune_range?(lo, hi, vb ? 1 : 0, op)
        when .utf8_view?
          sv = val.as?(String)
          return false unless sv
          prune_range?(min_s, max_s, sv, op)
        else
          false
        end
      end

      private def pruned_by_json_bounds?(
        min_any : JSON::Any,
        max_any : JSON::Any,
        dt : Arrow::DataType,
        op : PredicateOp,
        val : PredicateValue,
      ) : Bool
        case dt.kind
        when .int8?, .int16?, .int32?, .int64?, .timestamp?, .duration?
          lo = min_any.as_i64? || return false
          hi = max_any.as_i64? || return false
          iv = to_i64?(val) || return false
          prune_range?(lo, hi, iv, op)
        when .date32?
          lo = min_any.as_i64? || min_any.as_s?.try { |s| parse_date32_string?(s) } || return false
          hi = max_any.as_i64? || max_any.as_s?.try { |s| parse_date32_string?(s) } || return false
          iv = to_i64?(val) || (val.is_a?(String) ? parse_date32_string?(val) : nil)
          return false unless iv
          prune_range?(lo, hi, iv, op)
        when .uint8?, .uint16?, .uint32?, .uint64?
          lo = min_any.as_i64? || return false
          hi = max_any.as_i64? || return false
          return false if lo < 0_i64 || hi < 0_i64
          uv = to_u64?(val) || return false
          prune_range?(lo.to_u64, hi.to_u64, uv, op)
        when .float32?, .float64?
          lo = min_any.as_f? || min_any.as_i64?.try(&.to_f64) || return false
          hi = max_any.as_f? || max_any.as_i64?.try(&.to_f64) || return false
          fv = to_f64?(val) || return false
          return false if lo.nan? || hi.nan? || fv.nan?
          prune_range?(lo, hi, fv, op)
        when .boolean?
          b_lo = min_any.as_bool?
          b_hi = max_any.as_bool?
          vb = val.as?(Bool)
          return false if b_lo.nil? || b_hi.nil? || vb.nil?
          prune_range?(b_lo ? 1 : 0, b_hi ? 1 : 0, vb ? 1 : 0, op)
        when .utf8_view?
          lo = min_any.as_s? || return false
          hi = max_any.as_s? || return false
          sv = val.as?(String)
          return false unless sv
          prune_range?(lo, hi, sv, op)
        else
          false
        end
      end

      private def parse_date32_string?(s : String) : Int64?
        if iv = s.to_i64?
          return iv
        end
        t = Time.parse_utc(s, "%Y-%m-%d")
        (t.to_unix // 86_400_i64)
      rescue Time::Format::Error
        nil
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
