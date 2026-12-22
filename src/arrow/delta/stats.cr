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
        obj = JSON.parse(raw).as_h?
        return nil unless obj
        mins = obj["minValues"]?.try(&.as_h?) || {} of String => JSON::Any
        maxs = obj["maxValues"]?.try(&.as_h?) || {} of String => JSON::Any
        num_rec = obj["numRecords"]?.try(&.as_i64?)
        nc = {} of String => Int64
        if raw_nc = obj["nullCount"]?.try(&.as_h?)
          raw_nc.each do |k, v|
            if iv = v.as_i64?
              nc[k] = iv
            end
          end
        end
        return nil if mins.empty? && maxs.empty? && num_rec.nil?
        new(mins, maxs, num_rec, nc)
      rescue JSON::ParseException
        nil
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

      # Computes standard Delta JSON statistics (`numRecords`, `minValues`,
      # `maxValues`, `nullCount`) directly from `batches` with zero `MemoryPool`
      # allocations.
      def self.from_batches(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : DeltaFileStats
        total_rows = 0_i64
        batches.each { |b| total_rows += b.row_count.to_i64 }

        mins = {} of String => JSON::Any
        maxs = {} of String => JSON::Any
        nulls = {} of String => Int64

        schema.fields.each_with_index do |field, col_idx|
          col_nulls = 0_i64
          case field.data_type.kind
          when .int8?, .int16?, .int32?, .int64?, .date32?, .timestamp?, .duration?
            lo : Int64? = nil
            hi : Int64? = nil
            batches.each do |batch|
              col = batch[col_idx]
              sel = batch.selection
              batch.row_count.times do |r|
                idx = sel ? sel[r].to_i32 : r
                if col.null?(idx)
                  col_nulls += 1_i64
                else
                  v = extract_i64(col, idx)
                  lo = v if lo.nil? || v < lo
                  hi = v if hi.nil? || v > hi
                end
              end
            end
            if lo && hi
              mins[field.name] = JSON::Any.new(lo)
              maxs[field.name] = JSON::Any.new(hi)
            end
          when .uint8?, .uint16?, .uint32?, .uint64?
            lo_u : UInt64? = nil
            hi_u : UInt64? = nil
            batches.each do |batch|
              col = batch[col_idx]
              sel = batch.selection
              batch.row_count.times do |r|
                idx = sel ? sel[r].to_i32 : r
                if col.null?(idx)
                  col_nulls += 1_i64
                else
                  v = extract_u64(col, idx)
                  lo_u = v if lo_u.nil? || v < lo_u
                  hi_u = v if hi_u.nil? || v > hi_u
                end
              end
            end
            if lo_u && hi_u && lo_u <= Int64::MAX.to_u64 && hi_u <= Int64::MAX.to_u64
              mins[field.name] = JSON::Any.new(lo_u.to_i64)
              maxs[field.name] = JSON::Any.new(hi_u.to_i64)
            end
          when .float32?, .float64?
            lo_f : Float64? = nil
            hi_f : Float64? = nil
            batches.each do |batch|
              col = batch[col_idx]
              sel = batch.selection
              batch.row_count.times do |r|
                idx = sel ? sel[r].to_i32 : r
                if col.null?(idx)
                  col_nulls += 1_i64
                else
                  v = extract_f64(col, idx)
                  next if v.nan?
                  lo_f = v if lo_f.nil? || v < lo_f
                  hi_f = v if hi_f.nil? || v > hi_f
                end
              end
            end
            if lo_f && hi_f && lo_f.finite? && hi_f.finite?
              mins[field.name] = JSON::Any.new(lo_f)
              maxs[field.name] = JSON::Any.new(hi_f)
            end
          when .boolean?
            lo_b : Bool? = nil
            hi_b : Bool? = nil
            batches.each do |batch|
              col = batch[col_idx].as(Arrow::BooleanArray)
              sel = batch.selection
              batch.row_count.times do |r|
                idx = sel ? sel[r].to_i32 : r
                if col.null?(idx)
                  col_nulls += 1_i64
                else
                  v = col.raw_value(idx)
                  lo_b = v if lo_b.nil? || (!v && lo_b)
                  hi_b = v if hi_b.nil? || (v && !hi_b)
                end
              end
            end
            if !lo_b.nil? && !hi_b.nil?
              mins[field.name] = JSON::Any.new(lo_b)
              maxs[field.name] = JSON::Any.new(hi_b)
            end
          when .utf8_view?
            lo_s : String? = nil
            hi_s : String? = nil
            batches.each do |batch|
              col = batch[col_idx].as(Arrow::Utf8ViewArray)
              sel = batch.selection
              batch.row_count.times do |r|
                idx = sel ? sel[r].to_i32 : r
                if col.null?(idx)
                  col_nulls += 1_i64
                else
                  v = String.new(col.raw_bytes(idx))
                  lo_s = v if lo_s.nil? || v < lo_s
                  hi_s = v if hi_s.nil? || v > hi_s
                end
              end
            end
            if lo_s && hi_s
              mins[field.name] = JSON::Any.new(lo_s)
              maxs[field.name] = JSON::Any.new(hi_s)
            end
          else
            batches.each do |batch|
              col = batch[col_idx]
              sel = batch.selection
              batch.row_count.times do |r|
                idx = sel ? sel[r].to_i32 : r
                col_nulls += 1_i64 if col.null?(idx)
              end
            end
          end
          nulls[field.name] = col_nulls
        end

        new(mins, maxs, total_rows, nulls)
      end

      private def self.extract_i64(col : Arrow::ColumnArray, idx : Int32) : Int64
        case col
        when Arrow::Int8Array  then col.raw_value(idx).to_i64
        when Arrow::Int16Array then col.raw_value(idx).to_i64
        when Arrow::Int32Array then col.raw_value(idx).to_i64
        when Arrow::Int64Array then col.raw_value(idx)
        else                        0_i64
        end
      end

      private def self.extract_u64(col : Arrow::ColumnArray, idx : Int32) : UInt64
        case col
        when Arrow::UInt8Array  then col.raw_value(idx).to_u64
        when Arrow::UInt16Array then col.raw_value(idx).to_u64
        when Arrow::UInt32Array then col.raw_value(idx).to_u64
        when Arrow::UInt64Array then col.raw_value(idx)
        else                         0_u64
        end
      end

      private def self.extract_f64(col : Arrow::ColumnArray, idx : Int32) : Float64
        case col
        when Arrow::Float32Array then col.raw_value(idx).to_f64
        when Arrow::Float64Array then col.raw_value(idx)
        else                          0.0
        end
      end
    end

    # Evaluates `FilePredicate`s against Delta Lake `AddAction` partition values
    # and JSON `stats` (`minValues`/`maxValues`) to prune entire Parquet files
    # before opening any file footers.
    module DeltaFilePruner
      extend self

      def can_prune?(
        add : AddAction,
        schema : Arrow::Schema,
        predicates : Array(FilePredicate),
        stats : DeltaFileStats?,
      ) : Bool
        return false if predicates.empty?
        predicates.any? { |pred| predicate_prunes?(add, schema, pred, stats) }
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
