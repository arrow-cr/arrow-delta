require "uri"
require "arrow-array"
require "arrow-select"
require "./errors"
require "./actions"

module Arrow
  module Delta
    # :nodoc:
    # Splits batches by partition value and formats partition values and paths.
    module Partitioning
      extend self

      # Table-relative directory prefix for `values`, as stored on disk. Every
      # character that is unsafe in a path segment is percent-encoded.
      def directory_prefix(values : PartitionValues) : String
        String.build do |io|
          values.each do |k, v|
            io << URI.encode_path_segment(k) << '='
            io << (v.nil? ? Arrow::Dataset::StorePaths::HIVE_DEFAULT_PARTITION : URI.encode_path_segment(v)) << '/'
          end
        end
      end

      # Encodes a path built from `directory_prefix` as the URI required by `add.path`.
      # `%` is the only character in it that is not already URI-safe.
      def encode_path(path : String) : String
        path.gsub('%', "%25")
      end

      # Groups `batches` by the values of `columns`, yielding each group's values
      # with newly allocated batches that the caller of this method does not own.
      def each_group(batches : Array(Arrow::RecordBatch), columns : Array(String), pool : Arrow::MemoryPool, & : PartitionValues, Array(Arrow::RecordBatch) ->) : Nil
        groups = Hash(Array(String?), Array({Int32, Array(UInt32)})).new
        batches.each_with_index do |batch, bi|
          cols = columns.map { |name| batch[name] }
          each_row(batch) do |row|
            key = cols.map { |col| format(col, row) }
            parts = groups[key] ||= [] of {Int32, Array(UInt32)}
            parts << {bi, [] of UInt32} unless parts.last?.try(&.[0]) == bi
            parts.last[1] << row.to_u32
          end
        end
        groups.each do |key, parts|
          taken = [] of Arrow::RecordBatch
          begin
            parts.each { |bi, rows| taken << take(batches[bi], rows, pool) }
            yield Hash.zip(columns, key), taken
          ensure
            taken.each(&.release)
          end
        end
      end

      # Removes the partition columns in `values`, which readers take from the log rather
      # than from data files. Returns the batches the caller has to release, if any.
      def drop_columns(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        values : PartitionValues,
      ) : {Arrow::Schema, Array(Arrow::RecordBatch), Array(Arrow::RecordBatch)?}
        kept = (0...schema.size).reject { |i| values.has_key?(schema[i].name) }.to_a
        return {schema, batches, nil} if kept.empty? || kept.size == schema.size
        data_schema = schema.project(kept)
        projected = [] of Arrow::RecordBatch
        batches.each do |batch|
          columns = kept.map { |i| batch.columns[i].retain.as(Arrow::ColumnArray) }
          selection = batch.selection.try(&.retain)
          projected << Arrow::RecordBatch.new(data_schema, columns, batch.physical_row_count, selection)
        rescue ex
          # Columns of other types than the table's.
          columns.try(&.each(&.release))
          selection.try(&.release)
          projected.each(&.release)
          raise ex
        end
        {data_schema, projected, projected}
      end

      # Raises unless every row of `batches` holds `values` in the partition columns it contains.
      def verify!(batches : Array(Arrow::RecordBatch), schema : Arrow::Schema, values : PartitionValues) : Nil
        values.each do |name, expected|
          next unless idx = schema.index_of?(name)
          batches.each do |batch|
            col = batch.columns[idx]
            each_row(batch) do |row|
              actual = format(col, row)
              next if actual == expected || same_value?(actual, expected, schema[idx].data_type)
              raise Error.new("Batch holds #{actual.inspect} in partition column #{name.inspect}, but the file is written for #{expected.inspect}")
            end
          end
        end
      end

      private def same_value?(a : String?, b : String?, type : Arrow::DataType) : Bool
        return false unless a && b
        left = Arrow::Predicate.parse_partition_value(a, type)
        !left.nil? && Arrow::Predicate.compare_values(left, Arrow::Predicate.parse_partition_value(b, type)) == 0
      end

      private def each_row(batch : Arrow::RecordBatch, & : Int32 ->) : Nil
        sel = batch.selection
        batch.row_count.times { |i| yield sel ? sel[i].to_i32 : i }
      end

      # Dense copy of the physical `rows` of `batch`.
      def take(batch : Arrow::RecordBatch, rows : Array(UInt32), pool : Arrow::MemoryPool) : Arrow::RecordBatch
        sel = Arrow::SelectionVector.from_indices(rows, pool: pool)
        columns = [] of Arrow::ColumnArray
        begin
          batch.columns.each { |col| columns << Arrow::Kernels.take(col, sel, pool) }
          Arrow::RecordBatch.new(batch.schema, columns)
        rescue ex
          columns.each(&.release)
          raise ex
        ensure
          sel.release
        end
      end

      # Serializes one column value following the protocol's partition value rules.
      private def format(col : Arrow::ColumnArray, i : Int32) : String?
        return nil if col.null?(i)
        case col
        when Arrow::Utf8ViewArray
          s = String.new(col.raw_bytes(i))
          s.empty? ? nil : s
        when Arrow::BooleanArray                      then col.raw_value(i).to_s
        when Arrow::Float32Array, Arrow::Float64Array then col.values_ptr[i].to_s
        when Arrow::Decimal128Array                   then format_decimal(col.values_ptr[i], col.data_type.decimal_scale.to_i32)
        when Arrow::Int32Array
          v = col.values_ptr[i]
          col.data_type.kind.date32? ? format_date(v) : v.to_s
        when Arrow::Int64Array
          v = col.values_ptr[i]
          col.data_type.kind.timestamp? ? format_timestamp(v, col.data_type) : v.to_s
        when Arrow::Int8Array, Arrow::Int16Array, Arrow::UInt8Array, Arrow::UInt16Array, Arrow::UInt32Array, Arrow::UInt64Array
          col.values_ptr[i].to_s
        else
          raise Arrow::UnsupportedError.new("Delta tables cannot be partitioned by #{col.data_type}")
        end
      ensure
        Arrow.keep_alive(col)
      end

      private def format_date(days : Int32) : String
        date = Sql::Temporal.date(days.to_i64)
        # Other engines disagree on how to write other years.
        raise Arrow::UnsupportedError.new("Delta partition values cannot represent the year #{date.year}") unless 0 <= date.year <= 9999
        Sql::Temporal.format_date(days.to_i64)
      end

      # Points in time are written as ISO 8601 asks for, local times with a blank.
      private def format_timestamp(value : Int64, type : Arrow::DataType) : String
        per_second = Delta.units_per_second(type)
        seconds = value // per_second
        nanos = (value % per_second) * (1_000_000_000_i64 // per_second)
        unless nanos.divisible_by?(1_000)
          raise Arrow::UnsupportedError.new("Delta partition values cannot represent sub-microsecond timestamps")
        end
        clock = {seconds % 86_400 // 3600, seconds // 60 % 60, seconds % 60}.join(':', &.to_s.rjust(2, '0'))
        "#{format_date((seconds // 86_400).clamp(Int32::MIN, Int32::MAX).to_i32)}#{type.timezone ? 'T' : ' '}#{clock}.#{(nanos // 1_000).to_s.rjust(6, '0')}#{"Z" if type.timezone}"
      end

      private def format_decimal(value : Int128, scale : Int32) : String
        return value.to_s if scale <= 0
        digits = value.abs.to_s.rjust(scale + 1, '0')
        "#{"-" if value < 0}#{digits[0...-scale]}.#{digits[-scale..]}"
      end
    end

    # :nodoc:
    def self.units_per_second(type : Arrow::DataType) : Int64
      case type.time_unit
      when Arrow::TimeUnit::Second      then 1_i64
      when Arrow::TimeUnit::Millisecond then 1_000_i64
      when Arrow::TimeUnit::Microsecond then 1_000_000_i64
      else                                   1_000_000_000_i64
      end
    end
  end
end
