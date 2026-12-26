require "arrow-parquet"
require "./errors"
require "./actions"

module Arrow
  module Delta
    # :nodoc:
    # Durations and sizes as table properties spell them.
    module Properties
      extend self

      private UNITS = {
        "week" => 7.days, "day" => 1.day, "hour" => 1.hour, "minute" => 1.minute,
        "second" => 1.second, "millisecond" => 1.millisecond, "microsecond" => 1.microsecond,
      }

      # Parses intervals such as `interval 1 week` or `36 hours`.
      def duration?(text : String) : Time::Span?
        words = text.downcase.split
        words.shift if words.first? == "interval"
        return if words.empty? || words.size.odd?
        total = Time::Span::ZERO
        words.each_slice(2) do |(count, unit)|
          number = count.to_i64? || return
          total += (UNITS[unit.rchop('s')]? || return) * number
        end
        total
      rescue OverflowError
        nil
      end

      # Parses sizes such as `134217728`, `128mb`, or `1 GB`.
      def bytes?(text : String) : Int64?
        m = text.downcase.match(/\A\s*([0-9]+)\s*(b|kb?|mb?|gb?|tb?)?\s*\z/) || return
        factor = case m[2]?.try(&.[0])
                 when 'k' then 1_i64 << 10
                 when 'm' then 1_i64 << 20
                 when 'g' then 1_i64 << 30
                 when 't' then 1_i64 << 40
                 else          1_i64
                 end
        m[1].to_i64 * factor
      rescue ArgumentError | OverflowError
        nil
      end

      # How long removed data files stay.
      def retention(metadata : MetadataAction?) : Time::Span
        interval(metadata, "delta.deletedFileRetentionDuration") || 7.days
      end

      # How long log files stay.
      def log_retention(metadata : MetadataAction?) : Time::Span
        interval(metadata, "delta.logRetentionDuration") || 30.days
      end

      # Version and time from which on a table that existed before has in-commit timestamps.
      def in_commit_timestamps_since(metadata : MetadataAction?) : {Int64, Int64}?
        return unless metadata && metadata.enabled?("delta.enableInCommitTimestamps")
        version = metadata.configuration["delta.inCommitTimestampEnablementVersion"]?.try(&.to_i64?)
        timestamp = metadata.configuration["delta.inCommitTimestampEnablementTimestamp"]?.try(&.to_i64?)
        {version, timestamp} if version && timestamp
      end

      private def interval(metadata : MetadataAction?, key : String) : Time::Span?
        text = metadata.try(&.configuration[key]?) || return
        duration?(text) || raise Error.new("Table property #{key} is not an interval: #{text.inspect}")
      end

      # How data files and checkpoints are written unless the caller says so.
      def writer_options(metadata : MetadataAction?) : Arrow::Parquet::WriterOptions
        configuration = metadata.try(&.configuration)
        name = configuration.try(&.["delta.parquet.compression.codec"]?) || "zstd"
        codec = case name.downcase
                when "zstd"                 then Arrow::Parquet::Compression::Zstd
                when "snappy"               then Arrow::Parquet::Compression::Snappy
                when "gzip"                 then Arrow::Parquet::Compression::Gzip
                when "lz4", "lz4_raw"       then Arrow::Parquet::Compression::Lz4Raw
                when "none", "uncompressed" then Arrow::Parquet::Compression::Uncompressed
                else                             raise Arrow::UnsupportedError.new("Table property delta.parquet.compression.codec names an unsupported codec: #{name.inspect}")
                end
        format = configuration.try(&.["delta.parquet.format.version"]?) || "1.0.0"
        unless format == "1.0.0" || format.matches?(/\A2\.[0-9]+\.[0-9]+\z/)
          raise Error.new("Table property delta.parquet.format.version must be 1.0.0 or 2.x.x, not #{format.inspect}")
        end
        Arrow::Parquet::WriterOptions.new(compression: codec, data_page_version: format.starts_with?('2') ? 2 : 1)
      end
    end
  end
end
