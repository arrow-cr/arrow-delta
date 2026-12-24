require "json"
require "uuid"
require "./errors"
require "./schema_codec"

module Arrow
  module Delta
    # Canonical Delta Lake partition value map (`Hash(String, String?)`) preserving
    # SQL `NULL` partition values as `nil` (distinct from the literal string `"null"`).
    alias PartitionValues = Hash(String, String?)

    # Convenience union accepted by Delta write APIs (`DeltaLog`, `DeltaTable`,
    # `AddAction`) before normalizing to `PartitionValues`.
    alias PartitionValuesInput = Hash(String, String?) | Hash(String, String) | Hash(String, Nil)

    # Normalizes any `PartitionValuesInput` into a `PartitionValues` (`Hash(String, String?)`).
    def self.normalize_partition_values(
      pv : PartitionValuesInput,
      dup : Bool = false,
    ) : PartitionValues
      case pv
      when Hash(String, String?)
        dup ? pv.dup : pv
      else
        out = Hash(String, String?).new(initial_capacity: pv.size)
        pv.each { |k, v| out[k] = v }
        out
      end
    end

    # Storage format descriptor inside a Delta `MetadataAction`.
    #
    # ```
    # fmt = Arrow::Delta::Format.new("parquet", {"compression" => "zstd"})
    # fmt.provider # => "parquet"
    # ```
    struct Format
      # Storage format provider name (typically `"parquet"`).
      getter provider : String

      # Key-value format options stored alongside the provider.
      getter options : Hash(String, String)

      # Creates a `Format` descriptor with the given `provider` and `options`.
      def initialize(
        @provider : String = "parquet",
        @options : Hash(String, String) = {} of String => String,
      )
      end

      # Returns `true` if `other` has the same `#provider` and `#options`.
      def ==(other : Format) : Bool
        @provider == other.provider && @options == other.options
      end
    end

    # Pointer file stored at `_delta_log/_last_checkpoint` identifying the most
    # recent Parquet checkpoint version and action count.
    #
    # ```
    # lc = Arrow::Delta::LastCheckpoint.new(version: 10_i64, size: 42_i64)
    # parsed = Arrow::Delta::LastCheckpoint.parse(lc.to_json)
    # parsed.try(&.version) # => 10_i64
    # ```
    struct LastCheckpoint
      # Delta transaction log version materialized by the checkpoint.
      getter version : Int64

      # Total number of actions recorded in the checkpoint.
      getter size : Int64

      # Optional number of multi-part checkpoint files (`nil` for single-file checkpoints).
      getter parts : Int32?

      # Creates a new `LastCheckpoint` descriptor for `version`, action count `size`,
      # and optional multi-part file count `parts`.
      def initialize(@version : Int64, @size : Int64, @parts : Int32? = nil)
      end

      # Serializes this pointer into the JSON format written to `_delta_log/_last_checkpoint`.
      def to_json : String
        JSON.build do |json|
          json.object do
            json.field "version", @version
            json.field "size", @size
            if p = @parts
              json.field "parts", p
            end
          end
        end
      end

      # Parses the JSON contents of `_delta_log/_last_checkpoint`.
      # Returns `nil` if `raw` is invalid JSON or lacks required `version`/`size` fields.
      def self.parse(raw : String) : LastCheckpoint?
        parser = JSON::PullParser.new(raw)
        return nil unless parser.kind.begin_object?
        ver : Int64? = nil
        sz : Int64? = nil
        parts : Int32? = nil
        parser.read_object do |key|
          case key
          when "version"
            ver = parser.kind.int? ? parser.read_int : (parser.skip; nil)
          when "size"
            sz = parser.kind.int? ? parser.read_int : (parser.skip; nil)
          when "parts"
            parts = parser.kind.int? ? parser.read_int.to_i32 : (parser.skip; nil)
          else
            parser.skip
          end
        end
        return nil unless ver && sz
        new(version: ver, size: sz, parts: parts)
      rescue JSON::ParseException
        nil
      end
    end

    # Base class for Delta Lake transaction log actions (`protocol`, `metaData`,
    # `add`, `remove`, `commitInfo`).
    #
    # ```
    # action = Arrow::Delta::ProtocolAction.new(1, 2)
    # line = action.to_json_line
    # decoded = Arrow::Delta::DeltaAction.parse_line(line)
    # decoded.try(&.action_type) # => "protocol"
    # ```
    abstract class DeltaAction
      # Returns the Delta log JSON envelope key for this action
      # (`"protocol"`, `"metaData"`, `"add"`, `"remove"`, or `"commitInfo"`).
      abstract def action_type : String

      # Serializes this action as a single-line NDJSON object suitable for
      # writing into a Delta commit file (`_delta_log/00000000000000000000.json`).
      abstract def to_json_line : String

      # Parses a single NDJSON line from a Delta commit file into a concrete
      # `DeltaAction` subclass. Returns `nil` for blank lines or unrecognized
      # auxiliary actions (such as `txn` or `cdc`). Raises `Error` on invalid JSON.
      #
      # ```
      # action = Arrow::Delta::DeltaAction.parse_line(%({"protocol":{"minReaderVersion":1,"minWriterVersion":2}}))
      # action.is_a?(Arrow::Delta::ProtocolAction) # => true
      # ```
      def self.parse_line(line : String) : DeltaAction?
        parse_line_bytes(line.to_slice, skip_commit_info: false)
      end

      # Fast zero-lexer byte-slice parser for Delta NDJSON lines (`add` & `remove`
      # on the hot path via `Arrow::Dataset::FastJson`, with automatic fallback
      # to `JSON::PullParser` for `protocol`/`metaData`/`commitInfo` or complex JSON).
      def self.parse_line_bytes(bytes : Bytes, skip_commit_info : Bool = false) : DeltaAction?
        ptr = bytes.to_unsafe
        len = bytes.size
        i = Arrow::Dataset::FastJson.skip_ws(ptr, 0, len)
        return nil if i >= len

        unless ptr[i] == '{'.ord.to_u8
          raise Error.new("Invalid Delta log entry (expected JSON object): #{String.new(bytes).strip.inspect}")
        end

        j = Arrow::Dataset::FastJson.skip_ws(ptr, i + 1, len)
        return nil if j < len && ptr[j] == '}'.ord.to_u8

        if key_span = Arrow::Dataset::FastJson.read_key_span(ptr, j, len)
          ks, klen, after_key = key_span
          # Skip commitInfo on intermediate commits during snapshot replay
          if skip_commit_info && Arrow::Dataset::FastJson.match_key?(ptr, ks, klen, "commitInfo")
            return nil
          end
          # Fast path for `add` (the 99% action in Delta logs)
          if Arrow::Dataset::FastJson.match_key?(ptr, ks, klen, "add")
            if act = try_parse_add_fast(ptr, after_key, len)
              return act
            end
          elsif Arrow::Dataset::FastJson.match_key?(ptr, ks, klen, "remove")
            if act = try_parse_remove_fast(ptr, after_key, len)
              return act
            end
          end
        end

        parse_line_pull(String.new(bytes))
      end

      # Fast byte-pointer parser for `{"add":{...}}`. Returns `nil` to fall back
      # to `JSON::PullParser` on any unexpected syntax or error.
      private def self.try_parse_add_fast(ptr : Pointer(UInt8), pos : Int32, len : Int32) : AddAction?
        fj = Arrow::Dataset::FastJson
        i = fj.skip_ws(ptr, pos, len)
        return nil unless i < len && ptr[i] == ':'.ord.to_u8
        i = fj.skip_ws(ptr, i + 1, len)
        return nil unless i < len && ptr[i] == '{'.ord.to_u8
        i += 1

        path : String? = nil
        size : Int64? = nil
        mod_time = 0_i64
        data_change = true
        pvals : PartitionValues? = nil
        stats : String? = nil

        while i < len
          i = fj.skip_ws(ptr, i, len)
          return nil if i >= len
          if ptr[i] == '}'.ord.to_u8
            i += 1
            break
          end
          if ptr[i] == ','.ord.to_u8
            i = fj.skip_ws(ptr, i + 1, len)
          end

          key_span = fj.read_key_span(ptr, i, len)
          return nil unless key_span
          ks, klen, i = key_span
          i = fj.skip_ws(ptr, i, len)
          return nil unless i < len && ptr[i] == ':'.ord.to_u8
          i = fj.skip_ws(ptr, i + 1, len)
          return nil if i >= len

          if fj.match_key?(ptr, ks, klen, "path")
            res = fj.read_string(ptr, i, len)
            return nil unless res
            path, i = res
          elsif fj.match_key?(ptr, ks, klen, "size")
            res = fj.read_i64(ptr, i, len)
            return nil unless res
            size, i = res
          elsif fj.match_key?(ptr, ks, klen, "modificationTime")
            res = fj.read_i64(ptr, i, len)
            return nil unless res
            mod_time, i = res
          elsif fj.match_key?(ptr, ks, klen, "dataChange")
            res = fj.read_bool(ptr, i, len)
            return nil unless res
            data_change, i = res
          elsif fj.match_key?(ptr, ks, klen, "stats")
            st, ni, ok = fj.read_nullable_string(ptr, i, len)
            return nil unless ok
            stats = st
            i = ni
          elsif fj.match_key?(ptr, ks, klen, "partitionValues")
            res = fj.read_string_map(ptr, i, len)
            return nil unless res
            pvals, i = res
          else
            # Unknown field: skip cleanly or fall back
            ni = fj.skip_value(ptr, i, len)
            return nil unless ni
            i = ni
          end
        end

        i = fj.skip_ws(ptr, i, len)
        return nil unless i < len && ptr[i] == '}'.ord.to_u8
        i = fj.skip_ws(ptr, i + 1, len)
        return nil unless i == len

        return nil unless path && size
        AddAction.new(
          path: path,
          size: size,
          modification_time: mod_time,
          data_change: data_change,
          partition_values: pvals || {} of String => String?,
          stats: stats,
        )
      end

      private def self.try_parse_remove_fast(ptr : Pointer(UInt8), pos : Int32, len : Int32) : RemoveAction?
        fj = Arrow::Dataset::FastJson
        i = fj.skip_ws(ptr, pos, len)
        return nil unless i < len && ptr[i] == ':'.ord.to_u8
        i = fj.skip_ws(ptr, i + 1, len)
        return nil unless i < len && ptr[i] == '{'.ord.to_u8
        i += 1

        path : String? = nil
        del_ts = 0_i64
        data_change = true

        while i < len
          i = fj.skip_ws(ptr, i, len)
          return nil if i >= len
          if ptr[i] == '}'.ord.to_u8
            i += 1
            break
          end
          if ptr[i] == ','.ord.to_u8
            i = fj.skip_ws(ptr, i + 1, len)
          end

          key_span = fj.read_key_span(ptr, i, len)
          return nil unless key_span
          ks, klen, i = key_span
          i = fj.skip_ws(ptr, i, len)
          return nil unless i < len && ptr[i] == ':'.ord.to_u8
          i = fj.skip_ws(ptr, i + 1, len)
          return nil if i >= len

          if fj.match_key?(ptr, ks, klen, "path")
            res = fj.read_string(ptr, i, len)
            return nil unless res
            path, i = res
          elsif fj.match_key?(ptr, ks, klen, "deletionTimestamp")
            res = fj.read_i64(ptr, i, len)
            return nil unless res
            del_ts, i = res
          elsif fj.match_key?(ptr, ks, klen, "dataChange")
            res = fj.read_bool(ptr, i, len)
            return nil unless res
            data_change, i = res
          else
            ni = fj.skip_value(ptr, i, len)
            return nil unless ni
            i = ni
          end
        end

        i = fj.skip_ws(ptr, i, len)
        return nil unless i < len && ptr[i] == '}'.ord.to_u8
        i = fj.skip_ws(ptr, i + 1, len)
        return nil unless i == len

        return nil unless path
        RemoveAction.new(path: path, deletion_timestamp: del_ts, data_change: data_change)
      end

      private def self.parse_line_pull(line : String) : DeltaAction?
        return nil if line.blank?

        parser = JSON::PullParser.new(line)
        unless parser.kind.begin_object?
          raise Error.new("Invalid Delta log entry (expected JSON object): #{line.strip.inspect}")
        end

        result : DeltaAction? = nil
        parser.read_object do |key|
          if result
            parser.skip
            next
          end
          case key
          when "add"
            if parser.kind.begin_object?
              result = parse_add(parser)
            else
              parser.skip
            end
          when "remove"
            if parser.kind.begin_object?
              result = parse_remove(parser)
            else
              parser.skip
            end
          when "commitInfo"
            if parser.kind.begin_object?
              result = parse_commit_info(parser)
            else
              parser.skip
            end
          when "protocol"
            if parser.kind.begin_object?
              result = parse_protocol(parser)
            else
              parser.skip
            end
          when "metaData"
            if parser.kind.begin_object?
              result = parse_metadata(parser)
            else
              parser.skip
            end
          else
            # Ignore optional auxiliary actions such as `txn`, `cdc`, `domainMetadata`.
            parser.skip
          end
        end
        result
      rescue ex : JSON::ParseException | KeyError
        raise Error.new("Failed to parse Delta log action: #{ex.message}")
      end

      private def self.read_string_map(parser : JSON::PullParser) : Hash(String, String)
        map = Hash(String, String).new
        return map unless parser.kind.begin_object?
        parser.read_object do |k|
          case parser.kind
          when .string?
            map[k] = parser.read_string
          when .null?
            parser.read_null
          else
            map[k] = parser.read_raw
          end
        end
        map
      end

      private def self.read_nullable_string_map(parser : JSON::PullParser) : PartitionValues
        map = Hash(String, String?).new
        return map unless parser.kind.begin_object?
        parser.read_object do |k|
          case parser.kind
          when .string?
            map[k] = parser.read_string
          when .null?
            parser.read_null
            map[k] = nil
          else
            map[k] = parser.read_raw
          end
        end
        map
      end

      private def self.parse_protocol(parser : JSON::PullParser) : ProtocolAction
        min_r = 1
        min_w = 2
        parser.read_object do |k|
          case k
          when "minReaderVersion"
            min_r = parser.kind.int? ? parser.read_int.to_i32 : (parser.skip; 1)
          when "minWriterVersion"
            min_w = parser.kind.int? ? parser.read_int.to_i32 : (parser.skip; 2)
          else
            parser.skip
          end
        end
        ProtocolAction.new(min_reader_version: min_r, min_writer_version: min_w)
      end

      private def self.parse_metadata(parser : JSON::PullParser) : MetadataAction
        id : String? = nil
        schema_string = ""
        provider = "parquet"
        fmt_opts = {} of String => String
        name : String? = nil
        description : String? = nil
        part_cols = [] of String
        config = {} of String => String
        created_time : Int64? = nil

        parser.read_object do |k|
          case k
          when "id"
            id = parser.read_string_or_null
          when "schemaString"
            schema_string = parser.read_string_or_null || ""
          when "name"
            name = parser.read_string_or_null
          when "description"
            description = parser.read_string_or_null
          when "createdTime"
            created_time = parser.kind.int? ? parser.read_int : (parser.skip; nil)
          when "format"
            if parser.kind.begin_object?
              parser.read_object do |fk|
                case fk
                when "provider"
                  provider = parser.read_string_or_null || "parquet"
                when "options"
                  if parser.kind.begin_object?
                    fmt_opts = read_string_map(parser)
                  else
                    parser.skip
                  end
                else
                  parser.skip
                end
              end
            else
              parser.skip
            end
          when "partitionColumns"
            if parser.kind.begin_array?
              parser.read_array do
                if parser.kind.string?
                  part_cols << parser.read_string
                else
                  parser.skip
                end
              end
            else
              parser.skip
            end
          when "configuration"
            if parser.kind.begin_object?
              config = read_string_map(parser)
            else
              parser.skip
            end
          else
            parser.skip
          end
        end

        MetadataAction.new(
          id: id || UUID.random.to_s,
          schema_string: schema_string,
          format: Format.new(provider, fmt_opts),
          name: name,
          description: description,
          partition_columns: part_cols,
          configuration: config,
          created_time: created_time,
        )
      end

      private def self.parse_add(parser : JSON::PullParser) : AddAction
        path : String? = nil
        size : Int64? = nil
        mod_time = 0_i64
        data_change = true
        pvals : PartitionValues? = nil
        stats : String? = nil

        parser.read_object do |k|
          case k
          when "path"
            path = parser.read_string
          when "size"
            size = parser.read_int
          when "modificationTime"
            mod_time = parser.kind.int? ? parser.read_int : (parser.skip; 0_i64)
          when "dataChange"
            data_change = parser.kind.bool? ? parser.read_bool : (parser.skip; true)
          when "partitionValues"
            if parser.kind.begin_object?
              pvals = read_nullable_string_map(parser)
            else
              parser.skip
            end
          when "stats"
            stats = parser.kind.string? ? parser.read_string : (parser.skip; nil)
          else
            parser.skip
          end
        end

        raise KeyError.new("Missing required 'path' in Delta add action") unless path
        raise KeyError.new("Missing required 'size' in Delta add action") unless size

        AddAction.new(
          path: path,
          size: size,
          modification_time: mod_time,
          data_change: data_change,
          partition_values: pvals || {} of String => String?,
          stats: stats,
        )
      end

      private def self.parse_remove(parser : JSON::PullParser) : RemoveAction
        path : String? = nil
        del_ts = 0_i64
        data_change = true

        parser.read_object do |k|
          case k
          when "path"
            path = parser.read_string
          when "deletionTimestamp"
            del_ts = parser.kind.int? ? parser.read_int : (parser.skip; 0_i64)
          when "dataChange"
            data_change = parser.kind.bool? ? parser.read_bool : (parser.skip; true)
          else
            parser.skip
          end
        end

        raise KeyError.new("Missing required 'path' in Delta remove action") unless path

        RemoveAction.new(
          path: path,
          deletion_timestamp: del_ts,
          data_change: data_change,
        )
      end

      private def self.parse_commit_info(parser : JSON::PullParser) : CommitInfo
        operation = "UNKNOWN"
        timestamp = 0_i64
        op_params : Hash(String, String)? = nil
        read_version : Int64? = nil
        isolation_level : String? = nil
        is_blind_append : Bool? = nil
        engine_info : String? = nil
        op_metrics : Hash(String, String)? = nil

        parser.read_object do |k|
          case k
          when "operation"
            operation = parser.read_string_or_null || "UNKNOWN"
          when "timestamp"
            timestamp = parser.kind.int? ? parser.read_int : (parser.skip; 0_i64)
          when "operationParameters"
            if parser.kind.begin_object?
              op_params = read_string_map(parser)
            else
              parser.skip
            end
          when "readVersion"
            read_version = parser.kind.int? ? parser.read_int : (parser.skip; nil)
          when "isolationLevel"
            isolation_level = parser.read_string_or_null
          when "isBlindAppend"
            is_blind_append = parser.kind.bool? ? parser.read_bool : (parser.skip; nil)
          when "engineInfo"
            engine_info = parser.read_string_or_null
          when "operationMetrics"
            if parser.kind.begin_object?
              op_metrics = read_string_map(parser)
            else
              parser.skip
            end
          else
            parser.skip
          end
        end

        CommitInfo.new(
          operation: operation,
          timestamp: timestamp,
          operation_parameters: op_params || {} of String => String,
          read_version: read_version,
          isolation_level: isolation_level,
          is_blind_append: is_blind_append,
          engine_info: engine_info,
          operation_metrics: op_metrics || {} of String => String,
        )
      end
    end

    # Delta `protocol` action specifying minimum reader and writer protocol versions.
    #
    # ```
    # proto = Arrow::Delta::ProtocolAction.new(min_reader_version: 1, min_writer_version: 2)
    # proto.to_json_line
    # ```
    class ProtocolAction < DeltaAction
      # Minimum Delta Lake reader protocol version required to read this table.
      getter min_reader_version : Int32

      # Minimum Delta Lake writer protocol version required to write to this table.
      getter min_writer_version : Int32

      # Creates a `ProtocolAction` with `min_reader_version` and `min_writer_version`.
      def initialize(@min_reader_version : Int32 = 1, @min_writer_version : Int32 = 2)
      end

      # Returns `"protocol"`.
      def action_type : String
        "protocol"
      end

      # Returns `true` if `other` specifies identical reader and writer versions.
      def ==(other : ProtocolAction) : Bool
        @min_reader_version == other.min_reader_version &&
          @min_writer_version == other.min_writer_version
      end

      # Serializes this protocol action to a single NDJSON line.
      def to_json_line : String
        JSON.build do |json|
          json.object do
            json.field "protocol" do
              json.object do
                json.field "minReaderVersion", @min_reader_version
                json.field "minWriterVersion", @min_writer_version
              end
            end
          end
        end
      end
    end

    # Delta `metaData` action storing table ID, Spark StructType `schema_string`,
    # storage format, partition columns, and table configuration properties.
    #
    # ```
    # schema = Arrow::Schema.new([Arrow::Field.new("id", Arrow::DataType.int64, nullable: false)])
    # meta = Arrow::Delta::MetadataAction.from_schema(schema, name: "events", partition_columns: ["dt"])
    # meta.schema.field_names # => ["id"]
    # ```
    class MetadataAction < DeltaAction
      # Unique UUID identifying the Delta table.
      getter id : String

      # Spark StructType JSON representation of the table schema (`schemaString`).
      getter schema_string : String

      # Storage format descriptor (defaults to Parquet).
      getter format : Format

      # Optional user-assigned table name.
      getter name : String?

      # Optional human-readable table description.
      getter description : String?

      # Ordered list of column names used to partition data files.
      getter partition_columns : Array(String)

      # Table-level Delta configuration key-value properties.
      getter configuration : Hash(String, String)

      # Table creation timestamp in Unix epoch milliseconds, if recorded.
      getter created_time : Int64?

      # Creates a `MetadataAction` from raw Delta metadata fields.
      def initialize(
        @id : String = UUID.random.to_s,
        @schema_string : String = "",
        @format : Format = Format.new,
        @name : String? = nil,
        @description : String? = nil,
        @partition_columns : Array(String) = [] of String,
        @configuration : Hash(String, String) = {} of String => String,
        @created_time : Int64? = Time.utc.to_unix_ms,
      )
      end

      # Returns `"metaData"`.
      def action_type : String
        "metaData"
      end

      # Builds a `MetadataAction` by encoding `schema` via `DeltaSchemaCodec.to_delta_json`.
      #
      # ```
      # meta = Arrow::Delta::MetadataAction.from_schema(schema, name: "orders")
      # ```
      def self.from_schema(
        schema : Arrow::Schema,
        id : String = UUID.random.to_s,
        format : Format = Format.new,
        name : String? = nil,
        description : String? = nil,
        partition_columns : Array(String) = [] of String,
        configuration : Hash(String, String) = {} of String => String,
      ) : MetadataAction
        new(
          id: id,
          schema_string: DeltaSchemaCodec.to_delta_json(schema),
          format: format,
          name: name,
          description: description,
          partition_columns: partition_columns,
          configuration: configuration,
        )
      end

      # Decodes `#schema_string` into an `Arrow::Schema` via `DeltaSchemaCodec.from_delta_json`.
      def schema : Arrow::Schema
        DeltaSchemaCodec.from_delta_json(@schema_string)
      end

      # Serializes this metadata action to a single NDJSON line.
      def to_json_line : String
        JSON.build do |json|
          json.object do
            json.field "metaData" do
              json.object do
                json.field "id", @id
                if n = @name
                  json.field "name", n
                end
                if d = @description
                  json.field "description", d
                end
                json.field "format" do
                  json.object do
                    json.field "provider", @format.provider
                    json.field "options" do
                      json.object do
                        @format.options.each { |k, v| json.field k, v }
                      end
                    end
                  end
                end
                json.field "schemaString", @schema_string
                json.field "partitionColumns" do
                  json.array do
                    @partition_columns.each { |c| json.string c }
                  end
                end
                json.field "configuration" do
                  json.object do
                    @configuration.each { |k, v| json.field k, v }
                  end
                end
                if ct = @created_time
                  json.field "createdTime", ct
                end
              end
            end
          end
        end
      end
    end

    # Delta `add` action registering a Parquet data file in the table snapshot.
    #
    # ```
    # add = Arrow::Delta::AddAction.new(
    #   path: "region=us-east/part-00001.parquet",
    #   size: 4096_i64,
    #   partition_values: {"region" => "us-east"} of String => String?,
    # )
    # add.to_json_line
    # ```
    class AddAction < DeltaAction
      # Relative path of the Parquet data file under the table root.
      getter path : String

      # Size of the Parquet data file in bytes.
      getter size : Int64

      # Last modification timestamp in Unix epoch milliseconds.
      getter modification_time : Int64

      # Returns `true` if adding this file represents a logical data change
      # (as opposed to a pure physical reorganization such as compaction).
      getter? data_change : Bool

      # Partition column name-to-value map (`nil` denotes a SQL `NULL` partition value).
      getter partition_values : PartitionValues

      # Optional JSON-encoded `DeltaFileStats` payload (`numRecords`, `minValues`, `maxValues`, `nullCount`).
      getter stats : String?

      # Creates a new `AddAction` registering a Parquet file at `path` with byte `size`.
      def initialize(
        @path : String,
        @size : Int64,
        @modification_time : Int64 = Time.utc.to_unix_ms,
        @data_change : Bool = true,
        partition_values : PartitionValuesInput = {} of String => String?,
        @stats : String? = nil,
      )
        @partition_values = Delta.normalize_partition_values(partition_values)
      end

      # Returns `"add"`.
      def action_type : String
        "add"
      end

      # Serializes this `add` action to a single NDJSON line.
      def to_json_line : String
        JSON.build do |json|
          json.object do
            json.field "add" do
              json.object do
                json.field "path", @path
                json.field "partitionValues" do
                  json.object do
                    @partition_values.each { |k, v| json.field k, v }
                  end
                end
                json.field "size", @size
                json.field "modificationTime", @modification_time
                json.field "dataChange", @data_change
                if st = @stats
                  json.field "stats", st
                end
              end
            end
          end
        end
      end
    end

    # Delta `remove` action tombstoning an existing Parquet data file.
    #
    # ```
    # remove = Arrow::Delta::RemoveAction.new(path: "part-00000.parquet")
    # remove.to_json_line
    # ```
    class RemoveAction < DeltaAction
      # Relative path of the tombstoned Parquet data file under the table root.
      getter path : String

      # Deletion timestamp in Unix epoch milliseconds (used by `DeltaLog#vacuum`).
      getter deletion_timestamp : Int64

      # Returns `true` if removing this file represents a logical data change.
      getter? data_change : Bool

      # Creates a new `RemoveAction` tombstoning `path`.
      def initialize(
        @path : String,
        @deletion_timestamp : Int64 = Time.utc.to_unix_ms,
        @data_change : Bool = true,
      )
      end

      # Returns `"remove"`.
      def action_type : String
        "remove"
      end

      # Serializes this `remove` action to a single NDJSON line.
      def to_json_line : String
        JSON.build do |json|
          json.object do
            json.field "remove" do
              json.object do
                json.field "path", @path
                json.field "deletionTimestamp", @deletion_timestamp
                json.field "dataChange", @data_change
              end
            end
          end
        end
      end
    end

    # Delta `commitInfo` action recording provenance metadata for a commit.
    #
    # ```
    # info = Arrow::Delta::CommitInfo.new(
    #   operation: "WRITE",
    #   operation_parameters: {"mode" => "Append"},
    #   read_version: 0_i64,
    #   is_blind_append: true,
    # )
    # info.to_json_line
    # ```
    class CommitInfo < DeltaAction
      # High-level Delta operation name (e.g., `"CREATE TABLE"`, `"WRITE"`, `"DELETE"`).
      getter operation : String

      # Commit timestamp in Unix epoch milliseconds.
      getter timestamp : Int64

      # Operation-specific parameter key-value map (e.g., `{"mode" => "Append"}`).
      getter operation_parameters : Hash(String, String)

      # Table version read as the baseline for this commit, if any.
      getter read_version : Int64?

      # Transaction isolation level recorded for the commit (defaults to `"Serializable"`).
      getter isolation_level : String?

      # Whether this commit appended files without reading prior data, if known.
      getter is_blind_append : Bool?

      # Engine identifier string (defaults to `"arrow-delta/#{VERSION}"`).
      getter engine_info : String?

      # Optional operation metrics key-value map recorded for the commit.
      getter operation_metrics : Hash(String, String)

      # Creates a new `CommitInfo` action describing `operation` and its provenance.
      def initialize(
        @operation : String,
        @timestamp : Int64 = Time.utc.to_unix_ms,
        @operation_parameters : Hash(String, String) = {} of String => String,
        @read_version : Int64? = nil,
        @isolation_level : String? = "Serializable",
        @is_blind_append : Bool? = nil,
        @engine_info : String? = "arrow-delta/#{VERSION}",
        @operation_metrics : Hash(String, String) = {} of String => String,
      )
      end

      # Returns `"commitInfo"`.
      def action_type : String
        "commitInfo"
      end

      # Serializes this `commitInfo` action to a single NDJSON line.
      def to_json_line : String
        JSON.build do |json|
          json.object do
            json.field "commitInfo" do
              json.object do
                json.field "timestamp", @timestamp
                json.field "operation", @operation
                unless @operation_parameters.empty?
                  json.field "operationParameters" do
                    json.object do
                      @operation_parameters.each { |k, v| json.field k, v }
                    end
                  end
                end
                if rv = @read_version
                  json.field "readVersion", rv
                end
                if iso = @isolation_level
                  json.field "isolationLevel", iso
                end
                if ba = @is_blind_append
                  json.field "isBlindAppend", ba
                end
                if ei = @engine_info
                  json.field "engineInfo", ei
                end
                unless @operation_metrics.empty?
                  json.field "operationMetrics" do
                    json.object do
                      @operation_metrics.each { |k, v| json.field k, v }
                    end
                  end
                end
              end
            end
          end
        end
      end
    end
  end
end
