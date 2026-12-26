require "json"
require "uuid"
require "./errors"
require "./schema_codec"
require "./deletion_vector"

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
        # The protocol serializes a null partition value of any type as "".
        if pv.each_value.any?(&.try(&.empty?))
          pv.transform_values { |v| v.try(&.empty?) ? nil : v }
        else
          dup ? pv.dup : pv
        end
      else
        out = Hash(String, String?).new(initial_capacity: pv.size)
        pv.each { |k, v| out[k] = v.try(&.empty?) ? nil : v }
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

      # Optional total size of the checkpoint in bytes.
      getter size_in_bytes : Int64?

      # Optional number of active files recorded in the checkpoint.
      getter add_files : Int64?

      # Creates a new `LastCheckpoint` descriptor for `version`, action count `size`,
      # and optional multi-part file count `parts`.
      def initialize(@version : Int64, @size : Int64, @parts : Int32? = nil, @size_in_bytes : Int64? = nil, @add_files : Int64? = nil)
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
            if bytes = @size_in_bytes
              json.field "sizeInBytes", bytes
            end
            if adds = @add_files
              json.field "numOfAddFiles", adds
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
        bytes : Int64? = nil
        adds : Int64? = nil
        parser.read_object do |key|
          case key
          when "version"
            ver = parser.kind.int? ? parser.read_int : (parser.skip; nil)
          when "size"
            sz = parser.kind.int? ? parser.read_int : (parser.skip; nil)
          when "parts"
            parts = parser.kind.int? ? parser.read_int.clamp(Int32::MIN, Int32::MAX).to_i32 : (parser.skip; nil)
          when "sizeInBytes"
            bytes = parser.kind.int? ? parser.read_int : (parser.skip; nil)
          when "numOfAddFiles"
            adds = parser.kind.int? ? parser.read_int : (parser.skip; nil)
          else
            parser.skip
          end
        end
        return nil unless ver && sz
        new(version: ver, size: sz, parts: parts, size_in_bytes: bytes, add_files: adds)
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
        action = parse_line_bytes(line.to_slice, skip_commit_info: false)
        action.is_a?(TxnAction | SidecarAction | DomainMetadataAction | CdcAction | CheckpointMetadataAction) ? nil : action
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
        tags : PartitionValues? = nil
        base_row_id : Int64? = nil
        row_commit_version : Int64? = nil
        clustering_provider : String? = nil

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
          elsif fj.match_key?(ptr, ks, klen, "baseRowId") && ptr[i] != 'n'.ord.to_u8
            res = fj.read_i64(ptr, i, len)
            return nil unless res
            base_row_id, i = res
          elsif fj.match_key?(ptr, ks, klen, "defaultRowCommitVersion") && ptr[i] != 'n'.ord.to_u8
            res = fj.read_i64(ptr, i, len)
            return nil unless res
            row_commit_version, i = res
          elsif fj.match_key?(ptr, ks, klen, "tags") && ptr[i] == '{'.ord.to_u8
            res = fj.read_string_map(ptr, i, len)
            return nil unless res
            tags, i = res
          elsif fj.match_key?(ptr, ks, klen, "clusteringProvider") && ptr[i] == '"'.ord.to_u8
            res = fj.read_string(ptr, i, len)
            return nil unless res
            clustering_provider, i = res
          else
            # Unknown field: skip cleanly or fall back
            # Deletion vectors take the slow path, which decodes their descriptor.
            return nil if fj.match_key?(ptr, ks, klen, "deletionVector") && ptr[i] != 'n'.ord.to_u8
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
          tags: tags,
          base_row_id: base_row_id,
          default_row_commit_version: row_commit_version,
          clustering_provider: clustering_provider,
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
        size : Int64? = nil
        pvals : PartitionValues? = nil
        base_row_id : Int64? = nil
        row_commit_version : Int64? = nil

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
          elsif fj.match_key?(ptr, ks, klen, "size") && ptr[i] != 'n'.ord.to_u8
            res = fj.read_i64(ptr, i, len)
            return nil unless res
            size, i = res
          elsif fj.match_key?(ptr, ks, klen, "partitionValues") && ptr[i] == '{'.ord.to_u8
            res = fj.read_string_map(ptr, i, len)
            return nil unless res
            pvals, i = res
          elsif fj.match_key?(ptr, ks, klen, "baseRowId") && ptr[i] != 'n'.ord.to_u8
            res = fj.read_i64(ptr, i, len)
            return nil unless res
            base_row_id, i = res
          elsif fj.match_key?(ptr, ks, klen, "defaultRowCommitVersion") && ptr[i] != 'n'.ord.to_u8
            res = fj.read_i64(ptr, i, len)
            return nil unless res
            row_commit_version, i = res
          else
            # Deletion vectors take the slow path, which decodes their descriptor.
            return nil if fj.match_key?(ptr, ks, klen, "deletionVector") && ptr[i] != 'n'.ord.to_u8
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
        RemoveAction.new(
          path: path,
          deletion_timestamp: del_ts,
          data_change: data_change,
          partition_values: pvals,
          size: size,
          base_row_id: base_row_id,
          default_row_commit_version: row_commit_version,
        )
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
          when "txn"
            if parser.kind.begin_object?
              result = parse_txn(parser)
            else
              parser.skip
            end
          when "sidecar"
            if parser.kind.begin_object?
              result = parse_sidecar(parser)
            else
              parser.skip
            end
          when "domainMetadata"
            if parser.kind.begin_object?
              result = parse_domain_metadata(parser)
            else
              parser.skip
            end
          when "cdc"
            if parser.kind.begin_object?
              result = parse_cdc(parser)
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
            # The protocol requires unknown actions to be ignored.
            parser.skip
          end
        end
        result
      rescue ex : JSON::ParseException | KeyError | OverflowError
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
        reader_features : Array(String)? = nil
        writer_features : Array(String)? = nil
        parser.read_object do |k|
          case k
          when "minReaderVersion"
            min_r = parser.kind.int? ? parser.read_int.to_i32 : (parser.skip; 1)
          when "minWriterVersion"
            min_w = parser.kind.int? ? parser.read_int.to_i32 : (parser.skip; 2)
          when "readerFeatures"
            reader_features = parser.read_null_or { Array(String).new(parser) }
          when "writerFeatures"
            writer_features = parser.read_null_or { Array(String).new(parser) }
          else
            parser.skip
          end
        end
        ProtocolAction.new(min_r, min_w, reader_features: reader_features, writer_features: writer_features)
      end

      private def self.parse_txn(parser : JSON::PullParser) : TxnAction
        app_id : String? = nil
        version : Int64? = nil
        last_updated : Int64? = nil
        parser.read_object do |k|
          case k
          when "appId"       then app_id = parser.read_string
          when "version"     then version = parser.read_int
          when "lastUpdated" then last_updated = parser.kind.int? ? parser.read_int : (parser.skip; nil)
          else                    parser.skip
          end
        end
        raise KeyError.new("Missing required 'appId' or 'version' in Delta txn action") unless app_id && version
        TxnAction.new(app_id, version, last_updated)
      end

      private def self.parse_sidecar(parser : JSON::PullParser) : SidecarAction
        path : String? = nil
        parser.read_object do |k|
          k == "path" ? (path = parser.read_string) : parser.skip
        end
        SidecarAction.new(path || raise KeyError.new("Missing required 'path' in Delta sidecar action"))
      end

      private def self.parse_domain_metadata(parser : JSON::PullParser) : DomainMetadataAction
        domain : String? = nil
        configuration = ""
        removed = false
        parser.read_object do |k|
          case k
          when "domain"        then domain = parser.read_string
          when "configuration" then configuration = parser.read_string_or_null || ""
          when "removed"       then removed = parser.kind.bool? ? parser.read_bool : (parser.skip; false)
          else                      parser.skip
          end
        end
        DomainMetadataAction.new(domain || raise(KeyError.new("Missing required 'domain' in Delta domainMetadata action")), configuration, removed)
      end

      private def self.parse_cdc(parser : JSON::PullParser) : CdcAction
        path : String? = nil
        size = 0_i64
        pvals : PartitionValues? = nil
        parser.read_object do |k|
          case k
          when "path"            then path = parser.read_string
          when "size"            then size = parser.kind.int? ? parser.read_int : (parser.skip; 0_i64)
          when "partitionValues" then pvals = parser.kind.begin_object? ? read_nullable_string_map(parser) : (parser.skip; nil)
          else                        parser.skip
          end
        end
        CdcAction.new(path || raise(KeyError.new("Missing required 'path' in Delta cdc action")), size, pvals || PartitionValues.new)
      end

      private def self.parse_deletion_vector(parser : JSON::PullParser) : DeletionVector?
        return parser.read_null if parser.kind.null?
        storage_type : String? = nil
        payload : String? = nil
        offset : Int32? = nil
        size : Int32? = nil
        cardinality : Int64? = nil
        parser.read_object do |k|
          case k
          when "storageType"    then storage_type = parser.read_string
          when "pathOrInlineDv" then payload = parser.read_string
          when "offset"         then offset = parser.read_null_or { parser.read_int.to_i32 }
          when "sizeInBytes"    then size = parser.read_int.to_i32
          when "cardinality"    then cardinality = parser.read_int
          else                       parser.skip
          end
        end
        raise KeyError.new("Incomplete Delta deletionVector descriptor") unless storage_type && payload && size && cardinality
        DeletionVector.new(storage_type, payload, size, cardinality, offset)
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
        dv : DeletionVector? = nil
        tags : PartitionValues? = nil
        base_row_id : Int64? = nil
        row_commit_version : Int64? = nil
        clustering_provider : String? = nil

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
          when "deletionVector"
            dv = parse_deletion_vector(parser)
          when "tags"
            tags = parser.kind.begin_object? ? read_nullable_string_map(parser) : (parser.skip; nil)
          when "baseRowId"
            base_row_id = parser.read_null_or { parser.read_int }
          when "defaultRowCommitVersion"
            row_commit_version = parser.read_null_or { parser.read_int }
          when "clusteringProvider"
            clustering_provider = parser.read_string_or_null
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
          deletion_vector: dv,
          tags: tags,
          base_row_id: base_row_id,
          default_row_commit_version: row_commit_version,
          clustering_provider: clustering_provider,
        )
      end

      private def self.parse_remove(parser : JSON::PullParser) : RemoveAction
        path : String? = nil
        del_ts = 0_i64
        data_change = true
        pvals : PartitionValues? = nil
        size : Int64? = nil
        dv : DeletionVector? = nil
        base_row_id : Int64? = nil
        row_commit_version : Int64? = nil

        parser.read_object do |k|
          case k
          when "path"
            path = parser.read_string
          when "deletionTimestamp"
            del_ts = parser.kind.int? ? parser.read_int : (parser.skip; 0_i64)
          when "dataChange"
            data_change = parser.kind.bool? ? parser.read_bool : (parser.skip; true)
          when "partitionValues"
            if parser.kind.begin_object?
              pvals = read_nullable_string_map(parser)
            else
              parser.skip
            end
          when "size"
            size = parser.kind.int? ? parser.read_int : (parser.skip; nil)
          when "deletionVector"
            dv = parse_deletion_vector(parser)
          when "baseRowId"
            base_row_id = parser.read_null_or { parser.read_int }
          when "defaultRowCommitVersion"
            row_commit_version = parser.read_null_or { parser.read_int }
          else
            parser.skip
          end
        end

        raise KeyError.new("Missing required 'path' in Delta remove action") unless path

        RemoveAction.new(
          path: path,
          deletion_timestamp: del_ts,
          data_change: data_change,
          partition_values: pvals,
          size: size,
          deletion_vector: dv,
          base_row_id: base_row_id,
          default_row_commit_version: row_commit_version,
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
        in_commit_timestamp : Int64? = nil
        txn_id : String? = nil
        tags : Hash(String, String)? = nil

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
          when "inCommitTimestamp"
            in_commit_timestamp = parser.kind.int? ? parser.read_int : (parser.skip; nil)
          when "txnId"
            txn_id = parser.kind.string? ? parser.read_string : (parser.skip; nil)
          when "tags"
            tags = parser.kind.begin_object? ? read_string_map(parser) : (parser.skip; nil)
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
          in_commit_timestamp: in_commit_timestamp,
          txn_id: txn_id,
          tags: tags,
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

      # Table features readers must support (reader version 3 only).
      getter reader_features : Array(String)?

      # Table features writers must support (writer version 7 only).
      getter writer_features : Array(String)?

      # Creates a `ProtocolAction` with `min_reader_version` and `min_writer_version`.
      def initialize(
        @min_reader_version : Int32 = 1,
        @min_writer_version : Int32 = 2,
        @reader_features : Array(String)? = nil,
        @writer_features : Array(String)? = nil,
      )
      end

      # Returns `"protocol"`.
      def action_type : String
        "protocol"
      end

      # Returns `true` if `other` specifies identical reader and writer versions.
      def ==(other : ProtocolAction) : Bool
        @min_reader_version == other.min_reader_version &&
          @min_writer_version == other.min_writer_version &&
          @reader_features == other.reader_features &&
          @writer_features == other.writer_features
      end

      # Serializes this protocol action to a single NDJSON line.
      def to_json_line : String
        JSON.build do |json|
          json.object do
            json.field "protocol" do
              json.object do
                json.field "minReaderVersion", @min_reader_version
                json.field "minWriterVersion", @min_writer_version
                if rf = @reader_features
                  json.field "readerFeatures", rf
                end
                if wf = @writer_features
                  json.field "writerFeatures", wf
                end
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
    # meta.schema.column_names # => ["id"]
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

      # :nodoc:
      # Whether the schema notes that some columns have a type in Arrow that Delta has no
      # name for, or had when they were created.
      def holds_types? : Bool
        @schema_string.includes?(%("arrow_type))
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

      # Returns a copy with the given fields replaced.
      def copy_with(
        *,
        schema_string : String = @schema_string,
        partition_columns : Array(String) = @partition_columns,
        configuration : Hash(String, String) = @configuration,
        name : String? = @name,
        description : String? = @description,
      ) : MetadataAction
        MetadataAction.new(@id, schema_string, @format, name, description, partition_columns, configuration, @created_time)
      end

      # Returns `true` if the boolean table property `key` is set to `true`.
      def enabled?(key : String) : Bool
        @configuration[key]?.try(&.downcase) == "true"
      end

      # Decodes `#schema_string` into an `Arrow::Schema` via `DeltaSchemaCodec.from_delta_json`.
      def schema : Arrow::Schema
        DeltaSchemaCodec.from_delta_json(@schema_string)
      end

      # Returns `true` if data files name columns by physical name rather than logical name.
      def column_mapping? : Bool
        mode = @configuration["delta.columnMapping.mode"]?
        !mode.nil? && mode != "none"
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

      # Deletion vector marking rows of this file as deleted, if any.
      getter deletion_vector : DeletionVector?

      # Free-form metadata about the file, if any.
      getter tags : PartitionValues?

      # Row ID of the first row of the file (row tracking).
      getter base_row_id : Int64?

      # Version that first committed this file (row tracking).
      getter default_row_commit_version : Int64?

      # Clustering implementation that produced this file, if any.
      getter clustering_provider : String?

      # Creates a new `AddAction` registering a Parquet file at `path` with byte `size`.
      def initialize(
        @path : String,
        @size : Int64,
        @modification_time : Int64 = Time.utc.to_unix_ms,
        @data_change : Bool = true,
        partition_values : PartitionValuesInput = {} of String => String?,
        @stats : String? = nil,
        @deletion_vector : DeletionVector? = nil,
        @tags : PartitionValues? = nil,
        @base_row_id : Int64? = nil,
        @default_row_commit_version : Int64? = nil,
        @clustering_provider : String? = nil,
      )
        @partition_values = Delta.normalize_partition_values(partition_values)
      end

      # Returns a copy with the given fields replaced.
      def copy_with(
        *,
        modification_time : Int64 = @modification_time,
        data_change : Bool = @data_change,
        stats : String? = @stats,
        deletion_vector : DeletionVector? = @deletion_vector,
        base_row_id : Int64? = @base_row_id,
        default_row_commit_version : Int64? = @default_row_commit_version,
        tags : PartitionValues? = @tags,
        clustering_provider : String? = @clustering_provider,
      ) : AddAction
        AddAction.new(
          path: @path,
          size: @size,
          modification_time: modification_time,
          data_change: data_change,
          partition_values: @partition_values,
          stats: stats,
          deletion_vector: deletion_vector,
          tags: tags,
          base_row_id: base_row_id,
          default_row_commit_version: default_row_commit_version,
          clustering_provider: clustering_provider,
        )
      end

      # The `remove` action that tombstones this logical file.
      def to_remove(deletion_timestamp : Int64 = Time.utc.to_unix_ms, data_change : Bool = true) : RemoveAction
        RemoveAction.new(
          path: @path,
          deletion_timestamp: deletion_timestamp,
          data_change: data_change,
          partition_values: @partition_values,
          size: @size,
          deletion_vector: @deletion_vector,
          base_row_id: @base_row_id,
          default_row_commit_version: @default_row_commit_version,
        )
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
                if t = @tags
                  json.field "tags", t
                end
                if dv = @deletion_vector
                  json.field "deletionVector", dv
                end
                if v = @base_row_id
                  json.field "baseRowId", v
                end
                if v = @default_row_commit_version
                  json.field "defaultRowCommitVersion", v
                end
                if v = @clustering_provider
                  json.field "clusteringProvider", v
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

      # Partition values of the removed file, when recorded.
      getter partition_values : PartitionValues?

      # Size in bytes of the removed file, when recorded.
      getter size : Int64?

      # Deletion vector that was attached to the removed file, if any.
      getter deletion_vector : DeletionVector?

      # Row ID of the first row of the removed file (row tracking).
      getter base_row_id : Int64?

      # Version that first committed the removed file (row tracking).
      getter default_row_commit_version : Int64?

      # Creates a new `RemoveAction` tombstoning `path`.
      def initialize(
        @path : String,
        @deletion_timestamp : Int64 = Time.utc.to_unix_ms,
        @data_change : Bool = true,
        @partition_values : PartitionValues? = nil,
        @size : Int64? = nil,
        @deletion_vector : DeletionVector? = nil,
        @base_row_id : Int64? = nil,
        @default_row_commit_version : Int64? = nil,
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
                if pv = @partition_values
                  json.field "extendedFileMetadata", !@size.nil?
                  json.field "partitionValues", pv
                end
                if sz = @size
                  json.field "size", sz
                end
                if dv = @deletion_vector
                  json.field "deletionVector", dv
                end
                if v = @base_row_id
                  json.field "baseRowId", v
                end
                if v = @default_row_commit_version
                  json.field "defaultRowCommitVersion", v
                end
              end
            end
          end
        end
      end
    end

    # Application transaction marker recording the last `#version` committed by
    # `#app_id`, used by streaming writers for idempotence.
    class TxnAction < DeltaAction
      # Unique identifier of the writing application.
      getter app_id : String

      # Application-specific transaction version.
      getter version : Int64

      # Epoch milliseconds when this marker was last updated.
      getter last_updated : Int64?

      # Creates a `TxnAction`.
      def initialize(@app_id : String, @version : Int64, @last_updated : Int64? = nil)
      end

      # Returns `"txn"`.
      def action_type : String
        "txn"
      end

      # Serializes this action as a single JSON log line.
      def to_json_line : String
        JSON.build do |json|
          json.object do
            json.field "txn" do
              json.object do
                json.field "appId", @app_id
                json.field "version", @version
                if lu = @last_updated
                  json.field "lastUpdated", lu
                end
              end
            end
          end
        end
      end
    end

    # :nodoc:
    # Reference from a V2 checkpoint to a sidecar file holding `add`/`remove` actions.
    class SidecarAction < DeltaAction
      # Sidecar file name, relative to `_delta_log/_sidecars`.
      getter path : String
      getter size_in_bytes : Int64
      getter modification_time : Int64

      def initialize(@path : String, @size_in_bytes : Int64 = 0_i64, @modification_time : Int64 = 0_i64)
      end

      def action_type : String
        "sidecar"
      end

      def to_json_line : String
        {sidecar: {path: @path, sizeInBytes: @size_in_bytes, modificationTime: @modification_time}}.to_json
      end
    end

    # :nodoc:
    # First row of every V2 checkpoint.
    class CheckpointMetadataAction < DeltaAction
      getter version : Int64

      def initialize(@version : Int64)
      end

      def action_type : String
        "checkpointMetadata"
      end

      def to_json_line : String
        {checkpointMetadata: {version: @version}}.to_json
      end
    end

    # Delta `domainMetadata` action holding the configuration of a named metadata domain.
    # Domains starting with `delta.` belong to table features such as row tracking.
    class DomainMetadataAction < DeltaAction
      # Name of the domain.
      getter domain : String

      # Opaque configuration string of the domain.
      getter configuration : String

      # Returns `true` if this action deletes the domain.
      getter? removed : Bool

      # Creates a `DomainMetadataAction`.
      def initialize(@domain : String, @configuration : String, @removed : Bool = false)
      end

      # Returns `"domainMetadata"`.
      def action_type : String
        "domainMetadata"
      end

      # Serializes this action as a single JSON log line.
      def to_json_line : String
        {domainMetadata: {domain: @domain, configuration: @configuration, removed: @removed}}.to_json
      end
    end

    # Delta `cdc` action referencing a file with the row-level changes of a commit.
    class CdcAction < DeltaAction
      # Path of the change data file, encoded like `AddAction#path`.
      getter path : String

      # Size of the change data file in bytes.
      getter size : Int64

      # Partition column name-to-value map.
      getter partition_values : PartitionValues

      # Creates a `CdcAction`.
      def initialize(@path : String, @size : Int64, @partition_values : PartitionValues = PartitionValues.new)
      end

      # Returns `"cdc"`.
      def action_type : String
        "cdc"
      end

      # Serializes this action as a single JSON log line.
      def to_json_line : String
        {cdc: {path: @path, partitionValues: @partition_values, size: @size, dataChange: false}}.to_json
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

      # Commit time recorded by tables with in-commit timestamps.
      getter in_commit_timestamp : Int64?

      # Unique identifier of the transaction that produced the commit.
      getter txn_id : String?

      # Free-form commit metadata.
      getter tags : Hash(String, String)?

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
        @in_commit_timestamp : Int64? = nil,
        @txn_id : String? = nil,
        @tags : Hash(String, String)? = nil,
      )
      end

      # :nodoc:
      def copy_with(
        *,
        timestamp : Int64 = @timestamp,
        read_version : Int64? = @read_version,
        isolation_level : String? = @isolation_level,
        in_commit_timestamp : Int64? = @in_commit_timestamp,
        txn_id : String? = @txn_id,
        tags : Hash(String, String)? = @tags,
        operation_metrics : Hash(String, String) = @operation_metrics,
      ) : CommitInfo
        CommitInfo.new(
          @operation, timestamp, @operation_parameters, read_version, isolation_level, @is_blind_append, @engine_info,
          operation_metrics, in_commit_timestamp, txn_id, tags,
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
                if ict = @in_commit_timestamp
                  json.field "inCommitTimestamp", ict
                end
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
                ba = @is_blind_append
                unless ba.nil?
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
                if t = @tags
                  json.field "tags", t
                end
                if id = @txn_id
                  json.field "txnId", id
                end
              end
            end
          end
        end
      end
    end
  end
end
