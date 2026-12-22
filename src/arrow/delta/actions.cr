require "json"
require "uuid"
require "./errors"
require "./schema_codec"

module Arrow
  module Delta
    # Storage format descriptor inside a Delta `MetadataAction`.
    struct Format
      getter provider : String
      getter options : Hash(String, String)

      def initialize(
        @provider : String = "parquet",
        @options : Hash(String, String) = {} of String => String,
      )
      end

      def ==(other : Format) : Bool
        @provider == other.provider && @options == other.options
      end
    end

    # Pointer file stored at `_delta_log/_last_checkpoint`.
    struct LastCheckpoint
      getter version : Int64
      getter size : Int64
      getter parts : Int32?

      def initialize(@version : Int64, @size : Int64, @parts : Int32? = nil)
      end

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

      def self.parse(raw : String) : LastCheckpoint?
        obj = JSON.parse(raw).as_h?
        return nil unless obj
        ver = obj["version"]?.try(&.as_i64?)
        sz = obj["size"]?.try(&.as_i64?)
        return nil unless ver && sz
        parts = obj["parts"]?.try(&.as_i?)
        new(version: ver, size: sz, parts: parts)
      rescue JSON::ParseException
        nil
      end
    end

    # Base class for Delta Lake transaction log actions (`protocol`, `metaData`,
    # `add`, `remove`, `commitInfo`).
    abstract class DeltaAction
      abstract def action_type : String
      abstract def to_json_line : String

      def self.parse_line(line : String) : DeltaAction?
        trimmed = line.strip
        return nil if trimmed.empty?

        obj = JSON.parse(trimmed).as_h? || raise Error.new("Invalid Delta log entry (expected JSON object): #{trimmed.inspect}")

        if proto = obj["protocol"]?.try(&.as_h?)
          return ProtocolAction.new(
            min_reader_version: proto["minReaderVersion"]?.try(&.as_i?) || 1,
            min_writer_version: proto["minWriterVersion"]?.try(&.as_i?) || 2,
          )
        end

        if meta = obj["metaData"]?.try(&.as_h?)
          fmt_obj = meta["format"]?.try(&.as_h?)
          provider = fmt_obj.try(&.["provider"]?.try(&.as_s?)) || "parquet"
          fmt_opts = {} of String => String
          if raw_opts = fmt_obj.try(&.["options"]?.try(&.as_h?))
            raw_opts.each { |k, v| fmt_opts[k] = v.as_s? || v.to_json }
          end
          part_cols = [] of String
          if raw_pc = meta["partitionColumns"]?.try(&.as_a?)
            raw_pc.each { |c| c.as_s?.try { |s| part_cols << s } }
          end
          config = {} of String => String
          if raw_cfg = meta["configuration"]?.try(&.as_h?)
            raw_cfg.each { |k, v| config[k] = v.as_s? || v.to_json }
          end

          return MetadataAction.new(
            id: meta["id"]?.try(&.as_s?) || UUID.random.to_s,
            schema_string: meta["schemaString"]?.try(&.as_s?) || "",
            format: Format.new(provider, fmt_opts),
            name: meta["name"]?.try(&.as_s?),
            description: meta["description"]?.try(&.as_s?),
            partition_columns: part_cols,
            configuration: config,
            created_time: meta["createdTime"]?.try(&.as_i64?),
          )
        end

        if add = obj["add"]?.try(&.as_h?)
          pvals = {} of String => String
          if raw_pv = add["partitionValues"]?.try(&.as_h?)
            raw_pv.each { |k, v| pvals[k] = v.as_s? || v.to_json }
          end
          return AddAction.new(
            path: add["path"].as_s,
            size: add["size"].as_i64,
            modification_time: add["modificationTime"]?.try(&.as_i64?) || 0_i64,
            data_change: add["dataChange"]?.try(&.as_bool?).nil? ? true : add["dataChange"].as_bool,
            partition_values: pvals,
            stats: add["stats"]?.try(&.as_s?),
          )
        end

        if rem = obj["remove"]?.try(&.as_h?)
          return RemoveAction.new(
            path: rem["path"].as_s,
            deletion_timestamp: rem["deletionTimestamp"]?.try(&.as_i64?) || 0_i64,
            data_change: rem["dataChange"]?.try(&.as_bool?).nil? ? true : rem["dataChange"].as_bool,
          )
        end

        if ci = obj["commitInfo"]?.try(&.as_h?)
          op_params = {} of String => String
          if raw_params = ci["operationParameters"]?.try(&.as_h?)
            raw_params.each { |k, v| op_params[k] = v.as_s? || v.to_json }
          end
          op_metrics = {} of String => String
          if raw_metrics = ci["operationMetrics"]?.try(&.as_h?)
            raw_metrics.each { |k, v| op_metrics[k] = v.as_s? || v.to_json }
          end
          return CommitInfo.new(
            operation: ci["operation"]?.try(&.as_s?) || "UNKNOWN",
            timestamp: ci["timestamp"]?.try(&.as_i64?) || 0_i64,
            operation_parameters: op_params,
            read_version: ci["readVersion"]?.try(&.as_i64?),
            isolation_level: ci["isolationLevel"]?.try(&.as_s?),
            is_blind_append: ci["isBlindAppend"]?.try(&.as_bool?),
            engine_info: ci["engineInfo"]?.try(&.as_s?),
            operation_metrics: op_metrics,
          )
        end

        # Ignore optional auxiliary actions such as `txn`, `cdc`, `domainMetadata`.
        nil
      rescue ex : JSON::ParseException | KeyError
        raise Error.new("Failed to parse Delta log action: #{ex.message}")
      end
    end

    # Delta `protocol` action specifying minimum reader/writer versions.
    class ProtocolAction < DeltaAction
      getter min_reader_version : Int32
      getter min_writer_version : Int32

      def initialize(@min_reader_version : Int32 = 1, @min_writer_version : Int32 = 2)
      end

      def action_type : String
        "protocol"
      end

      def ==(other : ProtocolAction) : Bool
        @min_reader_version == other.min_reader_version &&
          @min_writer_version == other.min_writer_version
      end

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

    # Delta `metaData` action storing table ID, Spark StructType `schema_string`, and format.
    class MetadataAction < DeltaAction
      getter id : String
      getter schema_string : String
      getter format : Format
      getter name : String?
      getter description : String?
      getter partition_columns : Array(String)
      getter configuration : Hash(String, String)
      getter created_time : Int64?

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

      def action_type : String
        "metaData"
      end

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

      def schema : Arrow::Schema
        DeltaSchemaCodec.from_delta_json(@schema_string)
      end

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
    class AddAction < DeltaAction
      getter path : String
      getter size : Int64
      getter modification_time : Int64
      getter? data_change : Bool
      getter partition_values : Hash(String, String)
      getter stats : String?

      def initialize(
        @path : String,
        @size : Int64,
        @modification_time : Int64 = Time.utc.to_unix_ms,
        @data_change : Bool = true,
        @partition_values : Hash(String, String) = {} of String => String,
        @stats : String? = nil,
      )
      end

      def action_type : String
        "add"
      end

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
    class RemoveAction < DeltaAction
      getter path : String
      getter deletion_timestamp : Int64
      getter? data_change : Bool

      def initialize(
        @path : String,
        @deletion_timestamp : Int64 = Time.utc.to_unix_ms,
        @data_change : Bool = true,
      )
      end

      def action_type : String
        "remove"
      end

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
    class CommitInfo < DeltaAction
      getter operation : String
      getter timestamp : Int64
      getter operation_parameters : Hash(String, String)
      getter read_version : Int64?
      getter isolation_level : String?
      getter is_blind_append : Bool?
      getter engine_info : String?
      getter operation_metrics : Hash(String, String)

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

      def action_type : String
        "commitInfo"
      end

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
