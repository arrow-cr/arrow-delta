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
    abstract class DeltaAction
      abstract def action_type : String
      abstract def to_json_line : String

      def self.parse_line(line : String) : DeltaAction?
        parse_line_bytes(line.to_slice, skip_commit_info: false)
      end

      # Fast zero-lexer byte-slice parser for Delta NDJSON lines (`add` & `remove`
      # on the hot path, with `memchr`-chunked string unescaping for `stats` and
      # automatic fallback to `JSON::PullParser` for `protocol`/`metaData`/`commitInfo`
      # or complex/escaped JSON).
      def self.parse_line_bytes(bytes : Bytes, skip_commit_info : Bool = false) : DeltaAction?
        ptr = bytes.to_unsafe
        len = bytes.size
        i = 0
        while i < len && ws_byte?(ptr[i])
          i += 1
        end
        return nil if i >= len

        unless ptr[i] == '{'.ord.to_u8
          raise Error.new("Invalid Delta log entry (expected JSON object): #{String.new(bytes).strip.inspect}")
        end

        j = i + 1
        while j < len && ws_byte?(ptr[j])
          j += 1
        end
        return nil if j < len && ptr[j] == '}'.ord.to_u8

        if j < len && ptr[j] == '"'.ord.to_u8
          ks = j + 1
          ke = ks
          while ke < len && ptr[ke] != '"'.ord.to_u8 && ptr[ke] != '\\'.ord.to_u8
            ke += 1
          end
          if ke < len && ptr[ke] == '"'.ord.to_u8
            klen = ke - ks
            # Skip commitInfo on intermediate commits during snapshot replay
            if skip_commit_info && klen == 10 && match_key?(ptr + ks, "commitInfo")
              return nil
            end
            # Fast path for `add` (the 99% action in Delta logs)
            if klen == 3 && ptr[ks] == 'a'.ord.to_u8 && ptr[ks + 1] == 'd'.ord.to_u8 && ptr[ks + 2] == 'd'.ord.to_u8
              if act = try_parse_add_fast(ptr, ke + 1, len)
                return act
              end
            elsif klen == 6 && match_key?(ptr + ks, "remove")
              if act = try_parse_remove_fast(ptr, ke + 1, len)
                return act
              end
            end
          end
        end

        parse_line_pull(String.new(bytes))
      end

      @[AlwaysInline]
      private def self.ws_byte?(b : UInt8) : Bool
        b == ' '.ord.to_u8 || b == '\t'.ord.to_u8 || b == '\n'.ord.to_u8 || b == '\r'.ord.to_u8
      end

      @[AlwaysInline]
      private def self.match_key?(p : Pointer(UInt8), s : String) : Bool
        Arrow::AlignedLibC.memcmp(p.as(Void*), s.to_unsafe.as(Void*), s.bytesize.to_u64) == 0
      end

      # Fast byte-pointer parser for `{"add":{...}}`. Returns `nil` to fall back
      # to `JSON::PullParser` on any unexpected syntax or error.
      private def self.try_parse_add_fast(ptr : Pointer(UInt8), pos : Int32, len : Int32) : AddAction?
        i = pos
        while i < len && ws_byte?(ptr[i])
          i += 1
        end
        return nil unless i < len && ptr[i] == ':'.ord.to_u8
        i += 1
        while i < len && ws_byte?(ptr[i])
          i += 1
        end
        return nil unless i < len && ptr[i] == '{'.ord.to_u8
        i += 1

        path : String? = nil
        size : Int64? = nil
        mod_time = 0_i64
        data_change = true
        pvals : Hash(String, String)? = nil
        stats : String? = nil

        while i < len
          while i < len && ws_byte?(ptr[i])
            i += 1
          end
          return nil if i >= len
          if ptr[i] == '}'.ord.to_u8
            i += 1
            break
          end
          if ptr[i] == ','.ord.to_u8
            i += 1
            while i < len && ws_byte?(ptr[i])
              i += 1
            end
          end
          return nil unless i < len && ptr[i] == '"'.ord.to_u8

          ks = i + 1
          ke = ks
          while ke < len && ptr[ke] != '"'.ord.to_u8 && ptr[ke] != '\\'.ord.to_u8
            ke += 1
          end
          return nil unless ke < len && ptr[ke] == '"'.ord.to_u8
          klen = ke - ks
          i = ke + 1
          while i < len && ws_byte?(ptr[i])
            i += 1
          end
          return nil unless i < len && ptr[i] == ':'.ord.to_u8
          i += 1
          while i < len && ws_byte?(ptr[i])
            i += 1
          end
          return nil if i >= len

          if klen == 4 && match_key?(ptr + ks, "path")
            s, ni = read_json_string_fast(ptr, i, len)
            return nil unless s
            path = s
            i = ni
          elsif klen == 4 && match_key?(ptr + ks, "size")
            v, ni = read_json_i64_fast(ptr, i, len)
            return nil unless v
            size = v
            i = ni
          elsif klen == 16 && match_key?(ptr + ks, "modificationTime")
            v, ni = read_json_i64_fast(ptr, i, len)
            return nil unless v
            mod_time = v
            i = ni
          elsif klen == 10 && match_key?(ptr + ks, "dataChange")
            b, ni = read_json_bool_fast(ptr, i, len)
            return nil if b.nil?
            data_change = b
            i = ni
          elsif klen == 5 && match_key?(ptr + ks, "stats")
            if ptr[i] == 'n'.ord.to_u8 && i + 4 <= len && match_key?(ptr + i, "null")
              stats = nil
              i += 4
            else
              s, ni = read_json_string_fast(ptr, i, len)
              return nil unless s
              stats = s
              i = ni
            end
          elsif klen == 15 && match_key?(ptr + ks, "partitionValues")
            pv, ni = read_json_string_map_fast(ptr, i, len)
            return nil unless pv
            pvals = pv
            i = ni
          else
            # Unknown field: skip cleanly or fall back
            ni = skip_json_val_fast(ptr, i, len)
            return nil if ni < 0
            i = ni
          end
        end

        return nil unless path && size
        AddAction.new(
          path: path,
          size: size,
          modification_time: mod_time,
          data_change: data_change,
          partition_values: pvals || {} of String => String,
          stats: stats,
        )
      end

      private def self.try_parse_remove_fast(ptr : Pointer(UInt8), pos : Int32, len : Int32) : RemoveAction?
        i = pos
        while i < len && ws_byte?(ptr[i])
          i += 1
        end
        return nil unless i < len && ptr[i] == ':'.ord.to_u8
        i += 1
        while i < len && ws_byte?(ptr[i])
          i += 1
        end
        return nil unless i < len && ptr[i] == '{'.ord.to_u8
        i += 1

        path : String? = nil
        del_ts = 0_i64
        data_change = true

        while i < len
          while i < len && ws_byte?(ptr[i])
            i += 1
          end
          return nil if i >= len
          if ptr[i] == '}'.ord.to_u8
            i += 1
            break
          end
          if ptr[i] == ','.ord.to_u8
            i += 1
            while i < len && ws_byte?(ptr[i])
              i += 1
            end
          end
          return nil unless i < len && ptr[i] == '"'.ord.to_u8

          ks = i + 1
          ke = ks
          while ke < len && ptr[ke] != '"'.ord.to_u8 && ptr[ke] != '\\'.ord.to_u8
            ke += 1
          end
          return nil unless ke < len && ptr[ke] == '"'.ord.to_u8
          klen = ke - ks
          i = ke + 1
          while i < len && ws_byte?(ptr[i])
            i += 1
          end
          return nil unless i < len && ptr[i] == ':'.ord.to_u8
          i += 1
          while i < len && ws_byte?(ptr[i])
            i += 1
          end
          return nil if i >= len

          if klen == 4 && match_key?(ptr + ks, "path")
            s, ni = read_json_string_fast(ptr, i, len)
            return nil unless s
            path = s
            i = ni
          elsif klen == 17 && match_key?(ptr + ks, "deletionTimestamp")
            v, ni = read_json_i64_fast(ptr, i, len)
            return nil unless v
            del_ts = v
            i = ni
          elsif klen == 10 && match_key?(ptr + ks, "dataChange")
            b, ni = read_json_bool_fast(ptr, i, len)
            return nil if b.nil?
            data_change = b
            i = ni
          else
            ni = skip_json_val_fast(ptr, i, len)
            return nil if ni < 0
            i = ni
          end
        end

        return nil unless path
        RemoveAction.new(path: path, deletion_timestamp: del_ts, data_change: data_change)
      end

      # Reads a JSON string at `ptr[pos] == '"'`, fast-pathing unescaped strings and
      # chunk-copying common `\"`/`\\`/`\n`/`\t`/`\r`/`\/` escapes (falling back to
      # `nil` on `\uXXXX` so `JSON::PullParser` handles surrogate pairs).
      private def self.read_json_string_fast(ptr : Pointer(UInt8), pos : Int32, len : Int32) : {String?, Int32}
        return {nil, pos} unless pos < len && ptr[pos] == '"'.ord.to_u8
        start = pos + 1
        i = start
        has_escape = false
        while i < len
          b = ptr[i]
          if b == '"'.ord.to_u8
            unless has_escape
              return {String.new(Bytes.new(ptr + start, i - start)), i + 1}
            end
            # Unescape with chunked memcpy
            max_len = i - start
            out_str = String.new(max_len) do |out_buf|
              wp = out_buf
              seg = start
              p = start
              while p < i
                if ptr[p] == '\\'.ord.to_u8
                  if p > seg
                    chunk = p - seg
                    Arrow::AlignedLibC.memcpy(wp.as(Void*), (ptr + seg).as(Void*), chunk.to_u64)
                    wp += chunk
                  end
                  p += 1
                  return {nil, pos} if p >= i
                  esc = ptr[p]
                  case esc
                  when '"'.ord.to_u8, '\\'.ord.to_u8, '/'.ord.to_u8
                    wp.value = esc
                  when 'n'.ord.to_u8 then wp.value = '\n'.ord.to_u8
                  when 'r'.ord.to_u8 then wp.value = '\r'.ord.to_u8
                  when 't'.ord.to_u8 then wp.value = '\t'.ord.to_u8
                  when 'b'.ord.to_u8 then wp.value = '\b'.ord.to_u8
                  when 'f'.ord.to_u8 then wp.value = '\f'.ord.to_u8
                  else
                    # `\uXXXX` -> bail to JSON::PullParser
                    return {nil, pos}
                  end
                  wp += 1
                  p += 1
                  seg = p
                else
                  p += 1
                end
              end
              if i > seg
                chunk = i - seg
                Arrow::AlignedLibC.memcpy(wp.as(Void*), (ptr + seg).as(Void*), chunk.to_u64)
                wp += chunk
              end
              {(wp - out_buf).to_i32, 0}
            end
            return {out_str, i + 1}
          elsif b == '\\'.ord.to_u8
            has_escape = true
            return {nil, pos} if i + 1 >= len || ptr[i + 1] == 'u'.ord.to_u8
            i += 2
          elsif b < 0x20_u8
            return {nil, pos}
          else
            i += 1
          end
        end
        {nil, pos}
      end

      private def self.read_json_i64_fast(ptr : Pointer(UInt8), pos : Int32, len : Int32) : {Int64?, Int32}
        i = pos
        neg = false
        if i < len && ptr[i] == '-'.ord.to_u8
          neg = true
          i += 1
        end
        start = i
        acc = 0_u64
        while i < len
          b = ptr[i]
          break if b < '0'.ord.to_u8 || b > '9'.ord.to_u8
          return {nil, pos} if acc > 922337203685477580_u64
          acc = acc * 10_u64 + (b - '0'.ord.to_u8).to_u64
          i += 1
        end
        return {nil, pos} if i == start
        val = if neg
                return {Int64::MIN, i} if acc == 9223372036854775808_u64
                return {nil, pos} if acc > 9223372036854775807_u64
                -(acc.to_i64)
              else
                return {nil, pos} if acc > 9223372036854775807_u64
                acc.to_i64
              end
        {val, i}
      end

      private def self.read_json_bool_fast(ptr : Pointer(UInt8), pos : Int32, len : Int32) : {Bool?, Int32}
        if pos + 4 <= len && match_key?(ptr + pos, "true")
          {true, pos + 4}
        elsif pos + 5 <= len && match_key?(ptr + pos, "false")
          {false, pos + 5}
        else
          {nil, pos}
        end
      end

      private def self.read_json_string_map_fast(ptr : Pointer(UInt8), pos : Int32, len : Int32) : {Hash(String, String)?, Int32}
        return {nil, pos} unless pos < len && ptr[pos] == '{'.ord.to_u8
        i = pos + 1
        map = Hash(String, String).new
        while i < len
          while i < len && ws_byte?(ptr[i])
            i += 1
          end
          return {nil, pos} if i >= len
          if ptr[i] == '}'.ord.to_u8
            return {map, i + 1}
          end
          if ptr[i] == ','.ord.to_u8
            i += 1
            while i < len && ws_byte?(ptr[i])
              i += 1
            end
          end
          k, ni = read_json_string_fast(ptr, i, len)
          return {nil, pos} unless k
          i = ni
          while i < len && ws_byte?(ptr[i])
            i += 1
          end
          return {nil, pos} unless i < len && ptr[i] == ':'.ord.to_u8
          i += 1
          while i < len && ws_byte?(ptr[i])
            i += 1
          end
          return {nil, pos} if i >= len
          if ptr[i] == '"'.ord.to_u8
            v, ni2 = read_json_string_fast(ptr, i, len)
            return {nil, pos} unless v
            map[k] = v
            i = ni2
          else
            return {nil, pos}
          end
        end
        {nil, pos}
      end

      private def self.skip_json_val_fast(ptr : Pointer(UInt8), pos : Int32, len : Int32) : Int32
        return -1 if pos >= len
        b = ptr[pos]
        if b == '"'.ord.to_u8
          i = pos + 1
          while i < len
            c = ptr[i]
            return i + 1 if c == '"'.ord.to_u8
            if c == '\\'.ord.to_u8
              i += 2
            else
              i += 1
            end
          end
          -1
        elsif b == '{'.ord.to_u8 || b == '['.ord.to_u8
          depth = 1
          i = pos + 1
          while i < len && depth > 0
            c = ptr[i]
            if c == '"'.ord.to_u8
              ni = skip_json_val_fast(ptr, i, len)
              return -1 if ni < 0
              i = ni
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
          i = pos
          while i < len
            c = ptr[i]
            break if c == ','.ord.to_u8 || c == '}'.ord.to_u8 || c == ']'.ord.to_u8 || ws_byte?(c)
            i += 1
          end
          i
        end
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
            map[k] = "null"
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
        pvals : Hash(String, String)? = nil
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
              pvals = read_string_map(parser)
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
          partition_values: pvals || {} of String => String,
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
