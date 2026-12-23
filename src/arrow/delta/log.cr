require "uuid"
require "arrow-parquet"
require "object-store"
require "./errors"
require "./actions"
require "./stats"

module Arrow
  module Delta
    # Materialized state of a Delta Lake table at a specific transaction log version.
    class DeltaSnapshot
      getter version : Int64
      getter schema : Arrow::Schema
      getter active_files : Array(AddAction)
      getter metadata : MetadataAction?
      getter protocol : ProtocolAction?
      getter commit_info : CommitInfo?

      def initialize(
        @version : Int64,
        @schema : Arrow::Schema,
        @active_files : Array(AddAction),
        @metadata : MetadataAction? = nil,
        @protocol : ProtocolAction? = nil,
        @commit_info : CommitInfo? = nil,
      )
      end
    end

    # Delta Lake transaction log reader and ACID writer backed by any `::ObjectStore`.
    # Manages `_delta_log/00000000000000000000.json`, Parquet checkpoints,
    # `_last_checkpoint`, optimistic concurrency control, and vacuum.
    class DeltaLog
      CHECKPOINT_SCHEMA = Arrow::Schema.new([
        Arrow::Field.new("action_type", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("action_json", Arrow::DataType.utf8_view, nullable: false),
      ])

      getter store : ::ObjectStore
      getter table_path : String

      def initialize(@store : ::ObjectStore, table_path : String)
        @table_path = table_path.rstrip('/')
      end

      def log_dir : String
        @table_path.empty? ? "_delta_log" : "#{@table_path}/_delta_log"
      end

      def commit_path(version : Int64) : String
        "#{log_dir}/#{version.to_s.rjust(20, '0')}.json"
      end

      def checkpoint_path(version : Int64) : String
        "#{log_dir}/#{version.to_s.rjust(20, '0')}.checkpoint.parquet"
      end

      def last_checkpoint_path : String
        "#{log_dir}/_last_checkpoint"
      end

      def data_file_path(relative_path : String) : String
        clean = relative_path.lstrip('/')
        @table_path.empty? ? clean : "#{@table_path}/#{clean}"
      end

      # Lists all committed Delta JSON log versions in ascending order.
      # Ignores checkpoints, `_last_checkpoint`, and auxiliary files.
      def list_versions : Array(Int64)
        entries = list_log_entries
        versions = Array(Int64).new
        entries.each do |entry|
          if ver = parse_json_version(entry)
            versions << ver
          end
        end
        versions.sort!
        versions.uniq!
        versions
      end

      # Lists all Parquet checkpoint versions present in `_delta_log/` in ascending order.
      def list_checkpoints : Array(Int64)
        entries = list_log_entries
        versions = Array(Int64).new
        entries.each do |entry|
          if ver = parse_checkpoint_version(entry)
            versions << ver
          end
        end
        versions.sort!
        versions.uniq!
        versions
      end

      # Returns the latest committed version, or `-1` if no commits exist yet.
      def latest_version : Int64
        entries = list_log_entries
        max_ver = -1_i64
        entries.each do |entry|
          if ver = parse_json_version(entry)
            max_ver = ver if ver > max_ver
          elsif ver = parse_checkpoint_version(entry)
            max_ver = ver if ver > max_ver
          end
        end
        max_ver
      end

      # O(1) check whether any Delta version strictly greater than `version` exists,
      # avoiding a full directory listing of `_delta_log/` on every live table scan.
      def has_newer_version?(version : Int64) : Bool
        next_ver = version + 1_i64
        @store.exists?(commit_path(next_ver)) || @store.exists?(checkpoint_path(next_ver))
      end

      def exists? : Bool
        latest_version >= 0_i64
      end

      # Parses all `DeltaAction`s from the NDJSON commit file for `version`.
      def read_commit(version : Int64) : Array(DeltaAction)
        path = commit_path(version)
        raw = String.new(@store.get(path))
        actions = [] of DeltaAction
        raw.each_line do |line|
          if action = DeltaAction.parse_line(line)
            actions << action
          end
        end
        actions
      end

      # Reads `_delta_log/_last_checkpoint` if present and valid.
      def read_last_checkpoint : LastCheckpoint?
        bytes = @store.get_if_exists(last_checkpoint_path)
        return nil unless bytes
        LastCheckpoint.parse(String.new(bytes))
      end

      # Reads all `DeltaAction`s from a Parquet checkpoint file at `version`.
      def read_checkpoint(
        version : Int64,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Array(DeltaAction)
        path = checkpoint_path(version)
        batches = Arrow::Parquet::Reader.read_all(@store, path, pool: pool)
        actions = [] of DeltaAction
        begin
          batches.each do |batch|
            json_col = batch["action_json"].as(Arrow::Utf8ViewArray)
            batch.row_count.times do |row|
              next if json_col.null?(row)
              line = String.new(json_col.raw_bytes(row))
              if action = DeltaAction.parse_line(line)
                actions << action
              end
            end
          end
          actions
        ensure
          batches.each(&.release)
        end
      end

      # Writes a Parquet checkpoint at `version` (default: `latest_version`) and
      # updates `_delta_log/_last_checkpoint`.
      def checkpoint(
        version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new(
          compression: Arrow::Parquet::Compression::Zstd,
        ),
      ) : LastCheckpoint
        snap = snapshot(version, pool: pool)
        ckpt_actions = [] of DeltaAction
        if p = snap.protocol
          ckpt_actions << p
        end
        if m = snap.metadata
          ckpt_actions << m
        end
        snap.active_files.each { |add| ckpt_actions << add }

        types = Array(String).new(ckpt_actions.size)
        jsons = Array(String).new(ckpt_actions.size)
        ckpt_actions.each do |action|
          types << action.action_type
          jsons << action.to_json_line
        end

        batch = Arrow::RecordBatch.new(CHECKPOINT_SCHEMA, [
          Arrow::Utf8ViewArray.from_values(types, pool: pool),
          Arrow::Utf8ViewArray.from_values(jsons, pool: pool),
        ] of Arrow::ColumnArray)

        parquet_io = IO::Memory.new(16_384)
        begin
          Arrow::Parquet::Writer.write_batches([batch], CHECKPOINT_SCHEMA, parquet_io, pool, options)
        ensure
          batch.release
        end

        @store.put(checkpoint_path(snap.version), parquet_io.to_slice)
        lc = LastCheckpoint.new(version: snap.version, size: ckpt_actions.size.to_i64)
        @store.put(last_checkpoint_path, lc.to_json.to_slice)
        lc
      end

      # Atomically commits `actions` at `version` using optimistic concurrency
      # control (`ObjectStore#put_if_absent`), raising `CommitConflictError` if
      # `version` already exists.
      def commit(version : Int64, actions : Array(DeltaAction)) : Int64
        commit_actions(version, actions)
        version
      end

      # Reconstructs the table `DeltaSnapshot` at `version` (or latest if `nil`),
      # loading from the highest usable Parquet checkpoint `<= target` when
      # present and replaying subsequent JSON commits.
      def snapshot(
        version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : DeltaSnapshot
        json_vers, ckpt_vers = scan_log_versions
        latest_json = json_vers.last? || -1_i64
        latest_ckpt = ckpt_vers.last? || -1_i64
        latest = Math.max(latest_json, latest_ckpt)

        target = version || latest
        if target < 0_i64
          raise Error.new("Delta table at #{@table_path.inspect} has no commits")
        end

        has_target_json = !json_vers.bsearch_index { |v| v >= target }.try { |i| json_vers[i] == target }.nil? &&
                          json_vers.bsearch { |v| v >= target } == target
        ckpt_ver : Int64? = nil
        if lc = read_last_checkpoint
          if lc.version <= target && ckpt_vers.bsearch { |v| v >= lc.version } == lc.version
            ckpt_ver = lc.version
          end
        end
        if ckpt_ver.nil?
          ckpt_vers.each do |cv|
            break if cv > target
            ckpt_ver = cv
          end
        end
        has_target_ckpt = ckpt_ver == target

        unless has_target_json || has_target_ckpt
          raise VersionNotFoundError.new(target, "Delta version #{target} does not exist at #{@table_path.inspect}")
        end

        protocol : ProtocolAction? = nil
        metadata : MetadataAction? = nil
        commit_info : CommitInfo? = nil
        active = Hash(String, AddAction).new

        start_ver = 0_i64
        if cv = ckpt_ver
          begin
            ckpt_actions = read_checkpoint(cv, pool: pool)
            apply_actions(ckpt_actions, active) do |p, m, ci|
              protocol = p if p
              metadata = m if m
              commit_info = ci if ci
            end
            start_ver = cv + 1_i64
          rescue Arrow::Error | IO::Error
            # Corrupt or non-checkpoint file at checkpoint_path; fall back to JSON replay
            if !has_target_json && cv == target
              raise VersionNotFoundError.new(target, "Delta version #{target} checkpoint is unreadable and JSON commit does not exist at #{@table_path.inspect}")
            end
            protocol = nil
            metadata = nil
            commit_info = nil
            active.clear
            start_ver = 0_i64
          end
        end

        if start_ver <= target && !json_vers.empty?
          start_idx = json_vers.bsearch_index { |v| v >= start_ver }
          if start_idx
            end_idx = start_idx
            while end_idx < json_vers.size && json_vers[end_idx] <= target
              end_idx += 1
            end

            read_buf = Bytes.empty
            i = start_idx
            while i < end_idx
              ver = json_vers[i]
              raw_slice, read_buf = read_commit_bytes_into(ver, read_buf)
              parse_and_apply_ndjson(raw_slice, active, skip_commit_info: (i + 1 < end_idx)) do |p, m, ci|
                protocol = p if p
                metadata = m if m
                commit_info = ci if ci
              end
              i += 1
            end
          end
        end

        active_files = active.values
        schema = if m = metadata
                   m.schema
                 elsif first = active_files.first?
                   full = data_file_path(first.path)
                   Arrow::Parquet::Reader.read_metadata(@store, full).to_arrow_schema
                 else
                   raise Arrow::SchemaError.new("Delta snapshot v#{target} at #{@table_path.inspect} has no metadata or active files")
                 end

        DeltaSnapshot.new(target, schema, active_files, metadata, protocol, commit_info)
      end

      # Creates a new Delta table at version 0 (`ProtocolAction` + `MetadataAction`,
      # optional initial `batches`, and `CommitInfo`). Raises `CommitConflictError`
      # if version 0 already exists.
      def create(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch) = [] of Arrow::RecordBatch,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        name : String? = nil,
        description : String? = nil,
        partition_columns : Array(String) = [] of String,
        configuration : Hash(String, String) = {} of String => String,
        partition_values : Hash(String, String) = {} of String => String,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        write_stats : Bool = true,
      ) : Int64
        actions = [] of DeltaAction
        actions << ProtocolAction.new(1, 2)
        actions << MetadataAction.from_schema(
          schema,
          name: name,
          description: description,
          partition_columns: partition_columns,
          configuration: configuration,
        )

        if batches.any? { |b| !b.empty? }
          add = write_data_file(0_i64, schema, batches, pool, options, partition_values, write_stats)
          actions << add
        end

        actions << CommitInfo.new(
          operation: "CREATE TABLE",
          is_blind_append: true,
        )

        commit_actions(0_i64, actions)
        0_i64
      end

      # Writes `batches` to a new Parquet data file and atomically commits a new
      # Delta log version (including `protocol` and `metaData` on v0).
      # Does not consume ownership of caller-supplied `batches`.
      def append(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        partition_values : Hash(String, String) = {} of String => String,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        read_ver = latest_version
        add = write_data_file(read_ver + 1_i64, schema, batches, pool, options, partition_values, write_stats)

        attempt = 0
        loop do
          read_ver = latest_version if attempt > 0
          next_ver = read_ver + 1_i64

          actions = [] of DeltaAction
          if next_ver == 0_i64
            actions << ProtocolAction.new(1, 2)
            actions << MetadataAction.from_schema(schema)
          end
          actions << add
          actions << CommitInfo.new(
            operation: "WRITE",
            operation_parameters: {"mode" => "Append"},
            read_version: read_ver >= 0_i64 ? read_ver : nil,
            is_blind_append: true,
          )

          begin
            commit_actions(next_ver, actions)
            return next_ver
          rescue ex : CommitConflictError
            attempt += 1
            raise ex if attempt > max_retries
          end
        end
      end

      # Atomically replaces all active data files in the table with `batches` in a
      # single Delta commit (tombstoning prior active files and adding the new file).
      # If `schema` differs from the current table schema, writes an evolved
      # `MetadataAction` preserving the existing table ID and settings.
      def overwrite(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        partition_values : Hash(String, String) = {} of String => String,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        cur = latest_version
        add : AddAction? = if batches.any? { |b| !b.empty? }
          write_data_file(cur + 1_i64, schema, batches, pool, options, partition_values, write_stats)
        else
          nil
        end

        attempt = 0
        loop do
          cur = latest_version if attempt > 0
          next_ver = cur + 1_i64
          actions = [] of DeltaAction

          if cur < 0_i64
            actions << ProtocolAction.new(1, 2)
            actions << MetadataAction.from_schema(schema)
          else
            snap = snapshot(cur, pool: pool)
            new_schema_str = DeltaSchemaCodec.to_delta_json(schema)
            prev_meta = snap.metadata
            if prev_meta.nil? || prev_meta.schema_string != new_schema_str
              actions << MetadataAction.from_schema(
                schema,
                id: prev_meta ? prev_meta.id : UUID.random.to_s,
                format: prev_meta ? prev_meta.format : Format.new,
                name: prev_meta.try(&.name),
                description: prev_meta.try(&.description),
                partition_columns: prev_meta ? prev_meta.partition_columns : [] of String,
                configuration: prev_meta ? prev_meta.configuration : {} of String => String,
              )
            end
            now_ms = Time.utc.to_unix_ms
            snap.active_files.each do |active_file|
              actions << RemoveAction.new(
                path: active_file.path,
                deletion_timestamp: now_ms,
                data_change: true,
              )
            end
          end

          actions << add if add
          actions << CommitInfo.new(
            operation: "WRITE",
            operation_parameters: {"mode" => "Overwrite"},
            read_version: cur >= 0_i64 ? cur : nil,
            is_blind_append: false,
          )

          begin
            commit_actions(next_ver, actions)
            return next_ver
          rescue ex : CommitConflictError
            attempt += 1
            raise ex if attempt > max_retries
          end
        end
      end

      # Commits a `remove` tombstone action for `relative_path`, returning the new version.
      def remove_file(relative_path : String, max_retries : Int32 = 0) : Int64
        remove_files([relative_path], max_retries: max_retries)
      end

      # Atomically commits `remove` tombstone actions for `relative_paths`, returning the new version.
      def remove_files(relative_paths : Array(String), max_retries : Int32 = 0) : Int64
        cur = latest_version
        if cur < 0_i64
          raise Error.new("Cannot remove file from empty Delta table at #{@table_path.inspect}")
        end

        attempt = 0
        loop do
          read_ver = latest_version
          next_ver = read_ver + 1_i64
          now_ms = Time.utc.to_unix_ms

          actions = Array(DeltaAction).new(relative_paths.size + 1)
          relative_paths.each do |rp|
            actions << RemoveAction.new(
              path: rp,
              deletion_timestamp: now_ms,
              data_change: true,
            )
          end
          actions << CommitInfo.new(
            operation: "DELETE",
            read_version: read_ver,
            is_blind_append: false,
          )

          begin
            commit_actions(next_ver, actions)
            return next_ver
          rescue ex : CommitConflictError
            attempt += 1
            raise ex if attempt > max_retries
          end
        end
      end

      def delete_files(relative_paths : Array(String), max_retries : Int32 = 0) : Int64
        remove_files(relative_paths, max_retries: max_retries)
      end

      # Returns `{latest_seen_version, newly_added_files}` for all commits strictly
      # greater than `after_version` (use `after_version: -1_i64` to start from v0).
      def changes_since(after_version : Int64) : {Int64, Array(AddAction)}
        versions = list_versions.select { |v| v > after_version }
        return {after_version, [] of AddAction} if versions.empty?

        added = [] of AddAction
        versions.each do |ver|
          read_commit(ver).each do |action|
            added << action if action.is_a?(AddAction)
          end
        end
        {versions.last, added}
      end

      # Deletes unreferenced Parquet data files older than `retention` (default: 7 days).
      # Active files in the latest snapshot and files under `_delta_log/` are never deleted.
      # When `dry_run` is `true`, returns the relative paths that would be deleted without
      # modifying the underlying `ObjectStore`.
      def vacuum(
        retention : Time::Span = 168.hours,
        dry_run : Bool = false,
        now : Time = Time.utc,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Array(String)
        snap = snapshot(nil, pool: pool)
        active_set = Set(String).new
        snap.active_files.each { |f| active_set << f.path.lstrip('/') }

        # Gather deletion timestamps from all available commits
        tombstones = {} of String => Int64
        list_versions.each do |ver|
          read_commit(ver).each do |action|
            if action.is_a?(RemoveAction)
              tombstones[action.path.lstrip('/')] = action.deletion_timestamp
            end
          end
        end

        cutoff_time = now - retention
        cutoff_ms = cutoff_time.to_unix_ms
        log_prefix = "#{log_dir}/"
        table_prefix = @table_path.empty? ? "" : "#{@table_path}/"

        entries = @store.list(table_prefix)
        to_delete_full = [] of String
        to_delete_rel = [] of String

        entries.each do |full_path|
          next if full_path == log_dir || full_path.starts_with?(log_prefix)
          next unless full_path.ends_with?(".parquet")

          rel = if !table_prefix.empty? && full_path.starts_with?(table_prefix)
                  full_path[table_prefix.size..]
                else
                  full_path.lstrip('/')
                end
          next if active_set.includes?(rel)

          eligible = if retention <= Time::Span::ZERO
                       true
                     elsif del_ts = tombstones[rel]?
                       del_ts <= cutoff_ms
                     else
                       begin
                         meta = @store.head(full_path)
                         if lm = meta.last_modified
                           lm <= cutoff_time
                         else
                           false
                         end
                       rescue ::ObjectStore::NotFoundError
                         false
                       end
                     end

          if eligible
            to_delete_full << full_path
            to_delete_rel << rel
          end
        end

        unless dry_run || to_delete_full.empty?
          @store.delete_many(to_delete_full)
        end

        to_delete_rel.sort!
      end

      private def write_data_file(
        ver_hint : Int64,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool,
        options : Arrow::Parquet::WriterOptions,
        partition_values : Hash(String, String),
        write_stats : Bool,
      ) : AddAction
        prefix = if partition_values.empty?
                   ""
                 else
                   partition_values.map { |k, v| "#{k}=#{v}" }.join("/") + "/"
                 end
        rel_path = "#{prefix}part-#{ver_hint.to_s.rjust(5, '0')}-#{UUID.random}.parquet"

        est_rows = batches.sum(&.row_count)
        init_cap = Math.min(4_194_304, Math.max(65_536, est_rows * Math.max(1, schema.size) * 4))
        parquet_io = IO::Memory.new(init_cap)
        Arrow::Parquet::Writer.write_batches(batches, schema, parquet_io, pool, options)
        parquet_bytes = parquet_io.to_slice

        @store.put(data_file_path(rel_path), parquet_bytes)

        stats_json = write_stats ? DeltaFileStats.from_batches(schema, batches).to_json : nil

        AddAction.new(
          path: rel_path,
          size: parquet_bytes.size.to_i64,
          modification_time: Time.utc.to_unix_ms,
          data_change: true,
          partition_values: partition_values.dup,
          stats: stats_json,
        )
      end

      private def parse_json_version(entry : String) : Int64?
        slash = entry.rindex('/')
        start = slash ? slash + 1 : 0
        len = entry.bytesize - start
        return nil unless len == 25 && entry.ends_with?(".json")
        parse_20_digits(entry.to_slice[start, 20])
      end

      private def parse_checkpoint_version(entry : String) : Int64?
        slash = entry.rindex('/')
        start = slash ? slash + 1 : 0
        len = entry.bytesize - start
        return nil unless len == 39 && entry.ends_with?(".checkpoint.parquet")
        parse_20_digits(entry.to_slice[start, 20])
      end

      private def parse_20_digits(slice : Bytes) : Int64?
        val = 0_i64
        20.times do |i|
          b = slice[i]
          return nil if b < '0'.ord.to_u8 || b > '9'.ord.to_u8
          val = val * 10_i64 + (b - '0'.ord.to_u8).to_i64
        end
        val
      end

      private def scan_log_versions : {Array(Int64), Array(Int64)}
        entries = list_log_entries
        json_vers = Array(Int64).new(entries.size)
        ckpt_vers = Array(Int64).new
        entries.each do |entry|
          if ver = parse_json_version(entry)
            json_vers << ver
          elsif ver = parse_checkpoint_version(entry)
            ckpt_vers << ver
          end
        end
        json_vers.sort!
        json_vers.uniq!
        ckpt_vers.sort!
        ckpt_vers.uniq!
        {json_vers, ckpt_vers}
      end

      private def read_commit_bytes_into(version : Int64, buf : Bytes) : {Bytes, Bytes}
        path = commit_path(version)
        {% if flag?(:unix) %}
          if (ls = @store).is_a?(::ObjectStore::LocalObjectStore) && !ls.io_pool_active?
            fs_path = ls.resolve(path)
            fd = LibC.open(fs_path, LibC::O_RDONLY)
            if fd < 0
              if Errno.value == Errno::ENOENT
                raise ::ObjectStore::NotFoundError.new("Object not found in LocalObjectStore: #{path.inspect}")
              end
              raise ::File::Error.from_errno("Error opening file", file: fs_path)
            end
            begin
              if LibC.fstat(fd, out st) != 0
                raise ::File::Error.from_errno("Error stating file", file: fs_path)
              end
              sz = st.st_size.to_i32
              return {Bytes.empty, buf} if sz <= 0
              if buf.size < sz
                buf = Bytes.new(Math.max(sz, Math.max(8192, buf.size * 2)))
              end
              ptr = buf.to_unsafe
              total = 0
              while total < sz
                n = LibC.read(fd, (ptr + total).as(Void*), (sz - total).to_u64)
                if n < 0
                  next if Errno.value == Errno::EINTR
                  raise ::File::Error.from_errno("Error reading file", file: fs_path)
                end
                break if n == 0
                total += n.to_i32
              end
              return {buf[0, total], buf}
            ensure
              LibC.close(fd)
            end
          end
        {% end %}
        {@store.get(path), buf}
      end

      private def parse_and_apply_ndjson(
        raw : Bytes,
        active : Hash(String, AddAction),
        skip_commit_info : Bool = false,
        &
      ) : Nil
        ptr = raw.to_unsafe
        len = raw.size
        pos = 0
        while pos < len
          nl_ptr = LibC.memchr((ptr + pos).as(Void*), '\n'.ord, (len - pos).to_u64)
          line_end = nl_ptr ? (nl_ptr.as(Pointer(UInt8)) - ptr).to_i32 : len
          line_slice = raw[pos, line_end - pos]
          pos = line_end + 1

          if action = DeltaAction.parse_line_bytes(line_slice, skip_commit_info: skip_commit_info)
            case action
            when ProtocolAction
              yield action, nil, nil
            when MetadataAction
              yield nil, action, nil
            when CommitInfo
              yield nil, nil, action
            when AddAction
              active[action.path] = action
            when RemoveAction
              active.delete(action.path)
            end
          end
        end
      end

      private def list_log_entries : Array(String)
        entries = @store.list("#{log_dir}/")
        if entries.empty?
          entries = @store.list(log_dir)
        end
        entries
      end

      private def find_best_checkpoint(target : Int64) : Int64?
        if lc = read_last_checkpoint
          if lc.version <= target && @store.exists?(checkpoint_path(lc.version))
            return lc.version
          end
        end
        best : Int64? = nil
        list_checkpoints.each do |cv|
          break if cv > target
          best = cv
        end
        best
      end

      private def apply_actions(
        actions : Array(DeltaAction),
        active : Hash(String, AddAction),
        &
      ) : Nil
        actions.each do |action|
          case action
          when ProtocolAction
            yield action, nil, nil
          when MetadataAction
            yield nil, action, nil
          when CommitInfo
            yield nil, nil, action
          when AddAction
            active[action.path] = action
          when RemoveAction
            active.delete(action.path)
          end
        end
      end

      private def commit_actions(version : Int64, actions : Array(DeltaAction)) : Nil
        ndjson = String.build do |io|
          actions.each do |action|
            io << action.to_json_line << '\n'
          end
        end
        path = commit_path(version)
        unless @store.put_if_absent(path, ndjson.to_slice)
          raise CommitConflictError.new(version, "Delta commit version #{version} already exists at #{path.inspect}")
        end
      end
    end
  end
end
