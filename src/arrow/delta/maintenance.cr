require "./row_changes"
require "./checkpoint_stats"

module Arrow
  module Delta
    # Outcome of `DeltaLog#optimize`. `version` is `nil` if there was nothing to do.
    record OptimizeResult, version : Int64?, files_added : Int32, files_removed : Int32

    # Outcome of `DeltaLog#restore`. `version` is `nil` if the table already has that state.
    record RestoreResult, version : Int64?, files_restored : Int32, files_removed : Int32

    class DeltaLog
      # File actions per V2 checkpoint sidecar.
      private SIDECAR_ACTIONS = 1_000_000
      # Versions between automatic checkpoints of tables that do not say otherwise.
      private DEFAULT_CHECKPOINT_INTERVAL = 100_i64

      # Writes a checkpoint at `version` (default: `latest_version`) and updates
      # `_delta_log/_last_checkpoint`.
      #
      # Tables with the property `delta.checkpointPolicy` set to `v2` get a V2 checkpoint, whose
      # file actions live in `_delta_log/_sidecars/`; others a single Parquet file. Statistics
      # follow `delta.checkpoint.writeStatsAsJson` and `delta.checkpoint.writeStatsAsStruct`,
      # and removed files are kept for `delta.deletedFileRetentionDuration`.
      #
      # ```
      # lc = log.checkpoint
      # lc.version # => latest version
      # ```
      def checkpoint(
        version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions? = nil,
      ) : LastCheckpoint
        snap_version, state = replay(version, keep_tombstones: true)
        metadata = state.metadata
        ProtocolSupport.ensure_writable!(state.protocol, metadata)
        options ||= Properties.writer_options(metadata)
        others = [] of DeltaAction
        state.protocol.try { |action| others << action }
        metadata.try { |action| others << action }
        state.txns.each_value { |txn| others << txn }
        state.domains.each_value { |domain| others << domain unless domain.removed? }
        files = [] of DeltaAction
        # Tombstones protect recently removed files from other engines' VACUUM.
        cutoff = (Time.utc - Properties.retention(metadata)).to_unix_ms
        state.tombstones.each_value { |remove| files << remove if remove.deletion_timestamp > cutoff }
        state.active.each_value { |add| files << add }
        stats = CheckpointStats.for(metadata)

        if metadata.try(&.configuration["delta.checkpointPolicy"]?) == "v2" && ProtocolSupport.feature?(state.protocol, ProtocolSupport::V2_CHECKPOINT)
          bytes = write_v2_checkpoint(snap_version, others, files, options, stats)
        else
          content = CheckpointCodec.encode(others + files, options.compression, stats, page_version: options.data_page_version)
          replace(checkpoint_path(snap_version), content)
          bytes = content.size.to_i64
        end
        lc = LastCheckpoint.new(version: snap_version, size: (others.size + files.size).to_i64, size_in_bytes: bytes, add_files: state.active.size.to_i64)
        newest = read_last_checkpoint.try(&.version) || -1_i64
        # A checkpoint of an old version is of no use to those who want the latest.
        replace(last_checkpoint_path, lc.to_json.to_slice) unless newest > snap_version && @store.exists?(commit_path(newest))
        lc
      end

      # Writes a file that another engine may have written already. Hadoop keeps checksums next
      # to local files, and does not read files that they do not match.
      private def replace(path : String, content : Bytes) : Nil
        if @store.is_a?(::ObjectStore::LocalObjectStore)
          directory, _, name = path.rpartition('/')
          checksum = "#{directory}/.#{name}.crc"
          @store.delete(checksum) if @store.exists?(checksum)
        end
        @store.put(path, content)
      end

      private def write_v2_checkpoint(version : Int64, others : Array(DeltaAction), files : Array(DeltaAction), options : Arrow::Parquet::WriterOptions, stats : CheckpointStats) : Int64
        manifest = [CheckpointMetadataAction.new(version)] of DeltaAction
        manifest.concat(others)
        total = 0_i64
        files.each_slice(SIDECAR_ACTIONS) do |slice|
          content = CheckpointCodec.encode(slice, options.compression, stats, sidecar: true, page_version: options.data_page_version)
          name = "#{UUID.random}.parquet"
          @store.put(Arrow::Dataset::StorePaths.join(log_dir, "_sidecars", name), content)
          total += content.size
          manifest << SidecarAction.new(name, content.size.to_i64, Time.utc.to_unix_ms)
        end
        # The manifest comes last: a checkpoint is only visible once it is complete.
        content = DeltaLog.serialize(manifest)
        @store.put(Arrow::Dataset::StorePaths.join(log_dir, "#{version.to_s.rjust(20, '0')}.checkpoint.#{UUID.random}.json"), content)
        total + content.size
      end

      # Checkpoints the table every `delta.checkpointInterval` (default 100) versions, so that
      # opening it does not take longer with every commit. The commit has already succeeded:
      # problems here only cost later readers some time.
      private def checkpoint_if_due(version : Int64, metadata : MetadataAction?) : Nil
        interval = metadata.try(&.configuration["delta.checkpointInterval"]?).try(&.to_i64?) || DEFAULT_CHECKPOINT_INTERVAL
        return unless interval > 0 && version > 0 && version.divisible_by?(interval)
        checkpoint(version)
      rescue
        nil
      end

      # Deletes commits, checkpoints, and other log files that are not needed for any version
      # of the last `retention`, which defaults to the table property
      # `delta.logRetentionDuration` or else 30 days, counted in whole days. Returns the names
      # of these files. Older versions can no longer be opened afterwards.
      #
      # Nothing happens unless there is a readable checkpoint that is old enough. The commits
      # from the newest such checkpoint on stay. Data files are left to `#vacuum`. Neither does
      # anything happen if that checkpoint is older than the version that
      # `delta.requireCheckpointProtectionBeforeVersion` names.
      #
      # ```
      # log.clean_up_log(retention: 7.days, dry_run: true)
      # ```
      def clean_up_log(retention : Time::Span? = nil, dry_run : Bool = false, now : Time = Time.utc) : Array(String)
        snap = snapshot
        ProtocolSupport.ensure_writable!(snap.protocol, snap.metadata)
        retention ||= Properties.log_retention(snap.metadata)
        cutoff = (now - retention).to_utc.at_beginning_of_day.to_unix_ms
        reached = nil
        since = Properties.in_commit_timestamps_since(snap.metadata).try(&.[0])
        each_moment(since) { |info, timestamp| timestamp <= cutoff ? (reached = info.id) : break }
        listing = scan_log_versions
        base = listing.checkpoints.keys.reverse_each.find { |v| reached.try(&.>=(v)) && usable_checkpoint?(v) } || return [] of String
        # Such tables may have old commits that only some writers understand, which therefore
        # have to go all at once.
        if ProtocolSupport.feature?(snap.protocol, ProtocolSupport::CHECKPOINT_PROTECTION)
          protected_before = snap.metadata.try(&.configuration["delta.requireCheckpointProtectionBeforeVersion"]?) || "0"
          return [] of String unless base >= (protected_before.to_i64? || Int64::MAX)
        end

        doomed = [] of {Int64, String}
        sidecars = {} of String => String
        manifests = [] of String
        # Remote stores leave out a leading slash of the table's path.
        prefix = log_dir.lstrip('/').size + 1
        list_log_entries.each do |path|
          name = path.lstrip('/')[prefix..]
          if side = name.lchop?("_sidecars/")
            sidecars[side] = path
          elsif version = (parse_json_version(path) || parse_checkpoint_name(path).try(&.[0]) || parse_checksum_name(path))
            if version < base
              doomed << {version, path}
            elsif name.includes?(".checkpoint.")
              manifests << path
            end
          elsif range = parse_compaction_name(path)
            doomed << {range[0], path} if range[0] <= base
          end
        end
        # From the oldest on, so that what remains is complete whenever this stops.
        result = doomed.sort!.map(&.[1]) + unused_sidecars(manifests, sidecars, now)
        @store.delete_many(result) unless dry_run || result.empty?
        result.map(&.lstrip('/')[prefix..])
      end

      private def usable_checkpoint?(version : Int64) : Bool
        actions = read_checkpoint(version)
        actions.any?(MetadataAction) && actions.any?(ProtocolAction)
      rescue Arrow::Error | IO::Error | ::ObjectStore::NotFoundError
        false
      end

      # Sidecars that no checkpoint refers to. Those of today and yesterday may belong to one
      # that is still being written.
      private def unused_sidecars(manifests : Array(String), sidecars : Hash(String, String), now : Time) : Array(String)
        return [] of String if sidecars.empty?
        manifests.each do |path|
          read_checkpoint_file(path).each { |action| sidecars.delete(URI.decode(action.path).split('/').last) if action.is_a?(SidecarAction) }
        end
        cutoff = (now - 1.day).to_utc.at_beginning_of_day
        sidecars.values.select { |path| older_than?(path, cutoff) }
      rescue Arrow::Error | IO::Error | ::ObjectStore::NotFoundError
        # What a damaged checkpoint needs is not known.
        [] of String
      end

      # Combines the commits `from..to` into one log compaction file, which readers use in
      # their place. Returns its path. The commits themselves stay.
      #
      # ```
      # log.compact_log(0_i64, 99_i64)
      # ```
      def compact_log(from : Int64, to : Int64) : String
        raise ArgumentError.new("Log compaction needs a range of at least two versions, got #{from}..#{to}") unless 0 <= from < to
        listing = scan_log_versions
        unless segments?(Listing.new(listing.versions), from, to)
          raise VersionNotFoundError.new(from, "Delta commits #{from}..#{to} are not complete at #{@table_path.inspect}")
        end
        snapshot(to).tap { |snap| ProtocolSupport.ensure_writable!(snap.protocol, snap.metadata) }
        state = LogState.new(true)
        replay_commits(state, from, to, to)
        actions = [] of DeltaAction
        state.protocol.try { |action| actions << action }
        state.metadata.try { |action| actions << action }
        state.txns.each_value { |txn| actions << txn }
        state.domains.each_value { |domain| actions << domain }
        state.tombstones.each_value { |remove| actions << remove }
        state.active.each_value { |add| actions << add }
        path = compaction_path(from, to)
        @store.put(path, DeltaLog.serialize(actions))
        path
      end

      # Rewrites small files, and files with deletion vectors, into larger ones without
      # changing any rows. `where` limits the work to partitions; `target_size` defaults to
      # the table property `delta.targetFileSize` or else 128 MiB.
      #
      # Rows of tables with clustering columns are also ordered by these, which holds up to
      # four times `target_size` of files in memory. Files that another engine has clustered
      # stay as they are.
      #
      # ```
      # log.optimize(target_size: 64_i64 * 1024 * 1024)
      # ```
      def optimize(
        target_size : Int64? = nil,
        where : Condition? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions? = nil,
        write_stats : Bool = true,
        max_retries : Int32 = 10,
      ) : OptimizeResult
        info = CommitInfo.new(operation: "OPTIMIZE", operation_parameters: {"predicate" => (where ? [where.to_s] : [] of String).to_json}, is_blind_append: false)
        added = removed = 0
        version = transact(info, max_retries, pool) do |txn|
          added = removed = 0
          snap = txn.snapshot || raise Error.new("Delta table at #{@table_path.inspect} has no commits")
          txn.isolation = Transaction::Isolation::Snapshot
          size = target_size || snap.metadata.try(&.configuration["delta.targetFileSize"]?).try { |text| Properties.bytes?(text) } || 128_i64 << 20
          raise ArgumentError.new("Target file size must be positive") if size <= 0
          change = RowChange.new(self, txn, pool, options, write_stats, false)
          begin
            columns = snap.clustering_columns
            if columns.empty?
              bins(change, snap, where, size).each { |files| change.combine(files) }
            else
              raise ArgumentError.new("OPTIMIZE cannot be limited by partition columns in a clustered table, which has none") if where
              snap.active_files.each { |add| change.compact(add) if add.deletion_vector && !add.clustering_provider.in?(nil, Clustering::PROVIDER) }
              Clustering.cubes(snap.active_files, size).each { |files| change.cluster(files, columns, size) }
            end
            actions = change.finish(data_change: false)
            removed = actions.try(&.count(&.is_a?(RemoveAction))) || 0
            added = actions.try(&.count(&.is_a?(AddAction))) || 0
            txn.operation_metrics = {"numAddedFiles" => added.to_s, "numRemovedFiles" => removed.to_s}
            actions
          ensure
            change.close
          end
        end
        OptimizeResult.new(version, added, removed)
      end

      # Groups of files worth rewriting together.
      private def bins(change : RowChange, snap : DeltaSnapshot, where : Condition?, target : Int64) : Array(Array(AddAction))
        files = snap.active_files
        if where
          filter = RowFilter.new(where, snap.schema, snap.layout.filters)
          files = files.select do |add|
            matches = change.partition_matches?(add, filter)
            raise ArgumentError.new("OPTIMIZE can only be limited by partition columns, not by #{filter.source.inspect}") if matches.nil?
            matches
          end
        end
        result = [] of Array(AddAction)
        files.group_by(&.partition_values).each_value do |group|
          bin = [] of AddAction
          bytes = 0_i64
          group.each do |add|
            next unless add.size < target || add.deletion_vector
            if bytes + add.size > target && !bin.empty?
              result << bin
              bin = [] of AddAction
              bytes = 0_i64
            end
            bin << add
            bytes += add.size
          end
          result << bin
        end
        # A single file only gains from being rewritten if it carries deleted rows.
        result.select { |bin| bin.size > 1 || bin.any?(&.deletion_vector) }
      end

      # Returns the table to the contents, schema, and properties of an earlier version, as a
      # new commit. Fails if files of that version have been vacuumed.
      #
      # ```
      # log.restore(3_i64)
      # ```
      def restore(version : Int64, max_retries : Int32 = 10) : RestoreResult
        info = CommitInfo.new(operation: "RESTORE", operation_parameters: {"version" => version.to_s}, is_blind_append: false)
        restored = removed = 0
        committed = transact(info, max_retries) do |txn|
          snap = txn.snapshot || raise Error.new("Delta table at #{@table_path.inspect} has no commits")
          ProtocolSupport.ensure_removable!(snap.protocol, snap.metadata)
          target = snapshot(version)
          txn.read_whole_table = true
          key = ->(add : AddAction) { {add.path, add.deletion_vector.try(&.unique_id)} }
          current = snap.active_files.to_h { |add| {key.call(add), add} }
          wanted = target.active_files.to_h { |add| {key.call(add), add} }
          back = wanted.reject { |k, _| current.has_key?(k) }.values
          gone = current.reject { |k, _| wanted.has_key?(k) }.values
          back.each { |add| ensure_available!(add, version) }
          restored, removed = back.size, gone.size

          actions = [] of DeltaAction
          metadata = restored_metadata(snap, target)
          protocol = ProtocolSupport.upgrade(snap.protocol, ProtocolSupport.features(target.protocol))
          actions << protocol if protocol
          if (current_protocol = protocol || snap.protocol) && metadata
            ProtocolSupport.ensure_consistent!(current_protocol, metadata)
          end
          actions << metadata if metadata && metadata.to_json_line != txn.metadata.to_json_line
          actions.concat(restored_domains(snap, target))
          now = Time.utc.to_unix_ms
          gone.each { |add| actions << add.to_remove(now) }
          tracked = ProtocolSupport.feature?(snap.protocol, ProtocolSupport::ROW_TRACKING)
          back.each { |add| actions << (tracked && add.base_row_id.nil? ? with_record_count(add) : add).copy_with(data_change: true) }
          actions unless actions.empty?
        end
        RestoreResult.new(committed, restored, removed)
      end

      private def ensure_available!(add : AddAction, version : Int64) : Nil
        paths = [data_file_path(add.path)]
        add.deletion_vector.try(&.file_path).try { |path| paths << data_file_path(path) }
        paths.each do |path|
          raise Error.new("Delta version #{version} cannot be restored: #{path.inspect} has been deleted") unless @store.exists?(path)
        end
      end

      # Metadata of `target`, except for counters and switches that must not go back.
      private def restored_metadata(snap : DeltaSnapshot, target : DeltaSnapshot) : MetadataAction?
        now, old = snap.metadata, target.metadata
        return old unless now && old
        configuration = old.configuration.dup
        now.configuration.each do |key, value|
          configuration[key] = value if key.starts_with?("delta.inCommitTimestamp") || key == "delta.enableInCommitTimestamps" || key.starts_with?("delta.rowTracking.")
        end
        if now.column_mapping?
          raise Error.new("Delta version #{target.version} predates column mapping and cannot be restored") unless old.column_mapping?
          ids = [now, old].compact_map(&.configuration[TableSchema::MAX_ID]?.try(&.to_i64?))
          configuration[TableSchema::MAX_ID] = ids.max.to_s unless ids.empty?
        end
        columns = TableSchema.new(old.schema_string)
        latest = TableSchema.new(now.schema_string)
        columns.fields.each do |field|
          next unless i = latest.index(field["name"].as_s)
          mine, theirs = columns.metadata(field), latest.metadata(latest.fields[i])
          next unless (step = mine["delta.identity.step"]?.try(&.as_i64?)) && (last = theirs["delta.identity.highWaterMark"]?.try(&.as_i64?))
          own = mine["delta.identity.highWaterMark"]?.try(&.as_i64?)
          columns.set(field, "delta.identity.highWaterMark", own ? (step > 0 ? Math.max(own, last) : Math.min(own, last)) : last)
        end
        old.copy_with(schema_string: columns.to_json, configuration: configuration)
      end

      private def restored_domains(snap : DeltaSnapshot, target : DeltaSnapshot) : Array(DeltaAction)
        actions = [] of DeltaAction
        snap.domains.each do |name, domain|
          next if name == Transaction::ROW_TRACKING_DOMAIN || target.domains.has_key?(name)
          actions << DomainMetadataAction.new(name, domain.configuration, removed: true)
        end
        target.domains.each do |name, domain|
          next if name == Transaction::ROW_TRACKING_DOMAIN || snap.domains[name]?.try(&.configuration) == domain.configuration
          actions << domain
        end
        actions
      end

      # Deletes files that no version within `retention` refers to: data files, deletion
      # vectors, and change data. `retention` defaults to the table property
      # `delta.deletedFileRetentionDuration` or else 7 days. Active files in the latest snapshot
      # and files under `_delta_log/` are never deleted.
      # Neither are files of other Delta tables below this one. Raises if the store lists none
      # of the active files.
      # When `dry_run` is `true`, returns the relative paths that would be deleted without
      # modifying the underlying `ObjectStore`.
      #
      # ```
      # candidates = log.vacuum(retention: 0.seconds, dry_run: true)
      # deleted = log.vacuum(retention: 0.seconds)
      # ```
      def vacuum(
        retention : Time::Span? = nil,
        dry_run : Bool = false,
        now : Time = Time.utc,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Array(String)
        version, state = replay(nil, keep_tombstones: true)
        ProtocolSupport.ensure_writable!(state.protocol, state.metadata)
        retention ||= Properties.retention(state.metadata)
        table = file_id(@table_path)
        inside = table.empty? ? "" : "#{table}/"
        active = Set(String).new
        # Names of files that seem to lie elsewhere. An absolute path may still lead into
        # the table in a way that the store does not know of, so that these are kept as well.
        elsewhere = Set(String).new
        state.active.each_value do |add|
          {add.path, add.deletion_vector.try(&.file_path)}.each do |name|
            next unless name
            path = store_path?(name)
            active << file_id(path) if path
            elsewhere << file_id(::File.basename(URI.decode(name))) if path.nil? || name.starts_with?('/')
          end
        end
        # When each file was last part of the table.
        tombstones = {} of String => Int64
        note = ->(remove : RemoveAction) do
          {remove.path, remove.deletion_vector.try(&.file_path)}.each do |name|
            next unless name && (path = store_path?(name))
            id = file_id(path)
            tombstones[id] = Math.max(tombstones[id]? || Int64::MIN, remove.deletion_timestamp)
          end
        end
        state.tombstones.each_value { |remove| note.call(remove) }
        if retention > Properties.retention(state.metadata)
          # Checkpoints have dropped removals that the table itself does not keep for so long.
          each_available_commit(version) { |action| note.call(action) if action.is_a?(RemoveAction) }
        end

        cutoff = now - retention
        depth = table.empty? ? 0 : table.count('/') + 1
        full_paths = [] of String
        result = [] of String
        listed = @store.list(@table_path.empty? ? "" : "#{@table_path}/")
        # A store that names its files in another way than the table does would lose them all.
        unless (known = active.select(&.starts_with?(inside))).empty? || listed.any? { |path| known.includes?(file_id(path)) }
          raise Error.new("Nothing was vacuumed: none of the files of Delta table #{@table_path.inspect} is in the listing of its directory")
        end
        others = nested_tables(listed, depth)
        listed.each do |full_path|
          id = file_id(full_path)
          next if !id.starts_with?(inside) || active.includes?(id)
          segments = segments(full_path)[depth..]
          rel = segments.join('/')
          next if !table_file?(rel) || elsewhere.includes?(id.rpartition('/')[2])
          next if !others.empty? && (1...segments.size).any? { |n| others.includes?(segments[0, n]) }
          expired = if retention <= Time::Span::ZERO
                      true
                    elsif removed_at = tombstones[id]?
                      removed_at <= cutoff.to_unix_ms
                    else
                      older_than?(full_path, cutoff)
                    end
          next unless expired
          full_paths << full_path
          result << rel
        end
        @store.delete_many(full_paths) unless dry_run || full_paths.empty?
        result.sort!
      end

      # Directories of other Delta tables below this one, given its files.
      private def nested_tables(listed : Array(String), depth : Int32) : Set(Array(String))
        result = Set(Array(String)).new
        listed.each do |path|
          next unless path.includes?("/_delta_log/")
          segments = segments(path)[depth..]
          at = segments.index("_delta_log") || next
          result << segments[0, at] if at > 0
        end
        result
      end

      private def segments(path : String) : Array(String)
        path.split('/').reject!(&.in?("", "."))
      end

      # Equal for all names by which a store may know a file. Some file systems do not tell
      # `p=A` from `p=a`, or one encoding of an accented letter from another, and put both into
      # whichever directory was there first.
      private def file_id(path : String) : String
        path = segments(path).join('/') if path.starts_with?('/') || path.ends_with?('/') || path.starts_with?('.') || path.includes?("//") || path.includes?("/.")
        return path.downcase if path.ascii_only?
        return path unless path.valid_encoding?
        path.unicode_normalize(:nfd).downcase(Unicode::CaseOptions::Fold).unicode_normalize(:nfd)
      end

      # Yields the actions of all commits up to `last` that still have their file.
      private def each_available_commit(last : Int64, & : DeltaAction ->) : Nil
        versions = scan_log_versions.versions
        first = 0
        while (from = versions[first]?) && from <= last
          size = 1
          while versions[first + size]? == from + size && from + size <= last
            size += 1
          end
          each_commit_file(from, from + size - 1) do |raw, _|
            each_ndjson_action(raw, skip_commit_info: true) { |action| yield action }
          end
          first += size
        end
      end

      private def older_than?(path : String, cutoff : Time) : Bool
        @store.head(path).last_modified.try(&.<=(cutoff)) || false
      rescue ::ObjectStore::NotFoundError
        false
      end

      # Whether vacuum is responsible for `relative_path`. Directories starting with `_` or `.`
      # (other than partition directories and change data) belong to other features.
      private def table_file?(relative_path : String) : Bool
        segments = relative_path.split('/')
        name = segments.last
        return false unless name.ends_with?(".parquet") || (name.starts_with?("deletion_vector_") && name.ends_with?(".bin"))
        segments.shift if segments.first == "_change_data"
        segments.none? { |segment| segment.starts_with?('.') || (segment.starts_with?('_') && !segment.includes?('=')) }
      end
    end
  end
end
