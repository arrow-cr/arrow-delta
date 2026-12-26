require "uuid"
require "uri"
require "sync"
require "arrow-parquet"
require "object-store"
require "./errors"
require "./actions"
require "./stats"
require "./protocol"
require "./partitioning"
require "./checkpoint_codec"
require "./file_index"

module Arrow
  module Delta
    # Materialized state of a Delta Lake table at a specific transaction log version.
    #
    # ```
    # snap = log.snapshot
    # snap.version
    # snap.schema.column_names
    # snap.active_files.size
    # ```
    class DeltaSnapshot
      # Transaction log version represented by this snapshot.
      getter version : Int64

      # Resolved `Arrow::Schema` at `#version`.
      getter schema : Arrow::Schema

      # All live `AddAction` Parquet data files active at `#version`.
      getter active_files : Array(AddAction)

      # Latest `MetadataAction` in effect at `#version`, if present.
      getter metadata : MetadataAction?

      # Latest `ProtocolAction` in effect at `#version`, if present.
      getter protocol : ProtocolAction?

      # Latest `CommitInfo` action recorded at `#version`, if present.
      getter commit_info : CommitInfo?

      # Metadata domains in effect at `#version`, keyed by name.
      getter domains : Hash(String, DomainMetadataAction)

      # Latest version committed by each application (`txn` actions), keyed by application id.
      getter transactions : Hash(String, Int64)

      # Creates a `DeltaSnapshot` for `version`, `schema`, and `active_files`
      # along with optional `metadata`, `protocol`, and `commit_info`.
      def initialize(
        @version : Int64,
        @schema : Arrow::Schema,
        @active_files : Array(AddAction),
        @metadata : MetadataAction? = nil,
        @protocol : ProtocolAction? = nil,
        @commit_info : CommitInfo? = nil,
        @domains : Hash(String, DomainMetadataAction) = {} of String => DomainMetadataAction,
        @transactions : Hash(String, Int64) = {} of String => Int64,
        file_index : FileIndex? = nil,
      )
        @file_index = file_index || FileIndex.new(@active_files)
      end

      # :nodoc:
      getter file_index : FileIndex

      # :nodoc:
      # How `#schema` is stored in data files.
      getter layout : ColumnLayout { ColumnLayout.new(@schema, @metadata) }

      # Columns by which the table is clustered (liquid clustering), as named in its schema.
      def clustering_columns : Array(String)
        domain = @domains["delta.clustering"]? || return [] of String
        physical = JSON.parse(domain.configuration)["clusteringColumns"].as_a.map(&.as_a.map(&.as_s))
        physical.map { |path| layout.logical_path?(path) || path.join('.') }
      rescue JSON::ParseException | KeyError | TypeCastError
        raise Error.new("Delta clustering metadata is malformed")
      end
    end

    # Delta Lake transaction log reader and ACID writer backed by any `::ObjectStore`.
    # Manages `_delta_log/00000000000000000000.json`, Parquet checkpoints,
    # `_last_checkpoint`, optimistic concurrency control, and vacuum.
    #
    # ```
    # log = Arrow::Delta::DeltaLog.new(store, "lake/events")
    # log.create(schema)
    # snap = log.snapshot
    # ```
    class DeltaLog
      # Flat schema of checkpoints written by arrow-delta 1.0.0, which remain readable.
      # New checkpoints use the standard nested Delta checkpoint schema.
      CHECKPOINT_SCHEMA = Arrow::Schema.new([
        Arrow::Field.new("action_type", Arrow::DataType.utf8_view, nullable: false),
        Arrow::Field.new("action_json", Arrow::DataType.utf8_view, nullable: false),
      ])

      # New commits looked for one by one before the log is listed instead.
      private MAX_PROBED_COMMITS = 100
      # Commits requested at a time from remote stores, or chunks of commits from local ones.
      private LOG_READ_AHEAD = 32
      # Local commits read by one thread at a time, and how many are worth several threads.
      private COMMITS_PER_CHUNK = 128
      private PARALLEL_COMMITS  = 512

      # Underlying object store backing the table and `_delta_log/`.
      getter store : ::ObjectStore

      # Normalized root path of the Delta table within `#store`.
      getter table_path : String

      @cached_state : CachedState? = nil

      # Creates a `DeltaLog` handle over `store` rooted at `table_path`.
      def initialize(@store : ::ObjectStore, table_path : String)
        @table_path = DeltaLog.root_path(@store, table_path)
        @cache_lock = Sync::Mutex.new
      end

      # `path` as `store` lists what is in it. File systems know a directory by many names, such
      # as `./t`, `a//t`, or its absolute path.
      protected def self.root_path(store : ::ObjectStore, path : String) : String
        joined = Arrow::Dataset::StorePaths.join(path)
        return joined unless store.is_a?(::ObjectStore::LocalObjectStore) && !store.root.empty?
        root, full = store.resolve(""), store.resolve(joined)
        full == root ? "" : full.lchop(root).lchop('/')
      rescue ArgumentError
        # Outside of the store, which says so when the table is used.
        joined || path
      end

      # Returns the object-store path of the `_delta_log` directory.
      def log_dir : String
        Arrow::Dataset::StorePaths.join(@table_path, "_delta_log")
      end

      # Returns the 20-digit zero-padded JSON commit file path for `version`.
      def commit_path(version : Int64) : String
        Arrow::Dataset::StorePaths.join(log_dir, "#{version.to_s.rjust(20, '0')}.json")
      end

      # Returns the 20-digit zero-padded Parquet checkpoint path for `version`.
      def checkpoint_path(version : Int64) : String
        Arrow::Dataset::StorePaths.join(log_dir, "#{version.to_s.rjust(20, '0')}.checkpoint.parquet")
      end

      # Returns the path to `_delta_log/_last_checkpoint`.
      def last_checkpoint_path : String
        Arrow::Dataset::StorePaths.join(log_dir, "_last_checkpoint")
      end

      # Returns where the file at `path` of an action lies in the store. As the protocol
      # demands, that is below `#table_path`, unless `path` is absolute.
      def data_file_path(relative_path : String) : String
        path = URI.decode(relative_path)
        raise Error.new("Delta file path #{relative_path.inspect} is not valid UTF-8") unless path.valid_encoding?
        if path.starts_with?('/')
          absolute_path(path).try { |inside| return inside }
        elsif absolute_uri?(relative_path)
          return absolute_path(path) || raise Arrow::UnsupportedError.new("Delta file #{relative_path.inspect} lies outside the object store of table #{@table_path.inspect}")
        end
        return below_table(relative_path, path) if path.starts_with?('.') || path.includes?("/.") || path.includes?("//")
        Arrow::Dataset::StorePaths.join(@table_path, path)
      end

      # Whether an encoded path of an action starts with a scheme.
      private def absolute_uri?(path : String) : Bool
        path.matches?(/\A[A-Za-z][A-Za-z0-9+.\-]*:\//)
      end

      # Resolves `.`, `..`, and empty segments as other engines do.
      private def below_table(name : String, path : String) : String
        above = 0
        rest = [] of String
        path.split('/') do |segment|
          case segment
          when "", "." then next
          when ".."    then rest.pop? || (above += 1)
          else              rest << segment
          end
        end
        return Arrow::Dataset::StorePaths.join(@table_path, rest.join('/')) if above == 0
        base = @table_path.lstrip('/').split('/', remove_empty: true)
        if above > base.size
          raise Arrow::UnsupportedError.new("Delta file #{name.inspect} lies outside the object store of table #{@table_path.inspect}")
        end
        root = @table_path.starts_with?('/') ? "/" : ""
        "#{root}#{(base[0, base.size - above] + rest).join('/')}"
      end

      # Maps an absolute path or `file:` URI into the local store root, if it lies inside.
      private def absolute_path(uri : String) : String?
        store = @store
        return unless store.is_a?(::ObjectStore::LocalObjectStore) && (uri.starts_with?("file:/") || uri.starts_with?('/'))
        full = "/#{uri.lchop("file:").lstrip('/')}"
        # Without a root, the store takes absolute paths as they are.
        return full if store.root.empty?
        root = "#{store.resolve("").rstrip('/')}/"
        full[root.size..] if full.starts_with?(root)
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
        scan_log_versions.checkpoints.keys
      end

      # Returns the latest committed version, or `-1` if no commits exist yet.
      def latest_version : Int64
        listing = scan_log_versions
        newest_version(listing)
      end

      # Listings of some object stores lag behind, so later commits are probed one by one.
      private def newest_version(listing : Listing) : Int64
        latest = Math.max(listing.versions.last? || -1_i64, listing.checkpoints.last_key? || -1_i64)
        cached = @cache_lock.synchronize { @cached_state }
        latest = cached.version if cached && cached.version > latest && commit_e_tag(cached.version) == cached.e_tag
        while @store.exists?(commit_path(latest + 1))
          latest += 1
        end
        latest
      end

      # O(1) check whether any Delta version strictly greater than `version` exists,
      # avoiding a full directory listing of `_delta_log/` on every live table scan.
      def has_newer_version?(version : Int64) : Bool
        next_ver = version + 1_i64
        @store.exists?(commit_path(next_ver)) || @store.exists?(checkpoint_path(next_ver))
      end

      # Returns `true` if at least one Delta commit or checkpoint exists at `#table_path`.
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
        failure : Exception? = nil
        (scan_log_versions.checkpoints[version]? || [[checkpoint_path(version)]]).each do |files|
          return read_checkpoint_files(files)
        rescue ex : Arrow::Error | IO::Error | ::ObjectStore::NotFoundError
          failure ||= ex
        end
        raise failure || Error.new("Delta checkpoint #{version} does not exist")
      end

      private def read_checkpoint_files(paths : Array(String)) : Array(DeltaAction)
        actions = [] of DeltaAction
        paths.each { |path| actions.concat(read_checkpoint_file(path)) }
        # V2 checkpoints keep file actions in sidecar files.
        actions.dup.each do |action|
          next unless action.is_a?(SidecarAction)
          path = URI.decode(action.path)
          path = Arrow::Dataset::StorePaths.join(log_dir, "_sidecars", path) unless path.includes?('/')
          actions.concat(read_checkpoint_file(path))
        end
        actions
      end

      private def read_checkpoint_file(path : String) : Array(DeltaAction)
        bytes = @store.get(path)
        return CheckpointCodec.decode(bytes) unless path.ends_with?(".json")
        actions = [] of DeltaAction
        each_ndjson_action(bytes) { |action| actions << action }
        actions
      end

      # Atomically commits `actions` at `version` using optimistic concurrency
      # control (`ObjectStore#put_if_absent`), raising `CommitConflictError` if
      # `version` already exists.
      #
      # ```
      # log.commit(1_i64, [add_action, Arrow::Delta::CommitInfo.new("WRITE")])
      # ```
      def commit(version : Int64, actions : Array(DeltaAction)) : Int64
        # Tells this commit from that of another writer if a repeated request finds it.
        txn_id = actions.each.compact_map(&.as?(CommitInfo).try(&.txn_id)).first?
        put_commit(version, DeltaLog.serialize(actions), txn_id)
        version
      end

      # Reconstructs the table `DeltaSnapshot` at `version` (or latest if `nil`),
      # loading from the highest usable Parquet checkpoint `<= target` when
      # present and replaying subsequent JSON commits.
      #
      # ```
      # latest = log.snapshot
      # v0 = log.snapshot(0_i64)
      # ```
      def snapshot(
        version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : DeltaSnapshot
        target, state = replay(version)
        protocol = state.protocol
        metadata = state.metadata
        ProtocolSupport.ensure_readable!(protocol, metadata)

        commit_info = state.commit_info
        if commit_info.nil? && metadata.try(&.enabled?("delta.enableInCommitTimestamps"))
          # Checkpoints do not record commit information.
          commit_info = read_commit_info?(target)
        end

        active_files = state.active_files
        schema = if m = metadata
                   m.schema
                 elsif first = active_files.first?
                   full = data_file_path(first.path)
                   Arrow::Parquet::Reader.read_metadata(@store, full).to_arrow_schema
                 else
                   raise Arrow::SchemaError.new("Delta snapshot v#{target} at #{@table_path.inspect} has no metadata or active files")
                 end

        transactions = state.txns.transform_values(&.version)
        DeltaSnapshot.new(target, schema, active_files, metadata, protocol, commit_info, state.domains.reject { |_, d| d.removed? }, transactions, state.file_index)
      end

      private def read_commit_info?(version : Int64) : CommitInfo?
        bytes = @store.get_if_exists(commit_path(version)) || return
        found = nil
        each_ndjson_action(bytes) { |action| found ||= action if action.is_a?(CommitInfo) }
        found
      end

      # Mutable result of replaying the log up to some version.
      private class LogState
        getter active = Hash(String, AddAction).new
        getter tombstones = Hash(String, RemoveAction).new
        getter txns = Hash(String, TxnAction).new
        # Includes removed domains, which log compactions have to record.
        getter domains = Hash(String, DomainMetadataAction).new
        @active_files : Array(AddAction)? = nil
        @file_index : FileIndex? = nil
        property protocol : ProtocolAction?
        property metadata : MetadataAction?
        property commit_info : CommitInfo?

        def initialize(@keep_tombstones : Bool = false)
        end

        def initialize(base : LogState)
          @keep_tombstones = false
          @active = base.active.dup
          @txns = base.txns.dup
          @domains = base.domains.dup
          @protocol = base.protocol
          @metadata = base.metadata
          @commit_info = base.commit_info
        end

        # Active files in log order, shared by all snapshots of this state.
        def active_files : Array(AddAction)
          @active_files ||= @active.values
        end

        def file_index : FileIndex
          @file_index ||= FileIndex.new(active_files)
        end

        def apply(action : DeltaAction) : Nil
          case action
          when AddAction
            key = file_key(action.path, action.deletion_vector)
            @active[key] = action
            @tombstones.delete(key) if @keep_tombstones
          when RemoveAction
            key = file_key(action.path, action.deletion_vector)
            @active.delete(key)
            @tombstones[key] = action if @keep_tombstones
          when ProtocolAction then @protocol = action
          when MetadataAction then @metadata = action
          when CommitInfo     then @commit_info = action
          when TxnAction      then @txns[action.app_id] = action
          when DomainMetadataAction
            @domains[action.domain] = action
          end
        end

        # A logical file is identified by its path and deletion vector.
        private def file_key(path : String, dv : DeletionVector?) : String
          dv ? "#{path}\0#{dv.unique_id}" : path
        end
      end

      # Latest replayed state, reused so that refreshing a handle only reads new commits.
      private record CachedState, version : Int64, e_tag : String, state : LogState

      # Replays the log up to `version` (default latest). Raises when any log file
      # needed to reconstruct that version is missing or unreadable.
      private def replay(version : Int64?, keep_tombstones : Bool = false) : {Int64, LogState}
        if recent = replay_recent(version, keep_tombstones)
          return recent
        end
        listing = scan_log_versions
        latest = version && version <= (listing.versions.last? || -1_i64) ? version : newest_version(listing)
        target = version || latest
        if target < 0_i64
          raise EmptyLogError.new("Delta table at #{@table_path.inspect} has no commits")
        end
        unless listing.checkpoints.has_key?(target) || (target <= latest && (listing.versions.bsearch { |v| v >= target } == target || @store.exists?(commit_path(target))))
          raise VersionNotFoundError.new(target, "Delta version #{target} does not exist at #{@table_path.inspect}")
        end

        state = replay_from_checkpoint(listing, target, keep_tombstones)
        remember(target, state) if version.nil? && !keep_tombstones
        {target, state}
      end

      # Replays the end of the log from the cached state or the last checkpoint without listing
      # the log, so that its length does not matter. `nil` if there is no usable state, it is
      # far behind, or `version` lies before it.
      private def replay_recent(version : Int64?, keep_tombstones : Bool) : {Int64, LogState}?
        cached = @cache_lock.synchronize { @cached_state } unless keep_tombstones
        if cached && commit_e_tag(cached.version) == cached.e_tag
          first, base = cached.version, cached.state
        else
          cached = nil
          first = read_last_checkpoint.try(&.version) || return
          return unless @store.exists?(commit_path(first))
        end
        return if version && version < first
        latest = newest_after?(first, version) || return
        return if version && version != latest
        latest = newest_listed?(latest) || return unless cached || version
        unless state = base
          state = LogState.new(keep_tombstones)
          begin
            read_checkpoint_files([checkpoint_path(first)]).each { |action| state.apply(action) }
          rescue Arrow::Error | IO::Error | ::ObjectStore::NotFoundError
            return
          end
          return unless state.metadata && state.protocol
        end
        if latest > first
          state = LogState.new(state) if base
          state.commit_info = nil
          replay_commits(state, first + 1, latest, latest)
        end
        remember(latest, state) unless version || keep_tombstones || (cached && latest == first)
        {latest, state}
      end

      # Newest version, given one that exists, or `limit` if that comes first. Commits are probed
      # one by one. `nil` if there are many or anything suggests that some are missing, which
      # takes a listing to find out: logs are trimmed up to a checkpoint while others read them.
      private def newest_after?(version : Int64, limit : Int64? = nil) : Int64?
        latest = version
        while latest != limit && @store.exists?(commit_path(latest + 1))
          latest += 1
          return if latest - version > MAX_PROBED_COMMITS
        end
        return latest if latest == limit
        return if @store.exists?(commit_path(latest + 2))
        checkpoint = read_last_checkpoint
        latest unless checkpoint && checkpoint.version > latest
      end

      # Commits per listing in `#newest_listed?`: those that share all but the last digits.
      private LISTED_DIGITS = 3

      # Newest version, given one after which none was found, or `nil` if there are later ones
      # behind a gap. An old `_last_checkpoint` whose version survived a clean-up that removed
      # the next ones would otherwise pass for the end of the log. To be quick with long logs,
      # remote stores only list the next 1000 versions or more.
      private def newest_listed?(latest : Int64) : Int64?
        later = [] of Int64
        note = ->(name : String) do
          version = parse_json_version(name) || parse_checkpoint_name(name).try(&.[0])
          later << version if version && version > latest
        end
        store = @store
        if store.is_a?(::ObjectStore::LocalObjectStore)
          # Much faster than a listing, which looks at each of the files.
          after = padded(latest)
          Dir.each_child(store.resolve(log_dir)) { |name| note.call(name) if name > after }
        else
          block = latest // 10_i64 ** LISTED_DIGITS
          listings = {block, block + 1}.map { |number| list_later("#{log_dir}/#{padded(number)[LISTED_DIGITS..]}") }
          listings.each do |listing|
            entries = listing.receive
            raise entries if entries.is_a?(Exception)
            entries.each(&note)
          end
        end
        later.sort!.uniq!
        later.each_with_index { |version, i| return unless version == latest + i + 1 }
        later.last? || latest
      end

      private def list_later(prefix : String) : Channel(Array(String) | Exception)
        result = Channel(Array(String) | Exception).new(1)
        spawn do
          result.send(@store.list(prefix))
        rescue ex
          result.send(ex)
        end
        result
      end

      private def padded(version : Int64) : String
        version.to_s.rjust(20, '0')
      end

      private def remember(version : Int64, state : LogState) : Nil
        e_tag = commit_e_tag(version) || return
        @cache_lock.synchronize { @cached_state = CachedState.new(version, e_tag, state) }
      end

      private def commit_e_tag(version : Int64) : String?
        @store.head(commit_path(version)).e_tag
      rescue ::ObjectStore::NotFoundError
        nil
      end

      private def replay_from_checkpoint(listing : Listing, target : Int64, keep_tombstones : Bool) : LogState
        failure : Exception? = nil
        checkpoints = listing.checkpoints
        checkpoints.keys.reverse_each do |ckpt|
          next if ckpt > target || !(segments = segments?(listing, ckpt + 1, target))
          checkpoints[ckpt].each do |files|
            state = LogState.new(keep_tombstones)
            begin
              read_checkpoint_files(files).each { |action| state.apply(action) }
              raise Error.new("Delta checkpoint #{ckpt} has no metadata") unless state.metadata
              raise Error.new("Delta checkpoint #{ckpt} has no protocol") unless state.protocol
            rescue ex : Arrow::Error | IO::Error | ::ObjectStore::NotFoundError
              # The JSON commits are authoritative; fall back to another checkpoint or a full replay.
              failure ||= ex
              next
            end
            replay_segments(state, segments, target)
            return state
          end
        end

        unless segments = segments?(listing, 0_i64, target)
          detail = failure ? "checkpoint is unreadable (#{failure.message}) and" : "no usable checkpoint exists and"
          raise VersionNotFoundError.new(target, "Delta version #{target} at #{@table_path.inspect} cannot be reconstructed: #{detail} some JSON commit files up to it are missing")
        end
        state = LogState.new(keep_tombstones)
        replay_segments(state, segments, target)
        state
      end

      # Files that together hold the changes of `first..last`: commits, and log compactions
      # where they cover several commits at once. `nil` if a version is missing.
      private def segments?(listing : Listing, first : Int64, last : Int64) : Array({Int64, Int64})?
        result = Array({Int64, Int64}).new(Math.max(0_i64, Math.min(last - first + 1, 1_000_000_i64)))
        versions = listing.versions
        idx = versions.bsearch_index { |v| v >= first } || versions.size
        expected = first
        while expected <= last
          if (ends = listing.compactions[expected]?) && (to = ends.select { |e| e <= last }.max?)
            result << {expected, to}
            expected = to + 1
            idx = versions.bsearch_index { |v| v >= expected } || versions.size
            next
          end
          if versions[idx]? == expected
            idx += 1
          elsif !@store.exists?(commit_path(expected))
            return
          end
          result << {expected, expected}
          expected += 1
        end
        result
      end

      private def replay_segments(state : LogState, segments : Array({Int64, Int64}), target : Int64) : Nil
        state.commit_info = nil unless segments.empty?
        idx = 0
        while segment = segments[idx]?
          from, to = segment
          idx += 1
          if from < to
            if apply_compaction(state, from, to)
              state.commit_info = read_commit_info?(to) if to == target
              next
            end
          else
            while (following = segments[idx]?) && following[0] == following[1]
              to = following[1]
              idx += 1
            end
          end
          replay_commits(state, from, to, target)
        end
      end

      # Applies the log compaction of `from..to`; `false` if it is damaged or gone.
      private def apply_compaction(state : LogState, from : Int64, to : Int64) : Bool
        bytes = @store.get_if_exists(compaction_path(from, to)) || return false
        actions = [] of DeltaAction
        each_ndjson_action(bytes, skip_commit_info: true) { |action| actions << action }
        actions.each { |action| state.apply(action) }
        true
      rescue Arrow::Error | JSON::ParseException | KeyError | TypeCastError
        false
      end

      private def replay_commits(state : LogState, first : Int64, last : Int64, target : Int64) : Nil
        {% if flag?(:execution_context) %}
          if last - first >= PARALLEL_COMMITS && @store.is_a?(::ObjectStore::LocalObjectStore) &&
             (context = Arrow::Dataset::ParallelScanContext.resolve)
            each_commit_chunk(context, first, last, target) { |actions| actions.each { |action| state.apply(action) } }
            return
          end
        {% end %}
        each_commit_file(first, last) do |raw, version|
          each_ndjson_action(raw, skip_commit_info: version < target) { |action| state.apply(action) }
        end
      end

      {% if flag?(:execution_context) %}
        # Yields the actions of the commits `first..last` in order, in chunks that are read and
        # parsed on several threads: opening that many local files takes far longer than
        # everything else.
        private def each_commit_chunk(
          context : Fiber::ExecutionContext::Parallel, first : Int64, last : Int64, target : Int64, & : Array(DeltaAction) ->
        ) : Nil
          pending = Deque(Channel(Array(DeltaAction) | Exception)).new
          from = first
          while from <= last || !pending.empty?
            while from <= last && pending.size < LOG_READ_AHEAD
              to = Math.min(from + COMMITS_PER_CHUNK - 1, last)
              pending << parse_commits(context, from, to, target)
              from = to + 1
            end
            actions = pending.shift.receive
            raise actions if actions.is_a?(Exception)
            yield actions
          end
        end

        private def parse_commits(
          context : Fiber::ExecutionContext::Parallel, first : Int64, last : Int64, target : Int64,
        ) : Channel(Array(DeltaAction) | Exception)
          # Buffered, so that the fiber ends even if nobody wants the result any more.
          result = Channel(Array(DeltaAction) | Exception).new(1)
          context.spawn do
            actions = [] of DeltaAction
            each_commit_file(first, last) do |raw, version|
              each_ndjson_action(raw, skip_commit_info: version < target) { |action| actions << action }
            end
            result.send(actions)
          rescue ex
            result.send(ex)
          end
          result
        end
      {% end %}

      # Yields the content of the commits `first..last` in order. The bytes are only valid
      # within the block. Several requests to remote stores are in flight at a time.
      private def each_commit_file(first : Int64, last : Int64, & : Bytes, Int64 ->) : Nil
        if @store.is_a?(::ObjectStore::LocalObjectStore) || last - first < 2
          read_buf = Bytes.empty
          first.upto(last) do |version|
            raw, read_buf = Arrow::Dataset::FastParquetIO.read_small_file_into(@store, commit_path(version), read_buf)
            yield raw, version
          end
          return
        end
        requested = first
        pending = Deque(Channel(Bytes | Exception)).new
        first.upto(last) do |version|
          while requested <= last && pending.size < LOG_READ_AHEAD
            pending << request(commit_path(requested))
            requested += 1
          end
          content = pending.shift.receive
          raise content if content.is_a?(Exception)
          yield content, version
        end
      end

      private def request(path : String) : Channel(Bytes | Exception)
        # Buffered, so that the fiber ends even if nobody wants the result any more.
        result = Channel(Bytes | Exception).new(1)
        spawn do
          result.send(@store.get(path))
        rescue ex
          result.send(ex)
        end
        result
      end

      # Returns chronological commit history descriptors (`Arrow::Dataset::SnapshotInfo`)
      # across all committed JSON log versions and checkpoint-only versions.
      def snapshot_history : Array(Arrow::Dataset::SnapshotInfo)
        listing = scan_log_versions
        json_vers, checkpoints = listing.versions, listing.checkpoints
        newest = newest_version(listing)
        ((json_vers.last? || newest) + 1).upto(newest) { |v| json_vers << v }
        committed = json_vers.to_set
        all_vers = (json_vers + checkpoints.keys).uniq!.sort!
        history = Array(Arrow::Dataset::SnapshotInfo).new(all_vers.size)
        first = 0
        while from = all_vers[first]?
          size = 1
          if committed.includes?(from)
            # Commits that follow each other are requested together.
            while all_vers[first + size]? == from + size && committed.includes?(from + size)
              size += 1
            end
            each_commit_file(from, from + size - 1) do |raw, version|
              info = nil
              each_ndjson_action(raw) { |action| info ||= action.as?(CommitInfo) }
              ts = info.try { |found| found.in_commit_timestamp || (found.timestamp > 0 ? found.timestamp : nil) }
              ts ||= commit_written_at(version)
              history << history_entry(version, ts > 0 ? ts : nil, info.try(&.operation))
            end
          else
            written = begin
              @store.head(checkpoints[from][0][0]).last_modified.try(&.to_unix_ms)
            rescue ::ObjectStore::NotFoundError
            end
            history << history_entry(from, written, "CHECKPOINT")
          end
          first += size
        end
        # Checkpoints may be written long after their version, but not that version after the next.
        (history.size - 2).downto(0) do |i|
          entry = history[i]
          next if committed.includes?(entry.id)
          ts, following = entry.timestamp_ms, history[i + 1].timestamp_ms
          history[i] = history_entry(entry.id, following - 1, entry.operation) if following && (ts.nil? || ts >= following)
        end
        history
      end

      # :nodoc:
      # Yields the versions in the history with their time, each later than those before it.
      # The first version with in-commit timestamps, `switched`, starts over: they are certain.
      def each_moment(switched : Int64? = nil, & : Arrow::Dataset::SnapshotInfo, Int64 ->) : Nil
        last = Int64::MIN
        snapshot_history.each do |info|
          next unless timestamp = info.timestamp_ms
          last = timestamp > last || info.id == switched ? timestamp : last + 1
          yield info, last
        end
      end

      private def history_entry(version : Int64, timestamp : Int64?, operation : String?) : Arrow::Dataset::SnapshotInfo
        Arrow::Dataset::SnapshotInfo.new(id: version, timestamp_ms: timestamp, parent_id: version > 0 ? version - 1 : nil, operation: operation)
      end

      # Creates a new Delta table at version 0 (`ProtocolAction` + `MetadataAction`,
      # optional initial `batches`, and `CommitInfo`). Raises `CommitConflictError`
      # if version 0 already exists.
      #
      # ```
      # log.create(schema, name: "orders", partition_columns: ["region"])
      # ```
      def create(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch) = [] of Arrow::RecordBatch,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        name : String? = nil,
        description : String? = nil,
        partition_columns : Array(String) = [] of String,
        configuration : Hash(String, String) = {} of String => String,
        partition_values : PartitionValuesInput = {} of String => String?,
        options : Arrow::Parquet::WriterOptions? = nil,
        write_stats : Bool = true,
      ) : Int64
        partition_columns.each { |c| schema.index_of?(c) || raise Arrow::SchemaError.new("Partition column #{c.inspect} is not in the table schema") }
        pvals = Delta.normalize_partition_values(partition_values, dup: true)
        info = CommitInfo.new(operation: "CREATE TABLE", is_blind_append: true)
        raise CommitConflictError.new(0_i64, "Delta table at #{@table_path.inspect} already exists") if exists?
        transact(info, 0, pool) do |txn|
          raise CommitConflictError.new(0_i64, "Delta table at #{@table_path.inspect} already exists") if txn.snapshot
          protocol, metadata = initial_actions(schema, name, description, partition_columns, configuration)
          actions = [] of DeltaAction
          if batches.any? { |b| !b.empty? }
            writer = TableWriter.new(self, metadata, 0_i64, pool, options, write_stats, partition_columns.empty? ? pvals.keys : partition_columns, protocol: protocol)
            begin
              adds = writer.write(schema, batches, pvals)
            ensure
              txn.written.concat(writer.written)
            end
            metadata = writer.updated_metadata || metadata
            actions.concat(adds)
          end
          result = [] of DeltaAction
          result << protocol << metadata
          result.concat(actions)
        end
        0_i64
      end

      # Protocol and metadata of a new table.
      private def initial_actions(schema : Arrow::Schema, name : String?, description : String?, partition_columns : Array(String), configuration : Hash(String, String)) : {ProtocolAction, MetadataAction}
        protocol = ProtocolSupport.for_schema(schema, configuration)
        configuration = configuration.reject { |k, _| k.starts_with?(ProtocolSupport::FEATURE_PREFIX) }
        columns = TableSchema.from_arrow(schema)
        columns.ensure_distinct!
        columns.assign_mapping(configuration, existing: false) unless configuration[TableSchema::MODE]?.in?(nil, "none")
        if configuration["delta.enableRowTracking"]?.try(&.downcase) == "true"
          Alteration.add_row_tracking_columns(configuration)
        end
        metadata = MetadataAction.new(
          id: UUID.random.to_s, schema_string: columns.to_json, name: name, description: description,
          partition_columns: partition_columns, configuration: configuration, created_time: Time.utc.to_unix_ms,
        )
        ProtocolSupport.ensure_writable!(protocol, metadata)
        ProtocolSupport.ensure_consistent!(protocol, metadata)
        {protocol, metadata}
      end

      # Writes `batches` to a new Parquet data file and atomically commits a new
      # Delta log version (including `protocol` and `metaData` on v0).
      # Does not consume ownership of caller-supplied `batches`.
      #
      # ```
      # v1 = log.append(schema, [batch], pool: pool, max_retries: 3)
      # ```
      def append(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions? = nil,
        partition_values : PartitionValuesInput = {} of String => String?,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        pvals = Delta.normalize_partition_values(partition_values, dup: true)
        info = CommitInfo.new(operation: "WRITE", operation_parameters: {"mode" => "Append"}, is_blind_append: true)
        transact(info, max_retries, pool) do |txn|
          actions = [] of DeltaAction
          if snap = txn.snapshot
            protocol = snap.protocol
            ProtocolSupport.ensure_writable!(protocol, snap.metadata)
            metadata = snap.metadata || MetadataAction.from_schema(snap.schema)
            partition_columns = metadata.partition_columns.empty? ? pvals.keys : metadata.partition_columns
          else
            partition_columns = pvals.keys
            protocol, metadata = initial_actions(schema, nil, nil, partition_columns.select { |c| schema.index_of?(c) }, {} of String => String)
            actions << protocol << metadata
          end
          writer = TableWriter.new(self, metadata, txn.version + 1, pool, options, write_stats, partition_columns, protocol: protocol, clustering: txn.snapshot)
          begin
            adds = writer.write(schema, batches, pvals)
          ensure
            txn.written.concat(writer.written)
          end
          writer.updated_metadata.try { |updated| actions << updated }
          actions.concat(adds)
        end || raise Error.new("Delta append produced no commit")
      end

      # Atomically replaces all active data files in the table with `batches` in a
      # single Delta commit (tombstoning prior active files and adding the new file).
      # If `schema` differs from the current table schema, writes an evolved
      # `MetadataAction` preserving the existing table ID and settings.
      #
      # ```
      # v2 = log.overwrite(schema, [replacement_batch], pool: pool)
      # ```
      def overwrite(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions? = nil,
        partition_values : PartitionValuesInput = {} of String => String?,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        pvals = Delta.normalize_partition_values(partition_values, dup: true)
        info = CommitInfo.new(operation: "WRITE", operation_parameters: {"mode" => "Overwrite"}, is_blind_append: false)
        transact(info, max_retries, pool) do |txn|
          actions = [] of DeltaAction
          if snap = txn.snapshot
            ProtocolSupport.ensure_removable!(snap.protocol, snap.metadata)
            txn.read_whole_table = true
            metadata = snap.metadata
            protocol = snap.protocol
            unless metadata && (same_columns?(snap.schema, schema) || computed_missing?(snap.schema, schema))
              metadata = replace_schema(metadata, schema)
              needed = ProtocolSupport.required(metadata.schema, metadata.configuration)
              ProtocolSupport.upgrade(protocol, needed).try { |upgraded| actions << (protocol = upgraded) }
              protocol.try { |current| ProtocolSupport.ensure_consistent!(current, metadata) }
              actions << metadata
            end
            now_ms = Time.utc.to_unix_ms
            snap.active_files.each { |add| actions << add.to_remove(now_ms) }
            partition_columns = metadata.partition_columns.empty? ? pvals.keys : metadata.partition_columns
          else
            partition_columns = pvals.keys
            protocol, metadata = initial_actions(schema, nil, nil, partition_columns.select { |c| schema.index_of?(c) }, {} of String => String)
            actions << protocol << metadata
          end
          if batches.any? { |b| !b.empty? }
            writer = TableWriter.new(self, metadata, txn.version + 1, pool, options, write_stats, partition_columns, protocol: protocol, clustering: txn.snapshot)
            begin
              adds = writer.write(schema, batches, pvals)
            ensure
              txn.written.concat(writer.written)
            end
            if updated = writer.updated_metadata
              actions.reject!(&.is_a?(MetadataAction))
              actions << updated
            end
            actions.concat(adds)
          end
          actions
        end || raise Error.new("Delta overwrite produced no commit")
      end

      # Metadata with the columns of `schema`, keeping the table's identity, settings, and
      # the column mapping and constraints of columns that remain.
      private def replace_schema(previous : MetadataAction?, schema : Arrow::Schema) : MetadataAction
        return MetadataAction.from_schema(schema) unless previous
        if gone = previous.partition_columns.find { |c| schema.index_of?(c).nil? }
          raise Arrow::SchemaError.new("Partition column #{gone.inspect} is not in the new table schema")
        end
        columns = TableSchema.from_arrow(schema)
        columns.ensure_distinct!
        columns.inherit(TableSchema.new(previous.schema_string))
        configuration = previous.configuration.dup
        columns.assign_mapping(configuration, existing: false) if previous.column_mapping?
        previous.copy_with(schema_string: columns.to_json, configuration: configuration)
      end

      # Commits a `remove` tombstone action for `relative_path`, returning the new version.
      def remove_file(relative_path : String, max_retries : Int32 = 0) : Int64
        remove_files([relative_path], max_retries: max_retries)
      end

      # Atomically commits `remove` tombstone actions for `relative_paths`, returning the new version.
      def remove_files(relative_paths : Array(String), max_retries : Int32 = 0) : Int64
        info = CommitInfo.new(operation: "DELETE", is_blind_append: false)
        transact(info, max_retries) do |txn|
          snap = txn.snapshot || raise Error.new("Cannot remove file from empty Delta table at #{@table_path.inspect}")
          ProtocolSupport.ensure_removable!(snap.protocol, snap.metadata)
          now_ms = Time.utc.to_unix_ms
          active = snap.active_files.to_h { |add| {data_file_path(add.path), add} }
          actions = Array(DeltaAction).new(relative_paths.size + 1)
          relative_paths.each do |rp|
            add = active.delete(data_file_path(rp)) || active.delete(Arrow::Dataset::StorePaths.join(rp))
            raise Error.new("Cannot remove #{rp.inspect}: it is not an active file of Delta version #{snap.version}") unless add
            actions << add.to_remove(now_ms)
          end
          actions
        end || raise Error.new("Delta delete produced no commit")
      end

      # Alias for `#remove_files`, atomically tombstoning `relative_paths` and
      # returning the new Delta log version.
      def delete_files(relative_paths : Array(String), max_retries : Int32 = 0) : Int64
        remove_files(relative_paths, max_retries: max_retries)
      end

      # Returns `{latest_seen_version, newly_added_files}` for all commits strictly
      # greater than `after_version` (use `after_version: -1_i64` to start from v0).
      def changes_since(after_version : Int64) : {Int64, Array(AddAction)}
        first = Math.max(after_version + 1_i64, 0_i64)
        last = newest_after?(after_version) if after_version >= 0 && @store.exists?(commit_path(after_version))
        unless last
          versions = list_versions.select { |v| v > after_version }
          return {after_version, [] of AddAction} if versions.empty?
          last = versions.last
          unless segments?(Listing.new(versions), first, last)
            raise VersionNotFoundError.new(first, "Delta changes since version #{first} are incomplete at #{@table_path.inspect}: some commit files were cleaned up")
          end
        end

        added = [] of AddAction
        first.upto(last) do |ver|
          actions = read_commit(ver)
          # Re-added files (new deletion vector or statistics) hold no new rows.
          removed = Set(String).new
          actions.each { |action| removed << action.path if action.is_a?(RemoveAction) }
          actions.each do |action|
            added << action if action.is_a?(AddAction) && action.data_change? && !removed.includes?(action.path)
          end
        end
        {last, added}
      end

      # Location of a data file in the store, or `nil` when it lies outside of it.
      private def store_path?(path : String) : String?
        data_file_path(path)
      rescue Arrow::UnsupportedError
        nil
      end

      private def latest_snapshot?(pool : Arrow::MemoryPool) : DeltaSnapshot?
        snapshot(nil, pool: pool)
      rescue EmptyLogError
        nil
      end

      private class EmptyLogError < Error
      end

      # Whether `written` has all columns of `table` but those that the table fills in.
      private def computed_missing?(table : Arrow::Schema, written : Arrow::Schema) : Bool
        kept = table.fields.reject do |field|
          written.index_of?(field.name).nil? && field.metadata.try(&.each_key.any? { |k| k.in?(TableWriter::GENERATED, TableWriter::DEFAULT, "delta.identity.start") })
        end
        kept.size < table.size && same_columns?(Arrow::Schema.new(kept), written)
      end

      private def same_columns?(a : Arrow::Schema, b : Arrow::Schema) : Bool
        a.size == b.size && a.fields.zip(b.fields).all? { |x, y| x.name == y.name && NestedColumns.same_type?(x, y) && x.nullable? == y.nullable? }
      end

      private def parse_json_version(entry : String) : Int64?
        slash = entry.rindex('/')
        start = slash ? slash + 1 : 0
        len = entry.bytesize - start
        return nil unless len == 25 && entry.ends_with?(".json")
        parse_20_digits(entry.to_slice[start, 20])
      end

      # Parses a classic (`V.checkpoint.parquet`), multi-part (`V.checkpoint.O.P.parquet`),
      # or V2 (`V.checkpoint.UUID.{json,parquet}`) checkpoint name into `{version, parts}`.
      private def parse_checkpoint_name(entry : String) : {Int64, Int32}?
        name = entry[((entry.rindex('/') || -1) + 1)..]
        return unless name.bytesize >= 39 && name.byte_slice(20, 12) == ".checkpoint."
        version = parse_20_digits(name.to_slice[0, 20]) || return
        parts = name.byte_slice(32).split('.')
        case parts.size
        when 1 then parts[0] == "parquet" ? {version, 0} : nil
        when 2 then parts[1].in?("parquet", "json") ? {version, 0} : nil
        when 3
          total = parts[1].to_i?
          parts[2] == "parquet" && parts[0].to_i? && total && total > 0 ? {version, total} : nil
        end
      end

      private def parse_20_digits(slice : Bytes) : Int64?
        val = 0_i64
        20.times do |i|
          b = slice[i]
          return nil if b < '0'.ord.to_u8 || b > '9'.ord.to_u8
          val = val * 10_i64 + (b - '0'.ord.to_u8).to_i64
        end
        # The version after it has to exist as a number.
        val if val < Int64::MAX
      rescue OverflowError
        nil
      end

      # Parses `<version>.crc`.
      private def parse_checksum_name(entry : String) : Int64?
        name = entry[((entry.rindex('/') || -1) + 1)..]
        parse_20_digits(name.to_slice[0, 20]) if name.bytesize == 24 && name.ends_with?(".crc")
      end

      # Parses `<from>.<to>.compacted.json`.
      private def parse_compaction_name(entry : String) : {Int64, Int64}?
        name = entry[((entry.rindex('/') || -1) + 1)..]
        return unless name.bytesize == 56 && name.ends_with?(".compacted.json") && name.byte_at(20) == '.'.ord
        from = parse_20_digits(name.to_slice[0, 20]) || return
        to = parse_20_digits(name.to_slice[21, 20]) || return
        from < to ? {from, to} : nil
      end

      # Files found in the log directory: sorted commit versions, the files of each complete
      # checkpoint by version, and the last versions of log compactions by first version.
      private record Listing,
        versions : Array(Int64),
        checkpoints : Hash(Int64, Array(Array(String))) = {} of Int64 => Array(Array(String)),
        compactions : Hash(Int64, Array(Int64)) = {} of Int64 => Array(Int64)

      private def scan_log_versions : Listing
        entries = list_log_entries
        json_vers = Array(Int64).new(entries.size)
        found = [] of {Int64, Int32, String}
        compactions = {} of Int64 => Array(Int64)
        entries.each do |entry|
          if ver = parse_json_version(entry)
            json_vers << ver
          elsif parsed = parse_checkpoint_name(entry)
            found << {parsed[0], parsed[1], entry}
          elsif range = parse_compaction_name(entry)
            (compactions[range[0]] ||= [] of Int64) << range[1]
          end
        end
        json_vers.sort!
        json_vers.uniq!

        checkpoints = {} of Int64 => Array(Array(String))
        found.group_by { |version, parts, _| {version, parts} }.to_a.sort_by!(&.[0]).each do |(version, parts), files|
          names = files.map(&.[2]).sort!
          if parts == 0
            (checkpoints[version] ||= [] of Array(String)).concat(names.map { |name| [name] })
          elsif names.size == parts
            (checkpoints[version] ||= [] of Array(String)) << names
          end
        end
        Listing.new(json_vers, checkpoints, compactions)
      end

      private def each_ndjson_action(
        raw : Bytes,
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

          # A file that was cut off ends within a line, which must not go unnoticed.
          if action = DeltaAction.parse_line_bytes(line_slice, skip_commit_info: skip_commit_info && !nl_ptr.null?)
            yield action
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

      # Path of the log compaction holding the changes of versions `from` to `to`.
      private def compaction_path(from : Int64, to : Int64) : String
        Arrow::Dataset::StorePaths.join(log_dir, "#{from.to_s.rjust(20, '0')}.#{to.to_s.rjust(20, '0')}.compacted.json")
      end
    end
  end
end
