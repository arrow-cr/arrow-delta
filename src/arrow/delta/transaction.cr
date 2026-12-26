require "json"
require "uuid"
require "./log"
require "./table_writer"

module Arrow
  module Delta
    # :nodoc:
    # One optimistic transaction: remembers what was read, so that commits made by other
    # writers in the meantime can be checked for logical conflicts.
    class Transaction
      ROW_TRACKING_DOMAIN = "delta.rowTracking"

      enum Isolation
        # Concurrently added files conflict if they match what was read.
        Serializable
        # As above, but blind appends are ordered after this transaction.
        WriteSerializable
        # Rearranging data without changing it only conflicts on the files involved.
        Snapshot
      end

      getter snapshot : DeltaSnapshot?
      getter version : Int64
      # Paths (as in the log) of files whose rows the transaction depends on.
      getter read_files = Set(String).new
      # Conjunctions of predicates (on physical columns) describing the rows read.
      getter read_predicates = [] of Array(Arrow::Predicate)
      property? read_whole_table = false
      property isolation : Isolation
      # Whether rows that moved or changed kept their row ids.
      property? row_ids_preserved = true
      # Counters shown in the table history.
      property operation_metrics : Hash(String, String)?
      # Data files to delete again when the transaction definitely fails.
      getter written = [] of String

      def initialize(@log : DeltaLog, @snapshot : DeltaSnapshot?)
        @version = @snapshot.try(&.version) || -1_i64
        property = @snapshot.try(&.metadata).try(&.configuration["delta.isolationLevel"]?)
        @isolation = property.try(&.downcase) == "writeserializable" ? Isolation::WriteSerializable : Isolation::Serializable
      end

      def metadata : MetadataAction
        @snapshot.try(&.metadata) || raise Error.new("Delta table at #{@log.table_path.inspect} has no metadata")
      end

      def protocol : ProtocolAction?
        @snapshot.try(&.protocol)
      end

      # Raises if commit `winner` at `version` cannot be ordered before this transaction.
      def check_conflicts(version : Int64, winner : Array(DeltaAction), actions : Array(DeltaAction)) : Nil
        conflict = ->(reason : ConcurrentModificationError::Reason, what : String) do
          raise ConcurrentModificationError.new(version, reason, "Delta commit #{version} conflicts with this operation: #{what}")
        end
        info = nil
        added = [] of AddAction
        removed = Set(String).new
        apps = Set(String).new
        domains = Set(String).new
        winner.each do |action|
          case action
          when ProtocolAction then conflict.call(ConcurrentModificationError::Reason::Protocol, "it changed the table protocol")
          when MetadataAction then conflict.call(ConcurrentModificationError::Reason::Metadata, "it changed the table metadata")
          when CommitInfo     then info = action
          when AddAction      then added << action
          when RemoveAction   then removed << action.path
          when TxnAction      then apps << action.app_id
          when DomainMetadataAction
            domains << action.domain unless action.domain == ROW_TRACKING_DOMAIN
          end
        end

        actions.each do |action|
          case action
          when TxnAction
            conflict.call(ConcurrentModificationError::Reason::Transaction, "it recorded the same application transaction #{action.app_id.inspect}") if apps.includes?(action.app_id)
          when DomainMetadataAction
            conflict.call(ConcurrentModificationError::Reason::Domain, "it changed the metadata domain #{action.domain.inspect}") if domains.includes?(action.domain)
          when RemoveAction
            conflict.call(ConcurrentModificationError::Reason::DeleteDelete, "it removed #{action.path.inspect} as well") if removed.includes?(action.path)
          end
        end
        if path = removed.find { |p| read_whole_table? || @read_files.includes?(p) }
          conflict.call(ConcurrentModificationError::Reason::DeleteRead, "it removed #{path.inspect}, which was read")
        end

        return if @isolation.snapshot? || (@isolation.write_serializable? && info.try(&.is_blind_append) == true)
        if add = added.find { |a| a.data_change? && reads?(a) }
          conflict.call(ConcurrentModificationError::Reason::ConcurrentAppend, "it added #{add.path.inspect}, which may hold rows that this operation should have read")
        end
      end

      private def reads?(add : AddAction) : Bool
        return true if read_whole_table?
        return false if @read_predicates.empty?
        schema = @snapshot.try(&.layout.stats) || return true
        @read_predicates.any? { |preds| preds.empty? || !Reader.prune_action?(add, schema, preds, nil, normalized: true) }
      end
    end

    class DeltaLog
      # Attempts to settle a commit whose request failed.
      private COMMIT_ATTEMPTS = 6

      # :nodoc:
      # Runs a read-modify-write operation. The block receives a transaction on the latest
      # snapshot and returns its actions, or `nil` when there is nothing to do. It runs again on
      # a newer snapshot after a logical conflict. Without one, the same actions are committed as
      # the next version. `max_retries` bounds the lost races of either kind.
      def transact(
        info : CommitInfo,
        max_retries : Int32,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        & : Transaction -> Array(DeltaAction)?
      ) : Int64?
        failures = 0
        loop do
          txn = Transaction.new(self, latest_snapshot?(pool))
          begin
            actions = yield txn
            return unless actions
            version = txn.version + 1
            state = CommitState.new(self, txn)
            loop do
              begin
                put_commit(version, state.render(version, actions, info), state.txn_id)
                checkpoint_if_due(version, actions.reverse_each.find(&.is_a?(MetadataAction)).as?(MetadataAction) || txn.snapshot.try(&.metadata))
                return version
              rescue ex : CommitConflictError
                raise ex if failures >= max_retries
                failures += 1
                back_off(failures)
              end
              # Later commits are read one by one: listings may lag behind.
              while winner = winning_commit?(version)
                txn.check_conflicts(version, winner, actions)
                state.advance(winner)
                version += 1
              end
            end
          rescue ex : ConcurrentModificationError
            discard(txn.written)
            raise ex if failures >= max_retries
            failures += 1
            back_off(failures)
          rescue ex : CommitOutcomeUnknownError
            # The commit may exist, so its files must stay.
            raise ex
          rescue ex
            discard(txn.written)
            raise ex
          end
        end
      end

      private def back_off(failures : Int32) : Nil
        sleep((Math.min(failures, 50) * Random.rand(0.5..1.5)).milliseconds)
      end

      private def winning_commit?(version : Int64) : Array(DeltaAction)?
        bytes = @store.get_if_exists(commit_path(version)) || return
        actions = [] of DeltaAction
        String.new(bytes).each_line do |line|
          DeltaAction.parse_line_bytes(line.to_slice).try { |action| actions << action }
        end
        actions
      end

      # Deletes data files of a transaction that certainly did not commit.
      private def discard(paths : Array(String)) : Nil
        paths.each do |path|
          @store.delete(path)
        rescue ::ObjectStore::Error | IO::Error
          # Leftovers are not part of the table; vacuum removes them.
        end
        paths.clear
      end

      # Stores a commit file exactly once. A store may report failure although it applied the
      # write, or apply a retried request twice, so uncertain outcomes are settled by reading
      # the file back: `txn_id` makes the content unique to this writer.
      private def put_commit(version : Int64, content : Bytes, txn_id : String?) : Nil
        path = commit_path(version)
        failure : Exception? = nil
        missing = false
        COMMIT_ATTEMPTS.times do |attempt|
          sleep((5 << attempt).milliseconds) if attempt > 0
          begin
            applied = begin
              @store.put_if_absent(path, content)
            rescue ::ObjectStore::PreconditionFailedError
              false
            end
            return if applied
            # Someone's commit exists. It is ours if an earlier or duplicated request went through.
            raise CommitConflictError.new(version, "Delta commit version #{version} already exists at #{path.inspect}") unless txn_id || failure
          rescue ex : CommitConflictError
            raise ex
          rescue ex
            # Whatever it was, it does not tell whether the store has the file.
            failure = ex
          end
          existing = begin
            @store.get_if_exists(path).tap { |found| missing = found.nil? }
          rescue ex
            missing = false
            failure ||= ex
            nil
          end
          next unless existing
          return if existing == content
          raise CommitConflictError.new(version, "Delta commit version #{version} already exists at #{path.inspect}")
        end
        # Local files are created atomically: if the file is missing, nothing was committed.
        raise failure if missing && failure && (failure.is_a?(::File::Error) || @store.is_a?(::ObjectStore::LocalObjectStore))
        raise CommitOutcomeUnknownError.new(version, txn_id, failure)
      end

      # Version-dependent parts of a commit: row ids and in-commit timestamps.
      private class CommitState
        getter txn_id : String = UUID.random.to_s
        @row_mark : Int64
        @last_timestamp : Int64

        def initialize(@log : DeltaLog, @txn : Transaction)
          @row_mark = Transaction.row_mark(@txn.snapshot.try(&.domains))
          @last_timestamp = @txn.snapshot.try(&.commit_info).try(&.timestamp) || -1_i64
          if @txn.snapshot.try(&.metadata).try(&.enabled?("delta.enableInCommitTimestamps"))
            @last_timestamp = @txn.snapshot.try(&.commit_info).try(&.in_commit_timestamp) || raise Error.new("Delta commit #{@txn.version} has no in-commit timestamp")
          end
        end

        # Accounts for a commit made by another writer.
        def advance(winner : Array(DeltaAction)) : Nil
          winner.each do |action|
            case action
            when DomainMetadataAction
              @row_mark = Math.max(@row_mark, Transaction.row_mark({action.domain => action})) if action.domain == Transaction::ROW_TRACKING_DOMAIN
            when CommitInfo
              action.in_commit_timestamp.try { |ts| @last_timestamp = ts }
            end
          end
        end

        def render(version : Int64, actions : Array(DeltaAction), info : CommitInfo) : Bytes
          protocol = actions.find(&.is_a?(ProtocolAction)).as?(ProtocolAction) || @txn.protocol
          metadata = actions.find(&.is_a?(MetadataAction)).as?(MetadataAction) || @txn.snapshot.try(&.metadata)
          now = Time.utc.to_unix_ms
          timestamp = nil
          enabled = metadata.try(&.enabled?("delta.enableInCommitTimestamps")) || false
          was_enabled = @txn.snapshot.try(&.metadata).try(&.enabled?("delta.enableInCommitTimestamps")) || false
          if enabled
            # Before the switch, the time of a commit is that of its file.
            last = was_enabled || version == 0 ? @last_timestamp : Math.max(@last_timestamp, @log.commit_written_at(version - 1))
            now = timestamp = Math.max(now, last + 1)
          end
          supported = ProtocolSupport.feature?(protocol, ProtocolSupport::ROW_TRACKING)
          tracking = supported && !metadata.try(&.enabled?("delta.rowTrackingSuspended"))
          tags = info.tags
          tags = (tags || {} of String => String).merge({"delta.rowTracking.preserved" => "true"}) if supported && @txn.row_ids_preserved?
          result = [] of DeltaAction
          result << info.copy_with(
            timestamp: now, read_version: @txn.version >= 0 ? @txn.version : nil, in_commit_timestamp: timestamp, txn_id: @txn_id,
            isolation_level: @txn.isolation.snapshot? ? "SnapshotIsolation" : @txn.isolation.to_s,
            operation_metrics: @txn.operation_metrics || info.operation_metrics, tags: tags,
          )
          mark = @row_mark
          actions.each do |action|
            case action
            when MetadataAction
              if enabled && !was_enabled && version > 0
                # Tells readers from which commit on the timestamps can be relied upon.
                action = action.copy_with(configuration: action.configuration.merge({
                  "delta.inCommitTimestampEnablementVersion"   => version.to_s,
                  "delta.inCommitTimestampEnablementTimestamp" => now.to_s,
                }))
              end
            when AddAction
              if tracking
                base = action.base_row_id
                unless base
                  rows = action.stats.try { |s| DeltaFileStats.parse(s) }.try(&.num_records) || raise Error.new("Files of Delta tables with row tracking need a record count (#{action.path})")
                  base = mark + 1
                  mark += rows
                end
                action = action.copy_with(base_row_id: base, default_row_commit_version: action.default_row_commit_version || version)
              end
            end
            result << action
          end
          if mark != @row_mark
            result << DomainMetadataAction.new(Transaction::ROW_TRACKING_DOMAIN, {rowIdHighWaterMark: mark}.to_json)
          end
          DeltaLog.serialize(result)
        end
      end

      # :nodoc:
      def self.serialize(actions : Array(DeltaAction)) : Bytes
        String.build { |io| actions.each { |action| io << action.to_json_line << '\n' } }.to_slice
      end
    end

    class Transaction
      # Highest row id handed out so far, or -1.
      def self.row_mark(domains : Hash(String, DomainMetadataAction)?) : Int64
        domain = domains.try(&.[ROW_TRACKING_DOMAIN]?)
        return -1_i64 if domain.nil? || domain.removed?
        JSON.parse(domain.configuration)["rowIdHighWaterMark"].as_i64
      rescue JSON::ParseException | KeyError | TypeCastError
        raise Error.new("Delta row tracking metadata is malformed")
      end
    end
  end
end
