require "./row_changes"

module Arrow
  module Delta
    # Row-level changes between two versions of a table with `delta.enableChangeDataFeed`.
    #
    # Batches hold the table columns followed by `_change_type` (`insert`, `delete`,
    # `update_preimage`, or `update_postimage`), `_commit_version`, and `_commit_timestamp`.
    # Versions are read one after the other as the stream is consumed.
    class ChangeFeedStream
      include Arrow::BatchStream

      CHANGE_TYPE      = Arrow::Field.new("_change_type", Arrow::DataType.utf8_view, nullable: false)
      COMMIT_VERSION   = Arrow::Field.new("_commit_version", Arrow::DataType.int64, nullable: false)
      COMMIT_TIMESTAMP = Arrow::Field.new("_commit_timestamp", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC"), nullable: false)

      # Rows of one file. `type` is `nil` when the file itself tells the kind of change.
      private record Part, task : Arrow::Dataset::ParquetFileTask, type : String?, only : Array(Int64)? = nil

      getter schema : Arrow::Schema

      @parts = Deque(Part).new
      @current : Part? = nil
      @stream : Arrow::BatchStream? = nil
      # Position of the next batch in the current file.
      @row = 0_i64
      @version : Int64
      @timestamp = 0_i64
      @closed = false
      @failure : Exception? = nil

      # :nodoc:
      def initialize(@log : DeltaLog, @metadata : MetadataAction, @table_schema : Arrow::Schema, first : Int64, @last : Int64, columns : Array(String)?, @pool : Arrow::MemoryPool, @cancellation : Arrow::CancellationToken?)
        @version = first - 1
        @layout = ColumnLayout.new(@table_schema, @metadata)
        @projection = columns.try(&.map { |name| @table_schema.index_of(name) }).as(Array(Int32)?)
        @data_schema = ((proj = @projection) ? @table_schema.project(proj) : @table_schema).as(Arrow::Schema)
        @schema = Arrow::Schema.new(@data_schema.fields + [CHANGE_TYPE, COMMIT_VERSION, COMMIT_TIMESTAMP])
      end

      # A stream that has raised raises again, since it may have lost its place,
      # but ends after a cancellation.
      def next_batch : Arrow::RecordBatch?
        @failure.try { |failure| raise failure }
        advance
      rescue ex
        @failure = ex unless ex.is_a?(Arrow::CancelledError)
        close
        raise ex
      end

      private def advance : Arrow::RecordBatch?
        until @closed
          if (cancel = @cancellation) && cancel.cancelled?
            close
            cancel.check!
          end
          if (stream = @stream) && (part = @current)
            if batch = stream.next_batch
              result = finish(batch, part) || next
              return result
            end
            stream.close
            @stream = nil
          elsif part = @parts.shift?
            @current = part
            @row = 0_i64
            extra = part.type ? [] of Arrow::Field : [Arrow::Field.new("_change_type", Arrow::DataType.utf8_view, nullable: true)]
            projection = @projection.try { |proj| part.type ? proj : proj + [@table_schema.size] }
            @stream = Reader.open_file(@log, @layout, part.task, @pool, extra: extra, projection: projection, cancellation: @cancellation)
          elsif @version < @last
            @version += 1
            load
          else
            close
          end
        end
      end

      private def load : Nil
        actions = @log.read_all_actions(@version)
        @timestamp = @log.commit_time(@version, actions) * 1_000
        actions.each do |action|
          next unless action.is_a?(MetadataAction)
          ChangeFeedStream.ensure_enabled!(action, @version)
        end
        files = actions.select(CdcAction)
        unless files.empty?
          files.each { |cdc| @parts << Part.new(task(cdc.path, cdc.size, cdc.partition_values, nil), nil) }
          return
        end
        adds = actions.select(AddAction).select(&.data_change?)
        removes = actions.select(RemoveAction).select(&.data_change?).group_by(&.path)
        adds.each do |add|
          if previous = removes.delete(add.path).try(&.first?)
            # The same file with other rows deleted.
            before, after = positions(previous.deletion_vector), positions(add.deletion_vector)
            gone, back = after - before, before - after
            whole = task(add.path, add.size, add.partition_values, nil)
            @parts << Part.new(whole, "delete", gone) unless gone.empty?
            @parts << Part.new(whole, "insert", back) unless back.empty?
          else
            @parts << Part.new(task(add.path, add.size, add.partition_values, add.deletion_vector), "insert")
          end
        end
        removes.each_value(&.each { |remove| @parts << Part.new(removed_task(remove), "delete") })
      end

      private def positions(vector : DeletionVector?) : Array(Int64)
        vector.try(&.read_positions(@log.store) { |path| @log.data_file_path(path) }) || [] of Int64
      end

      private def task(path : String, size : Int64, partition_values : PartitionValues, vector : DeletionVector?) : Arrow::Dataset::ParquetFileTask
        Arrow::Dataset::ParquetFileTask.new(
          path: @log.data_file_path(path), size: size, partition_values: @layout.partition_values(partition_values),
          deleted_positions: vector ? positions(vector) : nil,
        )
      end

      private def removed_task(remove : RemoveAction) : Arrow::Dataset::ParquetFileTask
        size, values = remove.size, remove.partition_values
        unless size && values
          # Removals may leave out what the previous version knows.
          add = @log.snapshot(@version - 1).active_files.find { |a| a.path == remove.path } ||
                raise Error.new("Delta commit #{@version} removes #{remove.path.inspect}, which is not part of the table")
          size, values = add.size, add.partition_values
        end
        task(remove.path, size, values, remove.deletion_vector)
      end

      # Appends the change columns, consuming `batch`. `nil` if none of its rows count.
      private def finish(batch : Arrow::RecordBatch, part : Part) : Arrow::RecordBatch?
        start = @row
        @row += batch.physical_row_count
        if only = part.only
          first = only.bsearch_index { |p| p >= start } || only.size
          rows = [] of UInt32
          while first < only.size && only[first] < @row
            rows << (only[first] - start).to_u32
            first += 1
          end
          return if rows.empty?
          selected = Partitioning.take(batch, rows, @pool)
        else
          selected = Arrow::Kernels.compact(batch, @pool)
        end
        begin
          count = selected.row_count
          return if count == 0
          columns = selected.columns.map(&.retain.as(Arrow::ColumnArray))
          begin
            part.type.try { |type| columns << Sql::Columns.constant(CHANGE_TYPE.data_type, type, count, @pool) }
            columns << Sql::Columns.constant(COMMIT_VERSION.data_type, @version, count, @pool)
            columns << Sql::Columns.constant(COMMIT_TIMESTAMP.data_type, @timestamp, count, @pool)
            Arrow::RecordBatch.new(@schema, columns, count)
          rescue ex
            columns.each(&.release)
            raise ex
          end
        ensure
          selected.release
        end
      ensure
        batch.release
      end

      # :nodoc:
      def self.ensure_enabled!(metadata : MetadataAction?, version : Int64) : Nil
        return if metadata.try(&.enabled?("delta.enableChangeDataFeed"))
        raise Error.new("Change data was not recorded for Delta version #{version}: delta.enableChangeDataFeed is not set")
      end

      def close : Nil
        return if @closed
        @closed = true
        @stream.try(&.close)
        @stream = nil
        @parts.clear
      end
    end

    class DeltaLog
      # Opens the row-level changes made by versions `first` to `last` (default: the latest).
      # See `ChangeFeedStream`.
      #
      # ```
      # stream = log.change_feed(5_i64)
      # while batch = stream.next_batch
      #   batch["_change_type"]
      #   batch.release
      # end
      # ```
      def change_feed(
        first : Int64,
        last : Int64? = nil,
        columns : Array(String)? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
      ) : ChangeFeedStream
        snap = snapshot(last, pool: pool)
        raise ArgumentError.new("Change feed cannot start at version #{first} and end at #{snap.version}") unless 0 <= first <= snap.version
        metadata = snap.metadata || raise Error.new("Delta table at #{@table_path.inspect} has no metadata")
        ChangeFeedStream.ensure_enabled!(first == snap.version ? metadata : snapshot(first, pool: pool).metadata, first)
        ChangeFeedStream.new(self, metadata, snap.schema, first, snap.version, columns, pool, cancellation)
      end

      # :nodoc:
      # All actions of a commit, including those that do not affect the table state.
      def read_all_actions(version : Int64) : Array(DeltaAction)
        actions = [] of DeltaAction
        each_ndjson_action(@store.get(commit_path(version))) { |action| actions << action }
        actions
      rescue ex : ::ObjectStore::NotFoundError
        raise VersionNotFoundError.new(version, "Delta commit #{version} at #{@table_path.inspect} has been cleaned up")
      end

      # :nodoc:
      # Milliseconds since the epoch at which `version` was committed.
      def commit_time(version : Int64, actions : Array(DeltaAction)) : Int64
        info = actions.find(&.is_a?(CommitInfo)).as?(CommitInfo)
        info.try(&.in_commit_timestamp) || info.try(&.timestamp).try { |ts| ts > 0 ? ts : nil } ||
          commit_written_at(version)
      end

      # :nodoc:
      # When the file of commit `version` was written, or 0 if it is gone.
      def commit_written_at(version : Int64) : Int64
        @store.head(commit_path(version)).last_modified.try(&.to_unix_ms) || 0_i64
      rescue ::ObjectStore::NotFoundError
        0_i64
      end
    end
  end
end
