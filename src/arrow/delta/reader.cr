require "deque"
require "sync"
require "arrow-array"
require "arrow-stats"
require "arrow-parquet"
require "arrow-dataset"
require "object-store"
require "./errors"
require "./actions"
require "./stats"
require "./log"
require "./column_layout"
require "./file_scan"

module Arrow
  module Delta
    # Cached immutable Parquet file footer metadata alias (`Arrow::Dataset::CachedParquetMeta`).
    alias CachedParquetMeta = Arrow::Dataset::CachedParquetMeta

    # :nodoc:
    alias ScanScratch = Arrow::Dataset::ScanScratch

    # :nodoc:
    alias ParquetScratchPool = Arrow::Dataset::ParquetScratchPool

    # :nodoc:
    alias FastParquetIO = Arrow::Dataset::FastParquetIO

    # Shared scan observability counters (`Arrow::Stats::ReadMetrics`) tracking
    # total/pruned files, row groups, Bloom filter hits, and decoded rows.
    alias ReadMetrics = Arrow::Stats::ReadMetrics

    {% if flag?(:execution_context) %}
      # :nodoc:
      alias ParallelScanContext = Arrow::Dataset::ParallelScanContext
    {% end %}

    # Thread-safe cache of immutable Parquet metadata, Split-Block Bloom filters,
    # and parsed Delta JSON file stats shared across scans and time-travel handles.
    #
    # ```
    # cache = Arrow::Delta::DeltaTableCache.new
    # table = Arrow::Delta::DeltaTable.new(log, cache: cache)
    # table.cache.clear
    # ```
    class DeltaTableCache
      private struct StatsEntry
        getter raw : String
        getter stats : DeltaFileStats?

        # A file may be committed again with other statistics.
        def initialize(@raw : String, @stats : DeltaFileStats?)
        end
      end

      # Underlying Parquet footer metadata cache (`Arrow::Dataset::ParquetMetaCache`).
      getter meta_cache : Arrow::Dataset::ParquetMetaCache

      # Underlying Parquet Split-Block Bloom filter cache (`Arrow::Parquet::BloomFilterCache`).
      getter bloom_cache : Arrow::Parquet::BloomFilterCache
      @stats_lock = Sync::RWLock.new
      @stats_entries = Hash(String, StatsEntry).new

      # Creates a `DeltaTableCache` wrapping `meta_cache`, `bloom_cache`, and an
      # internal thread-safe parsed `DeltaFileStats` cache.
      def initialize(
        @meta_cache : Arrow::Dataset::ParquetMetaCache = Arrow::Dataset::ParquetMetaCache.new,
        @bloom_cache : Arrow::Parquet::BloomFilterCache = Arrow::Parquet::BloomFilterCache.new,
      )
      end

      # Returns cached Parquet footer metadata for `(path, size)`, or `nil` on a cache miss.
      def get_meta(path : String, size : Int64) : CachedParquetMeta?
        @meta_cache.get(path, size)
      end

      # Inserts and returns `entry` in `#meta_cache` keyed by `(path, size)`.
      def put_meta(path : String, size : Int64, entry : CachedParquetMeta) : CachedParquetMeta
        @meta_cache.put(path, size, entry)
      end

      # Returns cached Parquet footer metadata for `(path, size)`, invoking the
      # block to load and cache it on a miss.
      def fetch_meta(path : String, size : Int64, & : -> CachedParquetMeta) : CachedParquetMeta
        @meta_cache.fetch(path, size) { yield }
      end

      # Returns cached parsed `DeltaFileStats` for `add`, parsing and caching
      # `add.stats` on first access. Returns `nil` if `add.stats` is absent or invalid.
      def fetch_stats(add : AddAction) : DeltaFileStats?
        raw = add.stats
        return nil unless raw
        cached = @stats_lock.read { @stats_entries[add.path]? }
        return cached.stats if cached && cached.raw == raw
        parsed = DeltaFileStats.parse(raw)
        @stats_lock.write { @stats_entries[add.path] = StatsEntry.new(raw, parsed) }
        parsed
      end

      # Clears all cached Parquet metadata, Bloom filters, and parsed Delta file stats.
      def clear : Nil
        @meta_cache.clear
        @bloom_cache.clear
        @stats_lock.write { @stats_entries.clear }
      end
    end

    # Planned multi-file Delta Lake scan implementing `Arrow::Dataset::ScanPlan`.
    # Wraps `Arrow::Dataset::ParquetScanPlan` with Delta snapshot metadata and
    # surviving `AddAction` descriptors.
    #
    # ```
    # plan = table.plan_scan(columns: ["id"], predicates: [Arrow::Predicate.gt("id", 10_i64)])
    # puts plan.describe
    # batches = plan.read_batches(pool: pool)
    # batches.each(&.release)
    # ```
    class ScanPlan
      include Arrow::Dataset::ScanPlan

      # Underlying multi-file `Arrow::Dataset::ParquetScanPlan` over surviving data files.
      getter parquet_plan : Arrow::Dataset::ParquetScanPlan

      # `AddAction` descriptors that survived partition and Delta JSON stats pruning.
      getter active_files : Array(AddAction)

      # Number of active snapshot files pruned before opening Parquet footers.
      getter pruned_files : Int32

      # Delta transaction log version captured by this scan plan.
      getter snapshot_version : Int64

      # Optional `ReadMetrics` collector attached to this scan plan.
      getter metrics : ReadMetrics?

      # Creates a `ScanPlan` wrapping `parquet_plan` with Delta snapshot metadata.
      def initialize(
        @parquet_plan : Arrow::Dataset::ParquetScanPlan,
        @active_files : Array(AddAction),
        @pruned_files : Int32,
        @snapshot_version : Int64,
        @metrics : ReadMetrics? = nil,
        @logical_schema : Arrow::Schema? = nil,
        @file_scan : FileScan? = nil,
        @read_schema : Arrow::Schema? = nil,
      )
      end

      # Output `Arrow::Schema` produced by this plan (projected if `#projection` is set).
      def schema : Arrow::Schema
        @read_schema.try { |parts| return parts }
        full = @logical_schema || return @parquet_plan.schema
        (proj = projection) ? full.project(proj) : full
      end

      # Full unprojected table `Arrow::Schema` at `#snapshot_version`.
      def full_schema : Arrow::Schema
        @logical_schema || @parquet_plan.full_schema
      end

      # Number of surviving Parquet files scheduled to be read.
      def file_count : Int32
        @parquet_plan.file_count
      end

      # Optional zero-based column index projection applied to `#full_schema`.
      def projection : Array(Int32)?
        @parquet_plan.projection
      end

      # Normalized `FilePredicate` filters pushed down to file, row-group, and batch evaluation.
      def predicates : Array(FilePredicate)
        @parquet_plan.predicates
      end

      # Optional maximum number of rows to emit across the scan.
      def limit : Int64?
        @parquet_plan.limit
      end

      # Opens an `Arrow::BatchStream` executing this planned scan.
      def open_stream(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : Arrow::BatchStream
        stream = if scan = @file_scan
                   scan.open_stream(pool, cancellation, parallel, metrics || @metrics, bloom_cache)
                 else
                   @parquet_plan.open_stream(
                     pool: pool,
                     cancellation: cancellation,
                     parallel: parallel,
                     metrics: metrics || @metrics,
                     bloom_cache: bloom_cache,
                   )
                 end
        @logical_schema ? ColumnLayout::Stream.new(stream, schema, pool) : stream
      end

      # Writes a human-readable EXPLAIN-style description of this scan plan to `io`.
      def describe(io : IO) : Nil
        @parquet_plan.describe(io)
      end

      # Returns a human-readable EXPLAIN-style description of this scan plan.
      def describe : String
        @parquet_plan.describe
      end
    end

    # Incremental pull-based `Arrow::BatchStream` polling a `DeltaLog` for newly
    # committed `AddAction` Parquet files starting at `starting_version`.
    # Supports both bounded catch-up mode (`bounded: true`) and continuous tailing
    # mode (`bounded: false`, optionally capped by `max_polls` or `limit`).
    # Delegates Parquet row-group decoding, pruning, and partition synthesis to
    # `Arrow::Dataset::DirectParquetStream` / `Arrow::Dataset::ParquetScanHelpers`.
    #
    # ```
    # stream = table.stream_changes(starting_version: 1_i64, bounded: true, pool: pool)
    # begin
    #   while batch = stream.next_batch
    #     # process incremental rows
    #     batch.release
    #   end
    # ensure
    #   stream.close
    # end
    # ```
    class IncrementalDeltaBatchStream
      include Arrow::BatchStream

      # Output `Arrow::Schema` emitted by this stream (projected if `projection` is set).
      getter schema : Arrow::Schema

      # First Delta log version polled by this incremental stream.
      getter starting_version : Int64

      # Sleep interval between polls when tailing in unbounded mode (`bounded: false`).
      getter poll_interval : Time::Span

      # Returns `true` if the stream closes immediately once all currently committed
      # versions have been consumed.
      getter? bounded : Bool

      # Optional maximum number of poll iterations before closing in unbounded mode.
      getter max_polls : Int32?

      @log : DeltaLog
      @full_schema : Arrow::Schema
      @projection : Array(Int32)?
      @predicates : Array(FilePredicate)
      @limit : Int64?
      @pool : Arrow::MemoryPool
      @cache : DeltaTableCache?
      @bloom_cache : Arrow::Parquet::BloomFilterCache?
      @metrics : ReadMetrics?
      @cancellation : Arrow::CancellationToken?

      @last_version : Int64
      @emitted : Int64 = 0_i64
      @polls : Int32 = 0
      @closed : Bool = false
      @pending_files : Deque(AddAction) = Deque(AddAction).new
      @cur_stream : Arrow::BatchStream? = nil
      @layout : ColumnLayout
      @prune_predicates : Array(FilePredicate)

      # Creates a new `IncrementalDeltaBatchStream` reading committed `AddAction`
      # files from `log` starting at `starting_version`.
      def initialize(
        @log : DeltaLog,
        @full_schema : Arrow::Schema,
        @starting_version : Int64 = 0_i64,
        @poll_interval : Time::Span = 25.milliseconds,
        @bounded : Bool = false,
        @max_polls : Int32? = nil,
        @projection : Array(Int32)? = nil,
        predicates : Array(FilePredicate) = [] of FilePredicate,
        @limit : Int64? = nil,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @cache : DeltaTableCache? = nil,
        @metrics : ReadMetrics? = nil,
        @cancellation : Arrow::CancellationToken? = nil,
        @bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
        @metadata : MetadataAction? = nil,
      )
        @layout = ColumnLayout.new(@full_schema, @metadata)
        @predicates = Arrow::Predicate.normalize_for_schema(predicates, @layout.filters)
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
        @last_version = @starting_version - 1_i64
        # Statistics and partition values use physical names.
        @prune_predicates = @layout.for_stats(@predicates)
      end

      # Returns the next matching `Arrow::RecordBatch` from newly committed Delta
      # files, or `nil` when bounded catch-up completes, `limit`/`max_polls` is
      # reached, or the stream is closed. Raises `Arrow::CancelledError` once it is
      # cancelled. Caller owns and must `#release` each returned batch.
      def next_batch : Arrow::RecordBatch?
        return nil if @closed

        limit = @limit
        cancel = @cancellation

        loop do
          if limit && @emitted >= limit
            close
            return nil
          end
          if cancel && cancel.cancelled?
            close
            cancel.check!
          end

          if cs = @cur_stream
            if batch = cs.next_batch
              @emitted += batch.row_count.to_i64
              return batch
            end
            cs.close
            @cur_stream = nil
          end

          unless @pending_files.empty?
            next_file = @pending_files.shift
            if !@predicates.empty? && Reader.prune_action?(next_file, @layout.stats, @prune_predicates, @cache, normalized: true)
              @metrics.try(&.record_files_pruned(1))
              next
            end

            rem_limit = limit ? (limit - @emitted) : nil
            @cur_stream = Reader.open_file(
              @log, @layout, Reader.build_file_task(@log, next_file, @layout), @pool,
              projection: @projection, predicates: @predicates, limit: rem_limit, cache: @cache,
              bloom_cache: @bloom_cache, metrics: @metrics, cancellation: @cancellation,
            )
            next
          end

          # Poll DeltaLog for newly committed versions
          new_ver, added = @log.changes_since(@last_version)
          @polls += 1
          @last_version = new_ver if new_ver > @last_version

          unless added.empty?
            @metrics.try(&.record_files_total(added.size))
            added.each { |a| @pending_files << a }
            next
          end

          if @bounded
            close
            return nil
          end
          if (mp = @max_polls) && @polls >= mp
            close
            return nil
          end

          sleep @poll_interval
        end
      end

      # Closes the stream and releases any active underlying Parquet reader state.
      def close : Nil
        return if @closed
        @closed = true
        if cs = @cur_stream
          @cur_stream = nil
          cs.close
        end
        @pending_files.clear
      end
    end

    # Arrow-native Delta Lake reader facade for planning, streaming, and
    # materializing snapshots or incremental changes directly from a `DeltaLog`.
    #
    # ```
    # log = Arrow::Delta::DeltaLog.new(store, "lake/orders")
    # batches = Arrow::Delta::Reader.read_all(
    #   log,
    #   columns: ["id", "amount"],
    #   predicates: [Arrow::Predicate.gt("amount", 100.0)],
    #   pool: pool,
    # )
    # batches.each(&.release)
    # ```
    module Reader
      extend self

      # Converts a Delta `AddAction` into an `Arrow::Dataset::ParquetFileTask`
      # resolved against `log.table_path`.
      def build_file_task(log : DeltaLog, add : AddAction, layout : ColumnLayout? = nil) : Arrow::Dataset::ParquetFileTask
        Arrow::Dataset::ParquetFileTask.new(
          path: log.data_file_path(add.path),
          size: add.size,
          partition_values: layout ? layout.partition_values(add.partition_values) : (add.partition_values unless add.partition_values.empty?),
          deleted_positions: add.deletion_vector.try(&.read_positions(log.store) { |path| log.data_file_path(path) }),
        )
      end

      # Returns `true` if `add` can be pruned against `predicates` using its
      # partition values first and then cached parsed `DeltaFileStats` (or the
      # zero-allocation raw JSON byte scanner when `cache` is `nil`).
      def prune_action?(
        add : AddAction,
        schema : Arrow::Schema,
        predicates : Array(FilePredicate),
        cache : DeltaTableCache?,
        pred_columns : Set(String)? = nil,
        normalized : Bool = false,
      ) : Bool
        # 1. Fast partition-value pruning before touching stats JSON
        if !add.partition_values.empty? &&
           DeltaFilePruner.can_prune?(add, schema, predicates, nil, pred_columns: pred_columns, normalized: normalized)
          return true
        end

        # 2. Min/Max JSON stats pruning (cached full stats or zero-alloc byte scanner)
        if c = cache
          stats = c.fetch_stats(add)
          !stats.nil? &&
            DeltaFilePruner.can_prune?(add, schema, predicates, stats, pred_columns: pred_columns, normalized: normalized)
        elsif raw = add.stats
          DeltaFilePruner.can_prune_raw_stats?(add, raw, schema, predicates, normalized: normalized)
        else
          false
        end
      end

      # Filters `snapshot.active_files` against `predicates`, recording file
      # totals and pruned counts in `metrics` when provided. Returns
      # `{surviving_files, pruned_count}`.
      def prune_files(
        snapshot : DeltaSnapshot,
        predicates : Array(FilePredicate),
        cache : DeltaTableCache?,
        metrics : ReadMetrics?,
        normalized : Bool = false,
      ) : {Array(AddAction), Int32}
        total = snapshot.active_files.size
        metrics.try(&.record_files_total(total))
        return {snapshot.active_files, 0} if predicates.empty?

        layout = snapshot.layout
        predicates = Arrow::Predicate.normalize_for_schema(predicates, layout.filters) unless normalized
        kept = snapshot.file_index.select(layout.for_stats(predicates), layout.stats)
        pruned = total - kept.size
        metrics.try(&.record_files_pruned(pruned))
        {kept, pruned}
      end

      # Builds a `ScanPlan` over a `DeltaLog` snapshot with partition & JSON
      # stats file pruning applied.
      def plan_scan(
        log : DeltaLog,
        version : Int64? = nil,
        projection : Array(Int32)? = nil,
        predicates : Array(FilePredicate) = [] of FilePredicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cache : DeltaTableCache? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        metrics : ReadMetrics? = nil,
        snapshot : DeltaSnapshot? = nil,
        columns : Array(String)? = nil,
      ) : ScanPlan
        snap = snapshot || log.snapshot(version, pool: pool)
        layout = snap.layout
        projected, read_schema = resolve_columns(layout, projection, columns)
        norm_preds = Arrow::Predicate.normalize_for_schema(predicates, layout.filters)
        active_files, pruned = prune_files(snap, norm_preds, cache, metrics, normalized: true)
        tasks = active_files.map { |add| build_file_task(log, add, layout) }
        parts = read_schema ? scan_parts(layout, read_schema) : nil

        pq_plan = Arrow::Dataset::ParquetScanPlan.new(
          store: log.store,
          full_schema: layout.scan,
          files: tasks,
          pruned_files: pruned,
          projection: projected,
          predicates: norm_preds,
          limit: limit,
          meta_cache: cache.try(&.meta_cache),
          bloom_cache: bloom_cache || cache.try(&.bloom_cache),
          metrics: metrics,
          case_insensitive: true,
          label: "DeltaScan(v#{snap.version})",
          mapping: layout.mapping,
          read_schema: parts,
        )
        scan = file_scan(log, layout, layout.scan, tasks, projected, norm_preds, limit, cache, bloom_cache, metrics, parts)
        ScanPlan.new(pq_plan, active_files, pruned, snap.version, metrics, scan || layout.converts? ? layout.logical : nil, scan, read_schema)
      end

      # Positions of `columns` in the table, or a schema of their own if some of them only
      # name a part of a column, as `address.city` does.
      private def resolve_columns(layout : ColumnLayout, projection : Array(Int32)?, columns : Array(String)?) : {Array(Int32)?, Arrow::Schema?}
        return {projection, nil} unless columns
        raise ArgumentError.new("Cannot specify both projection and columns") if projection
        schema = layout.logical
        return {columns.map { |name| schema.index_of(name) }, nil} if columns.all? { |name| schema.index_of?(name) } || columns.none?(&.includes?('.'))
        parts = Arrow::Dataset::ColumnAdapter.project(schema, columns)
        {parts.fields.map { |field| schema.index_of(field.name) }, parts}
      end

      # The columns of `parts` as the scan has to be asked for them.
      private def scan_parts(layout : ColumnLayout, parts : Arrow::Schema) : Arrow::Schema
        fields = parts.fields.map { |field| part_of(layout.scan.field(field.name), field) }
        Arrow::Schema.new(fields)
      end

      private def part_of(field : Arrow::Field, wanted : Arrow::Field) : Arrow::Field
        type = field.data_type
        children = NestedColumns.children(wanted.data_type)
        return field if children.empty?
        own = NestedColumns.children(type)
        kept = children.map_with_index { |child, i| part_of(type.struct? ? own.find!(&.name.== child.name) : own[i], child) }
        field.with_data_type(NestedColumns.with_children(type, kept))
      end

      # Scan looking at each of the files first, or `nil` when all are known to be alike.
      private def file_scan(
        log : DeltaLog, layout : ColumnLayout, full_schema : Arrow::Schema, tasks : Array(Arrow::Dataset::ParquetFileTask),
        projection : Array(Int32)?, predicates : Array(FilePredicate), limit : Int64?, cache : DeltaTableCache?,
        bloom_cache : Arrow::Stats::BloomFilterCache?, metrics : ReadMetrics?, read_schema : Arrow::Schema? = nil,
      ) : FileScan?
        return unless layout.varies?(projection)
        FileScan.new(
          log.store, layout, full_schema, tasks, projection, predicates, limit, cache.try(&.meta_cache) || Arrow::Dataset::ParquetMetaCache.new,
          bloom_cache || cache.try(&.bloom_cache), metrics, read_schema,
        )
      end

      # :nodoc:
      # Opens a single file of a table with `layout` as batches of its columns, in file order.
      # `extra` columns are read by their literal names and are null when the file does not
      # have them. Deleted rows are included unless the task names them. The partition
      # values of `task` have to be under logical names.
      def open_file(
        log : DeltaLog,
        layout : ColumnLayout,
        task : Arrow::Dataset::ParquetFileTask,
        pool : Arrow::MemoryPool,
        extra : Array(Arrow::Field) = [] of Arrow::Field,
        projection : Array(Int32)? = nil,
        predicates : Array(FilePredicate) = [] of FilePredicate,
        limit : Int64? = nil,
        cache : DeltaTableCache? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        metrics : ReadMetrics? = nil,
        cancellation : Arrow::CancellationToken? = nil,
      ) : Arrow::BatchStream
        full, logical = layout.scan, layout.logical
        unless extra.empty?
          full = Arrow::Schema.new(full.fields + extra)
          logical = Arrow::Schema.new(logical.fields + extra)
          if layout.mode.id?
            task = Arrow::Dataset::ParquetFileTask.new(
              path: task.path, size: task.size, partition_values: task.partition_values,
              deleted_positions: task.deleted_positions, column_mapping: extra.to_h { |field| {field.name, field.name} },
            )
          end
        end
        scan = file_scan(log, layout, full, [task], projection, predicates, limit, cache, bloom_cache, metrics)
        stream = if scan
                   scan.open_stream(pool, cancellation, false, metrics, bloom_cache)
                 else
                   Arrow::Dataset::ParquetScanPlan.new(
                     store: log.store, full_schema: full, files: [task], projection: projection, predicates: predicates, limit: limit,
                     meta_cache: cache.try(&.meta_cache), bloom_cache: bloom_cache || cache.try(&.bloom_cache), metrics: metrics,
                     case_insensitive: true, mapping: layout.mapping,
                   ).open_stream(pool: pool, cancellation: cancellation, parallel: false)
                 end
        scan || layout.converts? ? ColumnLayout::Stream.new(stream, projection ? logical.project(projection) : logical, pool) : stream
      end

      # Opens a streaming `Arrow::BatchStream` over a `DeltaLog` snapshot.
      def scan(
        log : DeltaLog,
        version : Int64? = nil,
        projection : Array(Int32)? = nil,
        predicates : Array(FilePredicate) = [] of FilePredicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cache : DeltaTableCache? = nil,
        metrics : ReadMetrics? = nil,
        parallel : Bool = true,
        snapshot : DeltaSnapshot? = nil,
        cancellation : Arrow::CancellationToken? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        columns : Array(String)? = nil,
      ) : Arrow::BatchStream
        plan_scan(
          log,
          version: version,
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cache: cache,
          bloom_cache: bloom_cache,
          metrics: metrics,
          snapshot: snapshot,
          columns: columns,
        ).open_stream(
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
        )
      end

      # Reads all matching `Arrow::RecordBatch`es from a `DeltaLog` snapshot.
      # Caller owns and must `#release` every returned batch.
      def read_all(
        log : DeltaLog,
        version : Int64? = nil,
        projection : Array(Int32)? = nil,
        predicates : Array(FilePredicate) = [] of FilePredicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cache : DeltaTableCache? = nil,
        metrics : ReadMetrics? = nil,
        parallel : Bool = true,
        snapshot : DeltaSnapshot? = nil,
        cancellation : Arrow::CancellationToken? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        columns : Array(String)? = nil,
      ) : Array(Arrow::RecordBatch)
        scan(
          log,
          version: version,
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cache: cache,
          metrics: metrics,
          parallel: parallel,
          snapshot: snapshot,
          cancellation: cancellation,
          bloom_cache: bloom_cache,
          columns: columns,
        ).collect_batches
      end

      # Opens an incremental `Arrow::BatchStream` tailing newly committed Delta
      # versions starting at `starting_version`.
      def read_incremental(
        log : DeltaLog,
        starting_version : Int64 = 0_i64,
        poll_interval : Time::Span = 25.milliseconds,
        bounded : Bool = false,
        max_polls : Int32? = nil,
        projection : Array(Int32)? = nil,
        predicates : Array(FilePredicate) = [] of FilePredicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cache : DeltaTableCache? = nil,
        metrics : ReadMetrics? = nil,
        schema : Arrow::Schema? = nil,
        cancellation : Arrow::CancellationToken? = nil,
        bloom_cache : Arrow::Parquet::BloomFilterCache? = nil,
      ) : IncrementalDeltaBatchStream
        snap = log.snapshot(nil, pool: pool)
        full_schema = schema || snap.schema
        IncrementalDeltaBatchStream.new(
          log,
          full_schema,
          starting_version: starting_version,
          poll_interval: poll_interval,
          bounded: bounded,
          max_polls: max_polls,
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cache: cache,
          metrics: metrics,
          cancellation: cancellation,
          bloom_cache: bloom_cache,
          metadata: snap.metadata,
        )
      end
    end

    # Arrow-native Delta Lake writer facade delegating ACID create, append,
    # stream-append, overwrite, and tombstone delete operations to a `DeltaLog`.
    #
    # ```
    # log = Arrow::Delta::DeltaLog.new(store, "lake/events")
    # Arrow::Delta::Writer.create(log, schema)
    # v1 = Arrow::Delta::Writer.append(log, schema, [batch], pool: pool)
    # ```
    module Writer
      extend self

      # Creates a new Delta table at version 0 in `log` with `schema` and optional
      # initial `batches`, table metadata, and partition columns. Returns `0_i64`.
      def create(
        log : DeltaLog,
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
        log.create(
          schema,
          batches: batches,
          pool: pool,
          name: name,
          description: description,
          partition_columns: partition_columns,
          configuration: configuration,
          partition_values: partition_values,
          options: options,
          write_stats: write_stats,
        )
      end

      # Writes `batches` to a new Parquet file and commits the next Delta log version.
      def append(
        log : DeltaLog,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions? = nil,
        partition_values : PartitionValuesInput = {} of String => String?,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        log.append(
          schema,
          batches,
          pool: pool,
          options: options,
          partition_values: partition_values,
          write_stats: write_stats,
          max_retries: max_retries,
        )
      end

      # Drains an `Arrow::BatchStream` (releasing all consumed batches cleanly)
      # and commits it as an append version in `log`.
      # Drains an `Arrow::BatchStream` (releasing all consumed batches cleanly),
      # commits it as a new append version, refreshes this handle, and returns the
      # committed version ID (`Int64`).
      def append_stream(
        log : DeltaLog,
        stream : Arrow::BatchStream,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions? = nil,
        partition_values : PartitionValuesInput = {} of String => String?,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        batches = stream.collect_batches
        begin
          log.append(
            stream.schema,
            batches,
            pool: pool,
            options: options,
            partition_values: partition_values,
            write_stats: write_stats,
            max_retries: max_retries,
          )
        ensure
          batches.each(&.release)
        end
      end

      # Atomically replaces all active data files in `log` with `batches`.
      def overwrite(
        log : DeltaLog,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions? = nil,
        partition_values : PartitionValuesInput = {} of String => String?,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        log.overwrite(
          schema,
          batches,
          pool: pool,
          options: options,
          partition_values: partition_values,
          write_stats: write_stats,
          max_retries: max_retries,
        )
      end

      # Drains an `Arrow::BatchStream` (releasing all consumed batches cleanly)
      # and commits it as an atomic overwrite version in `log`.
      def overwrite_stream(
        log : DeltaLog,
        stream : Arrow::BatchStream,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions? = nil,
        partition_values : PartitionValuesInput = {} of String => String?,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        batches = stream.collect_batches
        begin
          log.overwrite(
            stream.schema,
            batches,
            pool: pool,
            options: options,
            partition_values: partition_values,
            write_stats: write_stats,
            max_retries: max_retries,
          )
        ensure
          batches.each(&.release)
        end
      end

      # Atomically commits `RemoveAction` tombstones for all `relative_paths`
      # in `log`, returning the new Delta log version.
      def delete(
        log : DeltaLog,
        relative_paths : Array(String),
        max_retries : Int32 = 0,
      ) : Int64
        log.remove_files(relative_paths, max_retries: max_retries)
      end

      # Atomically commits a `RemoveAction` tombstone for `relative_path` in `log`,
      # returning the new Delta log version.
      def delete(
        log : DeltaLog,
        relative_path : String,
        max_retries : Int32 = 0,
      ) : Int64
        log.remove_file(relative_path, max_retries: max_retries)
      end
    end

    # High-level Arrow-native Delta Lake table handle implementing
    # `Arrow::Dataset::WritableTable` and `Arrow::Dataset::VersionedTable`,
    # supporting ACID reads/writes, time-travel (`at_snapshot`, `at_version`,
    # `as_of`, `snapshot_history`, `refresh`), projection & `Arrow::Predicate`
    # pruning, checkpoints, vacuum, and incremental `Arrow::BatchStream` scans.
    #
    # ```
    # table = Arrow::Delta::DeltaTable.create(store, "lake/orders", schema)
    # v1 = table.append([batch], pool: pool, partition_values: {"region" => "us-east"} of String => String?)
    # batches = table.read_batches(columns: ["id"], predicates: [Arrow::Predicate.gte("id", 1_i64)], pool: pool)
    # batches.each(&.release)
    # historical = table.at_snapshot(v1)
    # ```
    class DeltaTable
      include Arrow::Dataset::WritableTable
      include Arrow::Dataset::VersionedTable

      # Underlying `DeltaLog` managing commits, checkpoints, and object storage.
      getter log : DeltaLog

      # Pinned historical version for time-travel handles, or `nil` for a live table handle.
      getter version : Int64?

      # Currently loaded `DeltaSnapshot`.
      getter snapshot : DeltaSnapshot

      # Current `Arrow::Schema` of the table snapshot.
      getter schema : Arrow::Schema

      # Shared `DeltaTableCache` for Parquet metadata, Bloom filters, and parsed file stats.
      getter cache : DeltaTableCache

      # Opens a `DeltaTable` backed by an existing `DeltaLog`, optionally pinned
      # to a historical `version` and sharing `cache`.
      def initialize(
        @log : DeltaLog,
        @version : Int64? = nil,
        @cache : DeltaTableCache = DeltaTableCache.new,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
        @snapshot = @log.snapshot(@version, pool: pool)
        @schema = @snapshot.schema
      end

      # Opens a `DeltaTable` at `table_path` in `store`, optionally pinned to `version`.
      def self.new(
        store : ::ObjectStore,
        table_path : String,
        version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
        new(DeltaLog.new(store, table_path), version: version, pool: pool)
      end

      # Opens an existing `DeltaTable` at `table_path` in `store`, optionally
      # pinned to a historical `version`.
      #
      # ```
      # table = Arrow::Delta::DeltaTable.open(store, "lake/orders")
      # v0_table = Arrow::Delta::DeltaTable.open(store, "lake/orders", version: 0_i64)
      # ```
      def self.open(
        store : ::ObjectStore,
        table_path : String,
        version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : DeltaTable
        new(store, table_path, version: version, pool: pool)
      end

      # Creates a new Delta table at version 0 in `store` under `table_path` and
      # returns a live `DeltaTable` handle. Raises `CommitConflictError` if a
      # table already exists at `table_path`.
      #
      # ```
      # table = Arrow::Delta::DeltaTable.create(
      #   store,
      #   "lake/orders",
      #   schema,
      #   partition_columns: ["region"],
      # )
      # ```
      def self.create(
        store : ::ObjectStore,
        table_path : String,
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
      ) : DeltaTable
        log = DeltaLog.new(store, table_path)
        log.create(
          schema,
          batches: batches,
          pool: pool,
          name: name,
          description: description,
          partition_columns: partition_columns,
          configuration: configuration,
          partition_values: partition_values,
          options: options,
          write_stats: write_stats,
        )
        begin
          new(log, pool: pool)
        rescue ex
          raise Error.new("Delta table at #{log.table_path.inspect} was created, but could not be opened: #{ex.message}", ex)
        end
      end

      # Returns all active `AddAction` Parquet files in `#snapshot`.
      def active_files : Array(AddAction)
        @snapshot.active_files
      end

      # Queries `#log` for the latest committed Delta version in storage.
      def latest_version : Int64
        @log.latest_version
      end

      # Returns the version ID of the currently loaded `#snapshot`
      # (`Arrow::Dataset::VersionedTable#current_snapshot_id`).
      def current_snapshot_id : Int64?
        @snapshot.version
      end

      # Returns the pinned version ID for time-travel handles, or `nil` for live handles
      # (`Arrow::Dataset::VersionedTable#pinned_snapshot_id`).
      def pinned_snapshot_id : Int64?
        @version
      end

      # Whether a commit of this handle succeeded that it could not load.
      @behind = false

      # Loads the version that this handle has just committed. The change is made, so a failure
      # must not look like one of the operation, which the caller might then repeat. The next
      # refresh catches up.
      protected def catch_up(pool : Arrow::MemoryPool) : Nil
        refresh(pool: pool)
      rescue
        @behind = true
      end

      # Reloads the table snapshot. If this handle is pinned to a specific `version`,
      # it remains immutable at that historical version.
      def refresh(pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : DeltaSnapshot
        @snapshot = @log.snapshot(@version, pool: pool)
        @schema = @snapshot.schema
        @behind = false
        @snapshot
      end

      # Returns a new time-travel `DeltaTable` pinned to `target_version`, sharing
      # this table's Parquet metadata, Bloom filter, and JSON stats cache.
      def at_version(
        target_version : Int64,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : DeltaTable
        DeltaTable.new(@log, version: target_version, cache: @cache, pool: pool)
      end

      # Returns a new time-travel `DeltaTable` pinned to `snapshot_id`
      # (`Arrow::Dataset::VersionedTable#at_snapshot`).
      def at_snapshot(
        snapshot_id : Int64,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : DeltaTable
        at_version(snapshot_id, pool: pool)
      end

      # Returns a new time-travel `DeltaTable` pinned to the latest committed
      # version whose timestamp is `<= timestamp_ms`. Raises `VersionNotFoundError`
      # if no version exists at or before `timestamp_ms`.
      #
      # Where a commit seems to be older than one before it, because the clocks of writers
      # disagreed, it counts as one millisecond younger. In-commit timestamps, which cannot do
      # that, take over from the version in which the table got them.
      def as_of(
        timestamp_ms : Int64,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : DeltaTable
        target : Int64? = nil
        switched, switched_at = Properties.in_commit_timestamps_since(@log.snapshot(pool: pool).metadata) || {nil, nil}
        @log.each_moment(switched) do |info, moment|
          next if switched && switched_at && (timestamp_ms >= switched_at) != (info.id >= switched)
          break if moment > timestamp_ms
          target = info.id
        end
        unless target
          raise VersionNotFoundError.new(
            -1_i64,
            "No Delta version exists at or before timestamp #{timestamp_ms} in #{@log.table_path.inspect}",
          )
        end
        at_version(target, pool: pool)
      end

      # Returns chronological commit history descriptors (`Arrow::Dataset::SnapshotInfo`).
      def snapshot_history : Array(Arrow::Dataset::SnapshotInfo)
        @log.snapshot_history
      end

      # Builds a uniform `Arrow::Delta::ScanPlan` (`Arrow::Dataset::ScanPlan`)
      # with Delta partition & JSON stats pruning applied.
      def plan_scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : ScanPlan
        snap = if v = version
                 @log.snapshot(v, pool: pool)
               elsif @version
                 @snapshot
               elsif !@log.has_newer_version?(@snapshot.version)
                 @snapshot
               else
                 @snapshot = @log.snapshot(nil, pool: pool)
                 @schema = @snapshot.schema
                 @snapshot
               end
        Reader.plan_scan(
          @log,
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cache: @cache,
          bloom_cache: bloom_cache,
          metrics: metrics,
          snapshot: snap,
          columns: columns,
        )
      end

      # Opens a streaming `Arrow::BatchStream` over this Delta table snapshot.
      def scan(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        version : Int64? = nil,
      ) : Arrow::BatchStream
        plan_scan(
          projection: projection,
          predicates: predicates,
          limit: limit,
          columns: columns,
          metrics: metrics,
          bloom_cache: bloom_cache,
          version: version,
          pool: pool,
        ).open_stream(
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
        )
      end

      # Materializes all matching `Arrow::RecordBatch`es from this Delta table.
      # Caller owns and must call `#release` on each returned batch.
      def read_batches(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        columns : Array(String)? = nil,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        version : Int64? = nil,
      ) : Array(Arrow::RecordBatch)
        scan(
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          columns: columns,
          metrics: metrics,
          bloom_cache: bloom_cache,
          version: version,
        ).collect_batches
      end

      # Alias for `#read_batches`, materializing all matching `Arrow::RecordBatch`es
      # from this Delta table. Caller owns and must call `#release` on each returned batch.
      def read_all(
        projection : Array(Int32)? = nil,
        predicates : Array(Arrow::Predicate) = [] of Arrow::Predicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        parallel : Bool = true,
        cancellation : Arrow::CancellationToken? = nil,
        version : Int64? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
        columns : Array(String)? = nil,
      ) : Array(Arrow::RecordBatch)
        read_batches(
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          columns: columns,
          metrics: metrics,
          bloom_cache: bloom_cache,
          version: version,
        )
      end

      # Opens an `IncrementalDeltaBatchStream` yielding batches from `AddAction`
      # files committed at or after `starting_version`. Set `bounded: true` for
      # one-shot catch-up reads, or `bounded: false` to tail new commits continuously.
      #
      # ```
      # stream = table.stream_changes(starting_version: 1_i64, bounded: true, pool: pool)
      # batches = stream.collect_batches
      # batches.each(&.release)
      # ```
      def stream_changes(
        starting_version : Int64 = 0_i64,
        poll_interval : Time::Span = 25.milliseconds,
        bounded : Bool = false,
        max_polls : Int32? = nil,
        projection : Array(Int32)? = nil,
        predicates : Array(FilePredicate) = [] of FilePredicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        metrics : ReadMetrics? = nil,
        cancellation : Arrow::CancellationToken? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : IncrementalDeltaBatchStream
        Reader.read_incremental(
          @log,
          starting_version: starting_version,
          poll_interval: poll_interval,
          bounded: bounded,
          max_polls: max_polls,
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cache: @cache,
          metrics: metrics,
          schema: @schema,
          cancellation: cancellation,
          bloom_cache: bloom_cache,
        )
      end

      # Writes `batches` to a new Parquet file, commits the next Delta log
      # version, refreshes this handle, and returns the committed version ID (`Int64`).
      # Batches may leave out nullable columns and those with a default or generated value.
      # Conforms to `Arrow::Dataset::WritableTable#append`.
      def append(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        schema : Arrow::Schema? = nil,
        options : Arrow::Parquet::WriterOptions? = nil,
        partition_values : PartitionValuesInput = {} of String => String?,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        ensure_writable!("append")
        ver = @log.append(
          schema || written_schema(batches),
          batches,
          pool: pool,
          options: options,
          partition_values: partition_values,
          write_stats: write_stats,
          max_retries: max_retries,
        )
        catch_up(pool)
        ver
      end

      # Drains an `Arrow::BatchStream` (releasing all consumed batches cleanly),
      # commits it as a new append version, refreshes this handle, and returns the
      # committed version ID (`Int64`).
      def append_stream(
        stream : Arrow::BatchStream,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions? = nil,
        partition_values : PartitionValuesInput = {} of String => String?,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        ensure_writable!("append_stream")
        ver = Writer.append_stream(
          @log,
          stream,
          pool: pool,
          options: options,
          partition_values: partition_values,
          write_stats: write_stats,
          max_retries: max_retries,
        )
        catch_up(pool)
        ver
      end

      # Atomically replaces all active data files in this table with `batches`
      # and returns the new Delta version ID (`Int64`).
      def overwrite(
        batches : Array(Arrow::RecordBatch),
        schema : Arrow::Schema? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions? = nil,
        partition_values : PartitionValuesInput = {} of String => String?,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        ensure_writable!("overwrite")
        ver = @log.overwrite(
          schema || written_schema(batches),
          batches,
          pool: pool,
          options: options,
          partition_values: partition_values,
          write_stats: write_stats,
          max_retries: max_retries,
        )
        catch_up(pool)
        ver
      end

      # Atomically commits `RemoveAction` tombstones for `relative_paths`, refreshes
      # this handle, and returns the new Delta version ID (`Int64`).
      #
      # ```
      # paths = table.active_files.map(&.path)
      # table.delete(paths)
      # ```
      def delete(
        relative_paths : Array(String),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        max_retries : Int32 = 0,
      ) : Int64
        ensure_writable!("delete")
        ver = @log.remove_files(relative_paths, max_retries: max_retries)
        catch_up(pool)
        ver
      end

      # Atomically commits a `RemoveAction` tombstone for `relative_path`, refreshes
      # this handle, and returns the new Delta version ID (`Int64`).
      def delete(
        relative_path : String,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        max_retries : Int32 = 0,
      ) : Int64
        delete([relative_path], pool: pool, max_retries: max_retries)
      end

      # Alias for `#delete(relative_path, ...)`, tombstoning a single Parquet file
      # and returning the new Delta version ID (`Int64`).
      def remove(
        relative_path : String,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        max_retries : Int32 = 0,
      ) : Int64
        delete([relative_path], pool: pool, max_retries: max_retries)
      end

      # Writes a Parquet checkpoint at `target_version` (defaulting to `#version`
      # for pinned handles or the latest version for live handles) and updates
      # `_delta_log/_last_checkpoint`.
      #
      # ```
      # lc = table.checkpoint(pool: pool)
      # lc.version # => checkpointed Delta version
      # ```
      def checkpoint(
        target_version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : LastCheckpoint
        @log.checkpoint(target_version || @version, pool: pool)
      end

      # Physically deletes files that no version within `retention` refers to (default: the
      # table property `delta.deletedFileRetentionDuration` or else 7 days). Pass `dry_run: true` to inspect eligible relative paths
      # without deleting objects.
      #
      # ```
      # deleted = table.vacuum(retention: 0.seconds, pool: pool)
      # ```
      def vacuum(
        retention : Time::Span? = nil,
        dry_run : Bool = false,
        now : Time = Time.utc,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Array(String)
        ensure_writable!("vacuum")
        @log.vacuum(retention: retention, dry_run: dry_run, now: now, pool: pool)
      end

      # Schema of `batches` when they leave out columns that the table fills in.
      private def written_schema(batches : Array(Arrow::RecordBatch)) : Arrow::Schema
        batch = batches.first?
        batch && batch.schema.size < @schema.size ? batch.schema : @schema
      end

      private def ensure_writable!(operation : String) : Nil
        if v = @version
          raise Error.new("Cannot #{operation} on a pinned DeltaTable handle (version #{v}); open an unpinned handle to mutate the table")
        end
        refresh if @behind
      end
    end
  end
end
