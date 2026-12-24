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

module Arrow
  module Delta
    # Backwards-compatible aliases to shared `Arrow::Dataset` and `Arrow::Stats`
    # Parquet scanning, caching, scratch-pooling, and metrics primitives.
    alias CachedParquetMeta = Arrow::Dataset::CachedParquetMeta
    alias ScanScratch = Arrow::Dataset::ScanScratch
    alias ParquetScratchPool = Arrow::Dataset::ParquetScratchPool
    alias FastParquetIO = Arrow::Dataset::FastParquetIO
    alias ReadMetrics = Arrow::Stats::ReadMetrics
    {% if flag?(:execution_context) %}
      alias ParallelScanContext = Arrow::Dataset::ParallelScanContext
    {% end %}

    # Thread-safe cache of immutable Parquet metadata, Split-Block Bloom filters,
    # and parsed Delta JSON file stats.
    class DeltaTableCache
      private struct StatsEntry
        getter stats : DeltaFileStats?

        def initialize(@stats : DeltaFileStats?)
        end
      end

      getter meta_cache : Arrow::Dataset::ParquetMetaCache
      getter bloom_cache : Arrow::Parquet::BloomFilterCache
      @stats_lock = Sync::RWLock.new
      @stats_entries = Hash(String, StatsEntry).new

      def initialize(
        @meta_cache : Arrow::Dataset::ParquetMetaCache = Arrow::Dataset::ParquetMetaCache.new,
        @bloom_cache : Arrow::Parquet::BloomFilterCache = Arrow::Parquet::BloomFilterCache.new,
      )
      end

      def get_meta(path : String, size : Int64) : CachedParquetMeta?
        @meta_cache.get(path, size)
      end

      def put_meta(path : String, size : Int64, entry : CachedParquetMeta) : CachedParquetMeta
        @meta_cache.put(path, size, entry)
      end

      def fetch_meta(path : String, size : Int64, & : -> CachedParquetMeta) : CachedParquetMeta
        @meta_cache.fetch(path, size) { yield }
      end

      def fetch_stats(add : AddAction) : DeltaFileStats?
        raw = add.stats
        return nil unless raw
        if cached = @stats_lock.read { @stats_entries[add.path]? }
          return cached.stats
        end
        parsed = DeltaFileStats.parse(raw)
        @stats_lock.write { @stats_entries[add.path] = StatsEntry.new(parsed) }
        parsed
      end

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

      getter parquet_plan : Arrow::Dataset::ParquetScanPlan
      getter active_files : Array(AddAction)
      getter pruned_files : Int32
      getter snapshot_version : Int64
      getter metrics : ReadMetrics?

      def initialize(
        @parquet_plan : Arrow::Dataset::ParquetScanPlan,
        @active_files : Array(AddAction),
        @pruned_files : Int32,
        @snapshot_version : Int64,
        @metrics : ReadMetrics? = nil,
      )
      end

      def schema : Arrow::Schema
        @parquet_plan.schema
      end

      def full_schema : Arrow::Schema
        @parquet_plan.full_schema
      end

      def file_count : Int32
        @parquet_plan.file_count
      end

      def projection : Array(Int32)?
        @parquet_plan.projection
      end

      def predicates : Array(FilePredicate)
        @parquet_plan.predicates
      end

      def limit : Int64?
        @parquet_plan.limit
      end

      def open_stream(
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
        parallel : Bool = true,
        metrics : Arrow::Stats::ReadMetrics? = nil,
        bloom_cache : Arrow::Stats::BloomFilterCache? = nil,
      ) : Arrow::BatchStream
        @parquet_plan.open_stream(
          pool: pool,
          cancellation: cancellation,
          parallel: parallel,
          metrics: metrics || @metrics,
          bloom_cache: bloom_cache,
        )
      end

      def describe(io : IO) : Nil
        @parquet_plan.describe(io)
      end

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
    class IncrementalDeltaBatchStream
      include Arrow::BatchStream

      getter schema : Arrow::Schema
      getter starting_version : Int64
      getter poll_interval : Time::Span
      getter? bounded : Bool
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
      @cur_stream : Arrow::Dataset::DirectParquetStream? = nil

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
      )
        @predicates = Arrow::Predicate.normalize_for_schema(predicates, @full_schema)
        @schema = if proj = @projection
                    @full_schema.project(proj)
                  else
                    @full_schema
                  end
        @last_version = @starting_version - 1_i64
      end

      def next_batch : Arrow::RecordBatch?
        return nil if @closed

        limit = @limit
        cancel = @cancellation

        loop do
          if (cancel && cancel.cancelled?) || (limit && @emitted >= limit)
            close
            return nil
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
            if !@predicates.empty? && Reader.prune_action?(next_file, @full_schema, @predicates, @cache)
              @metrics.try(&.record_files_pruned(1))
              next
            end

            rem_limit = limit ? (limit - @emitted) : nil
            @cur_stream = Arrow::Dataset::DirectParquetStream.new(
              store: @log.store,
              full_schema: @full_schema,
              schema: @schema,
              files: [Reader.build_file_task(@log, next_file)],
              projection: @projection,
              predicates: @predicates,
              limit: rem_limit,
              pool: @pool,
              meta_cache: @cache.try(&.meta_cache),
              bloom_cache: @bloom_cache || @cache.try(&.bloom_cache),
              metrics: @metrics,
              cancellation: @cancellation,
              case_insensitive: true,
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

    # Arrow-native Delta Lake reader facade.
    module Reader
      extend self

      def build_file_task(log : DeltaLog, add : AddAction) : Arrow::Dataset::ParquetFileTask
        Arrow::Dataset::ParquetFileTask.new(
          path: log.data_file_path(add.path),
          size: add.size,
          partition_values: add.partition_values.empty? ? nil : add.partition_values,
        )
      end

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
          DeltaFilePruner.can_prune_raw_stats?(add, raw, schema, predicates)
        else
          false
        end
      end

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

        norm_preds = normalized ? predicates : Arrow::Predicate.normalize_for_schema(predicates, snapshot.schema)
        pred_cols = Arrow::Predicate.collect_columns(norm_preds)
        kept = Array(AddAction).new(total)
        pruned = 0
        snapshot.active_files.each do |add|
          if prune_action?(add, snapshot.schema, norm_preds, cache, pred_columns: pred_cols, normalized: true)
            pruned += 1
          else
            kept << add
          end
        end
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
        full_schema = snap.schema
        resolved_proj = if projection && columns
                          raise ArgumentError.new("Cannot specify both projection and columns")
                        elsif projection
                          projection
                        elsif cols = columns
                          cols.map { |name| full_schema.index_of(name) }
                        else
                          nil
                        end
        norm_preds = Arrow::Predicate.normalize_for_schema(predicates, full_schema)
        active_files, pruned = prune_files(snap, norm_preds, cache, metrics, normalized: true)
        tasks = active_files.map { |add| build_file_task(log, add) }

        pq_plan = Arrow::Dataset::ParquetScanPlan.new(
          store: log.store,
          full_schema: full_schema,
          files: tasks,
          pruned_files: pruned,
          projection: resolved_proj,
          predicates: norm_preds,
          limit: limit,
          meta_cache: cache.try(&.meta_cache),
          bloom_cache: bloom_cache || cache.try(&.bloom_cache),
          metrics: metrics,
          case_insensitive: true,
          label: "DeltaScan(v#{snap.version})",
        )
        ScanPlan.new(pq_plan, active_files, pruned, snap.version, metrics)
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
        full_schema = schema || log.snapshot(nil, pool: pool).schema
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
        )
      end
    end

    # Arrow-native Delta Lake writer facade.
    module Writer
      extend self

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
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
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
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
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
      def append_stream(
        log : DeltaLog,
        stream : Arrow::BatchStream,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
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
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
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
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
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

      def delete(
        log : DeltaLog,
        relative_paths : Array(String),
        max_retries : Int32 = 0,
      ) : Int64
        log.remove_files(relative_paths, max_retries: max_retries)
      end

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

      getter log : DeltaLog
      getter version : Int64?
      getter snapshot : DeltaSnapshot
      getter schema : Arrow::Schema
      getter cache : DeltaTableCache

      def initialize(
        @log : DeltaLog,
        @version : Int64? = nil,
        @cache : DeltaTableCache = DeltaTableCache.new,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
        @snapshot = @log.snapshot(@version, pool: pool)
        @schema = @snapshot.schema
      end

      def self.new(
        store : ::ObjectStore,
        table_path : String,
        version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      )
        new(DeltaLog.new(store, table_path), version: version, pool: pool)
      end

      def self.open(
        store : ::ObjectStore,
        table_path : String,
        version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : DeltaTable
        new(store, table_path, version: version, pool: pool)
      end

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
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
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
        new(log, pool: pool)
      end

      def active_files : Array(AddAction)
        @snapshot.active_files
      end

      def latest_version : Int64
        @log.latest_version
      end

      def current_snapshot_id : Int64?
        @snapshot.version
      end

      def pinned_snapshot_id : Int64?
        @version
      end

      # Reloads the table snapshot. If this handle is pinned to a specific `version`,
      # it remains immutable at that historical version.
      def refresh(pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : DeltaSnapshot
        @snapshot = @log.snapshot(@version, pool: pool)
        @schema = @snapshot.schema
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
      def as_of(
        timestamp_ms : Int64,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : DeltaTable
        target : Int64? = nil
        @log.snapshot_history.each do |info|
          if (ts = info.timestamp_ms) && ts <= timestamp_ms
            target = info.id
          end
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
      # Conforms to `Arrow::Dataset::WritableTable#append`.
      def append(
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        schema : Arrow::Schema? = nil,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        partition_values : PartitionValuesInput = {} of String => String?,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        ensure_writable!("append")
        ver = @log.append(
          schema || @schema,
          batches,
          pool: pool,
          options: options,
          partition_values: partition_values,
          write_stats: write_stats,
          max_retries: max_retries,
        )
        refresh(pool: pool)
        ver
      end

      def append_stream(
        stream : Arrow::BatchStream,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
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
        refresh(pool: pool)
        ver
      end

      # Atomically replaces all active data files in this table with `batches`
      # and returns the new Delta version ID (`Int64`).
      def overwrite(
        batches : Array(Arrow::RecordBatch),
        schema : Arrow::Schema? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        partition_values : PartitionValuesInput = {} of String => String?,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        ensure_writable!("overwrite")
        ver = @log.overwrite(
          schema || @schema,
          batches,
          pool: pool,
          options: options,
          partition_values: partition_values,
          write_stats: write_stats,
          max_retries: max_retries,
        )
        refresh(pool: pool)
        ver
      end

      def delete(
        relative_paths : Array(String),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        max_retries : Int32 = 0,
      ) : Int64
        ensure_writable!("delete")
        ver = @log.remove_files(relative_paths, max_retries: max_retries)
        refresh(pool: pool)
        ver
      end

      def delete(
        relative_path : String,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        max_retries : Int32 = 0,
      ) : Int64
        delete([relative_path], pool: pool, max_retries: max_retries)
      end

      def remove(
        relative_path : String,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        max_retries : Int32 = 0,
      ) : Int64
        delete([relative_path], pool: pool, max_retries: max_retries)
      end

      def checkpoint(
        target_version : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : LastCheckpoint
        @log.checkpoint(target_version || @version, pool: pool)
      end

      def vacuum(
        retention : Time::Span = 168.hours,
        dry_run : Bool = false,
        now : Time = Time.utc,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : Array(String)
        ensure_writable!("vacuum")
        @log.vacuum(retention: retention, dry_run: dry_run, now: now, pool: pool)
      end

      private def ensure_writable!(operation : String) : Nil
        if v = @version
          raise Error.new("Cannot #{operation} on a pinned DeltaTable handle (version #{v}); open an unpinned handle to mutate the table")
        end
      end
    end
  end
end
