require "deque"
require "sync"
require "wait_group"
require "arrow-array"
require "arrow-parquet"
require "object-store"
require "./errors"
require "./actions"
require "./stats"
require "./log"

module Arrow
  module Delta
    # Cached immutable Parquet footer metadata + derived `Arrow::Schema` for a Delta data file.
    struct CachedParquetMeta
      getter metadata : Arrow::Parquet::FileMetaData
      getter schema : Arrow::Schema

      def initialize(@metadata : Arrow::Parquet::FileMetaData, @schema : Arrow::Schema)
      end
    end

    # Thread-safe cache of immutable Parquet metadata and parsed Delta JSON file stats.
    class DeltaTableCache
      private struct StatsEntry
        getter stats : DeltaFileStats?

        def initialize(@stats : DeltaFileStats?)
        end
      end

      @meta_lock = Sync::RWLock.new
      @meta_entries = Hash({String, Int64}, CachedParquetMeta).new
      @stats_lock = Sync::RWLock.new
      @stats_entries = Hash(String, StatsEntry).new

      def get_meta(path : String, size : Int64) : CachedParquetMeta?
        @meta_lock.read { @meta_entries[{path, size}]? }
      end

      def put_meta(path : String, size : Int64, entry : CachedParquetMeta) : CachedParquetMeta
        @meta_lock.write { @meta_entries[{path, size}] = entry }
      end

      def fetch_meta(path : String, size : Int64, & : -> CachedParquetMeta) : CachedParquetMeta
        if cached = get_meta(path, size)
          return cached
        end
        entry = yield
        put_meta(path, size, entry)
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
        @meta_lock.write { @meta_entries.clear }
        @stats_lock.write { @stats_entries.clear }
      end
    end

    # Counters collected during Delta table scans describing file/row-group pruning and I/O.
    class ReadMetrics
      @files_total = Atomic(Int32).new(0)
      @files_pruned = Atomic(Int32).new(0)
      @files_read = Atomic(Int32).new(0)
      @row_groups_read = Atomic(Int32).new(0)
      @row_groups_pruned = Atomic(Int32).new(0)
      @bloom_pruned = Atomic(Int32).new(0)
      @rows_read = Atomic(Int64).new(0_i64)

      def files_total : Int32
        @files_total.get
      end

      def files_pruned : Int32
        @files_pruned.get
      end

      def files_read : Int32
        @files_read.get
      end

      def row_groups_read : Int32
        @row_groups_read.get
      end

      def row_groups_pruned : Int32
        @row_groups_pruned.get
      end

      def bloom_pruned : Int32
        @bloom_pruned.get
      end

      def rows_read : Int64
        @rows_read.get
      end

      def add_files_total(n : Int32) : Nil
        @files_total.add(n)
      end

      def add_files_pruned(n : Int32) : Nil
        @files_pruned.add(n)
      end

      def add_files_read(n : Int32 = 1) : Nil
        @files_read.add(n)
      end

      def add_row_groups_read(n : Int32 = 1) : Nil
        @row_groups_read.add(n)
      end

      def add_row_groups_pruned(n : Int32 = 1) : Nil
        @row_groups_pruned.add(n)
      end

      def add_bloom_pruned(n : Int32 = 1) : Nil
        @bloom_pruned.add(n)
      end

      def add_rows_read(n : Int64) : Nil
        @rows_read.add(n)
      end
    end

    # Reusable per-worker scratch buffers for direct Parquet file reads and decoding.
    class ScanScratch
      MAX_RETAINED_BYTES = 4 * 1024 * 1024

      getter reader : Arrow::Parquet::Reader::Scratch
      property read_buf : Bytes

      def initialize
        @reader = Arrow::Parquet::Reader::Scratch.new
        @read_buf = Bytes.empty
      end

      def ensure_read_buf(size : Int32) : Bytes
        if @read_buf.size < size
          cap = Math.max(size, @read_buf.size * 2)
          @read_buf = Bytes.new(cap)
        end
        @read_buf[0, size]
      end

      def trim_oversized : Nil
        if @read_buf.size > MAX_RETAINED_BYTES
          @read_buf = Bytes.empty
        end
        if @reader.comp_buf.size > MAX_RETAINED_BYTES
          @reader.comp_buf = Bytes.empty
        end
        if @reader.decomp_buf.size > MAX_RETAINED_BYTES
          @reader.decomp_buf = Bytes.empty
        end
      end

      def close : Nil
        @reader.close
      end
    end

    # Thread-safe bounded pool of `ScanScratch` instances.
    module ParquetScratchPool
      extend self

      MAX_POOLED = 32
      @@mutex = Sync::Mutex.new
      @@pool = Array(ScanScratch).new(MAX_POOLED)

      def acquire : ScanScratch
        @@mutex.synchronize do
          @@pool.pop?
        end || ScanScratch.new
      end

      def release(sc : ScanScratch) : Nil
        sc.trim_oversized
        kept = @@mutex.synchronize do
          if @@pool.size < MAX_POOLED
            @@pool << sc
            true
          else
            false
          end
        end
        sc.close unless kept
      end
    end

    # Fast single-open whole-file read helper for small/medium Parquet files.
    module FastParquetIO
      extend self

      MAX_WHOLE_FILE_BYTES = 8_i64 * 1024 * 1024

      def try_read_whole_file(
        store : ::ObjectStore,
        full_path : String,
        expected_size : Int64,
        scratch : ScanScratch,
        narrow_projection : Bool,
      ) : {Bytes, Bool}
        if store.is_a?(::ObjectStore::MemoryObjectStore)
          return {store.get(full_path), true}
        end

        return {Bytes.empty, false} if narrow_projection
        return {Bytes.empty, false} if expected_size > MAX_WHOLE_FILE_BYTES

        {% if flag?(:unix) %}
          if store.is_a?(::ObjectStore::LocalObjectStore) && !store.io_pool_active?
            fs_path = store.resolve(full_path)
            fd = LibC.open(fs_path, LibC::O_RDONLY)
            if fd < 0
              if Errno.value == Errno::ENOENT
                raise ::ObjectStore::NotFoundError.new("Object not found in LocalObjectStore: #{full_path.inspect}")
              end
              raise File::Error.from_errno("Error opening file", file: fs_path)
            end
            begin
              if LibC.fstat(fd, out st) != 0
                raise File::Error.from_errno("Error stating file", file: fs_path)
              end
              size = st.st_size.to_i64
              return {Bytes.empty, false} if size > MAX_WHOLE_FILE_BYTES
              return {Bytes.empty, true} if size <= 0_i64

              sz = size.to_i32
              dst = scratch.ensure_read_buf(sz)
              ptr = dst.to_unsafe
              total = 0
              while total < sz
                n = LibC.read(fd, (ptr + total).as(Void*), (sz - total).to_u64)
                if n < 0
                  next if Errno.value == Errno::EINTR
                  raise File::Error.from_errno("Error reading file", file: fs_path)
                end
                break if n == 0
                total += n.to_i32
              end
              return {dst[0, total], true}
            ensure
              LibC.close(fd)
            end
          end
        {% end %}

        {Bytes.empty, false}
      end
    end

    {% if flag?(:execution_context) %}
      # Lazily initialized shared parallel execution context used for multi-file
      # Parquet decoding when running with `-Dexecution_context`.
      module ParallelScanContext
        extend self

        @@mutex = Sync::Mutex.new
        @@ctx = Atomic(Fiber::ExecutionContext::Parallel?).new(nil)

        def resolve : Fiber::ExecutionContext::Parallel?
          caller_ctx = Fiber::ExecutionContext.current
          if caller_ctx.is_a?(Fiber::ExecutionContext::Parallel) && caller_ctx.capacity > 1
            return caller_ctx
          end
          return nil unless caller_ctx == Fiber::ExecutionContext.default
          max_workers = Math.min(Fiber::ExecutionContext.default_workers_count, 16)
          return nil if max_workers <= 1

          if existing = @@ctx.get(:acquire)
            return existing
          end
          @@mutex.synchronize do
            if existing = @@ctx.get(:acquire)
              return existing
            end
            ctx = Fiber::ExecutionContext::Parallel.new("arrow-delta-scan", maximum: max_workers).tap(&.scale_up)
            @@ctx.set(ctx, :release)
            ctx
          end
        end
      end
    {% end %}

    # Internal shared Parquet scan helpers for `DirectDeltaBatchStream` and
    # `ParallelDeltaBatchStream`.
    module ScanHelpers
      extend self

      def prune_files(
        snapshot : DeltaSnapshot,
        predicates : Array(FilePredicate),
        cache : DeltaTableCache?,
        metrics : ReadMetrics?,
      ) : {Array(AddAction), Int32}
        total = snapshot.active_files.size
        metrics.try(&.add_files_total(total))
        return {snapshot.active_files, 0} if predicates.empty?

        kept = Array(AddAction).new(total)
        pruned = 0
        snapshot.active_files.each do |add|
          # 1. Fast partition-value pruning before touching stats JSON
          if !add.partition_values.empty? && DeltaFilePruner.can_prune?(add, snapshot.schema, predicates, nil)
            pruned += 1
            next
          end

          # 2. Min/Max JSON stats pruning (cached full stats or zero-alloc byte scanner)
          if c = cache
            stats = c.fetch_stats(add)
            if stats && DeltaFilePruner.can_prune?(add, snapshot.schema, predicates, stats)
              pruned += 1
            else
              kept << add
            end
          elsif raw = add.stats
            if DeltaFilePruner.can_prune_raw_stats?(add, raw, snapshot.schema, predicates)
              pruned += 1
            else
              kept << add
            end
          else
            kept << add
          end
        end
        metrics.try(&.add_files_pruned(pruned))
        {kept, pruned}
      end

      def column_indices_for(
        table_schema : Arrow::Schema,
        file_schema : Arrow::Schema,
        projection : Array(Int32)?,
      ) : Array(Int32)
        if proj = projection
          proj.map { |i| file_schema.index_of(table_schema[i].name) }
        else
          Array(Int32).new(table_schema.size) { |i| file_schema.index_of(table_schema[i].name) }
        end
      end

      def load_metadata_from_io(
        io : IO,
        full_path : String,
        expected_size : Int64,
        cache : DeltaTableCache?,
      ) : {Arrow::Parquet::FileMetaData, Arrow::Schema}
        if c = cache
          if cached = c.get_meta(full_path, expected_size)
            return {cached.metadata, cached.schema}
          end
          meta = Arrow::Parquet::Reader.read_metadata(io)
          entry = CachedParquetMeta.new(meta, meta.to_arrow_schema)
          c.put_meta(full_path, expected_size, entry)
          {entry.metadata, entry.schema}
        else
          meta = Arrow::Parquet::Reader.read_metadata(io)
          {meta, meta.to_arrow_schema}
        end
      end

      def active_row_groups_for(
        io : IO,
        meta : Arrow::Parquet::FileMetaData,
        file_schema : Arrow::Schema,
        predicates : Array(FilePredicate),
        metrics : ReadMetrics?,
      ) : Array(Arrow::Parquet::RowGroupMeta)
        return meta.row_groups if predicates.empty?
        active = Array(Arrow::Parquet::RowGroupMeta).new(meta.row_groups.size)
        meta.row_groups.each do |rg|
          is_pruned, via_bloom = Arrow::Parquet::RowGroupPruner.prune_row_group(rg, file_schema, predicates) do |col_idx|
            Arrow::Parquet::Reader.read_bloom_filter(io, rg.columns[col_idx])
          end
          if is_pruned
            metrics.try do |m|
              m.add_row_groups_pruned(1)
              m.add_bloom_pruned(1) if via_bloom
            end
          else
            active << rg
          end
        end
        active
      end

      def decode_row_group(
        io : IO,
        rg : Arrow::Parquet::RowGroupMeta,
        file_schema : Arrow::Schema,
        batch_schema : Arrow::Schema,
        col_indices : Array(Int32),
        pool : Arrow::MemoryPool,
        reader_scratch : Arrow::Parquet::Reader::Scratch,
      ) : Arrow::RecordBatch
        row_count = rg.num_rows.to_i32
        cols = Array(Arrow::ColumnArray).new(col_indices.size)
        begin
          col_indices.each do |ci|
            cols << Arrow::Parquet::Reader.read_column_chunk(io, rg.columns[ci], file_schema[ci], pool, reader_scratch)
          end
          Arrow::RecordBatch.new(batch_schema, cols, row_count, nil)
        rescue ex
          cols.each(&.release)
          raise ex
        end
      end

      def batch_schema_for(
        file_schema : Arrow::Schema,
        col_indices : Array(Int32),
      ) : Arrow::Schema
        if col_indices.size == file_schema.size
          all_identity = true
          col_indices.each_with_index do |ci, idx|
            if ci != idx
              all_identity = false
              break
            end
          end
          return file_schema if all_identity
        end
        file_schema.project(col_indices)
      end
    end

    # Zero-fiber pull-based `Arrow::BatchStream` scanning a Delta snapshot's active
    # Parquet files with file stats pruning, Parquet row-group & Bloom filter pruning,
    # column projection pushdown, and row limit slicing.
    class DirectDeltaBatchStream
      include Arrow::BatchStream

      getter schema : Arrow::Schema

      @log : DeltaLog
      @full_schema : Arrow::Schema
      @active_files : Array(AddAction)
      @projection : Array(Int32)?
      @predicates : Array(FilePredicate)
      @limit : Int64?
      @pool : Arrow::MemoryPool
      @cache : DeltaTableCache?
      @metrics : ReadMetrics?
      @scratch : ScanScratch?

      @file_idx : Int32 = 0
      @emitted : Int64 = 0_i64
      @closed : Bool = false

      @cur_io : IO? = nil
      @cur_owned_io : Bool = false
      @cur_file_schema : Arrow::Schema? = nil
      @cur_batch_schema : Arrow::Schema? = nil
      @cur_col_indices : Array(Int32)? = nil
      @cur_rgs : Array(Arrow::Parquet::RowGroupMeta)? = nil
      @cur_rg_idx : Int32 = 0
      @narrow_projection : Bool

      def initialize(
        @log : DeltaLog,
        @full_schema : Arrow::Schema,
        @schema : Arrow::Schema,
        @active_files : Array(AddAction),
        @projection : Array(Int32)? = nil,
        @predicates : Array(FilePredicate) = [] of FilePredicate,
        @limit : Int64? = nil,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @cache : DeltaTableCache? = nil,
        @metrics : ReadMetrics? = nil,
      )
        @scratch = ParquetScratchPool.acquire
        @narrow_projection = if proj = @projection
                               proj.size * 2 < @full_schema.size
                             else
                               false
                             end
      end

      def next_batch : Arrow::RecordBatch?
        return nil if @closed

        limit = @limit

        loop do
          if limit && @emitted >= limit
            close
            return nil
          end

          if (rgs = @cur_rgs) && @cur_rg_idx < rgs.size
            rg = rgs[@cur_rg_idx]
            @cur_rg_idx += 1

            io = @cur_io.not_nil!
            file_schema = @cur_file_schema.not_nil!
            batch_schema = @cur_batch_schema.not_nil!
            col_indices = @cur_col_indices.not_nil!
            sc = @scratch.not_nil!

            batch = ScanHelpers.decode_row_group(io, rg, file_schema, batch_schema, col_indices, @pool, sc.reader)
            @metrics.try(&.add_row_groups_read(1))

            if limit
              rem = (limit - @emitted).to_i32
              if rem <= 0
                batch.release
                close
                return nil
              end
              if batch.row_count > rem
                sliced = batch.slice(0, rem)
                batch.release
                batch = sliced
              end
            end

            @emitted += batch.row_count.to_i64
            @metrics.try(&.add_rows_read(batch.row_count.to_i64))
            close_current_file if @cur_rg_idx >= rgs.size
            return batch
          end

          close_current_file
          if @file_idx >= @active_files.size
            close
            return nil
          end

          add = @active_files[@file_idx]
          @file_idx += 1
          open_next_file(add)
        end
      end

      def close : Nil
        return if @closed
        @closed = true
        close_current_file
        if sc = @scratch
          @scratch = nil
          ParquetScratchPool.release(sc)
        end
      end

      private def close_current_file : Nil
        if io = @cur_io
          io.close if @cur_owned_io
          @cur_io = nil
          @cur_owned_io = false
        end
        @cur_file_schema = nil
        @cur_batch_schema = nil
        @cur_col_indices = nil
        @cur_rgs = nil
        @cur_rg_idx = 0
      end

      private def open_next_file(add : AddAction) : Nil
        full_path = @log.data_file_path(add.path)
        sc = @scratch.not_nil!

        raw, loaded = FastParquetIO.try_read_whole_file(@log.store, full_path, add.size, sc, @narrow_projection)
        io : IO = if loaded
          IO::Memory.new(raw, writable: false)
        else
          @cur_owned_io = true
          @log.store.open_read_io(full_path)
        end
        @cur_io = io

        meta, file_schema = ScanHelpers.load_metadata_from_io(io, full_path, add.size, @cache)
        rgs = ScanHelpers.active_row_groups_for(io, meta, file_schema, @predicates, @metrics)
        if rgs.empty?
          close_current_file
          return
        end

        @metrics.try(&.add_files_read(1))
        col_indices = ScanHelpers.column_indices_for(@full_schema, file_schema, @projection)
        @cur_file_schema = file_schema
        @cur_batch_schema = ScanHelpers.batch_schema_for(file_schema, col_indices)
        @cur_col_indices = col_indices
        @cur_rgs = rgs
        @cur_rg_idx = 0
      rescue ex
        close_current_file
        raise ex
      end
    end

    {% if flag?(:execution_context) %}
      # Multi-worker parallel `Arrow::BatchStream` decoding multiple Delta Parquet
      # files concurrently across `Fiber::ExecutionContext::Parallel` into a
      # bounded channel with leak-free early close.
      class ParallelDeltaBatchStream
        include Arrow::BatchStream

        private alias Message = Arrow::RecordBatch | Exception

        getter schema : Arrow::Schema

        @channel : Channel(Message)
        @cancelled : Atomic(Bool)
        @done : WaitGroup
        @closed = Atomic(Bool).new(false)

        def self.spawn(
          log : DeltaLog,
          full_schema : Arrow::Schema,
          out_schema : Arrow::Schema,
          active_files : Array(AddAction),
          projection : Array(Int32)?,
          predicates : Array(FilePredicate),
          pool : Arrow::MemoryPool,
          cache : DeltaTableCache?,
          metrics : ReadMetrics?,
          pctx : Fiber::ExecutionContext::Parallel,
        ) : ParallelDeltaBatchStream
          worker_count = Math.min(active_files.size, Math.min(pctx.capacity, 16))
          ch = Channel(Message).new(Math.max(16, worker_count * 2))
          done = WaitGroup.new(worker_count)
          cancelled = Atomic(Bool).new(false)
          store = log.store
          narrow_projection = projection ? (projection.size * 2 < full_schema.size) : false

          next_idx = Atomic(Int32).new(0)
          remaining = Atomic(Int32).new(worker_count)
          has_error = Atomic(Int32).new(0)

          stream = new(out_schema, ch, cancelled, done)

          worker_count.times do
            pctx.spawn do
              sc = ParquetScratchPool.acquire
              begin
                loop do
                  break if cancelled.get
                  idx = next_idx.add(1)
                  break if idx >= active_files.size

                  add = active_files[idx]
                  full_path = log.data_file_path(add.path)

                  raw, loaded = FastParquetIO.try_read_whole_file(store, full_path, add.size, sc, narrow_projection)
                  io : IO = loaded ? IO::Memory.new(raw, writable: false) : store.open_read_io(full_path)
                  begin
                    meta, file_schema = ScanHelpers.load_metadata_from_io(io, full_path, add.size, cache)
                    rgs = ScanHelpers.active_row_groups_for(io, meta, file_schema, predicates, metrics)
                    next if rgs.empty?

                    metrics.try(&.add_files_read(1))
                    col_indices = ScanHelpers.column_indices_for(full_schema, file_schema, projection)
                    batch_schema = ScanHelpers.batch_schema_for(file_schema, col_indices)
                    rgs.each do |rg|
                      break if cancelled.get
                      batch = ScanHelpers.decode_row_group(io, rg, file_schema, batch_schema, col_indices, pool, sc.reader)
                      metrics.try do |m|
                        m.add_row_groups_read(1)
                        m.add_rows_read(batch.row_count.to_i64)
                      end
                      break unless send_batch(ch, cancelled, batch)
                    end
                  ensure
                    io.close unless loaded
                  end
                end
              rescue ex
                if has_error.swap(1) == 0
                  begin
                    ch.send(ex)
                  rescue Channel::ClosedError
                  end
                  cancelled.set(true)
                end
              ensure
                ParquetScratchPool.release(sc)
                if remaining.sub(1) == 1
                  ch.close
                end
                done.done
              end
            end
          end

          pctx.scale_up(to: Math.min(pctx.capacity, worker_count))

          stream
        end

        private def self.send_batch(
          ch : Channel(Message),
          cancelled : Atomic(Bool),
          batch : Arrow::RecordBatch,
        ) : Bool
          if cancelled.get
            batch.release
            return false
          end
          begin
            ch.send(batch)
            true
          rescue Channel::ClosedError
            batch.release
            false
          end
        end

        def initialize(
          @schema : Arrow::Schema,
          @channel : Channel(Message),
          @cancelled : Atomic(Bool),
          @done : WaitGroup,
        )
        end

        def next_batch : Arrow::RecordBatch?
          return nil if @closed.get

          msg = @channel.receive?
          if msg.nil?
            close
            return nil
          end

          case msg
          when Exception
            close
            raise msg
          when Arrow::RecordBatch
            msg
          end
        end

        def close : Nil
          prev = @closed.swap(true)
          return if prev

          @cancelled.set(true)
          @channel.close
          while (queued = @channel.receive?)
            queued.release if queued.is_a?(Arrow::RecordBatch)
          end
          @done.wait
        end
      end
    {% end %}

    # Incremental pull-based `Arrow::BatchStream` polling a `DeltaLog` for newly
    # committed `AddAction` Parquet files starting at `starting_version`.
    # Supports both bounded catch-up mode (`bounded: true`) and continuous tailing
    # mode (`bounded: false`, optionally capped by `max_polls` or `limit`).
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
      @metrics : ReadMetrics?

      @last_version : Int64
      @emitted : Int64 = 0_i64
      @polls : Int32 = 0
      @closed : Bool = false
      @pending_files : Deque(AddAction) = Deque(AddAction).new
      @cur_stream : DirectDeltaBatchStream? = nil

      def initialize(
        @log : DeltaLog,
        @full_schema : Arrow::Schema,
        @starting_version : Int64 = 0_i64,
        @poll_interval : Time::Span = 25.milliseconds,
        @bounded : Bool = false,
        @max_polls : Int32? = nil,
        @projection : Array(Int32)? = nil,
        @predicates : Array(FilePredicate) = [] of FilePredicate,
        @limit : Int64? = nil,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @cache : DeltaTableCache? = nil,
        @metrics : ReadMetrics? = nil,
      )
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

        loop do
          if limit && @emitted >= limit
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
            stats = if c = @cache
                      c.fetch_stats(next_file)
                    elsif raw = next_file.stats
                      DeltaFileStats.parse(raw)
                    else
                      nil
                    end
            if !@predicates.empty? && DeltaFilePruner.can_prune?(next_file, @full_schema, @predicates, stats)
              @metrics.try(&.add_files_pruned(1))
              next
            end

            rem_limit = limit ? (limit - @emitted) : nil
            @cur_stream = DirectDeltaBatchStream.new(
              @log,
              @full_schema,
              @schema,
              [next_file],
              @projection,
              @predicates,
              rem_limit,
              @pool,
              @cache,
              @metrics,
            )
            next
          end

          # Poll DeltaLog for newly committed versions
          new_ver, added = @log.changes_since(@last_version)
          @polls += 1
          @last_version = new_ver if new_ver > @last_version

          unless added.empty?
            @metrics.try(&.add_files_total(added.size))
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
      ) : Arrow::BatchStream
        snap = snapshot || log.snapshot(version, pool: pool)
        full_schema = snap.schema
        out_schema = projection ? full_schema.project(projection) : full_schema
        active_files, _ = ScanHelpers.prune_files(snap, predicates, cache, metrics)

        if active_files.empty?
          return Arrow::ArrayBatchStream.new(out_schema)
        end

        {% if flag?(:execution_context) %}
          if parallel && active_files.size >= 2 && limit.nil?
            if pctx = ParallelScanContext.resolve
              return ParallelDeltaBatchStream.spawn(
                log,
                full_schema,
                out_schema,
                active_files,
                projection,
                predicates,
                pool,
                cache,
                metrics,
                pctx,
              )
            end
          end
        {% end %}

        DirectDeltaBatchStream.new(
          log,
          full_schema,
          out_schema,
          active_files,
          projection,
          predicates,
          limit,
          pool,
          cache,
          metrics,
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
      ) : Array(Arrow::RecordBatch)
        stream = scan(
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
        )
        stream.collect_batches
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
        partition_values : Hash(String, String) = {} of String => String,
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

      def append(
        log : DeltaLog,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        partition_values : Hash(String, String) = {} of String => String,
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
        partition_values : Hash(String, String) = {} of String => String,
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

      def overwrite(
        log : DeltaLog,
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        partition_values : Hash(String, String) = {} of String => String,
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
        partition_values : Hash(String, String) = {} of String => String,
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

    # High-level Arrow-native Delta Lake table handle supporting ACID reads/writes,
    # time-travel, projection & predicate pruning, checkpoints, vacuum, and
    # incremental `Arrow::BatchStream` scans.
    class DeltaTable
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
        partition_values : Hash(String, String) = {} of String => String,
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

      # Reloads the table snapshot. If this handle is pinned to a specific `version`,
      # it remains immutable at that historical version.
      def refresh(pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : DeltaSnapshot
        @snapshot = @log.snapshot(@version, pool: pool)
        @schema = @snapshot.schema
        @snapshot
      end

      # Returns a new time-travel `DeltaTable` pinned to `target_version`, sharing
      # this table's Parquet metadata and JSON stats cache.
      def at_version(
        target_version : Int64,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
      ) : DeltaTable
        DeltaTable.new(@log, version: target_version, cache: @cache, pool: pool)
      end

      def scan(
        projection : Array(Int32)? = nil,
        predicates : Array(FilePredicate) = [] of FilePredicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        metrics : ReadMetrics? = nil,
        parallel : Bool = true,
      ) : Arrow::BatchStream
        snap = if @version
                 @snapshot
               elsif !@log.has_newer_version?(@snapshot.version)
                 @snapshot
               else
                 @snapshot = @log.snapshot(nil, pool: pool)
                 @schema = @snapshot.schema
                 @snapshot
               end
        Reader.scan(
          @log,
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          cache: @cache,
          metrics: metrics,
          parallel: parallel,
          snapshot: snap,
        )
      end

      def read_all(
        projection : Array(Int32)? = nil,
        predicates : Array(FilePredicate) = [] of FilePredicate,
        limit : Int64? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        metrics : ReadMetrics? = nil,
        parallel : Bool = true,
      ) : Array(Arrow::RecordBatch)
        scan(
          projection: projection,
          predicates: predicates,
          limit: limit,
          pool: pool,
          metrics: metrics,
          parallel: parallel,
        ).collect_batches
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
        )
      end

      def append(
        batches : Array(Arrow::RecordBatch),
        schema : Arrow::Schema? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        partition_values : Hash(String, String) = {} of String => String,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        ver = @log.append(
          schema || @schema,
          batches,
          pool: pool,
          options: options,
          partition_values: partition_values,
          write_stats: write_stats,
          max_retries: max_retries,
        )
        refresh(pool: pool) if @version.nil?
        ver
      end

      def append_stream(
        stream : Arrow::BatchStream,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        partition_values : Hash(String, String) = {} of String => String,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        ver = Writer.append_stream(
          @log,
          stream,
          pool: pool,
          options: options,
          partition_values: partition_values,
          write_stats: write_stats,
          max_retries: max_retries,
        )
        refresh(pool: pool) if @version.nil?
        ver
      end

      def overwrite(
        batches : Array(Arrow::RecordBatch),
        schema : Arrow::Schema? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions = Arrow::Parquet::WriterOptions.new,
        partition_values : Hash(String, String) = {} of String => String,
        write_stats : Bool = true,
        max_retries : Int32 = 0,
      ) : Int64
        ver = @log.overwrite(
          schema || @schema,
          batches,
          pool: pool,
          options: options,
          partition_values: partition_values,
          write_stats: write_stats,
          max_retries: max_retries,
        )
        refresh(pool: pool) if @version.nil?
        ver
      end

      def delete(
        relative_paths : Array(String),
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        max_retries : Int32 = 0,
      ) : Int64
        ver = @log.remove_files(relative_paths, max_retries: max_retries)
        refresh(pool: pool) if @version.nil?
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
        @log.vacuum(retention: retention, dry_run: dry_run, now: now, pool: pool)
      end
    end
  end
end
