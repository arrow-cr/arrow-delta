require "./transaction"
require "./reader"

module Arrow
  module Delta
    # Rows to act on: a SQL condition such as `"amount > 10 AND region = 'eu'"`, or a predicate.
    alias Condition = String | Arrow::Predicate

    # Outcome of a row-level change.
    #
    # ```
    # result = table.delete_where("id < 10")
    # result.deleted # => 10
    # ```
    #
    # `version` is `nil` if no row was affected, in which case nothing is committed.
    record RowChanges,
      version : Int64?,
      deleted : Int64 = 0_i64,
      updated : Int64 = 0_i64,
      inserted : Int64 = 0_i64,
      copied : Int64 = 0_i64,
      files_added : Int32 = 0,
      files_removed : Int32 = 0,
      deletion_vectors : Int32 = 0

    # :nodoc:
    # Condition on the rows of a table together with what it implies for file pruning.
    class RowFilter
      getter source : String
      # Predicate implied by the condition, or `nil` when every file has to be read.
      getter predicate : Arrow::Predicate?
      # Indexes of the columns read.
      getter columns : Set(Int32)
      @test : Proc(Sql::Row, Bool)

      # `filters` has the columns and fields that a predicate may name, as `ColumnLayout#filters`.
      def initialize(condition : Condition?, schema : Arrow::Schema, filters : Arrow::Schema = schema)
        case condition
        in Nil
          @source = "true"
          @columns = Set(Int32).new
          @test = ->(_row : Sql::Row) { true }
        in String
          expression = Sql::Expression.condition(condition, [Sql::Input.new(schema, ["target"])])
          @source = condition
          @columns = expression.columns
          @predicate = expression.to_predicate
          @test = ->(row : Sql::Row) { expression.true?(row) }
        in Arrow::Predicate
          normalized = condition.normalize_for_schema(filters)
          @source = condition.to_s
          paths = condition.referenced_columns.to_h { |name| {name, RowFilter.path(schema, name)} }
          @columns = paths.values.map(&.[0]).to_set
          @predicate = normalized
          @test = ->(row : Sql::Row) { RowFilter.evaluate(normalized, filters, paths, row) == true }
        end
      end

      def true?(row : Sql::Row) : Bool
        @test.call(row)
      end

      # Column that a predicate names, and the steps from there to the field of a struct.
      private alias Paths = Hash(String, {Int32, Array(Int32)})

      protected def self.path(schema : Arrow::Schema, name : String) : {Int32, Array(Int32)}
        schema.index_of?(name).try { |i| return {i, [] of Int32} }
        schema.fields.each_with_index { |field, i| steps(field, name).try { |found| return {i, found} } }
        raise Arrow::SchemaError.new("Column #{name.inspect} is not in the Delta table schema")
      end

      private def self.steps(field : Arrow::Field, name : String) : Array(Int32)?
        return if !field.data_type.struct? || DeltaSchemaCodec.variant?(field)
        rest = name.lchop?("#{field.name}.") || return
        fields = NestedColumns.children(field.data_type)
        fields.index { |child| child.name == rest }.try { |i| return [i] }
        fields.each_with_index { |child, i| steps(child, rest).try { |found| return [i] + found } }
      end

      # Three-valued result of `pred`. As in scans, NaN only satisfies `!=` and `NOT IN`.
      def self.evaluate(pred : Arrow::Predicate, schema : Arrow::Schema, paths : Paths, row : Sql::Row) : Bool?
        case pred.kind
        in .always_false? then false
        in .is_null?      then cell(pred, schema, paths, row).nil?
        in .is_not_null?  then !cell(pred, schema, paths, row).nil?
        in .not?
          inner = evaluate(operand(pred.left), schema, paths, row)
          inner.nil? ? nil : !inner
        in .and?
          left = evaluate(operand(pred.left), schema, paths, row)
          return false if left == false
          right = evaluate(operand(pred.right), schema, paths, row)
          right == false ? false : (left.nil? || right.nil? ? nil : true)
        in .or?
          left = evaluate(operand(pred.left), schema, paths, row)
          return true if left == true
          right = evaluate(operand(pred.right), schema, paths, row)
          right == true ? true : (left.nil? || right.nil? ? nil : false)
        in .compare?
          actual = value(pred, schema, paths, row)
          actual.nil? || pred.value.nil? ? nil : compare(pred.op, compare_values(pred, schema, actual, pred.value))
        in .in_list?
          actual = value(pred, schema, paths, row)
          return if actual.nil?
          values = pred.values || [] of Arrow::PredicateValue
          return !pred.negated? if values.any? { |v| !v.nil? && compare_values(pred, schema, actual, v) == 0 }
          values.any?(Nil) ? nil : pred.negated?
        end
      end

      private def self.operand(pred : Arrow::Predicate?) : Arrow::Predicate
        pred || raise ArgumentError.new("Predicate lacks an operand")
      end

      private def self.compare_values(pred : Arrow::Predicate, schema : Arrow::Schema, actual : Arrow::PredicateValue, wanted : Arrow::PredicateValue) : Int32?
        if actual.is_a?(Int128) && !wanted.is_a?(Int128)
          # `Int128` literals are unscaled like the column; all others are plain numbers.
          actual = Sql::Decimals.to_f64(actual, schema[schema.index_of(pred.column)].data_type.decimal_scale.to_i32)
        end
        Arrow::Predicate.compare_values(actual, wanted)
      end

      private def self.compare(op : Arrow::PredicateOp, order : Int32?) : Bool
        return op.neq? if order.nil?
        case op
        in .eq?  then order == 0
        in .neq? then order != 0
        in .lt?  then order < 0
        in .lte? then order <= 0
        in .gt?  then order > 0
        in .gte? then order >= 0
        end
      end

      # Column and row of the value that `pred` is about, or `nil` if it is null.
      private def self.cell(pred : Arrow::Predicate, schema : Arrow::Schema, paths : Paths, row : Sql::Row) : {Arrow::ColumnArray, Int32}?
        column, steps = paths[pred.column]? || path(schema, pred.column)
        col = row.inputs[0][column]
        i = row.index[0]
        steps.each do |step|
          return if col.null?(i)
          col = col.as(Arrow::StructArray).children[step]
        end
        {col, i} unless col.null?(i)
      end

      # Column value in the representation of normalized predicates.
      private def self.value(pred : Arrow::Predicate, schema : Arrow::Schema, paths : Paths, row : Sql::Row) : Arrow::PredicateValue
        col, i = cell(pred, schema, paths, row) || return
        return col.values_ptr[i] if col.is_a?(Arrow::Int64Array)
        case value = Sql::Columns.get(col, i)
        in Sql::Composite                                   then raise Arrow::UnsupportedError.new("Predicates cannot compare column #{pred.column.inspect} of type #{col.data_type}")
        in Nil, Bool, Int64, Int128, Float64, String, Bytes then value
        end
      end
    end

    # :nodoc:
    # Collects the effects of one row-level operation on a table version and turns them into
    # log actions: rewritten files or deletion vectors, new rows, and change data files.
    class RowChange
      # What happens to a row; updates are numbered from `UPDATE` on.
      KEEP   =   0_u8
      DELETE =   1_u8
      UPDATE =   2_u8
      DEAD   = 255_u8

      # Rows held in memory before they are written to a file.
      private FLUSH_ROWS = 1_000_000

      # New values by column index; `nil` leaves a column alone.
      alias Assignments = Array(Sql::Expression?)

      # Decoded data file with one action per physical row.
      class TargetFile
        getter add : AddAction
        getter batches = [] of Arrow::RecordBatch
        getter starts = [] of Int64
        getter actions = [] of Bytes
        getter dead : Array(Int64)
        getter rows = 0_i64

        def initialize(@add, @dead)
        end

        protected def push(batch : Arrow::RecordBatch) : Nil
          @batches << batch
          @starts << @rows
          actions = Bytes.new(batch.row_count, KEEP)
          first = @dead.bsearch_index { |p| p >= @rows } || @dead.size
          @rows += batch.row_count
          while first < @dead.size && @dead[first] < @rows
            actions[@dead[first] - @starts.last] = DEAD
            first += 1
          end
          @actions << actions
        end
      end

      getter schema : Arrow::Schema

      # Columns and fields that predicates may name.
      def filters : Arrow::Schema
        @layout.filters
      end

      getter writer : TableWriter
      getter log : DeltaLog
      getter deleted = 0_i64
      getter updated = 0_i64
      getter inserted = 0_i64
      getter copied = 0_i64
      @whole = [] of AddAction
      @rewritten = [] of AddAction
      @marked = [] of {AddAction, Array(Int64), Int64}
      @adds = [] of AddAction
      @pending = [] of Arrow::RecordBatch
      @changes = [] of Arrow::RecordBatch
      @change_actions = [] of CdcAction
      @captured = false
      @tracked : Array(Arrow::Field)
      @output_schema : Arrow::Schema

      def initialize(@log, @txn : Transaction, @pool : Arrow::MemoryPool, options : Arrow::Parquet::WriterOptions?, write_stats : Bool, deletion_vectors : Bool?, @inline_vectors : Bool = false)
        @metadata = @txn.metadata
        @schema = @metadata.schema
        @layout = ColumnLayout.new(@schema, @metadata)
        ProtocolSupport.ensure_writable!(@txn.protocol, @metadata)
        supported = ProtocolSupport.feature?(@txn.protocol, ProtocolSupport::DELETION_VECTORS)
        enabled = supported && @metadata.enabled?("delta.enableDeletionVectors")
        if deletion_vectors && !enabled
          raise Error.new("Delta table does not have deletion vectors enabled; set delta.enableDeletionVectors to \"true\" first")
        end
        @vectors = (deletion_vectors.nil? ? enabled : deletion_vectors).as(Bool)
        @capture = @metadata.enabled?("delta.enableChangeDataFeed").as(Bool)
        # Rows that move between files take their ids along in hidden columns.
        @tracked = [Alteration::ROW_ID_COLUMN, Alteration::ROW_VERSION_COLUMN].compact_map do |key|
          name = @metadata.enabled?("delta.enableRowTracking") ? @metadata.configuration[key]? : nil
          Arrow::Field.new(name, Arrow::DataType.int64, nullable: true) if name
        end
        @output_schema = @tracked.empty? ? @schema : Arrow::Schema.new(@schema.fields + @tracked)
        @hidden = @tracked.map(&.name).to_set.as(Set(String))
        @change_schema = Arrow::Schema.new(@schema.fields + [Arrow::Field.new("_change_type", Arrow::DataType.utf8_view, nullable: false)])
        @writer = TableWriter.new(@log, @metadata, @txn.version + 1, @pool, options, write_stats, protocol: @txn.protocol, clustering: @txn.snapshot)
      end

      # Files that may hold rows satisfying all `predicates`; remembers them as read.
      def candidates(predicates : Array(Arrow::Predicate)) : Array(AddAction)
        schema = @layout.stats
        normalized = @layout.for_stats(Arrow::Predicate.normalize_for_schema(predicates, @layout.filters))
        @txn.read_predicates << normalized
        files = @txn.snapshot.try(&.active_files) || [] of AddAction
        files = files.reject { |add| Reader.prune_action?(add, schema, normalized, nil, normalized: true) } unless normalized.empty?
        files.each { |add| @txn.read_files << add.path }
        files
      end

      # Decodes `add` for the duration of the block.
      def open(add : AddAction, & : TargetFile ->) : Nil
        task = Reader.build_file_task(@log, add, @layout)
        file = TargetFile.new(add, task.deleted_positions || [] of Int64)
        bare = Arrow::Dataset::ParquetFileTask.new(path: task.path, size: task.size, partition_values: task.partition_values)
        stream = Reader.open_file(@log, @layout, bare, @pool, extra: @tracked)
        begin
          while batch = stream.next_batch
            if batch.selection
              batch.release
              raise Error.new("Delta file #{add.path.inspect} was not read completely")
            end
            file.push(batch)
          end
          yield file
        ensure
          stream.close
          file.batches.each(&.release)
        end
      end

      # Whether `filter` holds for the rows of `add` going by its partition values, or `nil`
      # when it reads other columns as well.
      def partition_matches?(add : AddAction, filter : RowFilter) : Bool?
        return unless filter.columns.all? { |i| @metadata.partition_columns.includes?(@schema[i].name) }
        row = [] of Arrow::ColumnArray
        begin
          @schema.fields.each_with_index do |field, i|
            if filter.columns.includes?(i)
              row << @writer.partition_constant(field, add.partition_values[@writer.physical_name(field.name)]?, 1)
            else
              row << Arrow::NullColumnArray.new(1)
            end
          end
          filter.true?(Sql::Row.new([row]))
        ensure
          row.each(&.release)
        end
      end

      # Deletes all rows of `add` without looking at them.
      def remove(add : AddAction) : Nil
        @whole << add
        @deleted += @log.live_rows(add)
      end

      # Applies the actions recorded in `file`. `sources` gives the source row of each row for
      # updates that refer to `source`.
      def apply(file : TargetFile, updates : Array(Assignments) = [] of Assignments, source : Array(Arrow::ColumnArray)? = nil, sources : Array(Array(Int32))? = nil) : Nil
        kept = deleted = updated = 0_i64
        file.actions.each(&.each do |action|
          case action
          when DEAD   then next
          when KEEP   then kept += 1
          when DELETE then deleted += 1
          else             updated += 1
          end
        end)
        return if deleted + updated == 0
        @deleted += deleted
        @updated += updated
        if kept + updated == 0
          @whole << file.add
          return
        end
        rows = Rows.new(source, sources, updates)
        capture(file, rows) if @capture
        if kept == 0
          @rewritten << file.add
          updated_rows(file, rows) { |batch| pend(batch) }
        elsif @vectors
          @marked << {file.add, changed_positions(file), file.rows}
          updated_rows(file, rows) { |batch| pend(batch) } if updated > 0
        else
          @copied += kept
          @rewritten << file.add
          output = [] of Arrow::RecordBatch
          begin
            file.batches.each_index do |b|
              result = build(file, b, rows) { |action| action != DEAD && action != DELETE }
              output << result if result
            end
            @adds.concat(@writer.write_files(@output_schema, output, PartitionValues.new, hidden: @hidden))
          ensure
            output.each(&.release)
          end
        end
      end

      private record Rows, source : Array(Arrow::ColumnArray)?, sources : Array(Array(Int32))?, updates : Array(Assignments)

      private def changed_positions(file : TargetFile) : Array(Int64)
        result = [] of Int64
        file.actions.each_with_index do |actions, b|
          actions.each_with_index { |action, r| result << file.starts[b] + r unless action == KEEP }
        end
        result
      end

      private def updated_rows(file : TargetFile, rows : Rows, & : Arrow::RecordBatch ->) : Nil
        file.batches.each_index do |b|
          build(file, b, rows) { |action| action != DEAD && action >= UPDATE }.try { |batch| yield batch }
        end
      end

      # New version of the rows of batch `b` whose action the block accepts, in `@output_schema`.
      private def build(file : TargetFile, b : Int32, rows : Rows, & : UInt8 -> Bool) : Arrow::RecordBatch?
        actions = file.actions[b]
        picked = [] of UInt32
        assigned = Set(Int32).new
        used = 0_u8
        actions.each_with_index do |action, r|
          next unless yield action
          picked << r.to_u32
          used = Math.max(used, action)
        end
        return if picked.empty?
        if used >= UPDATE
          rows.updates.each(&.each_with_index { |expr, i| assigned << i if expr })
        end
        taken = Partitioning.take(file.batches[b], picked, @pool)
        begin
          columns = taken.columns.first(@schema.size).map(&.retain.as(Arrow::ColumnArray?))
          unless assigned.empty?
            assign(columns, taken, picked, actions, rows, b, assigned)
            changed = @writer.rebuild(columns, picked.size, assigned)
            columns = changed.columns.map(&.retain.as(Arrow::ColumnArray?))
            changed.release
          end
          begin
            track(columns, taken, picked, actions, file, b) unless @tracked.empty?
            Arrow::RecordBatch.new(@output_schema, columns.compact, picked.size)
          rescue ex
            columns.each(&.try(&.release))
            raise ex
          end
        ensure
          taken.release
        end
      end

      # Replaces the `assigned` columns of the `picked` rows, consuming `columns` on failure.
      private def assign(columns : Array(Arrow::ColumnArray?), taken : Arrow::RecordBatch, picked : Array(UInt32), actions : Bytes, rows : Rows, b : Int32, assigned : Set(Int32)) : Nil
        inputs = [taken.columns]
        rows.source.try { |cols| inputs << cols }
        row = Sql::Row.new(inputs)
        sources = rows.sources.try(&.[b])
        fresh = [] of {Int32, Arrow::ColumnArray}
        begin
          assigned.each do |i|
            col = taken.columns[i]
            values = Array(Sql::Value).new(picked.size) do |r|
              action = actions[picked[r]]
              expr = action >= UPDATE ? rows.updates[action - UPDATE][i] : nil
              next Sql::Columns.get(col, r) unless expr
              row.index[0] = r
              row.index[1] = sources[picked[r]] if sources
              expr.eval(row)
            end
            fresh << {i, Sql::Columns.build(@schema[i].data_type, values, @pool)}
          end
        rescue ex
          fresh.each(&.[1].release)
          columns.each(&.try(&.release))
          raise ex.is_a?(OverflowError) ? Error.new("Assigned value is out of range") : ex
        end
        fresh.each do |i, col|
          columns[i].try(&.release)
          columns[i] = col
        end
      end

      # Appends the row ids and the versions in which the rows last changed.
      private def track(columns : Array(Arrow::ColumnArray?), taken : Arrow::RecordBatch, picked : Array(UInt32), actions : Bytes, file : TargetFile, b : Int32) : Nil
        first = file.add.base_row_id
        version = file.add.default_row_commit_version
        @tracked.each_with_index do |field, t|
          col = taken.columns[@schema.size + t]
          ids = field.name == @metadata.configuration[Alteration::ROW_ID_COLUMN]?
          values = Array(Sql::Value).new(picked.size) do |r|
            known = Sql::Columns.get(col, r)
            if ids
              known || first.try(&.+(file.starts[b] + picked[r]))
            else
              # Updated rows take the version of the commit that writes them.
              actions[picked[r]] >= UPDATE ? nil : known || version
            end
          end
          columns << Sql::Columns.build(Arrow::DataType.int64, values, @pool)
        end
      end

      # Adds new rows, after all changes to existing ones. The batch may lack columns that the table fills in.
      def insert(batch : Arrow::RecordBatch) : Nil
        @writer.insertable(batch).each do |full|
          begin
            rows = full.row_count
            @inserted += rows
            record_change(full, "insert") if @capture && @captured
            if @tracked.empty?
              pend(full.retain)
            else
              columns = full.columns.map(&.retain.as(Arrow::ColumnArray))
              @tracked.size.times { columns << Sql::Columns.constant(Arrow::DataType.int64, nil, rows, @pool) }
              pend(Arrow::RecordBatch.new(@output_schema, columns, rows))
            end
          ensure
            full.release
          end
        end
      end

      private def pend(batch : Arrow::RecordBatch) : Nil
        @pending << batch
        flush_rows if @pending.sum(0_i64, &.row_count.to_i64) >= FLUSH_ROWS
      end

      private def flush_rows : Nil
        return if @pending.empty?
        @adds.concat(@writer.write_files(@output_schema, @pending, PartitionValues.new, hidden: @hidden))
      ensure
        @pending.each(&.release)
        @pending.clear
      end

      private def capture(file : TargetFile, rows : Rows) : Nil
        file.batches.each_with_index do |batch, b|
          {DELETE => "delete", UPDATE => "update_preimage"}.each do |wanted, type|
            picked = [] of UInt32
            file.actions[b].each_with_index { |action, r| picked << r.to_u32 if wanted == DELETE ? action == DELETE : action != DEAD && action >= UPDATE }
            next if picked.empty?
            old = Partitioning.take(batch, picked, @pool)
            begin
              record_change(old, type)
            ensure
              old.release
            end
          end
        end
        updated_rows(file, rows) do |batch|
          record_change(batch, "update_postimage")
        ensure
          batch.release
        end
      end

      # Remembers the table columns of `batch` as change rows of `type`.
      private def record_change(batch : Arrow::RecordBatch, type : String) : Nil
        @captured = true
        columns = batch.columns.first(@schema.size).map(&.retain.as(Arrow::ColumnArray))
        columns << Sql::Columns.constant(Arrow::DataType.utf8_view, type, batch.row_count, @pool)
        @changes << Arrow::RecordBatch.new(@change_schema, columns, batch.row_count)
        flush_changes if @changes.sum(0_i64, &.row_count.to_i64) >= FLUSH_ROWS
      end

      private def flush_changes : Nil
        return if @changes.empty?
        @change_actions.concat(@writer.write_changes(@change_schema, @changes))
      ensure
        @changes.each(&.release)
        @changes.clear
      end

      # Writes all rows of `files` to as few new files as possible, in the same order.
      def combine(files : Array(AddAction)) : Nil
        gather(files) do |output|
          @adds.concat(@writer.write_files(@output_schema, output, PartitionValues.new, hidden: @hidden)) unless output.empty?
        end
      end

      # Writes a file whose rows another implementation has clustered again, in the same order.
      def compact(add : AddAction) : Nil
        gather([add]) do |output|
          next if output.empty?
          @writer.write_files(@output_schema, output, PartitionValues.new, hidden: @hidden).each do |fresh|
            @adds << fresh.copy_with(clustering_provider: add.clustering_provider, tags: add.tags)
          end
        end
      end

      # Writes all rows of `files` to files of about `target` bytes, ordered by `columns`.
      def cluster(files : Array(AddAction), columns : Array(String), target : Int64) : Nil
        bytes = files.sum(0_i64, &.size)
        gather(files) do |output|
          next if output.empty?
          whole = Arrow::Kernels.concat_batches(output, @output_schema, @pool)
          begin
            order = Clustering.order(columns.map { |path| Clustering.column(whole, @layout, path) }, whole.row_count, @pool)
            begin
              adds = [] of AddAction
              count = Math.max(1_i64, (bytes - 1) // target + 1).clamp(1, whole.row_count).to_i32
              count.times do |i|
                first, last = {i, i + 1}.map { |n| (whole.row_count.to_i64 * n // count).to_i32 }
                part = Partitioning.take(whole, Array.new(last - first) { |k| order[first + k].to_u32 }, @pool)
                begin
                  adds.concat(@writer.write_files(@output_schema, [part], PartitionValues.new, hidden: @hidden))
                ensure
                  part.release
                end
              end
              @adds.concat(Clustering.label(adds))
            ensure
              order.release
            end
          ensure
            whole.release
          end
        end
      end

      # Reads the rows of `files`, which are to be replaced, for the duration of the block.
      private def gather(files : Array(AddAction), & : Array(Arrow::RecordBatch) ->) : Nil
        output = [] of Arrow::RecordBatch
        rows = Rows.new(nil, nil, [] of Assignments)
        files.each do |add|
          @txn.read_files << add.path
          @rewritten << add
          open(add) do |file|
            file.batches.each_index { |b| build(file, b, rows) { |action| action != DEAD }.try { |batch| output << batch } }
          end
        end
        yield output
      ensure
        output.try(&.each(&.release))
      end

      # Actions of the transaction, or `nil` when nothing changed. Has to follow all changes.
      def finish(data_change : Bool = true) : Array(DeltaAction)?
        if @captured
          # With change files present, readers ignore everything else in the commit.
          @whole.each do |add|
            open(add) do |file|
              file.actions.each(&.map! { |action| action == DEAD ? DEAD : DELETE })
              capture(file, Rows.new(nil, nil, [] of Assignments))
            end
          end
        end
        flush_rows
        flush_changes
        now = Time.utc.to_unix_ms
        result = [] of DeltaAction
        @writer.updated_metadata.try { |metadata| result << metadata }
        @whole.each { |add| result << add.to_remove(now, data_change) }
        @rewritten.each { |add| result << add.to_remove(now, data_change) }
        unless @marked.empty?
          if @inline_vectors
            vectors = @marked.map { |mark| DeletionVector.inline(mark[1]) }
          else
            vectors = DeletionVector.write_file(@log.store, @log.table_path, @marked.map(&.[1]))
            vectors.first.file_path.try { |path| @writer.written << @log.data_file_path(path) }
          end
          @marked.each_with_index do |(add, _, rows), i|
            # Bounds still enclose the remaining values, but may no longer be reached.
            stats = DeltaFileStats.set_fields(add.stats, {"numRecords" => JSON::Any.new(rows), "tightBounds" => JSON::Any.new(false)})
            result << add.to_remove(now)
            result << add.copy_with(deletion_vector: vectors[i], stats: stats, data_change: true)
          end
        end
        @adds.each { |add| result << (data_change ? add : add.copy_with(data_change: false)) }
        result.concat(@change_actions)
        @txn.operation_metrics = metrics
        @txn.row_ids_preserved = @tracked.size == 2 || (@updated == 0 && @rewritten.empty?)
        result unless result.empty?
      end

      private def metrics : Hash(String, String)
        {
          "numDeletedRows"          => @deleted.to_s,
          "numUpdatedRows"          => @updated.to_s,
          "numInsertedRows"         => @inserted.to_s,
          "numCopiedRows"           => @copied.to_s,
          "numAddedFiles"           => @adds.size.to_s,
          "numRemovedFiles"         => (@whole.size + @rewritten.size).to_s,
          "numDeletionVectorsAdded" => @marked.size.to_s,
          "numAddedChangeFiles"     => @change_actions.size.to_s,
        }
      end

      # Releases buffered rows and hands the written files to the transaction for cleanup.
      def close : Nil
        @pending.each(&.release)
        @pending.clear
        @changes.each(&.release)
        @changes.clear
        @txn.written.concat(@writer.written)
        @writer.written.clear
      end

      def summary(version : Int64?) : RowChanges
        RowChanges.new(version, @deleted, @updated, @inserted, @copied, @adds.size, @whole.size + @rewritten.size, @marked.size)
      end
    end

    class DeltaLog
      # Deletes the rows for which `condition` holds, or all rows without one.
      #
      # Files are rewritten without these rows, unless the table property
      # `delta.enableDeletionVectors` is set. `deletion_vectors: false` rewrites them even then.
      # `inline_vectors: true` stores these in the log itself instead of a separate file.
      #
      # ```
      # log.delete_where("status = 'cancelled' AND amount > 100")
      # ```
      def delete_where(
        condition : Condition? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions? = nil,
        write_stats : Bool = true,
        deletion_vectors : Bool? = nil,
        max_retries : Int32 = 10,
        inline_vectors : Bool = false,
      ) : RowChanges
        parameters = {"predicate" => (condition ? [condition.to_s] : [] of String).to_json}
        change_rows("DELETE", parameters, pool, options, write_stats, deletion_vectors, max_retries, inline_vectors) do |change|
          filter = RowFilter.new(condition, change.schema, change.filters)
          each_candidate(change, filter) do |file, row|
            file.actions.each_with_index do |actions, b|
              row.inputs[0] = file.batches[b].columns
              actions.each_with_index do |action, r|
                next unless action == RowChange::KEEP
                row.index[0] = r
                actions[r] = RowChange::DELETE if filter.true?(row)
              end
            end
            change.apply(file)
          end
        end
      end

      # Assigns SQL expressions over the old row to columns of the rows for which `where`
      # holds, or of all rows. Generated columns follow.
      #
      # ```
      # log.update({"amount" => "amount * 1.1", "note" => "'raised'"}, where: "region = 'eu'")
      # ```
      def update(
        assignments : Hash(String, String),
        where : Condition? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions? = nil,
        write_stats : Bool = true,
        deletion_vectors : Bool? = nil,
        max_retries : Int32 = 10,
        inline_vectors : Bool = false,
      ) : RowChanges
        raise ArgumentError.new("No columns to update") if assignments.empty?
        parameters = {"predicate" => (where ? [where.to_s] : [] of String).to_json}
        change_rows("UPDATE", parameters, pool, options, write_stats, deletion_vectors, max_retries, inline_vectors) do |change|
          filter = RowFilter.new(where, change.schema, change.filters)
          updates = [Merge.assignments(change, assignments, [Sql::Input.new(change.schema, ["target"])])]
          each_candidate(change, filter, whole: false) do |file, row|
            file.actions.each_with_index do |actions, b|
              row.inputs[0] = file.batches[b].columns
              actions.each_with_index do |action, r|
                next unless action == RowChange::KEEP
                row.index[0] = r
                actions[r] = RowChange::UPDATE if filter.true?(row)
              end
            end
            change.apply(file, updates)
          end
        end
      end

      # Yields the files that `filter` may apply to, except those which partition values
      # decide alone: they are skipped, or with `whole` removed completely.
      private def each_candidate(change : RowChange, filter : RowFilter, whole : Bool = true, & : RowChange::TargetFile, Sql::Row ->) : Nil
        predicates = filter.predicate.try { |pred| [pred] } || [] of Arrow::Predicate
        change.candidates(predicates).each do |add|
          matches = change.partition_matches?(add, filter)
          next if matches == false
          if matches && whole
            change.remove(add)
            next
          end
          change.open(add) { |file| yield file, Sql::Row.new([[] of Arrow::ColumnArray]) }
        end
      end

      # :nodoc:
      protected def change_rows(operation : String, parameters : Hash(String, String), pool : Arrow::MemoryPool, options : Arrow::Parquet::WriterOptions?, write_stats : Bool, deletion_vectors : Bool?, max_retries : Int32, inline_vectors : Bool, & : RowChange ->) : RowChanges
        info = CommitInfo.new(operation: operation, operation_parameters: parameters, is_blind_append: false)
        last : RowChange? = nil
        version = transact(info, max_retries, pool) do |txn|
          raise Error.new("Delta table at #{@table_path.inspect} has no commits") unless txn.snapshot
          ProtocolSupport.ensure_removable!(txn.protocol, txn.metadata) unless operation == "MERGE"
          change = last = RowChange.new(self, txn, pool, options, write_stats, deletion_vectors, inline_vectors)
          begin
            yield change
            actions = change.finish
            if actions && operation == "MERGE" && actions.any?(RemoveAction)
              ProtocolSupport.ensure_removable!(txn.protocol, txn.metadata)
            end
            actions
          ensure
            change.close
          end
        end
        last ? last.summary(version) : RowChanges.new(version)
      end

      # :nodoc:
      # Number of rows of `add` that are not deleted.
      def live_rows(add : AddAction) : Int64
        rows = with_record_count(add).stats.try { |s| DeltaFileStats.parse(s) }.try(&.num_records) || 0_i64
        rows - (add.deletion_vector.try(&.cardinality) || 0_i64)
      end
    end
  end
end
