require "wait_group"
require "arrow-dataset"
require "./column_layout"

module Arrow
  module Delta
    # :nodoc:
    # Scan of files that may hold their columns differently. Looks at the footer of every
    # file, which the scan needs anyway, and scans those of equal layout together.
    class FileScan
      # Files whose footers are read ahead at first, and at most.
      FIRST_FILES =   64
      MOST_FILES  = 1024
      # Footers read at the same time.
      READERS = 16

      private alias Finder = Arrow::Dataset::FieldSource::Finder

      getter schema : Arrow::Schema

      # Whether the table has columns whose type Delta has no name for.
      @held : Bool

      # `schema` has the columns of `layout` that are wanted, and `extra` ones, as in `ColumnLayout#scan`.
      def initialize(
        @store : ::ObjectStore,
        @layout : ColumnLayout,
        @full_schema : Arrow::Schema,
        @tasks : Array(Arrow::Dataset::ParquetFileTask),
        @projection : Array(Int32)?,
        @predicates : Array(Arrow::Predicate),
        @limit : Int64?,
        @meta_cache : Arrow::Dataset::ParquetMetaCache,
        @bloom_cache : Arrow::Stats::BloomFilterCache?,
        @metrics : Arrow::Stats::ReadMetrics?,
        @read_schema : Arrow::Schema? = nil,
      )
        @schema = @read_schema || ((proj = @projection) ? @full_schema.project(proj) : @full_schema)
        @held = @schema.fields.any? { |field| NestedColumns.any?(field) { |part| HeldTypes.held?(part.data_type) } }
      end

      def open_stream(pool : Arrow::MemoryPool, cancellation : Arrow::CancellationToken?, parallel : Bool, metrics : Arrow::Stats::ReadMetrics?, bloom_cache : Arrow::Stats::BloomFilterCache?) : Arrow::BatchStream
        Stream.new(self, pool, cancellation, parallel, metrics || @metrics, bloom_cache || @bloom_cache, @limit)
      end

      protected getter tasks : Array(Arrow::Dataset::ParquetFileTask)

      # The task for one file and the schema to read it with, which is `#schema` itself
      # unless timestamps have another unit.
      protected def plan(task : Arrow::Dataset::ParquetFileTask) : {Arrow::Dataset::ParquetFileTask, Arrow::Schema}
        Arrow::Dataset::ParquetDataset.file_schema(@store, task, @meta_cache)
        tree = @meta_cache.get(task.path, task.size).try(&.metadata.tree) || raise Error.new("Footer of #{task.path.inspect} is not available")
        mapping = @layout.mapping_for(tree) || Arrow::Dataset::SchemaMapping.by_name
        finder = Finder.new(mapping, tree, task.column_mapping, true)
        changed = false
        held = @held || holds?(tree.fields)
        fields = @schema.fields.map do |field|
          next field if task.partition_values.try(&.has_key?(field.name))
          type = stored_type(field, tree.fields, finder, true, held)
          next field if type == field.data_type
          changed = true
          field.with_data_type(type)
        end
        if @layout.mode.id?
          if tree.fields.none? { |node| identified?(node) } && @schema.fields.any? { |field| wanted?(field, task) }
            # "If a data file does not contain field ids, readers must refuse to read that file or
            # return nulls for each column" (Reader Requirements for Column Mapping). Nulls would hide data.
            raise Error.new("Data file #{task.path.inspect} has no field IDs, by which the table finds its columns (delta.columnMapping.mode = id)")
          end
          task = Arrow::Dataset::ParquetFileTask.new(
            path: task.path, size: task.size, partition_values: task.partition_values,
            deleted_positions: task.deleted_positions, column_mapping: task.column_mapping, mapping: mapping,
          )
        end
        {task, changed ? Arrow::Schema.new(fields) : @schema}
      end

      private def identified?(node : Arrow::Parquet::SchemaNode) : Bool
        !node.field_id.nil? || node.children.any? { |child| identified?(child) }
      end

      # Whether `field` is a column of the table that the file has to provide.
      private def wanted?(field : Arrow::Field, task : Arrow::Dataset::ParquetFileTask) : Bool
        Arrow::Dataset::SchemaMapping.field_id(field) != nil && !task.partition_values.try(&.has_key?(field.name)) && !task.column_mapping.try(&.has_key?(field.name))
      end

      private def holds?(nodes : Array(Arrow::Parquet::SchemaNode)) : Bool
        nodes.any? { |node| node.leaf? ? HeldTypes.held?(node.data_type) : holds?(node.children) }
      end

      # Type of `field` with timestamps in the unit of the file, and with types that Delta
      # has no name for if either the file or the table has them (`held`). Shredded variants
      # whose structs are not marked as such have all of their parts.
      private def stored_type(field : Arrow::Field, nodes : Array(Arrow::Parquet::SchemaNode), finder : Finder, column : Bool, held : Bool) : Arrow::DataType
        type = field.data_type
        return type unless held || type.kind.timestamp? || type.nested?
        at = finder.find(field, nodes, column) || return type
        if DeltaSchemaCodec.variant?(field)
          node = nodes[at]
          return node.variant? || node.children.none?(&.name.== "typed_value") ? type : node.data_type
        end
        stored_as(type, nodes[at], finder, held)
      end

      private def stored_as(type : Arrow::DataType, node : Arrow::Parquet::SchemaNode, finder : Finder, held : Bool) : Arrow::DataType
        if type.kind.timestamp?
          # INT96 has no unit of its own.
          return type if node.element.physical_type.try(&.int96?) || !node.data_type.kind.timestamp?
          return type if node.data_type.time_unit == type.time_unit
          return Arrow::DataType.timestamp(node.data_type.time_unit || Arrow::TimeUnit::Microsecond, type.timezone)
        end
        return node.data_type if held && node.leaf? && HeldTypes.differ?(node.data_type, type)
        parts = NestedColumns.children(type)
        return type if parts.empty? || node.variant? || node.children.empty?
        changed = false
        kept = parts.map_with_index do |child, i|
          stored = if type.struct?
                     stored_type(child, node.children, finder, false, held)
                   elsif (part = node.children[i]?) && DeltaSchemaCodec.variant?(child)
                     part.variant? || part.children.none?(&.name.== "typed_value") ? child.data_type : part.data_type
                   elsif part
                     stored_as(child.data_type, part, finder, held)
                   else
                     child.data_type
                   end
          next child if stored == child.data_type
          changed = true
          child.with_data_type(stored)
        end
        changed ? NestedColumns.with_children(type, kept) : type
      end

      # Opens the scan of `tasks`, which all have the columns of `schema`.
      protected def open(tasks : Array(Arrow::Dataset::ParquetFileTask), schema : Arrow::Schema, limit : Int64?, pool : Arrow::MemoryPool, cancellation : Arrow::CancellationToken?, parallel : Bool, metrics : Arrow::Stats::ReadMetrics?, bloom_cache : Arrow::Stats::BloomFilterCache?) : Arrow::BatchStream
        same = schema.same?(@schema)
        full = @full_schema
        unless same
          stored = schema.fields.to_h { |field| {field.name, field} }
          full = Arrow::Schema.new(@full_schema.fields.map { |field| stored[field.name]? || field })
        end
        # Row groups are skipped by comparing literals in the unit of the table.
        predicates = same ? @predicates : @predicates.select { |pred| pred.referenced_columns.none? { |name| schema.index_of?(name).try { |i| schema[i].data_type != @schema[i].data_type } } }
        Arrow::Dataset::ParquetScanPlan.new(
          store: @store, full_schema: full, files: tasks, projection: @projection, predicates: predicates, limit: limit,
          meta_cache: @meta_cache, bloom_cache: bloom_cache, metrics: metrics, case_insensitive: true, mapping: @layout.mapping,
          read_schema: @read_schema ? schema : nil,
        ).open_stream(pool: pool, cancellation: cancellation, parallel: parallel)
      end

      private class Stream
        include Arrow::BatchStream

        getter schema : Arrow::Schema

        @groups = Deque({Arrow::Schema, Array(Arrow::Dataset::ParquetFileTask)}).new
        @next_task = 0
        @ahead = FIRST_FILES
        @current : Arrow::BatchStream? = nil
        @emitted = 0_i64
        @closed = false
        @error : Exception? = nil

        def initialize(@scan : FileScan, @pool : Arrow::MemoryPool, @cancellation : Arrow::CancellationToken?, @parallel : Bool, @metrics : Arrow::Stats::ReadMetrics?, @bloom_cache : Arrow::Stats::BloomFilterCache?, @limit : Int64?)
          @schema = @scan.schema
        end

        def next_batch : Arrow::RecordBatch?
          if err = @error
            raise err
          end
          until @closed
            if stream = @current
              if batch = stream.next_batch
                @emitted += batch.row_count
                return batch
              end
              stream.close
              @current = nil
            elsif (limit = @limit) && @emitted >= limit
              close
            elsif (cancel = @cancellation) && cancel.cancelled?
              close
              cancel.check!
            elsif group = @groups.shift?
              rest = @limit.try(&.-(@emitted))
              @current = @scan.open(group[1], group[0], rest, @pool, @cancellation, @parallel, @metrics, @bloom_cache)
            elsif @next_task < @scan.tasks.size
              plan_ahead
            else
              close
            end
          end
        rescue ex
          @error ||= ex
          close
          raise ex
        end

        private def plan_ahead : Nil
          tasks = @scan.tasks[@next_task, @ahead]
          @next_task += tasks.size
          @ahead = Math.min(@ahead * 4, MOST_FILES)
          plans = Array({Arrow::Dataset::ParquetFileTask, Arrow::Schema} | Exception | Nil).new(tasks.size, nil)
          if tasks.size == 1
            plans[0] = @scan.plan(tasks[0])
          else
            # Footers of remote files are worth fetching concurrently.
            done = WaitGroup.new
            index = Atomic(Int32).new(0)
            Math.min(READERS, tasks.size).times do
              done.spawn do
                while (i = index.add(1)) < tasks.size
                  plans.to_unsafe[i] = begin
                    @scan.plan(tasks[i])
                  rescue ex
                    ex
                  end
                end
              end
            end
            done.wait
          end
          grouped = {} of Arrow::Schema => Array(Arrow::Dataset::ParquetFileTask)
          plans.each do |plan|
            case plan
            in Exception then raise plan
            in Nil       then raise Error.new("Delta file was not planned")
            in Tuple     then (grouped[plan[1]] ||= [] of Arrow::Dataset::ParquetFileTask) << plan[0]
            end
          end
          grouped.each { |schema, files| @groups << {schema, files} }
        end

        def close : Nil
          return if @closed
          @closed = true
          @current.try(&.close)
          @current = nil
          @groups.clear
        end
      end
    end
  end
end
