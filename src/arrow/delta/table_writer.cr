require "arrow-array"
require "arrow-select"
require "arrow-dataset"
require "./char_limits"
require "./column_layout"
require "./nested_columns"
require "./partitioning"
require "./properties"
require "./protocol"
require "./sql_binder"
require "./stats"
require "./table_schema"

module Arrow
  module Delta
    # :nodoc:
    # Turns user batches into data files of one table version: fills in defaults,
    # identity and generated columns, enforces constraints, and writes physical files.
    class TableWriter
      CHAR_TYPE  = "__CHAR_VARCHAR_TYPE_STRING"
      GENERATED  = "delta.generationExpression"
      DEFAULT    = "CURRENT_DEFAULT"
      INVARIANT  = "delta.invariants"
      CONSTRAINT = "delta.constraints."

      # Rule every row has to satisfy, evaluated on batches in table schema order.
      private record Check, name : String, message : String, expression : Sql::Expression, column : Int32? = nil

      # Identity column definition and the last value handed out.
      private class Identity
        getter start : Int64
        getter step : Int64
        getter? explicit : Bool
        property last : Int64?

        def initialize(@start, @step, @explicit, @last)
          raise Error.new("Delta identity column has step 0") if @step == 0
        end

        def next : Int64
          value = (last = @last) ? last + @step : @start
          @last = value
        rescue OverflowError
          raise Error.new("Delta identity column is exhausted")
        end
      end

      getter schema : Arrow::Schema
      getter metadata : MetadataAction
      getter partition_columns : Array(String)
      # Paths of the data files written so far.
      getter written = [] of String
      @generated = {} of Int32 => Sql::Expression
      @defaults = {} of Int32 => Sql::Expression
      @identities = {} of Int32 => Identity
      @checks = [] of Check
      @max_chars = {} of Int32 => CharLimits
      # How batches of other schemas than that of the table are stored.
      @layouts = {} of Arrow::Schema => ColumnLayout
      @count_rows : Bool
      @clustering : Array(Array(String))

      def initialize(
        @log : DeltaLog,
        @metadata : MetadataAction,
        @version : Int64,
        @pool : Arrow::MemoryPool,
        options : Arrow::Parquet::WriterOptions? = nil,
        @write_stats : Bool = true,
        @partition_columns : Array(String) = metadata.partition_columns,
        @now : Time = Time.utc,
        @protocol : ProtocolAction? = nil,
        clustering : DeltaSnapshot? = nil,
      )
        @options = (options || Properties.writer_options(@metadata)).as(Arrow::Parquet::WriterOptions)
        @schema = @metadata.schema
        inputs = [Sql::Input.new(@schema)]
        @schema.fields.each_with_index { |field, i| load_column(field, i, inputs) }
        @metadata.configuration.each do |key, sql|
          next unless key.starts_with?(CONSTRAINT)
          name = key.lchop(CONSTRAINT)
          @checks << Check.new(name, "CHECK constraint #{name} (#{sql}) violated", Sql::Expression.condition(sql, inputs, @now))
        end
        @layout = ColumnLayout.new(@schema, @metadata)
        # Columns by which a table is clustered need statistics whatever its settings say.
        @clustering = (clustering.try(&.clustering_columns) || [] of String).compact_map { |path| @layout.physical_path?(path) }
        # These features need record counts even if no other statistics are wanted.
        @count_rows = ProtocolSupport.feature?(@protocol, ProtocolSupport::ROW_TRACKING) || ProtocolSupport.iceberg_version(@protocol, @metadata) > 0
      end

      private def load_column(field : Arrow::Field, i : Int32, inputs : Array(Sql::Input)) : Nil
        return unless meta = field.metadata
        if sql = meta[GENERATED]?
          @generated[i] = Sql::Expression.parse(sql, inputs, @now, Sql::Type.from_field(field))
        end
        if sql = meta[DEFAULT]?
          @defaults[i] = Sql::Expression.parse(sql, [] of Sql::Input, @now, Sql::Type.from_field(field))
        end
        if json = meta[INVARIANT]?
          sql = invariant_sql(json)
          @checks << Check.new(field.name, "Invariant of column #{field.name} (#{sql}) violated", Sql::Expression.condition(sql, inputs, @now))
        end
        if start = meta["delta.identity.start"]?
          @identities[i] = Identity.new(
            start.to_i64, (meta["delta.identity.step"]? || "1").to_i64,
            meta["delta.identity.allowExplicitInsert"]? == "true", meta["delta.identity.highWaterMark"]?.try(&.to_i64),
          )
        end
        meta[CHAR_TYPE]?.try { |type| CharLimits.parse?(type) }.try(&.within(field.data_type)).try do |limits|
          @max_chars[i] = limits unless limits.empty?
        end
      rescue ex : ArgumentError
        raise Error.new("Delta column #{field.name.inspect} has invalid metadata: #{ex.message}")
      end

      private def invariant_sql(json : String) : String
        JSON.parse(json)["expression"]["expression"].as_s
      rescue JSON::ParseException | KeyError | TypeCastError
        raise Error.new("Delta column invariant #{json.inspect} is malformed")
      end

      # Whether batches must be brought into the full table schema before they are written.
      def transforms? : Bool
        !(@generated.empty? && @defaults.empty? && @identities.empty? && @checks.empty? && @max_chars.empty?)
      end

      # Physical name of logical column `name`.
      def physical_name(name : String) : String
        @layout.physical(name)
      end

      # Metadata with advanced identity high-water marks, or `nil` if nothing changed.
      def updated_metadata : MetadataAction?
        changed = nil
        @identities.each do |i, identity|
          last = identity.last
          next if last.nil? || last.to_s == @schema[i].metadata.try(&.["delta.identity.highWaterMark"]?)
          editor = changed ||= TableSchema.new(@metadata.schema_string)
          editor.set(editor[@schema[i].name], "delta.identity.highWaterMark", last)
        end
        changed.try { |editor| @metadata.copy_with(schema_string: editor.to_json) }
      end

      # Validates that batches of `schema` can be stored and writes them, one or more
      # files per partition.
      def write(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch), values : PartitionValues) : Array(AddAction)
        check_columns(schema, values)
        ensure_storable!
        fitted_schema, fitted, owned = fit(schema, batches)
        begin
          check_nulls(fitted_schema, fitted)
          return write_files(fitted_schema, fitted, values) unless transforms?
          prepared = prepare(fitted_schema, fitted, values)
          begin
            write_files(@schema, prepared, values)
          ensure
            prepared.each(&.release)
          end
        ensure
          owned.try(&.each(&.release))
        end
      end

      private def check_columns(schema : Arrow::Schema, values : PartitionValues) : Nil
        schema.fields.each do |field|
          idx = @schema.index_of?(field.name) || raise Arrow::SchemaError.new("Column #{field.name.inspect} is not in the Delta table schema")
          NestedColumns.mismatch(field, @schema[idx]).try { |problem| raise Arrow::SchemaError.new(problem) }
          ensure_assignable!(idx)
        end
        @schema.fields.each_with_index do |field, i|
          next if field.nullable? || schema.index_of?(field.name) || values.has_key?(field.name)
          next if @generated.has_key?(i) || @defaults.has_key?(i) || @identities.has_key?(i)
          raise Arrow::SchemaError.new("Required Delta column #{field.name.inspect} is missing from the appended data")
        end
      end

      # Void columns are not part of data files, so there has to be something else ("Void Type").
      private def ensure_storable! : Nil
        problem = @schema.fields.each do |field|
          found = void_problem(field, field.name)
          break found if found
        end
        problem ||= "all of its columns are void" if @schema.fields.all?(&.data_type.null?)
        raise Arrow::SchemaError.new("Delta tables cannot be written to while #{problem}") if problem
      end

      private def void_problem(field : Arrow::Field, path : String) : String?
        type = field.data_type
        children = NestedColumns.children(type)
        return if children.empty?
        if type.struct?
          return "all fields of #{path.inspect} are void" if children.all?(&.data_type.null?)
        elsif children.any?(&.data_type.null?)
          return "#{path.inspect} is an array or a map of void"
        end
        children.each_with_index do |child, i|
          found = void_problem(child, "#{path}.#{NestedColumns.part_name(type, i)}")
          return found if found
        end
      end

      # Brings nested columns into the types that the table declares, which may name and order
      # their parts differently. The third result has to be released by the caller.
      private def fit(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : {Arrow::Schema, Array(Arrow::RecordBatch), Array(Arrow::RecordBatch)?}
        return {schema, batches, nil} if schema.fields.all? { |field| field.data_type == @schema.field(field.name).data_type }
        fitted = Arrow::Schema.new(schema.fields.map { |field| @schema.field(field.name).with_nullable(field.nullable?) })
        converted = with_dense(batches) do |dense|
          map_batches(dense, fitted) do |batch, columns|
            batch.columns.each_with_index { |col, i| columns << NestedColumns.convert(col, fitted[i], @pool, exact: true) }
          end
        end
        {fitted, converted, converted}
      end

      # Yields copies of `batches` with only the rows that count.
      private def with_dense(batches : Array(Arrow::RecordBatch), & : Array(Arrow::RecordBatch) -> T) : T forall T
        dense = [] of Arrow::RecordBatch
        begin
          batches.each { |batch| dense << (batch.selection ? Arrow::Kernels.compact(batch, @pool) : batch.retain) }
          yield dense
        ensure
          dense.each(&.release)
        end
      end

      # Batches of `schema` with the columns that the block adds for each batch.
      private def map_batches(batches : Array(Arrow::RecordBatch), schema : Arrow::Schema, & : Arrow::RecordBatch, Array(Arrow::ColumnArray) ->) : Array(Arrow::RecordBatch)
        result = [] of Arrow::RecordBatch
        begin
          batches.each do |batch|
            columns = [] of Arrow::ColumnArray
            selection = nil
            begin
              yield batch, columns
              selection = batch.selection.try(&.retain)
              result << Arrow::RecordBatch.new(schema, columns, batch.physical_row_count, selection)
            rescue ex
              columns.each(&.release)
              selection.try(&.release)
              raise ex
            end
          end
        rescue ex
          result.each(&.release)
          raise ex
        end
        result
      end

      private def check_nulls(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Nil
        schema.fields.each_with_index do |field, i|
          next unless idx = @schema.index_of?(field.name)
          declared = @schema[idx]
          batches.each { |batch| check_nulls(batch.columns[i], declared, batch.selection) }
        end
      end

      private def check_nulls(col : Arrow::ColumnArray, field : Arrow::Field, selection : Arrow::SelectionVector? = nil) : Nil
        path = NestedColumns.missing_value(col, field, selection) || return
        raise ConstraintViolationError.new(path, "NOT NULL column #{path.inspect} was given null values")
      end

      # Returns `batches` as dense batches with all table columns, computed columns filled
      # in and every constraint checked. The caller owns the result.
      def prepare(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch), values : PartitionValues = PartitionValues.new) : Array(Arrow::RecordBatch)
        result = [] of Arrow::RecordBatch
        batches.each do |batch|
          next if batch.empty?
          dense = Arrow::Kernels.compact(batch, @pool)
          begin
            result << complete(schema, dense, values)
          ensure
            dense.release
          end
          check!(result.last)
        end
        result
      rescue ex
        result.try(&.each(&.release))
        raise ex
      end

      private def complete(schema : Arrow::Schema, batch : Arrow::RecordBatch, values : PartitionValues) : Arrow::RecordBatch
        rows = batch.row_count
        columns = Array(Arrow::ColumnArray?).new(@schema.size, nil)
        begin
          @schema.fields.each_with_index do |field, i|
            columns[i] = if idx = schema.index_of?(field.name)
                           batch.columns[idx].retain.as(Arrow::ColumnArray)
                         elsif values.has_key?(field.name)
                           partition_constant(field, values[field.name], rows)
                         elsif identity = @identities[i]?
                           Sql::Columns.build(field.data_type, Array(Sql::Value).new(rows) { identity.next.as(Sql::Value) }, @pool)
                         elsif default = @defaults[i]?
                           empty = Sql::Row.empty
                           Sql::Columns.build(field.data_type, Array(Sql::Value).new(rows) { default.eval(empty) }, @pool)
                         elsif !@generated.has_key?(i)
                           Sql::Columns.constant(field.data_type, nil, rows, @pool)
                         end
          end
        rescue ex
          columns.each(&.try(&.release))
          raise ex
        end
        assemble(columns, rows)
      end

      # Batch of the full table schema from `columns`, consuming them. Missing columns must be
      # generated ones. `verified` lists the given generated columns to check, by default all.
      private def assemble(columns : Array(Arrow::ColumnArray?), rows : Int32, verified : Set(Int32)? = nil) : Arrow::RecordBatch
        compute_generated(columns, rows, verified)
        @schema.fields.each_with_index do |field, i|
          columns[i].try { |col| check_nulls(col, field) }
        end
        Arrow::RecordBatch.new(@schema, columns.map { |c| c || raise Error.new("Delta column was not computed") }, rows)
      rescue ex
        columns.each(&.try(&.release))
        raise ex
      end

      # Rebuilds a batch some of whose columns were assigned new values, consuming `columns`.
      # Generated columns depending on `assigned` ones are computed again.
      def rebuild(columns : Array(Arrow::ColumnArray?), rows : Int32, assigned : Set(Int32)) : Arrow::RecordBatch
        @generated.each do |i, expr|
          next if assigned.includes?(i) || !expr.columns.intersects?(assigned)
          columns[i].try(&.release)
          columns[i] = nil
        end
        batch = assemble(columns, rows, assigned)
        begin
          check!(batch)
        rescue ex
          batch.release
          raise ex
        end
        batch
      end

      # Raises if values for column `i` cannot be given explicitly.
      def ensure_assignable!(i : Int32) : Nil
        if (identity = @identities[i]?) && !identity.explicit?
          raise ConstraintViolationError.new(@schema[i].name, "Identity column #{@schema[i].name.inspect} is always generated and cannot be written explicitly")
        end
      end

      # Whether column `i` is filled in by the table when no value is given.
      def computed?(i : Int32) : Bool
        @generated.has_key?(i) || @identities.has_key?(i)
      end

      # Full table rows for `batch`, which may lack columns that have defaults.
      def insertable(batch : Arrow::RecordBatch) : Array(Arrow::RecordBatch)
        none = PartitionValues.new
        check_columns(batch.schema, none)
        ensure_storable!
        schema, fitted, owned = fit(batch.schema, [batch])
        begin
          prepare(schema, fitted, none)
        ensure
          owned.try(&.each(&.release))
        end
      end

      # Column repeating the partition value `raw`.
      def partition_constant(field : Arrow::Field, raw : String?, rows : Int32) : Arrow::ColumnArray
        type = Sql::Type.from_field(field)
        cast = Sql::Binder.new([] of Sql::Input, @now).cast(Sql::Typed.new(Sql::Type::STRING, ->(_row : Sql::Row) { raw.as(Sql::Value) }), type)
        Sql::Columns.constant(field.data_type, cast.eval.call(Sql::Row.empty), rows, @pool)
      rescue ex : Sql::EvaluationError | OverflowError
        raise Error.new("Partition value #{raw.inspect} of column #{field.name.inspect} is not a valid #{field.data_type}")
      end

      # Computes missing generated columns and verifies given ones.
      private def compute_generated(columns : Array(Arrow::ColumnArray?), rows : Int32, verified : Set(Int32)?) : Nil
        return if @generated.empty?
        # Generated columns only refer to other columns; missing ones are placeholders here.
        @generated.each do |i, expr|
          if expr.columns.any? { |c| @generated.has_key?(c) }
            raise Error.new("Generated column #{@schema[i].name.inspect} refers to another generated column")
          end
        end
        blank = nil
        begin
          visible = columns.map { |c| c || (blank ||= Arrow::NullColumnArray.new(rows)).as(Arrow::ColumnArray) }
          row = Sql::Row.new([visible])
          @generated.each do |i, expr|
            given = columns[i]
            next if given && verified && !verified.includes?(i)
            computed = Array(Sql::Value).new(rows) do |r|
              row.index[0] = r
              expr.eval(row)
            end
            if given
              computed.each_with_index do |value, r|
                actual = Sql::Columns.get(given, r)
                next if value.nil? ? actual.nil? : !actual.nil? && Sql::Binder.compare(value, actual) == 0
                raise ConstraintViolationError.new(@schema[i].name, "Generated column #{@schema[i].name.inspect} holds #{actual.inspect}, but its expression (#{expr.source}) yields #{value.inspect}")
              end
            else
              columns[i] = Sql::Columns.build(@schema[i].data_type, computed, @pool)
            end
          end
        ensure
          blank.try(&.release)
        end
      end

      # Raises unless all rows of the dense `batch` in table schema order satisfy every constraint.
      def check!(batch : Arrow::RecordBatch) : Nil
        @max_chars.each do |i, limits|
          col = batch.columns[i]
          batch.row_count.times do |r|
            text, max = limits.exceeded_by(Sql::Columns.get(col, r)) || next
            raise ConstraintViolationError.new(@schema[i].name, "Value #{text.inspect} exceeds the #{max} characters of column #{@schema[i].name.inspect}")
          end
        end
        return if @checks.empty?
        row = Sql::Row.new([batch.columns])
        batch.row_count.times do |r|
          row.index[0] = r
          @checks.each do |check|
            next if check.expression.true?(row)
            shown = check.expression.columns.map { |c| "#{@schema[c].name} = #{Sql::Columns.get(batch.columns[c], r).inspect}" }
            raise ConstraintViolationError.new(check.name, "#{check.message} by a row with #{shown.join(", ")}")
          end
        end
      end

      # Writes `batches` as one data file per distinct combination of partition
      # values, taken from `values` or else from the batches themselves.
      def write_files(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch), values : PartitionValues, hidden : Set(String)? = nil) : Array(AddAction)
        if extra = values.each_key.find { |k| !@partition_columns.includes?(k) }
          raise Error.new("Delta table is not partitioned by #{extra.inspect}")
        end
        adds = [] of AddAction
        each_partition(schema, batches, values) do |ordered, group|
          path, size, stats = write_file(schema, group, ordered, hidden: hidden)
          adds << AddAction.new(
            path: path, size: size, modification_time: Time.utc.to_unix_ms, data_change: true,
            partition_values: physical_values(ordered), stats: stats,
          )
        end
        adds
      end

      # Writes change rows (table columns plus `_change_type`) as `cdc` files.
      def write_changes(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : Array(CdcAction)
        actions = [] of CdcAction
        each_partition(schema, batches, PartitionValues.new) do |ordered, group|
          path, size, _ = write_file(schema, group, ordered, directory: "_change_data/", prefix: "cdc", stats: false)
          actions << CdcAction.new(path, size, physical_values(ordered))
        end
        actions
      end

      def physical_values(values : PartitionValues) : PartitionValues
        @layout.mapped? ? values.transform_keys { |k| physical_name(k) } : values
      end

      private def each_partition(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch), values : PartitionValues, & : PartitionValues, Array(Arrow::RecordBatch) ->) : Nil
        if @partition_columns.all? { |c| values.has_key?(c) }
          Partitioning.verify!(batches, schema, values)
          yield values, batches
          return
        end
        missing = @partition_columns.find { |c| !values.has_key?(c) && !schema.index_of?(c) }
        raise Error.new("No value given for Delta partition column #{missing.inspect}") if missing
        from_batches = @partition_columns.select { |c| schema.index_of?(c) }
        Partitioning.each_group(batches, from_batches, @pool) do |group_values, group|
          Partitioning.verify!(group, schema, values)
          ordered = PartitionValues.new
          @partition_columns.each { |c| ordered[c] = group_values.has_key?(c) ? group_values[c] : values[c] }
          yield ordered, group
        end
      end

      private def write_file(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch), values : PartitionValues, hidden : Set(String)? = nil, directory : String = "", prefix : String = "part", stats : Bool = @write_stats) : {String, Int64, String?}
        schema.fields.each_with_index do |field, i|
          batches.each do |batch|
            path = HeldTypes.too_large(batch.columns[i], field, batch.selection) || next
            raise Error.new("Column #{path.inspect} has a value above #{Int64::MAX}, which the type long of the Delta table cannot hold")
          end
        end
        dropped_schema, dropped, owned = materialize?(directory) ? materialized(schema, batches, values) : Partitioning.drop_columns(schema, batches, values)
        begin
          stored_schema, stored, converted = physical_batches(dropped_schema, dropped)
          # Mapped tables hide column names, so their directories do not reveal them either.
          partition_prefix = @layout.mapped? ? "" : Partitioning.directory_prefix(values)
          rel_path = "#{directory}#{partition_prefix}#{prefix}-#{@version.to_s.rjust(5, '0')}-#{UUID.random}.parquet"
          full_path = Arrow::Dataset::StorePaths.join(@log.table_path, rel_path)
          stats_json = nil
          if !stats && directory.empty? && (@count_rows || !@clustering.empty?)
            needed = marked(stored_schema, layout_of(dropped_schema)).fields.compact_map { |field| limited(field, @clustering, [field.name]) }
            stats_json = DeltaFileStats.from_batches(Arrow::Schema.new(needed), stored).to_json
          elsif stats
            skipped = @partition_columns.map { |name| physical_name(name) }.to_set
            skipped.concat(hidden) if hidden
            stats_json = DeltaFileStats.from_batches(stats_schema(marked(stored_schema, layout_of(dropped_schema)), skipped), stored).to_json
          end
          capacity = Math.min(4_194_304_i64, Math.max(65_536_i64, stored.sum(0_i64, &.row_count.to_i64) * Math.max(1, stored_schema.size) * 4)).to_i32
          io = IO::Memory.new(capacity)
          Arrow::Parquet::Writer.write_batches(stored, stored_schema, io, @pool, @options)
          bytes = io.to_slice
          @written << full_path
          @log.store.put(full_path, bytes)
          {Partitioning.encode_path(rel_path), bytes.size.to_i64, stats_json}
        ensure
          converted.try(&.each(&.release))
          owned.try(&.each(&.release))
        end
      end

      # Whether partition columns are part of data files as well ("Materialize Partition
      # Columns"). Change data files never have them.
      private def materialize?(directory : String) : Bool
        return false if @partition_columns.empty? || !directory.empty?
        ProtocolSupport.materializes_partitions?(@protocol, @metadata)
      end

      # `batches` with their partition columns behind all others.
      private def materialized(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch), values : PartitionValues) : {Arrow::Schema, Array(Arrow::RecordBatch), Array(Arrow::RecordBatch)?}
        kept = (0...schema.size).reject { |i| values.has_key?(schema[i].name) }.to_a
        partitions = values.keys.compact_map { |name| @schema.index_of?(name).try { |i| @schema[i].with_nullable(true) } }
        fields = kept.map { |i| schema[i] } + partitions
        extended = Arrow::Schema.new(fields)
        result = map_batches(batches, extended) do |batch, columns|
          kept.each { |i| columns << batch.columns[i].retain.as(Arrow::ColumnArray) }
          partitions.each { |field| columns << partition_constant(field, values[field.name], batch.physical_row_count) }
        end
        {extended, result, result}
      end

      # `stored` with the variants in it marked as such, which files do not do.
      private def marked(stored : Arrow::Schema, layout : ColumnLayout) : Arrow::Schema
        return stored unless layout.variants?
        Arrow::Schema.new(stored.fields.map_with_index { |field, i| marked(field, layout.plain[i]) })
      end

      private def marked(field : Arrow::Field, plain : Arrow::Field) : Arrow::Field
        if DeltaSchemaCodec.variant?(plain)
          return field.with_metadata((field.metadata || {} of String => String).merge(DeltaSchemaCodec::VARIANT_METADATA))
        end
        type = field.data_type
        children = NestedColumns.children(type)
        return field if children.empty?
        inner = NestedColumns.children(plain.data_type)
        field.with_data_type(NestedColumns.with_children(type, children.map_with_index { |child, i| marked(child, inner[i]) }))
      end

      # Columns to collect statistics for, as limited by the table properties. Fields of
      # structs count as columns of their own.
      private def stats_schema(stored : Arrow::Schema, skipped : Set(String)) : Arrow::Schema
        fields = stored.fields.reject { |f| skipped.includes?(f.name) }
        if names = @metadata.configuration["delta.dataSkippingStatsColumns"]?
          wanted = TableSchema.split_names(names).compact_map { |parts| @layout.physical_path?(parts.join('.')) }
          fields = fields.compact_map { |field| limited(field, wanted + @clustering, [field.name]) }
        elsif (limit = @metadata.configuration["delta.dataSkippingNumIndexedCols"]?.try(&.to_i?)) && limit >= 0
          wanted = @clustering.dup
          left = limit
          fields.each { |field| left = first_leaves(field, left, [field.name], wanted) }
          fields = fields.compact_map { |field| limited(field, wanted, [field.name]) }
        end
        Arrow::Schema.new(fields)
      end

      # The part of `field` at `path` that is in or below one of the `wanted` paths.
      private def limited(field : Arrow::Field, wanted : Array(Array(String)), path : Array(String)) : Arrow::Field?
        return field if wanted.any? { |other| other.size <= path.size && path[0, other.size] == other }
        return if !field.data_type.struct? || DeltaSchemaCodec.variant?(field)
        kept = [] of Arrow::Field
        NestedColumns.children(field.data_type).each { |child| limited(child, wanted, path + [child.name]).try { |part| kept << part } }
        field.with_data_type(NestedColumns.with_children(field.data_type, kept)) unless kept.empty?
      end

      # Adds the paths of the first `limit` columns in `field` to `found`, and returns how many
      # are left.
      private def first_leaves(field : Arrow::Field, limit : Int32, path : Array(String), found : Array(Array(String))) : Int32
        return 0 if limit <= 0
        if !field.data_type.struct? || DeltaSchemaCodec.variant?(field)
          found << path
          return limit - 1
        end
        NestedColumns.children(field.data_type).reduce(limit) { |left, child| first_leaves(child, left, path + [child.name], found) }
      end

      private def layout_of(schema : Arrow::Schema) : ColumnLayout
        return @layout if schema.same?(@schema)
        @layouts[schema] ||= begin
          # Columns that are not the table's own go by their literal names.
          fields = schema.fields.map do |field|
            i = @schema.index_of?(field.name)
            i ? @schema[i].with_nullable(field.nullable?) : field
          end
          ColumnLayout.new(Arrow::Schema.new(fields), @metadata, schema.fields.map(&.name).reject { |name| @schema.index_of?(name) }.to_set)
        end
      end

      # Renames columns to their physical names, adds field IDs, and converts nanoseconds to
      # the microseconds that Delta readers expect. The third result has to be released by the
      # caller.
      private def physical_batches(schema : Arrow::Schema, batches : Array(Arrow::RecordBatch)) : {Arrow::Schema, Array(Arrow::RecordBatch), Array(Arrow::RecordBatch)?}
        layout = layout_of(schema)
        return {schema, batches, nil} unless layout.converts?
        kept = layout.plain.fields.map { |field| schema.index_of(field.name) }
        same = kept.each_with_index.all? { |from, i| schema[from].data_type == layout.plain[i].data_type }
        return relabel(batches, layout, kept) if same
        with_dense(batches) { |dense| relabel(dense, layout, kept) }
      end

      private def relabel(batches : Array(Arrow::RecordBatch), layout : ColumnLayout, kept : Array(Int32)) : {Arrow::Schema, Array(Arrow::RecordBatch), Array(Arrow::RecordBatch)?}
        shredding = shredding_schemas(batches, layout, kept)
        fields = layout.stored.fields.map_with_index do |field, i|
          shape = shredding[i]? || next field
          # Statistics and readers need to know that these are not mere structs.
          field.with_data_type(shredded_type(shape)).with_metadata((field.metadata || {} of String => String).merge(DeltaSchemaCodec::VARIANT_METADATA))
        end
        stored = Arrow::Schema.new(fields)
        result = map_batches(batches, stored) do |batch, columns|
          kept.each_with_index do |from, i|
            if shape = shredding[i]?
              columns << shred(batch.columns[from], shape, stored[i].data_type)
              next
            end
            plain = NestedColumns.convert(batch.columns[from], layout.plain[i], @pool, exact: true)
            begin
              columns << plain.with_data_type(stored[i].data_type)
            ensure
              plain.release
            end
          end
        end
        {stored, result, result}
      end

      # How to shred the variant columns of `batches`, by position in the file, if the table
      # allows it. Goes by the values that they hold.
      private def shredding_schemas(batches : Array(Arrow::RecordBatch), layout : ColumnLayout, kept : Array(Int32)) : Hash(Int32, Arrow::Variant::ShreddingSchema)
        result = {} of Int32 => Arrow::Variant::ShreddingSchema
        return result unless @metadata.enabled?("delta.enableVariantShredding")
        kept.each_with_index do |from, i|
          next unless DeltaSchemaCodec.variant?(layout.plain[i])
          sample = batches.max_by?(&.physical_row_count) || next
          column = NestedColumns.variants(sample.columns[from].as(Arrow::StructArray))
          begin
            shape = column.infer_schema
            result[i] = shape unless shape.type.untyped?
          ensure
            column.release
          end
        end
        result
      end

      private def shredded_type(shape : Arrow::Variant::ShreddingSchema) : Arrow::DataType
        column = Arrow::Variant::VariantColumn.from_json([] of String?, @pool)
        shredded = column.shred(shape, @pool)
        shredded.storage.data_type
      ensure
        shredded.try(&.release)
        column.try(&.release)
      end

      private def shred(col : Arrow::ColumnArray, shape : Arrow::Variant::ShreddingSchema, type : Arrow::DataType) : Arrow::ColumnArray
        column = NestedColumns.variants(col.as(Arrow::StructArray))
        begin
          shredded = column.shred(shape, @pool)
          begin
            shredded.storage.with_data_type(type)
          ensure
            shredded.release
          end
        ensure
          column.release
        end
      end
    end
  end
end
