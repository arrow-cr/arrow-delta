require "./transaction"

module Arrow
  module Delta
    # :nodoc:
    # Rules for changing a table's schema and properties.
    module Alteration
      extend self

      ROW_ID_COLUMN      = "delta.rowTracking.materializedRowIdColumnName"
      ROW_VERSION_COLUMN = "delta.rowTracking.materializedRowCommitVersionColumnName"

      # Names the hidden columns that keep row ids when rows move between files.
      def add_row_tracking_columns(configuration : Hash(String, String)) : Nil
        configuration[ROW_ID_COLUMN] ||= "_row-id-col-#{UUID.random}"
        configuration[ROW_VERSION_COLUMN] ||= "_row-commit-version-col-#{UUID.random}"
      end

      # Raises if a constraint or a generated column of the table uses the column, or the
      # field of a struct, that `path` leads to, or something inside of or around it.
      def ensure_unused!(snapshot : DeltaSnapshot, metadata : MetadataAction, path : Array(String), operation : String) : Nil
        inputs = [Sql::Input.new(snapshot.schema)]
        metadata.configuration.each do |key, sql|
          next unless key.starts_with?(TableWriter::CONSTRAINT)
          if uses?(sql, inputs, path)
            raise Error.new("Cannot #{operation} column #{path.join('.').inspect}: CHECK constraint #{key.lchop(TableWriter::CONSTRAINT)} uses it")
          end
        end
        snapshot.schema.fields.each do |field|
          next if field.name == path[0]
          next unless sql = field.metadata.try(&.[TableWriter::GENERATED]?)
          if uses?(sql, inputs, path)
            raise Error.new("Cannot #{operation} column #{path.join('.').inspect}: generated column #{field.name.inspect} uses it")
          end
        end
      end

      private def uses?(sql : String, inputs : Array(Sql::Input), path : Array(String)) : Bool
        binder = Sql::Binder.new(inputs, Time.utc)
        found = false
        Sql::Expression.parse(sql, inputs).ast.each_column do |parts|
          _, column, rest = binder.resolve(parts, 0)
          used = [inputs[0].schema[column].name] + rest
          shared = Math.min(used.size, path.size)
          found ||= (0...shared).all? { |i| used[i].compare(path[i], case_insensitive: true, options: Unicode::CaseOptions::Fold) == 0 }
        end
        found
      end

      # Raises unless Delta lets the type `from` change to `to`, given by name.
      def ensure_change!(column : String, from : String, to : String, protocol : ProtocolAction?, metadata : MetadataAction) : Nil
        before, after = DeltaSchemaCodec.primitive_type(from), DeltaSchemaCodec.primitive_type(to)
        unless Arrow::Dataset::SchemaEvolution.can_widen?(before, after, :delta)
          raise Error.new("Column #{column.inspect} cannot change from #{from} to #{to}: not a supported type change (Delta protocol, \"Type Widening\")")
        end
        unless metadata.enabled?("delta.enableTypeWidening")
          raise Error.new("Column #{column.inspect} cannot change from #{from} to #{to} unless the table property delta.enableTypeWidening is \"true\"")
        end
        iceberg = {ProtocolSupport::ICEBERG_V1, ProtocolSupport::ICEBERG_V2}.any? { |name| ProtocolSupport.feature?(protocol, name) }
        if iceberg && !ProtocolSupport.iceberg_change?(before, after)
          raise Error.new("Column #{column.inspect} cannot change from #{from} to #{to} in a table that is compatible with Iceberg, which lacks that change")
        end
      end
    end

    class DeltaLog
      # Sets table properties, upgrading the protocol when a property needs a table feature.
      # A feature can also be enabled alone with `"delta.feature.<name>" => "supported"`.
      #
      # ```
      # log.set_properties({"delta.enableDeletionVectors" => "true"})
      # ```
      def set_properties(properties : Hash(String, String), max_retries : Int32 = 10) : Int64
        if key = properties.each_key.find(&.starts_with?(TableWriter::CONSTRAINT))
          raise Error.new("Use add_constraint to add #{key.lchop(TableWriter::CONSTRAINT).inspect}, so that existing rows are checked")
        end
        info = CommitInfo.new(operation: "SET TBLPROPERTIES", operation_parameters: {"properties" => properties.to_json}, is_blind_append: false)
        alter(info, max_retries) do |txn, metadata|
          configuration = metadata.configuration.merge(properties.reject { |k, _| k.starts_with?(ProtocolSupport::FEATURE_PREFIX) })
          columns = TableSchema.new(metadata.schema_string)
          before, after = {metadata.configuration, configuration}.map { |c| c[TableSchema::MODE]? || "none" }
          if before != after
            unless before == "none" && after == "name"
              raise Error.new("The column mapping mode of a table cannot be changed from #{before.inspect} to #{after.inspect}")
            end
            columns.assign_mapping(configuration, existing: true)
          end
          extra = [] of DeltaAction
          if !metadata.enabled?("delta.enableRowTracking") && configuration["delta.enableRowTracking"]?.try(&.downcase) == "true"
            Alteration.add_row_tracking_columns(configuration)
            # Files without row ids are committed again to receive them.
            txn.read_whole_table = true
            txn.snapshot.try(&.active_files.each do |add|
              extra << with_record_count(add).copy_with(data_change: false) unless add.base_row_id
            end)
          end
          if snap = txn.snapshot
            become_iceberg_compatible(txn, snap, metadata, configuration, columns, extra)
          end
          updated = metadata.copy_with(schema_string: columns.to_json, configuration: configuration)
          needed = ProtocolSupport.required(updated.schema, properties.merge(configuration))
          {updated, needed, extra}
        end
      end

      # Checks the files that a table has already when compatibility with Iceberg is turned on.
      private def become_iceberg_compatible(txn : Transaction, snap : DeltaSnapshot, metadata : MetadataAction, configuration : Hash(String, String), columns : TableSchema, extra : Array(DeltaAction)) : Nil
        turned_on = {"delta.enableIcebergCompatV1", "delta.enableIcebergCompatV2"}.select do |key|
          !metadata.enabled?(key) && configuration[key]?.try(&.downcase) == "true"
        end
        return if turned_on.empty?
        # Parts of arrays and maps get IDs of their own in version 2.
        columns.assign_mapping(configuration, existing: false) if metadata.column_mapping?
        txn.read_whole_table = true
        return if snap.active_files.empty?
        if snap.active_files.any?(&.deletion_vector)
          raise Error.new("#{turned_on[0]} cannot be set while files have deletion vectors; optimize the table first")
        end
        return if configuration["delta.enableIcebergCompatV1"]?.try(&.downcase) != "true"
        if !metadata.partition_columns.empty? && !ProtocolSupport.materializes_partitions?(snap.protocol, metadata)
          raise Error.new("#{turned_on[0]} cannot be set for a partitioned table with files that lack the partition columns (Delta protocol, \"Writer Requirements for IcebergCompatV1\"); create the table with it")
        end
        snap.active_files.each do |add|
          counted = with_record_count(add)
          extra << counted.copy_with(data_change: false) unless counted.stats == add.stats
        end
      end

      # Removes table properties. Table features stay enabled in the protocol.
      def unset_properties(keys : Array(String), max_retries : Int32 = 10) : Int64
        if key = keys.find { |k| k == TableSchema::MODE || k == TableSchema::MAX_ID || k.starts_with?("delta.rowTracking.") }
          raise Error.new("Table property #{key} cannot be removed")
        end
        info = CommitInfo.new(operation: "UNSET TBLPROPERTIES", operation_parameters: {"properties" => keys.to_json}, is_blind_append: false)
        alter(info, max_retries) do |_txn, metadata|
          {metadata.copy_with(configuration: metadata.configuration.reject(keys)), Set(String).new, [] of DeltaAction}
        end
      end

      # Adds a CHECK constraint after verifying that all existing rows satisfy it.
      #
      # ```
      # log.add_constraint("positive", "amount > 0")
      # ```
      def add_constraint(name : String, expression : String, pool : Arrow::MemoryPool = Arrow::MemoryPool.default, max_retries : Int32 = 10) : Int64
        raise ArgumentError.new("Constraint name must not be empty") if name.blank?
        info = CommitInfo.new(operation: "ADD CONSTRAINT", operation_parameters: {"name" => name, "expr" => expression}, is_blind_append: false)
        alter(info, max_retries) do |txn, metadata|
          key = "#{TableWriter::CONSTRAINT}#{name.downcase}"
          if metadata.configuration.each_key.any? { |k| k.downcase == key.downcase }
            raise Error.new("Delta table already has a constraint named #{name.inspect}")
          end
          updated = metadata.copy_with(configuration: metadata.configuration.merge({key => expression}))
          # Without the other constraints, which hold already.
          only = metadata.copy_with(configuration: metadata.configuration.reject { |k, _| k.starts_with?(TableWriter::CONSTRAINT) }.merge({key => expression}))
          writer = TableWriter.new(self, only, txn.version, pool)
          txn.read_whole_table = true
          stream = Reader.scan(self, snapshot: txn.snapshot, pool: pool, parallel: false)
          begin
            while batch = stream.next_batch
              begin
                dense = Arrow::Kernels.compact(batch, pool)
                begin
                  writer.check!(dense)
                ensure
                  dense.release
                end
              ensure
                batch.release
              end
            end
          ensure
            stream.close
          end
          {updated, Set{ProtocolSupport::CHECK_CONSTRAINTS}, [] of DeltaAction}
        end
      end

      # Drops the CHECK constraint `name`.
      def drop_constraint(name : String, max_retries : Int32 = 10) : Int64
        info = CommitInfo.new(operation: "DROP CONSTRAINT", operation_parameters: {"name" => name}, is_blind_append: false)
        alter(info, max_retries) do |_txn, metadata|
          key = metadata.configuration.each_key.find { |k| k.downcase == "#{TableWriter::CONSTRAINT}#{name.downcase}" }
          raise Error.new("Delta table has no constraint named #{name.inspect}") unless key
          {metadata.copy_with(configuration: metadata.configuration.reject(key)), Set(String).new, [] of DeltaAction}
        end
      end

      # Appends nullable columns to the table schema. Existing rows hold null in them.
      # `to` names a struct that receives them as fields instead, such as `address`, or
      # `orders.element` for the structs in an array.
      def add_columns(fields : Array(Arrow::Field), max_retries : Int32 = 10, to : String? = nil) : Int64
        raise ArgumentError.new("No columns to add") if fields.empty?
        names = fields.map { |field| to ? "#{to}.#{field.name}" : field.name }
        info = CommitInfo.new(operation: "ADD COLUMNS", operation_parameters: {"columns" => names.to_json}, is_blind_append: false)
        alter(info, max_retries) do |_txn, metadata|
          columns = TableSchema.new(metadata.schema_string)
          target = columns.struct_at(to || "")
          fields.each_with_index do |field, i|
            raise Error.new("Delta column #{names[i].inspect} already exists") if TableSchema.index(target, field.name)
            raise Error.new("Added column #{names[i].inspect} must be nullable, since existing rows have no value for it") unless field.nullable?
            if key = field.metadata.try(&.each_key.find { |k| k.in?(TableWriter::DEFAULT, TableWriter::GENERATED) || k.starts_with?("delta.identity.") })
              raise Error.new("Column #{names[i].inspect} cannot be added with #{key}; existing rows would not follow it")
            end
            target.concat(TableSchema.from_arrow(Arrow::Schema.new([field])).fields)
          end
          columns.ensure_distinct!
          configuration = metadata.configuration.dup
          columns.assign_mapping(configuration, existing: false) if metadata.column_mapping?
          updated = metadata.copy_with(schema_string: columns.to_json, configuration: configuration)
          {updated, ProtocolSupport.required(updated.schema, configuration), [] of DeltaAction}
        end
      end

      # Renames a column, or the field of a struct at a dotted path, without rewriting data.
      # `new_name` is a single name. The table needs column mapping
      # (`set_properties({"delta.columnMapping.mode" => "name"})`).
      def rename_column(name : String, new_name : String, max_retries : Int32 = 10) : Int64
        raise ArgumentError.new("Column name must not be empty") if new_name.empty?
        info = CommitInfo.new(operation: "RENAME COLUMN", operation_parameters: {"oldColumnPath" => name, "newColumnPath" => new_name}, is_blind_append: false)
        alter(info, max_retries) do |txn, metadata|
          ensure_mapped!(metadata, "rename")
          columns = TableSchema.new(metadata.schema_string)
          place = columns.place(name)
          if (taken = TableSchema.index(place.siblings, new_name)) && taken != place.index
            raise Error.new("Delta column #{new_name.inspect} already exists")
          end
          txn.snapshot.try { |snap| Alteration.ensure_unused!(snap, metadata, place.path, "rename") }
          renamed = place.path[0...-1] << new_name
          info.operation_parameters.merge!({"oldColumnPath" => place.path.join('.'), "newColumnPath" => renamed.join('.')})
          place.field.as_h["name"] = JSON::Any.new(new_name)
          partitions = metadata.partition_columns
          partitions = partitions.map { |c| c == place.name ? new_name : c } if place.path.size == 1
          {metadata.copy_with(schema_string: columns.to_json, partition_columns: partitions, configuration: rename_stats_column(metadata, place.path, renamed)), Set(String).new, [] of DeltaAction}
        end
      end

      # Drops columns, or fields of structs at dotted paths, from the schema without
      # rewriting data. The table needs column mapping.
      def drop_columns(names : Array(String), max_retries : Int32 = 10) : Int64
        raise ArgumentError.new("No columns to drop") if names.empty?
        info = CommitInfo.new(operation: "DROP COLUMNS", operation_parameters: {"columns" => names.to_json}, is_blind_append: false)
        alter(info, max_retries) do |txn, metadata|
          ensure_mapped!(metadata, "drop")
          columns = TableSchema.new(metadata.schema_string)
          configuration = metadata.configuration
          names.each do |name|
            place = columns.place(name)
            shown = place.path.join('.')
            raise Error.new("Partition column #{shown.inspect} cannot be dropped") if place.path.size == 1 && metadata.partition_columns.includes?(place.name)
            if snap = txn.snapshot
              if snap.clustering_columns.any? { |column| column == shown || column.starts_with?("#{shown}.") }
                raise Error.new("Clustering column #{shown.inspect} cannot be dropped")
              end
              Alteration.ensure_unused!(snap, metadata, place.path, "drop")
            end
            raise Error.new("Column #{shown.inspect} cannot be dropped: its struct would have no fields left") if place.path.size > 1 && place.siblings.size == 1
            configuration = rename_stats_column(metadata.copy_with(configuration: configuration), place.path, nil)
            place.siblings.delete_at(place.index)
          end
          raise Error.new("A Delta table must keep at least one data column") if columns.fields.size <= metadata.partition_columns.size
          {metadata.copy_with(schema_string: columns.to_json, configuration: configuration), Set(String).new, [] of DeltaAction}
        end
      end

      # Changes a column to a wider type without rewriting data. The table needs the
      # property `delta.enableTypeWidening`, unless the column is void so far. A dotted path
      # leads into structs, and further with `element`, `key` and `value` into arrays and maps.
      #
      # ```
      # log.set_properties({"delta.enableTypeWidening" => "true"})
      # log.change_column_type("quantity", Arrow::DataType.int64)
      # log.change_column_type("prices.element", Arrow::DataType.float64)
      # ```
      def change_column_type(name : String, type : Arrow::DataType, max_retries : Int32 = 10) : Int64
        info = CommitInfo.new(operation: "CHANGE COLUMN", operation_parameters: {"column" => name}, is_blind_append: false)
        alter(info, max_retries) do |txn, metadata|
          columns = TableSchema.new(metadata.schema_string)
          place, parts = columns.owner_of(name) || raise Arrow::SchemaError.new("Column #{name.inspect} is not in the Delta table schema")
          field = place.field
          before = columns.type_at(name) || raise Arrow::SchemaError.new("Column #{name.inspect} is not in the Delta table schema")
          after, hints = DeltaSchemaCodec.type_json(Arrow::Field.new("value", type))
          raise Error.new("Column #{name.inspect} already has the type #{after}") if before == after
          unless from = before.as_s?
            raise Error.new("Column #{name.inspect} is nested; change the types of what it contains")
          end
          metadata_of = columns.metadata(field)
          if metadata_of.keys.any? { |key| key.starts_with?("delta.identity.") || key == TableWriter::GENERATED }
            raise Error.new("Column #{name.inspect} cannot change its type, since its values are generated")
          end
          txn.snapshot.try { |snap| Alteration.ensure_unused!(snap, metadata, place.path, "change the type of") }
          # Void columns have no values that would have to be converted.
          unless from.downcase == "void"
            to = after.as_s? || raise Error.new("Column #{name.inspect} cannot change from #{from} to a nested type")
            if held = metadata_of[parts.empty? ? "arrow_type" : "arrow_type.#{parts.join('.')}"]?
              raise Error.new("Column #{name.inspect} is held as #{held.as_s? || held}, which has no wider type in Delta")
            end
            raise Error.new("Column #{name.inspect} cannot change to #{type}, for which Delta has no type of its own") if hints.has_key?("arrow_type")
            Alteration.ensure_change!(name, from, to, txn.snapshot.try(&.protocol), metadata)
            change = {"fromType" => JSON::Any.new(from), "toType" => JSON::Any.new(to)}
            change["fieldPath"] = JSON::Any.new(parts.join('.')) unless parts.empty?
            columns.set(field, TableSchema::TYPE_CHANGES, (metadata_of[TableSchema::TYPE_CHANGES]?.try(&.as_a?) || [] of JSON::Any) + [JSON::Any.new(change)])
          end
          columns.set_type(field, parts, after)
          hints.each { |key, value| columns.set(field, parts.empty? ? key : "#{key}.#{parts.join('.')}", value) }
          configuration = metadata.configuration.dup
          columns.assign_mapping(configuration, existing: false) if metadata.column_mapping?
          updated = metadata.copy_with(schema_string: columns.to_json, configuration: configuration)
          {updated, ProtocolSupport.required(updated.schema, configuration), [] of DeltaAction}
        end
      end

      # Sets the SQL default of a column for rows written without a value, or removes it with `nil`.
      def set_column_default(name : String, expression : String?, max_retries : Int32 = 10) : Int64
        info = CommitInfo.new(operation: "CHANGE COLUMN", operation_parameters: {"column" => name, "default" => expression || "null"}, is_blind_append: false)
        alter(info, max_retries) do |_, metadata|
          columns = TableSchema.new(metadata.schema_string)
          place = columns.place(name)
          raise Error.new("Column #{name.inspect} is a field of a struct, which cannot have a default") if place.path.size > 1
          field = place.field
          needed = Set(String).new
          if expression
            type = Sql::Type.from_field(metadata.schema[metadata.schema.index_of(field["name"].as_s)])
            Sql::Expression.parse(expression, [] of Sql::Input, target: type)
            columns.set(field, TableWriter::DEFAULT, expression)
            needed << ProtocolSupport::COLUMN_DEFAULTS
          else
            columns.unset(field, TableWriter::DEFAULT)
          end
          {metadata.copy_with(schema_string: columns.to_json), needed, [] of DeltaAction}
        end
      end

      # Follows a rename in the list of columns that have statistics, or removes the column.
      private def rename_stats_column(metadata : MetadataAction, path : Array(String), renamed : Array(String)?) : Hash(String, String)
        key = "delta.dataSkippingStatsColumns"
        return metadata.configuration unless names = metadata.configuration[key]?
        kept = TableSchema.split_names(names).compact_map do |name|
          next name unless name.size >= path.size && (0...path.size).all? { |i| name[i].compare(path[i], case_insensitive: true, options: Unicode::CaseOptions::Fold) == 0 }
          renamed.try(&.+(name[path.size..]))
        end
        text = kept.join(',') { |name| name.join('.') { |part| part.matches?(/\A\w+\z/) ? part : "`#{part}`" } }
        metadata.configuration.merge({key => text})
      end

      private def ensure_mapped!(metadata : MetadataAction, operation : String) : Nil
        return if metadata.column_mapping?
        raise Error.new("Cannot #{operation} columns of a Delta table without column mapping; set delta.columnMapping.mode to \"name\" first")
      end

      # Commits the metadata and further actions returned by the block, together with the
      # protocol upgrade for the features it names.
      private def alter(info : CommitInfo, max_retries : Int32, & : Transaction, MetadataAction -> {MetadataAction, Set(String), Array(DeltaAction)}) : Int64
        transact(info, max_retries) do |txn|
          snap = txn.snapshot || raise Error.new("Delta table at #{@table_path.inspect} has no commits")
          ProtocolSupport.ensure_writable!(snap.protocol, snap.metadata)
          metadata, needed, extra = yield txn, txn.metadata
          actions = [] of DeltaAction
          protocol = ProtocolSupport.upgrade(snap.protocol, needed).try do |upgraded|
            actions << upgraded
            upgraded
          end
          protocol ||= snap.protocol
          ProtocolSupport.ensure_consistent!(protocol, metadata) if protocol
          actions << metadata unless metadata.to_json_line == txn.metadata.to_json_line
          actions.concat(extra)
        end || raise Error.new("Delta table change produced no commit")
      end

      # `add` with a record count in its statistics, read from the file if necessary.
      private def with_record_count(add : AddAction) : AddAction
        stats = add.stats.try { |s| DeltaFileStats.parse(s) }
        return add if stats.try(&.num_records)
        rows = Arrow::Parquet::Reader.read_metadata(@store, data_file_path(add.path)).num_rows
        add.copy_with(stats: DeltaFileStats.set_fields(add.stats, {"numRecords" => JSON::Any.new(rows)}))
      end
    end
  end
end
