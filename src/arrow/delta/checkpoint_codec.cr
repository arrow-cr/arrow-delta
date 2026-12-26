require "arrow-parquet"
require "./actions"
require "./checkpoint_stats"

module Arrow
  module Delta
    # :nodoc:
    # Converts Delta actions to and from the standard nested checkpoint schema.
    module CheckpointCodec
      extend self

      ROW_GROUP_ROWS = 50_000

      private TEXT  = Arrow::DataType.utf8_view
      private TEXTS = Arrow::DataType.list(TEXT)
      private MAP   = Arrow::DataType.map(Arrow::Field.new("key", TEXT, nullable: false), Arrow::Field.new("value", TEXT))

      # A member of the struct that holds actions of type `T`. All are nullable.
      private class Member(T)
        getter field : Arrow::Field

        def initialize(name : String, type : Arrow::DataType, &@build : Array(T?), Arrow::MemoryPool -> Arrow::ColumnArray)
          @field = Arrow::Field.new(name, type)
        end

        def build(rows : Array(T?), pool : Arrow::MemoryPool) : Arrow::ColumnArray
          @build.call(rows, pool)
        end

        def self.text(name : String, &value : T -> String?) : Member(T)
          new(name, TEXT) { |rows, pool| Arrow::Utf8ViewArray.from_nullable(rows.map { |row| row.nil? ? nil : value.call(row) }, pool: pool).as(Arrow::ColumnArray) }
        end

        def self.long(name : String, &value : T -> Int64?) : Member(T)
          new(name, Arrow::DataType.int64) { |rows, pool| Arrow::Int64Array.from_nullable(rows.map { |row| row.nil? ? nil : value.call(row) }, pool: pool).as(Arrow::ColumnArray) }
        end

        def self.int(name : String, &value : T -> Int32?) : Member(T)
          new(name, Arrow::DataType.int32) { |rows, pool| Arrow::Int32Array.from_nullable(rows.map { |row| row.nil? ? nil : value.call(row) }, pool: pool).as(Arrow::ColumnArray) }
        end

        def self.bool(name : String, &value : T -> Bool?) : Member(T)
          new(name, Arrow::DataType.boolean) { |rows, pool| Arrow::BooleanArray.from_nullable(rows.map { |row| row.nil? ? nil : value.call(row) }, pool: pool).as(Arrow::ColumnArray) }
        end

        def self.list(name : String, &value : T -> Array(String)?) : Member(T)
          new(name, TEXTS) do |rows, pool|
            lists = rows.map { |row| row.nil? ? nil : value.call(row) }
            Arrow::Handles.collect do |handles|
              offsets, validity = CheckpointCodec.offsets(lists, pool).map { |handle| handles.add(handle) }
              items = [] of String?
              lists.each { |list| list.try { |found| items.concat(found) } }
              values = handles.add(Arrow::Utf8ViewArray.from_nullable(items, pool: pool))
              Arrow::ListArray.new(offsets.as(Arrow::AlignedBuffer), values, rows.size, validity.as(Arrow::ValidityBitmap?), 0, TEXTS).as(Arrow::ColumnArray)
            end
          end
        end

        def self.map(name : String, &value : T -> Hash(String, String?) | Hash(String, String) | Nil) : Member(T)
          new(name, MAP) do |rows, pool|
            maps = rows.map { |row| row.nil? ? nil : value.call(row) }
            Arrow::Handles.collect do |handles|
              offsets, validity = CheckpointCodec.offsets(maps, pool).map { |handle| handles.add(handle) }
              keys, values = [] of String?, [] of String?
              maps.each do |map|
                map.try &.each do |k, v|
                  keys << k
                  values << v
                end
              end
              columns = [handles.add(Arrow::Utf8ViewArray.from_nullable(keys, pool: pool)), handles.add(Arrow::Utf8ViewArray.from_nullable(values, pool: pool))].map(&.as(Arrow::ColumnArray))
              entries = Arrow::StructArray.new(["key", "value"], columns, keys.size, nil, Arrow::DataType.struct_type(NestedColumns.children(MAP)))
              Arrow::MapArray.new(offsets.as(Arrow::AlignedBuffer), entries, rows.size, validity.as(Arrow::ValidityBitmap?), 0, MAP).as(Arrow::ColumnArray)
            end
          end
        end

        def self.group(name : String, members : Array(Member(U)), &value : T -> U?) : Member(T) forall U
          new(name, Arrow::DataType.struct_type(members.map(&.field))) do |rows, pool|
            CheckpointCodec.struct_column(rows.map { |row| row.nil? ? nil : value.call(row) }, members, pool)
          end
        end
      end

      # Offsets and validity of rows that are lists or maps.
      protected def offsets(rows : Array, pool : Arrow::MemoryPool) : {Arrow::AlignedBuffer, Arrow::ValidityBitmap?}
        offsets = Arrow::AlignedBuffer.allocate((rows.size.to_i64 + 1) * sizeof(Int32), pool: pool, zero: true)
        at = 0
        rows.each_with_index { |row, i| offsets.as_ptr(Int32)[i + 1] = at += row.try(&.size) || 0 }
        {offsets, rows.any?(Nil) ? Arrow::ValidityBitmap.from_bools(rows.map { |row| !row.nil? }, pool) : nil}
      end

      protected def struct_column(rows : Array(T?), members : Array(Member(T)), pool : Arrow::MemoryPool) : Arrow::ColumnArray forall T
        Arrow::Handles.collect do |handles|
          columns = members.map { |member| handles.add(member.build(rows, pool)).as(Arrow::ColumnArray) }
          validity = handles.add(rows.any?(Nil) ? Arrow::ValidityBitmap.from_bools(rows.map { |row| !row.nil? }, pool) : nil)
          fields = members.map(&.field)
          Arrow::StructArray.new(fields.map(&.name), columns, rows.size, validity, Arrow::DataType.struct_type(fields)).as(Arrow::ColumnArray)
        end
      end

      private VECTOR = [
        Member(DeletionVector).text("storageType", &.storage_type),
        Member(DeletionVector).text("pathOrInlineDv", &.path_or_inline_dv),
        Member(DeletionVector).int("offset", &.offset),
        Member(DeletionVector).int("sizeInBytes", &.size_in_bytes),
        Member(DeletionVector).long("cardinality", &.cardinality),
      ]

      private ADD = [
        Member(AddAction).text("path", &.path),
        Member(AddAction).map("partitionValues", &.partition_values),
        Member(AddAction).long("size", &.size),
        Member(AddAction).long("modificationTime", &.modification_time),
        Member(AddAction).bool("dataChange") { false },
        Member(AddAction).map("tags", &.tags),
        Member(AddAction).group("deletionVector", VECTOR, &.deletion_vector),
        Member(AddAction).long("baseRowId", &.base_row_id),
        Member(AddAction).long("defaultRowCommitVersion", &.default_row_commit_version),
        Member(AddAction).text("clusteringProvider", &.clustering_provider),
      ]

      private REMOVE = [
        Member(RemoveAction).text("path", &.path),
        Member(RemoveAction).long("deletionTimestamp", &.deletion_timestamp),
        Member(RemoveAction).bool("dataChange") { false },
        Member(RemoveAction).bool("extendedFileMetadata") { |remove| !remove.size.nil? },
        Member(RemoveAction).map("partitionValues", &.partition_values),
        Member(RemoveAction).long("size", &.size),
        Member(RemoveAction).group("deletionVector", VECTOR, &.deletion_vector),
        Member(RemoveAction).long("baseRowId", &.base_row_id),
        Member(RemoveAction).long("defaultRowCommitVersion", &.default_row_commit_version),
      ]

      # What a checkpoint records besides the file actions themselves.
      private TXN = [
        Member(TxnAction).text("appId", &.app_id),
        Member(TxnAction).long("version", &.version),
        Member(TxnAction).long("lastUpdated", &.last_updated),
      ]

      private FORMAT = [
        Member(Format).text("provider", &.provider),
        Member(Format).map("options", &.options),
      ]

      private METADATA = [
        Member(MetadataAction).text("id", &.id),
        Member(MetadataAction).text("name", &.name),
        Member(MetadataAction).text("description", &.description),
        Member(MetadataAction).group("format", FORMAT) { |metadata| metadata.format.as(Format?) },
        Member(MetadataAction).text("schemaString", &.schema_string),
        Member(MetadataAction).list("partitionColumns", &.partition_columns),
        Member(MetadataAction).map("configuration", &.configuration),
        Member(MetadataAction).long("createdTime", &.created_time),
      ]

      private PROTOCOL = [
        Member(ProtocolAction).int("minReaderVersion", &.min_reader_version),
        Member(ProtocolAction).int("minWriterVersion", &.min_writer_version),
        Member(ProtocolAction).list("readerFeatures", &.reader_features),
        Member(ProtocolAction).list("writerFeatures", &.writer_features),
      ]

      private DOMAIN = [
        Member(DomainMetadataAction).text("domain", &.domain),
        Member(DomainMetadataAction).text("configuration", &.configuration),
        Member(DomainMetadataAction).bool("removed", &.removed?),
      ]

      # Serializes `actions` as a classic single-file checkpoint, or with `sidecar` as a file
      # that only holds file actions. `stats` controls how file statistics are stored.
      def encode(actions : Array(DeltaAction), codec : Arrow::Parquet::Compression, stats : CheckpointStats = CheckpointStats.new, sidecar : Bool = false, pool : Arrow::MemoryPool = Arrow::MemoryPool.default, page_version : Int32 = 1) : Bytes
        add = ADD.dup
        add << Member(AddAction).text("stats", &.stats) if stats.json?
        stats.fields.each_with_index do |field, i|
          add << Member(AddAction).new(field.name, field.data_type) { |rows, memory| stats.column(i, rows, memory) }
        end
        fields = [group("add", add), group("remove", REMOVE)]
        fields.concat([group("txn", TXN), group("metaData", METADATA), group("protocol", PROTOCOL), group("domainMetadata", DOMAIN)]) unless sidecar
        schema = Arrow::Schema.new(fields)
        io = IO::Memory.new
        options = Arrow::Parquet::WriterOptions.new(compression: codec, data_page_version: page_version, row_group_size: ROW_GROUP_ROWS, page_rows: ROW_GROUP_ROWS, write_page_index: false, store_arrow_schema: false)
        Arrow::Parquet::Writer.open(io, schema, pool, options) do |writer|
          actions.each_slice(ROW_GROUP_ROWS) do |slice|
            columns = [actions_column(slice, add, pool), actions_column(slice, REMOVE, pool)]
            unless sidecar
              columns << actions_column(slice, TXN, pool) << actions_column(slice, METADATA, pool)
              columns << actions_column(slice, PROTOCOL, pool) << actions_column(slice, DOMAIN, pool)
            end
            batch = Arrow::RecordBatch.new(schema, columns, slice.size)
            begin
              writer.write(batch)
            ensure
              batch.release
            end
          end
        end
        io.to_slice
      end

      private def group(name : String, members : Array(Member(T))) : Arrow::Field forall T
        Arrow::Field.new(name, Arrow::DataType.struct_type(members.map(&.field)))
      end

      private def actions_column(actions : Array(DeltaAction), members : Array(Member(T)), pool : Arrow::MemoryPool) : Arrow::ColumnArray forall T
        struct_column(actions.map(&.as?(T)), members, pool)
      end

      # The columns below a struct in one row group, any of which a file may lack.
      private struct Group
        def initialize(@column : Arrow::StructArray?)
        end

        def self.of(batch : Arrow::RecordBatch, name : String) : Group
          new(batch.schema.index_of?(name).try { |i| batch.columns[i].as?(Arrow::StructArray) })
        end

        def null?(i : Int32) : Bool
          (column = @column) ? column.null?(i) : true
        end

        def [](name : String) : Arrow::ColumnArray?
          @column.try { |column| column.field_names.index(name).try { |i| column.children[i] } }
        end

        def group(name : String) : Group
          Group.new(self[name].as?(Arrow::StructArray))
        end
      end

      private ACTIONS = {"txn", "add", "remove", "metaData", "protocol", "sidecar", "domainMetadata"}

      # Decodes the actions of a standard checkpoint (or V2 sidecar) Parquet file.
      def decode(bytes : Bytes, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Array(DeltaAction)
        actions = [] of DeltaAction
        files = [] of DeltaAction
        meta = Arrow::Parquet::Reader.read_metadata_from_bytes(bytes)
        tree = meta.tree.select do |leaf|
          path = leaf.path
          # Parsed statistics are only needed by files without the JSON form.
          path[0] == "action_json" || (ACTIONS.includes?(path[0]) && !(path[0] == "add" && path[1]?.in?(CheckpointStats::PARSED, CheckpointStats::PARTITIONS)) &&
            !(path[0] == "remove" && path[1]? == "tags"))
        end
        names = tree.fields.map(&.name)
        old = names.includes?("action_json")
        unless old || {"add", "sidecar", "metaData"}.any? { |name| names.includes?(name) }
          raise Error.new("Parquet file is not a Delta checkpoint")
        end
        io = IO::Memory.new(bytes, writable: false)
        meta.row_groups.each_index do |index|
          batch = Arrow::Parquet::Reader.read_row_group(io, meta, index, pool: pool, tree: tree)
          begin
            if old
              # Checkpoints written by arrow-delta before the standard schema was adopted.
              lines = batch.columns[batch.schema.index_of("action_json")]
              batch.row_count.times { |i| DeltaAction.parse_line(text(lines, i) || "").try { |action| actions << action } }
              next
            end
            decode_others(batch, actions)
            decode_adds(batch, files) { parsed_statistics(io, meta, index, pool) }
            decode_removes(batch, files)
          ensure
            batch.release
          end
        end
        actions.concat(files)
      rescue ex : Arrow::UnsupportedError | Error
        raise ex
      rescue ex : Arrow::Error | TypeCastError | OverflowError | IndexError | ArgumentError
        raise Error.new("Corrupt Delta checkpoint: #{ex.message}")
      end

      private def parsed_statistics(io : IO, meta : Arrow::Parquet::FileMetaData, index : Int32, pool : Arrow::MemoryPool) : Array(String?)?
        tree = meta.tree.select { |leaf| leaf.path[0] == "add" && leaf.path[1]? == CheckpointStats::PARSED && leaf.unsupported.nil? }
        return if tree.fields.empty?
        batch = Arrow::Parquet::Reader.read_row_group(io, meta, index, pool: pool, tree: tree)
        begin
          column = Group.of(batch, "add")[CheckpointStats::PARSED].as?(Arrow::StructArray) || return
          Array(String?).new(batch.row_count) { |i| CheckpointStats.json(column, i) }
        ensure
          batch.release
        end
      end

      protected def text(column : Arrow::ColumnArray?, i : Int32) : String?
        return if column.nil? || column.null?(i)
        case column
        when Arrow::Utf8ViewArray, Arrow::BinaryViewArray then String.new(column.raw_bytes(i))
        else                                                   raise Error.new("Delta checkpoint has a column of type #{column.data_type} instead of text")
        end
      ensure
        Arrow.keep_alive(column)
      end

      protected def long(column : Arrow::ColumnArray?, i : Int32) : Int64?
        return if column.nil? || column.null?(i)
        case column
        when Arrow::Int64Array                                      then column.values_ptr[i]
        when Arrow::Int32Array                                      then column.values_ptr[i].to_i64
        when Arrow::Int16Array, Arrow::Int8Array, Arrow::UInt8Array then column.values_ptr[i].to_i64
        else                                                             raise Error.new("Delta checkpoint has a column of type #{column.data_type} instead of whole numbers")
        end
      end

      private def flag(column : Arrow::ColumnArray?, i : Int32) : Bool?
        return if column.nil? || column.null?(i)
        column.as(Arrow::BooleanArray).raw_value(i)
      end

      private def texts(column : Arrow::ColumnArray?, i : Int32) : Array(String)?
        return if column.nil? || column.null?(i)
        list = column.as(Arrow::ListArray)
        from, to = list.value_range(i)
        result = Array(String).new(to - from)
        (from...to).each { |at| text(list.values, at).try { |found| result << found } }
        result
      end

      private def map(column : Arrow::ColumnArray?, i : Int32) : PartitionValues?
        return if column.nil? || column.null?(i)
        map = column.as(Arrow::MapArray)
        from, to = map.value_range(i)
        result = PartitionValues.new
        keys, values = map.keys, map.values
        (from...to).each { |at| result[text(keys, at) || raise Error.new("Delta checkpoint has a null key")] = text(values, at) }
        result
      end

      protected def required(value : T?, name : String) : T forall T
        value.nil? ? raise(Error.new("Delta checkpoint has an action without #{name}")) : value
      end

      private def decode_others(batch : Arrow::RecordBatch, actions : Array(DeltaAction)) : Nil
        rows = batch.row_count
        protocol = Group.of(batch, "protocol")
        readers, writers = protocol["minReaderVersion"], protocol["minWriterVersion"]
        reader_features, writer_features = protocol["readerFeatures"], protocol["writerFeatures"]
        each_value(readers, rows) do |i|
          actions << ProtocolAction.new(
            required(long(readers, i), "protocol.minReaderVersion").to_i32, (long(writers, i) || 2_i64).to_i32,
            reader_features: texts(reader_features, i), writer_features: texts(writer_features, i),
          )
        end
        metadata = Group.of(batch, "metaData")
        each_value(metadata["id"], rows) { |i| actions << decode_metadata(metadata, i) }
        txn = Group.of(batch, "txn")
        ids, versions, updated = txn["appId"], txn["version"], txn["lastUpdated"]
        each_value(ids, rows) do |i|
          actions << TxnAction.new(required(text(ids, i), "txn.appId"), required(long(versions, i), "txn.version"), long(updated, i))
        end
        sidecars = Group.of(batch, "sidecar")["path"]
        each_value(sidecars, rows) { |i| actions << SidecarAction.new(required(text(sidecars, i), "sidecar.path")) }
        domain = Group.of(batch, "domainMetadata")
        names, configurations, removed = domain["domain"], domain["configuration"], domain["removed"]
        each_value(names, rows) do |i|
          actions << DomainMetadataAction.new(required(text(names, i), "domainMetadata.domain"), text(configurations, i) || "", flag(removed, i) == true)
        end
      end

      # Yields the rows in which `column` has a value. Most kinds of actions are rare.
      private def each_value(column : Arrow::ColumnArray?, rows : Int32, & : Int32 ->) : Nil
        return if column.nil? || column.null_count == rows
        rows.times { |i| yield i unless column.null?(i) }
      end

      private def decode_metadata(metadata : Group, i : Int32) : MetadataAction
        format = metadata.group("format")
        MetadataAction.new(
          id: required(text(metadata["id"], i), "metaData.id"),
          schema_string: required(text(metadata["schemaString"], i), "metaData.schemaString"),
          format: Format.new(text(format["provider"], i) || "parquet", (map(format["options"], i) || PartitionValues.new).compact),
          name: text(metadata["name"], i),
          description: text(metadata["description"], i),
          partition_columns: texts(metadata["partitionColumns"], i) || [] of String,
          configuration: (map(metadata["configuration"], i) || PartitionValues.new).compact,
          created_time: long(metadata["createdTime"], i),
        )
      end

      private def decode_adds(batch : Arrow::RecordBatch, actions : Array(DeltaAction), & : -> Array(String?)?) : Nil
        add = Group.of(batch, "add")
        paths = add["path"] || return
        sizes = add["size"] || raise Error.new("Delta checkpoint has no add.size column")
        times, stats, tags, partitions = add["modificationTime"], add["stats"], add["tags"], add["partitionValues"]
        row_ids, row_versions, providers = add["baseRowId"], add["defaultRowCommitVersion"], add["clusteringProvider"]
        vectors = Vectors.new(add.group("deletionVector"))
        parsed : Array(String?)? = nil
        looked = false
        batch.row_count.times do |i|
          path = text(paths, i) || next
          statistics = text(stats, i)
          if statistics.nil?
            parsed = yield unless looked
            looked = true
            statistics = parsed.try(&.[i])
          end
          actions << AddAction.new(
            path: path,
            size: required(long(sizes, i), "add.size"),
            modification_time: long(times, i) || 0_i64,
            data_change: false,
            partition_values: map(partitions, i) || PartitionValues.new,
            stats: statistics,
            deletion_vector: vectors[i],
            tags: map(tags, i),
            base_row_id: long(row_ids, i),
            default_row_commit_version: long(row_versions, i),
            clustering_provider: text(providers, i),
          )
        end
      end

      private def decode_removes(batch : Arrow::RecordBatch, actions : Array(DeltaAction)) : Nil
        remove = Group.of(batch, "remove")
        paths = remove["path"] || return
        times, partitions, sizes = remove["deletionTimestamp"], remove["partitionValues"], remove["size"]
        row_ids, row_versions = remove["baseRowId"], remove["defaultRowCommitVersion"]
        vectors = Vectors.new(remove.group("deletionVector"))
        batch.row_count.times do |i|
          path = text(paths, i) || next
          actions << RemoveAction.new(
            path: path,
            deletion_timestamp: long(times, i) || 0_i64,
            data_change: false,
            partition_values: map(partitions, i),
            size: long(sizes, i),
            deletion_vector: vectors[i],
            base_row_id: long(row_ids, i),
            default_row_commit_version: long(row_versions, i),
          )
        end
      end

      private struct Vectors
        @types : Arrow::ColumnArray?
        @payloads : Arrow::ColumnArray?
        @offsets : Arrow::ColumnArray?
        @sizes : Arrow::ColumnArray?
        @cardinalities : Arrow::ColumnArray?

        def initialize(group : Group)
          @types, @payloads = group["storageType"], group["pathOrInlineDv"]
          @offsets, @sizes, @cardinalities = group["offset"], group["sizeInBytes"], group["cardinality"]
        end

        def [](i : Int32) : DeletionVector?
          type = CheckpointCodec.text(@types, i) || return
          DeletionVector.new(
            type,
            CheckpointCodec.required(CheckpointCodec.text(@payloads, i), "deletionVector.pathOrInlineDv"),
            CheckpointCodec.required(CheckpointCodec.long(@sizes, i), "deletionVector.sizeInBytes").to_i32,
            CheckpointCodec.required(CheckpointCodec.long(@cardinalities, i), "deletionVector.cardinality"),
            CheckpointCodec.long(@offsets, i).try(&.to_i32),
          )
        end
      end
    end
  end
end
