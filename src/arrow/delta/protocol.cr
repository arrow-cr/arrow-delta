require "arrow-dataset"
require "./errors"
require "./actions"
require "./nested_columns"

module Arrow
  module Delta
    # :nodoc:
    # Table feature gate: refuses tables whose protocol needs capabilities this
    # library does not implement, instead of silently misreading or corrupting them.
    module ProtocolSupport
      extend self

      APPEND_ONLY         = "appendOnly"
      INVARIANTS          = "invariants"
      CHECK_CONSTRAINTS   = "checkConstraints"
      CHANGE_DATA_FEED    = "changeDataFeed"
      GENERATED_COLUMNS   = "generatedColumns"
      IDENTITY_COLUMNS    = "identityColumns"
      COLUMN_MAPPING      = "columnMapping"
      DELETION_VECTORS    = "deletionVectors"
      TIMESTAMP_NTZ       = "timestampNtz"
      V2_CHECKPOINT       = "v2Checkpoint"
      ROW_TRACKING        = "rowTracking"
      DOMAIN_METADATA     = "domainMetadata"
      IN_COMMIT_TIMESTAMP = "inCommitTimestamp"
      COLUMN_DEFAULTS     = "allowColumnDefaults"
      TYPE_WIDENING       = "typeWidening"
      CLUSTERING          = "clustering"
      VACUUM_CHECK        = "vacuumProtocolCheck"
      VARIANT             = "variantType"
      VARIANT_SHREDDING   = "variantShredding"
      ICEBERG_V1          = "icebergCompatV1"
      ICEBERG_V2          = "icebergCompatV2"
      MATERIALIZED        = "materializePartitionColumns"
      # Restricts `DeltaLog#clean_up_log`.
      CHECKPOINT_PROTECTION = "checkpointProtection"
      # Tables whose commits a catalog decides on, under the final and the earlier name.
      CATALOG_MANAGED = {"catalogManaged", "catalogOwned-preview"}

      # Features that readers have to know about, with the reader version of legacy ones.
      READER_FEATURES = Set{
        COLUMN_MAPPING, DELETION_VECTORS, TIMESTAMP_NTZ, V2_CHECKPOINT, VACUUM_CHECK, TYPE_WIDENING, "typeWidening-preview",
        VARIANT, "variantType-preview", VARIANT_SHREDDING, "variantShredding-preview",
      }

      WRITER_FEATURES = READER_FEATURES + Set{
        APPEND_ONLY, INVARIANTS, CHECK_CONSTRAINTS, CHANGE_DATA_FEED, GENERATED_COLUMNS, IDENTITY_COLUMNS,
        ROW_TRACKING, DOMAIN_METADATA, IN_COMMIT_TIMESTAMP, COLUMN_DEFAULTS, CLUSTERING,
        ICEBERG_V1, ICEBERG_V2, MATERIALIZED,
        CHECKPOINT_PROTECTION,
      }

      # Writer version that implies each legacy feature.
      LEGACY = {
        APPEND_ONLY       => 2,
        INVARIANTS        => 2,
        CHECK_CONSTRAINTS => 3,
        CHANGE_DATA_FEED  => 4,
        GENERATED_COLUMNS => 4,
        COLUMN_MAPPING    => 5,
        IDENTITY_COLUMNS  => 6,
      }

      FEATURE_PREFIX = "delta.feature."

      def ensure_readable!(protocol : ProtocolAction?, metadata : MetadataAction?) : Nil
        if pr = protocol
          ensure_not_managed!(pr)
          case pr.min_reader_version
          when ..2 # core reader features only
          when 3 then refuse("reader", (pr.reader_features || [] of String).reject { |f| READER_FEATURES.includes?(f) })
          else        raise Arrow::UnsupportedError.new("Delta table requires reader version #{pr.min_reader_version}; at most 3 is supported")
          end
        end
        case mode = metadata.try(&.configuration["delta.columnMapping.mode"]?)
        when nil, "none", "name", "id"
        else raise Arrow::UnsupportedError.new("Delta column mapping mode #{mode.inspect} is not supported")
        end
      end

      # Only the catalog knows which commits such a table has, so its files alone neither tell
      # the latest version nor may be added to.
      private def ensure_not_managed!(protocol : ProtocolAction) : Nil
        named = [protocol.reader_features, protocol.writer_features].compact.flatten
        feature = CATALOG_MANAGED.find { |name| named.includes?(name) } || return
        raise Arrow::UnsupportedError.new(
          "Delta table is managed by a catalog (table feature #{feature}) and cannot be accessed by its path: readers must discover it " \
          "through that catalog and ask it for ratified commits, and writers must not commit to the file system " \
          "(Delta protocol, \"Reader Requirements\" and \"Writer Requirements for Catalog-managed tables\")")
      end

      def ensure_writable!(protocol : ProtocolAction?, metadata : MetadataAction?) : Nil
        ensure_readable!(protocol, metadata)
        pr = protocol || return
        case pr.min_writer_version
        when ..6 # legacy features are checked against the metadata when data is added
        when 7 then refuse("writer", (pr.writer_features || [] of String).reject { |f| WRITER_FEATURES.includes?(f) })
        else        raise Arrow::UnsupportedError.new("Delta table requires writer version #{pr.min_writer_version}; at most 7 is supported")
        end
      end

      # Rejects removing rows from tables marked `delta.appendOnly`.
      def ensure_removable!(protocol : ProtocolAction?, metadata : MetadataAction?) : Nil
        ensure_writable!(protocol, metadata)
        if metadata.try(&.enabled?("delta.appendOnly"))
          raise Error.new("Delta table is append-only (delta.appendOnly = true)")
        end
      end

      # Writer features in effect under `protocol`.
      def features(protocol : ProtocolAction?) : Set(String)
        return Set(String).new unless protocol
        if protocol.min_writer_version >= 7
          result = (protocol.writer_features || [] of String).to_set
          result.concat(protocol.reader_features || [] of String)
        else
          result = Set(String).new
          LEGACY.each { |name, version| result << name if version <= protocol.min_writer_version }
        end
        result
      end

      def feature?(protocol : ProtocolAction?, name : String) : Bool
        features(protocol).includes?(name)
      end

      # Features that a table with `schema` and `configuration` has to support.
      def required(schema : Arrow::Schema, configuration : Hash(String, String)) : Set(String)
        needed = Set(String).new
        configuration.each do |key, value|
          if key.starts_with?(FEATURE_PREFIX)
            unless value.downcase.in?("supported", "enabled")
              raise Error.new("Table property #{key} must be \"supported\", got #{value.inspect}")
            end
            needed << key.lchop(FEATURE_PREFIX)
          elsif key.starts_with?("delta.constraints.")
            needed << CHECK_CONSTRAINTS
          end
        end
        {
          "delta.enableChangeDataFeed"     => CHANGE_DATA_FEED,
          "delta.enableDeletionVectors"    => DELETION_VECTORS,
          "delta.enableRowTracking"        => ROW_TRACKING,
          "delta.enableInCommitTimestamps" => IN_COMMIT_TIMESTAMP,
          "delta.enableTypeWidening"       => TYPE_WIDENING,
          "delta.appendOnly"               => APPEND_ONLY,
          "delta.enableVariantShredding"   => VARIANT_SHREDDING,
          "delta.enableIcebergCompatV1"    => ICEBERG_V1,
          "delta.enableIcebergCompatV2"    => ICEBERG_V2,
        }.each { |key, feature| needed << feature if configuration[key]?.try(&.downcase) == "true" }
        needed << V2_CHECKPOINT if configuration["delta.checkpointPolicy"]? == "v2"
        needed << COLUMN_MAPPING unless configuration["delta.columnMapping.mode"]?.in?(nil, "none")
        schema.fields.each do |field|
          NestedColumns.any?(field) do |inner|
            needed << TIMESTAMP_NTZ if inner.data_type.kind.timestamp? && inner.data_type.timezone.nil?
            needed << VARIANT if DeltaSchemaCodec.variant?(inner)
            false
          end
          next unless metadata = field.metadata
          needed << INVARIANTS if metadata.has_key?("delta.invariants")
          needed << GENERATED_COLUMNS if metadata.has_key?("delta.generationExpression")
          needed << IDENTITY_COLUMNS if metadata.has_key?("delta.identity.start")
          needed << COLUMN_DEFAULTS if metadata.has_key?("CURRENT_DEFAULT")
        end
        needed << VARIANT if needed.includes?(VARIANT_SHREDDING)
        needed << DOMAIN_METADATA if needed.includes?(ROW_TRACKING) || needed.includes?(CLUSTERING)
        if feature = CATALOG_MANAGED.find { |name| needed.includes?(name) }
          raise Arrow::UnsupportedError.new("Table feature #{feature} cannot be enabled: only a catalog can create the tables that it manages (Delta protocol, \"Creating and Dropping Catalog-managed Tables\")")
        end
        unknown = needed.reject { |f| WRITER_FEATURES.includes?(f) }
        refuse("writer", unknown)
        needed
      end

      # Which version of Iceberg compatibility is on, or 0.
      def iceberg_version(protocol : ProtocolAction?, metadata : MetadataAction) : Int32
        return 0 unless metadata.enabled?("delta.enableIcebergCompatV1") || metadata.enabled?("delta.enableIcebergCompatV2")
        names = features(protocol)
        return 2 if metadata.enabled?("delta.enableIcebergCompatV2") && names.includes?(ICEBERG_V2)
        metadata.enabled?("delta.enableIcebergCompatV1") && names.includes?(ICEBERG_V1) ? 1 : 0
      end

      # Whether data files have to hold their partition values as well.
      def materializes_partitions?(protocol : ProtocolAction?, metadata : MetadataAction) : Bool
        metadata.enabled?("delta.writePartitionColumnsToParquet") || iceberg_version(protocol, metadata) > 0 || feature?(protocol, MATERIALIZED)
      end

      # Raises if a table in the state given by `protocol` and `metadata` breaks a rule for the
      # features that it uses. To be called whenever one of these changes.
      def ensure_consistent!(protocol : ProtocolAction, metadata : MetadataAction) : Nil
        schema = metadata.schema
        metadata.partition_columns.each do |name|
          field = schema.field(name)
          if field.data_type.nested? || field.data_type.null?
            raise Arrow::UnsupportedError.new("Delta tables cannot be partitioned by #{name.inspect}, whose type is #{DeltaSchemaCodec.variant?(field) ? "variant" : field.data_type}")
          end
        end
        schema.fields.each do |field|
          next unless DeltaSchemaCodec.variant?(field) && field.metadata.try(&.has_key?("delta.generationExpression"))
          raise Arrow::SchemaError.new("Generated column #{field.name.inspect} cannot be a variant")
        end
        if metadata.enabled?("delta.enableRowTracking") && metadata.enabled?("delta.rowTrackingSuspended")
          raise Error.new("delta.enableRowTracking and delta.rowTrackingSuspended cannot both be \"true\"")
        end
        version = iceberg_version(protocol, metadata)
        ensure_iceberg_compatible!(version, protocol, metadata, schema) if version > 0
      end

      # "Writer Requirements for IcebergCompatV1" and "V2".
      private def ensure_iceberg_compatible!(version : Int32, protocol : ProtocolAction, metadata : MetadataAction, schema : Arrow::Schema) : Nil
        refused = ->(why : String) { raise Error.new("Delta table with #{version == 1 ? ICEBERG_V1 : ICEBERG_V2} #{why}") }
        if metadata.enabled?("delta.enableIcebergCompatV1") && metadata.enabled?("delta.enableIcebergCompatV2")
          raise Error.new("Delta table cannot have both #{ICEBERG_V1} and #{ICEBERG_V2} enabled")
        end
        refused.call("needs column mapping; set delta.columnMapping.mode to \"name\" or \"id\"") unless metadata.column_mapping?
        if version == 1 && feature?(protocol, DELETION_VECTORS)
          refused.call("must not support deletion vectors")
        elsif metadata.enabled?("delta.enableDeletionVectors")
          refused.call("must not have deletion vectors enabled")
        end
        schema.fields.each do |field|
          NestedColumns.any?(field) do |inner|
            type = inner.data_type
            refused.call("cannot hold column #{field.name.inspect}: void is not allowed") if type.null?
            refused.call("cannot hold column #{field.name.inspect}: variant is not allowed") if DeltaSchemaCodec.variant?(inner)
            refused.call("cannot hold column #{field.name.inspect}: arrays and maps are not allowed") if version == 1 && (type.list_like? || type.map?)
            inner.metadata.try(&.[TableSchema::TYPE_CHANGES]?).try do |json|
              each_type_change(json) do |from, to|
                next if iceberg_change?(from, to)
                refused.call("cannot hold column #{field.name.inspect}, whose type was changed from #{from} to #{to}: Iceberg does not have that change")
              end
            end
            false
          end
        end
      end

      # Whether Iceberg V2 lets a column change from one type to another.
      def iceberg_change?(from : Arrow::DataType, to : Arrow::DataType) : Bool
        # Iceberg stores all whole numbers of up to 32 bits alike.
        return true if from.signed_int? && to.signed_int?
        !from.kind.date32? && Arrow::Dataset::SchemaEvolution.can_widen?(from, to, :iceberg)
      end

      private def each_type_change(json : String, & : Arrow::DataType, Arrow::DataType ->) : Nil
        JSON.parse(json).as_a.each do |change|
          yield DeltaSchemaCodec.primitive_type(change["fromType"].as_s), DeltaSchemaCodec.primitive_type(change["toType"].as_s)
        end
      rescue ex : JSON::ParseException | KeyError | TypeCastError
        raise Error.new("Delta type change metadata is malformed: #{ex.message}")
      end

      # Smallest protocol supporting `needed` besides everything `base` supports, or
      # `nil` when `base` suffices. New tables start from versions 1 and 2.
      def upgrade(base : ProtocolAction?, needed : Set(String)) : ProtocolAction?
        current = base || ProtocolAction.new(1, 2)
        supported = features(current)
        return base ? nil : current if needed.all? { |f| supported.includes?(f) }
        all = supported + needed
        if current.min_writer_version < 7 && needed.all? { |f| LEGACY.has_key?(f) }
          writer = Math.max(current.min_writer_version, needed.max_of { |f| LEGACY[f] })
          return ProtocolAction.new(Math.max(current.min_reader_version, needed.includes?(COLUMN_MAPPING) ? 2 : 1), writer)
        end
        readers = all.select { |f| READER_FEATURES.includes?(f) }
        # Column mapping alone is a legacy feature of reader version 2.
        if current.min_reader_version < 3 && readers.all?(COLUMN_MAPPING)
          return ProtocolAction.new(readers.empty? ? current.min_reader_version : 2, 7, writer_features: ordered(all))
        end
        ProtocolAction.new(3, 7, reader_features: readers.to_a, writer_features: ordered(all))
      end

      # Newly added features first, as other writers do.
      private def ordered(features : Set(String)) : Array(String)
        basic, added = features.partition(&.in?(APPEND_ONLY, INVARIANTS))
        added + basic
      end

      # Minimum protocol able to represent `schema`.
      def for_schema(schema : Arrow::Schema, configuration : Hash(String, String) = {} of String => String) : ProtocolAction
        upgrade(nil, required(schema, configuration)) || ProtocolAction.new(1, 2)
      end

      private def refuse(kind : String, features : Array(String)) : Nil
        return if features.empty?
        raise Arrow::UnsupportedError.new("Delta table requires unsupported #{kind} features: #{features.join(", ")}")
      end
    end
  end
end
