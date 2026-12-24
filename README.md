# arrow-delta

Pure-Crystal Arrow-native Delta Lake table format implementation (`Arrow::Delta`) over `ObjectStore`, `Arrow::Parquet`, and `Arrow::Dataset`.

## Features

- **Uniform `Arrow::Dataset` Integration:** `DeltaTable` implements `Arrow::Dataset::WritableTable` (`append`, `append_stream`, `plan_scan`, `scan`, `read_batches`) and `Arrow::Dataset::VersionedTable` (`current_snapshot_id`, `pinned_snapshot_id`, `pinned?`, `at_snapshot`, `as_of`, `snapshot_history`, `refresh`), alongside Delta-specific `at_version`, `overwrite`, `delete`/`remove`, `checkpoint`, `vacuum`, and `stream_changes`.
- **Delta Schema Codec (`Arrow::Delta::DeltaSchemaCodec`):** Lossless encoding/decoding between `Arrow::Schema` and Delta Lake Spark StructType JSON (`metaData.schemaString`).
- **Transaction Log & Actions (`Arrow::Delta::DeltaLog`):** Full `_delta_log` ACID JSON log replay and atomic OCC commits (`ProtocolAction`, `MetadataAction`, `AddAction`, `RemoveAction`, `CommitInfo`) using `ObjectStore#put_if_absent` and `Arrow::Dataset::OCC.retry`.
- **SQL `NULL`-Preserving Partition Values (`Arrow::Delta::PartitionValues`):** Represented as `Hash(String, String?)` (accepting `PartitionValuesInput` on write), distinguishing SQL `NULL` partition values (`nil`) from the literal string `"null"`.
- **Parquet Checkpoints (`DeltaLog#checkpoint`):** Writes `_delta_log/<version>.checkpoint.parquet` and `_last_checkpoint` for fast snapshot reconstruction without replaying history from version 0.
- **Snapshot Time-Travel (`DeltaTable#at_snapshot`, `#at_version`, `#as_of`, `#snapshot_history`, `#refresh`):** Pin reads to any historical Delta version or Unix-millisecond timestamp while continuing to write new versions from unpinned handles.
- **Canonical `Arrow::Predicate` Pruning (`DeltaFilePruner`):** Uses `Arrow::Predicate` (aliased as `Arrow::Delta::FilePredicate`) so a single predicate tree prunes both entire Delta files via partition values / JSON `minValues`/`maxValues`/`nullCount` stats and individual Parquet row groups via min/max + Split-Block Bloom Filters.
- **Shared Error Markers:** `CommitConflictError` mixes in `Arrow::Dataset::ConflictError` and `Arrow::Dataset::AlreadyExistsError`; `VersionNotFoundError` mixes in `Arrow::Dataset::NotFoundError` for uniform cross-format error handling.
- **Arrow-Native Reading & Writing (`DeltaTable`, `Reader`, `Writer`):** Supports `create`, `append`, `append_stream`, `overwrite`, `delete`/`remove`, `vacuum`, positional (`projection:`) and named (`columns:`) projection pushdown, row limits, optional parallel multi-file decoding (`-Dexecution_context`), and bounded/unbounded incremental `Arrow::BatchStream` scans.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-delta:
    github: arrow-cr/arrow-delta
    version: ~> 1.0.0
```

**Native prerequisites:** `libzstd-dev` and `pkg-config` (via `arrow-parquet`).

## Quick Example

```crystal
require "arrow-delta"

pool = Arrow::MemoryPool.new
store = ObjectStore::MemoryObjectStore.new
schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: true),
  Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
])

table = Arrow::Delta::DeltaTable.create(
  store,
  "lake/orders",
  schema,
  partition_columns: ["region"],
)

batch = Arrow::RecordBatch.new(schema, [
  Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
  Arrow::Utf8ViewArray.from_values(["us-east", "us-east"], pool: pool),
  Arrow::Float64Array.from_values([100.0, 250.0], pool: pool),
] of Arrow::ColumnArray)

# PartitionValues is Hash(String, String?) so SQL NULL partitions are preserved as nil
pvals = {"region" => "us-east"} of String => String?
v1 = begin
  table.append([batch], pool: pool, partition_values: pvals)
ensure
  batch.release
end

# Canonical Arrow::Predicate prunes Delta files and Parquet row groups
predicates = [Arrow::Predicate.gte("id", 2_i64)]
batches = table.read_batches(columns: ["id", "amount"], predicates: predicates, pool: pool)
batches.each(&.release)

# VersionedTable time-travel & history
history = table.snapshot_history
pinned = table.at_snapshot(v1)
as_of_view = table.as_of(Time.utc.to_unix_ms)
table.refresh(pool: pool)
```

## Testing

```bash
crystal tool format --check src spec
crystal spec
crystal spec -Dexecution_context
```

## License

MIT
