# arrow-delta

Pure-Crystal Arrow-native Delta Lake table format implementation (`Arrow::Delta`) over `ObjectStore`, `Arrow::Parquet`, and `Arrow::Dataset`.

## Features

- **Uniform `Arrow::Dataset` Integration:** `DeltaTable` implements `Arrow::Dataset::WritableTable` (`append`, `append_stream`, `plan_scan`, `scan`, `read_batches`) and `Arrow::Dataset::VersionedTable` (`current_snapshot_id`, `pinned_snapshot_id`, `pinned?`, `at_snapshot`, `as_of`, `snapshot_history`, `refresh`), alongside Delta-specific `at_version`, `overwrite`, `delete`/`remove`, `checkpoint`, `vacuum`, and `stream_changes`.
- **Delta Schema Codec (`Arrow::Delta::DeltaSchemaCodec`):** Lossless encoding/decoding between `Arrow::Schema` and Delta Lake Spark StructType JSON (`metaData.schemaString`).
- **Transaction Log & Actions (`Arrow::Delta::DeltaLog`):** Full `_delta_log` ACID JSON log replay and atomic OCC commits (`ProtocolAction`, `MetadataAction`, `AddAction`, `RemoveAction`, `CommitInfo`) using `ObjectStore#put_if_absent` and `Arrow::Dataset::OCC.retry`.
- **SQL `NULL`-Preserving Partition Values (`Arrow::Delta::PartitionValues`):** Represented as `Hash(String, String?)` (accepting `PartitionValuesInput` on write), distinguishing SQL `NULL` partition values (`nil`) from the literal string `"null"`.
- **Parquet Checkpoints (`DeltaLog#checkpoint`):** Writes a checkpoint and `_last_checkpoint`, so that opening a table reads only the commits after it. The names of up to 2000 later versions (on local disks, of all) are listed to notice missing commits.
- **Snapshot Time-Travel (`DeltaTable#at_snapshot`, `#at_version`, `#as_of`, `#snapshot_history`, `#refresh`):** Pin reads to any historical Delta version or Unix-millisecond timestamp while continuing to write new versions from unpinned handles.
- **Canonical `Arrow::Predicate` Pruning (`DeltaFilePruner`):** Uses `Arrow::Predicate` (aliased as `Arrow::Delta::FilePredicate`) so a single predicate tree prunes both entire Delta files via partition values / JSON `minValues`/`maxValues`/`nullCount` stats and individual Parquet row groups via min/max + Split-Block Bloom Filters.
- **Shared Error Markers:** `CommitConflictError` mixes in `Arrow::Dataset::ConflictError` and `Arrow::Dataset::AlreadyExistsError`; `VersionNotFoundError` mixes in `Arrow::Dataset::NotFoundError` for uniform cross-format error handling.
- **Arrow-Native Reading & Writing (`DeltaTable`, `Reader`, `Writer`):** Supports `create`, `append`, `append_stream`, `overwrite`, `delete`/`remove`, `vacuum`, positional (`projection:`) and named (`columns:`) projection pushdown, row limits, optional parallel multi-file decoding (`-Dexecution_context`), and bounded/unbounded incremental `Arrow::BatchStream` scans.

- **Row-Level Changes:** `delete_where`, `update`, and `merge` by SQL conditions, rewriting files or writing deletion vectors.
- **Maintenance:** `optimize`, `restore`, `vacuum`, `checkpoint`, and `DeltaLog#compact_log`; `change_feed` reads the change data feed.
- **Schema Changes:** `add_columns`, `rename_column`, `drop_columns`, `change_column_type`, `add_constraint`, `set_column_default`, `set_properties`. Dotted paths name what is inside of a column, as in `rename_column("address.zip", "code")`; `add_columns(fields, to: "address")` adds fields to a struct.

## Compatibility

Checked in both directions against Spark 4.3 with Delta 4.5, delta-rs, and DuckDB, as far as those support a feature.

| Feature | Support |
| :--- | :--- |
| Checkpoints | Single-file, multi-part, and V2 checkpoints are read; single-file or V2 ones (`delta.checkpointPolicy`) written, with JSON or typed statistics |
| Log compactions | Read; written by `DeltaLog#compact_log` |
| Deletion vectors | Read; written in files or inline, only when `delta.enableDeletionVectors` is `true` |
| Nested columns | Structs, arrays, and maps of any nesting are read and written, with statistics for the fields of structs. Predicates, constraints, updates, and schema changes reach into them |
| Column mapping | `name` and `id` mode are read and written at every level; renaming and dropping columns. In `id` mode, data files without field IDs are refused, as the protocol demands |
| Constraints, invariants, generated, identity, and default columns | Evaluated and enforced on every write; see [SQL expressions](#sql-expressions) |
| Change data feed, row tracking, in-commit timestamps | Read and written; no row IDs are assigned while `delta.rowTrackingSuspended` is `true` |
| Type widening | Read and written; `change_column_type` widens columns and what is inside of them |
| `variantType`, `variantShredding` | Read and written; values are shredded when `delta.enableVariantShredding` is set |
| `icebergCompatV1`, `icebergCompatV2`, `materializePartitionColumns` | Written by their rules; whatever would break these is refused. Delta's UniForm converts such tables to Iceberg, and pyiceberg then reads what Spark does. This library does not write the Iceberg metadata itself |
| Clustering | `optimize` orders rows along a Hilbert curve through the clustering columns, and leaves files alone that another engine has clustered |
| `appendOnly`, `vacuumProtocolCheck`, `checkpointProtection` | Obeyed |
| Catalog-managed tables | Refused: the protocol demands that they are read and written through their catalog |
| Unknown features | Refused with an error |

- `append` and `overwrite` split batches by the table's partition columns and percent-encode partition directories.
- Delta stores microseconds. Nanosecond timestamps are converted when written, or refused if that would lose digits.
- INT96 timestamps, which Spark writes by default, are read.
- Delta has no unsigned integers, durations, or binary values of fixed size. Such columns are declared as the closest type of
  Delta, for example `short` for `UInt8`, and read back as what they were. Other engines may write to these columns; a value
  of theirs that does not fit raises an error. `UInt64` values above `Int64::MAX` cannot be written.
- Tombstones and transaction identifiers survive checkpoints until they expire.
- A checkpoint is written every `delta.checkpointInterval` versions, by default 100. Set the property to `0` to turn that off.
- Old log files stay until `DeltaLog#clean_up_log` is called. It deletes what no version of the last `delta.logRetentionDuration`
  (default 30 days) needs, and nothing unless a readable checkpoint covers it. Older versions can no longer be opened then.
- `vacuum` keeps removed files for `delta.deletedFileRetentionDuration`, by default 7 days, unless told otherwise.
  It leaves other Delta tables below the table's directory alone.
- Files are written with `delta.parquet.compression.codec` and `delta.parquet.format.version`, unless `options` are given.
- `as_of` goes by in-commit timestamps from the version on that has these enabled, before that by the time in the commit or
  of its file. Where clocks went backwards, a commit counts as one millisecond after the one before. A time after the latest
  commit gives the latest version, for which Spark raises an error.

### Row-Level Changes

```crystal
table.delete_where("status = 'cancelled' OR amount IS NULL", pool: pool).deleted
table.update({"amount" => "amount * 1.1"}, where: "region = 'eu'", pool: pool)

table.merge(updates, on: "target.id = source.id", pool: pool) do |merge|
  merge.when_matched_delete("source.deleted")
  merge.when_matched_update_all
  merge.when_not_matched_insert_all("NOT source.deleted")
  merge.when_not_matched_by_source_update({"stale" => "true"})
end
```

Conditions are SQL strings or an `Arrow::Predicate`. The source of a merge is held in memory.

### Concurrent Writers

Commits are atomic if the store's `put_if_absent` is. When a request fails in a way that leaves its outcome open, the commit
file is read back, so that retries neither lose nor repeat a commit. If the outcome cannot be learned, `CommitOutcomeUnknownError`
is raised, and data files stay in place. Once a change is committed, a handle that fails to reload the table does not raise, but
keeps its snapshot until the next change or `refresh`.

An operation that lost a race is moved on top of the other commits if those do not touch what it read. Otherwise it runs again,
up to `max_retries` times (default 10; 0 for `append`, `overwrite`, and `remove`), and then raises
`ConcurrentModificationError`. `delta.isolationLevel` chooses between `Serializable` and `WriteSerializable`.

### SQL Expressions

Conditions and stored table expressions follow Spark's ANSI semantics: literals including dates and timestamps, arithmetic,
comparison, `AND`, `OR`, `NOT`, `IS NULL`, `IN`, `BETWEEN`, `LIKE`, `RLIKE`, `CASE`, `CAST`, and common string, number, and date
functions. Nested values are reached by `address.city`, `tags[0]`, or `prices['eur']`, and functions such as `size`, `transform`,
`filter`, `exists`, `aggregate`, `map_keys`, `named_struct`, and `variant_get` work on them, with lambdas like `x -> x > 1`.
An expression outside this subset raises `ExpressionError`, which names it; nothing is written then.

As in Spark, `DIV` takes integers and decimals only, numbers do not cast to `TIMESTAMP_NTZ`, decimals keep Spark's precision and scale,
overflow is an error, and `expr::type` is short for `CAST`. Strings compare by their UTF-8 bytes;
tables with other collations (feature `collations`) can be read, but not written.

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
crystal spec --release -Darrow_gc_stress # finds buffers used after they were garbage-collected
```

## License

MIT
