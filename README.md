# arrow-delta

Pure-Crystal Arrow-native Delta Lake table format implementation (`Arrow::Delta`) over `ObjectStore` and `Arrow::Parquet`.

## Features

- **Delta Schema Codec (`Arrow::Delta::DeltaSchemaCodec`):** Lossless encoding/decoding between `Arrow::Schema` and Delta Lake Spark StructType JSON (`metaData.schemaString`).
- **Transaction Log & Actions (`Arrow::Delta::DeltaLog`):** Full `_delta_log` ACID JSON log replay and atomic OCC commits (`ProtocolAction`, `MetadataAction`, `AddAction`, `RemoveAction`, `CommitInfo`) using `ObjectStore#put_if_absent`.
- **Parquet Checkpoints (`DeltaLog#checkpoint`):** Writes `_delta_log/<version>.checkpoint.parquet` and `_last_checkpoint` for fast snapshot reconstruction without replaying history from version 0.
- **Snapshot Time-Travel (`DeltaTable#at_version` / `DeltaLog#snapshot`):** Pin reads to any historical Delta version while continuing to write new versions.
- **Partition & Stats File Pruning (`Arrow::Delta::FilePredicate` / `DeltaFilePruner`):** Reuses `Arrow::Parquet::RowGroupPredicate` so a single predicate tree prunes both entire Delta files via partition values / JSON `minValues`/`maxValues` stats and individual Parquet row groups via min/max + Split-Block Bloom Filters.
- **Arrow-Native Reading & Writing (`DeltaTable`, `Reader`, `Writer`):** Supports `create`, `append`, `append_stream`, `overwrite`, `delete`/`remove`, `vacuum`, projection pushdown, row limits, optional parallel multi-file decoding (`-Dexecution_context`), and bounded/unbounded incremental `Arrow::BatchStream` scans.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  arrow-delta:
    github: arrow-cr/arrow-delta
    branch: main
```

**Native prerequisites:** `libzstd-dev` and `pkg-config` (via `arrow-parquet`).

## Quick Example

```crystal
require "arrow-delta"

pool = Arrow::MemoryPool.new
store = ObjectStore::MemoryObjectStore.new
schema = Arrow::Schema.new([
  Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: false),
  Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
])

table = Arrow::Delta::DeltaTable.create(store, "lake/orders", schema)

batch = Arrow::RecordBatch.new(schema, [
  Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
  Arrow::Utf8ViewArray.from_values(["us-east", "eu-west"], pool: pool),
  Arrow::Float64Array.from_values([100.0, 250.0], pool: pool),
] of Arrow::ColumnArray)

table.append([batch], pool: pool)
batch.release

predicates = [Arrow::Delta::FilePredicate.gte("id", 2_i64)]
batches = table.read_all(projection: [0, 2], predicates: predicates, pool: pool)
batches.each(&.release)
```

## Testing

```bash
crystal tool format --check src spec
crystal spec
crystal spec -Dexecution_context
```
