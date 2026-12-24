require "arrow-array"
require "arrow-select"
require "arrow-predicate"
require "arrow-stats"
require "arrow-parquet"
require "arrow-dataset"
require "object-store"

require "./arrow/delta/errors"
require "./arrow/delta/schema_codec"
require "./arrow/delta/actions"
require "./arrow/delta/stats"
require "./arrow/delta/log"
require "./arrow/delta/reader"

# Top-level namespace for Apache Arrow Crystal libraries.
module Arrow
  # Pure-Crystal Arrow-native Delta Lake table format implementation over
  # `ObjectStore`, `Arrow::Parquet`, and `Arrow::Dataset`.
  #
  # ```
  # require "arrow-delta"
  #
  # pool = Arrow::MemoryPool.new
  # store = ObjectStore::MemoryObjectStore.new
  # schema = Arrow::Schema.new([
  #   Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
  #   Arrow::Field.new("amount", Arrow::DataType.float64, nullable: false),
  # ])
  #
  # table = Arrow::Delta::DeltaTable.create(store, "lake/orders", schema)
  # batch = Arrow::RecordBatch.new(schema, [
  #   Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
  #   Arrow::Float64Array.from_values([50.0, 250.0], pool: pool),
  # ] of Arrow::ColumnArray)
  # begin
  #   table.append([batch], pool: pool)
  # ensure
  #   batch.release
  # end
  #
  # batches = table.read_batches(
  #   columns: ["id", "amount"],
  #   predicates: [Arrow::Predicate.gt("amount", 100.0)],
  #   pool: pool,
  # )
  # batches.each(&.release)
  # ```
  module Delta
    # Semantic version string of the `arrow-delta` shard.
    VERSION = "1.0.0"
  end
end
