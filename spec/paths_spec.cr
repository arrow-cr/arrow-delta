require "./spec_helper"
require "./support/faulty_store"
require "./support/failing_store"
require "file_utils"

private module PathHelpers
  extend self
  alias D = Arrow::Delta

  FIELDS = [TableHelpers.int("k"), TableHelpers.text("p")]
  ROWS   = %w[1|a 2|A 3|x\ y/%20 4|é]

  def with_directory(&)
    dir = File.join(Dir.tempdir, "delta_paths_#{UUID.random}")
    Dir.mkdir_p(dir)
    yield File.realpath(dir)
  ensure
    FileUtils.rm_rf(dir) if dir
  end

  def create(store, path : String, pool, partitioned = true) : D::DeltaTable
    table = D::DeltaTable.create(store, path, Arrow::Schema.new(FIELDS), partition_columns: partitioned ? ["p"] : [] of String, pool: pool)
    TableHelpers.append(table, FIELDS, [[1, "a"], [2, "A"], [3, "x y/%20"], [4, "é"]], pool)
    table
  end

  def rows(store, path : String, pool) : Array(String)
    TableHelpers.rows(D::DeltaTable.open(store, path, pool: pool), pool)
  end

  # Names the only file of a new table in another way.
  def rename(store, table : D::DeltaTable, name : String, pool) : Nil
    path = table.log.commit_path(1_i64)
    text = String.new(store.get(path))
    store.put(path, text.sub(table.active_files.first.path, name).to_slice)
  end
end

# Remote store that leaves out leading slashes, as HTTP drivers do.
private class SlashlessStore < FailingStore
  def list(prefix : String = "") : Array(String)
    super(prefix.lstrip('/'))
  end

  {% for name in %w[get get_if_exists exists? delete head head_size] %}
    def {{ name.id }}(path : String)
      super(path.lstrip('/'))
    end
  {% end %}

  def put_if_absent(path : String, data : Bytes) : Bool
    super(path.lstrip('/'), data)
  end

  def put(path : String, data : Bytes) : Nil
    super(path.lstrip('/'), data)
  end

  def get_range(path : String, offset : Int64, length : Int64) : Bytes
    super(path.lstrip('/'), offset, length)
  end
end

# Local disk that fails when a commit is written, and from then on.
private class BrokenDisk < ObjectStore::LocalObjectStore
  @broken = false

  def put_if_absent(path : String, data : Bytes) : Bool
    return super unless path.ends_with?(".json")
    @broken = true
    raise File::Error.new("Input/output error", file: path)
  end

  def get_if_exists(path : String) : Bytes?
    raise File::Error.new("Input/output error", file: path) if @broken
    super
  end
end

describe "Paths of Delta tables" do
  ["t", "t/", "./t", "t/.", "a//t", "a/./t", "x y/ü%20#?", "t ", "", ".", "_delta_log/t", "p=a/p=a"].each do |path|
    it "keeps live files and removes others of a local table at #{path.inspect}" do
      PathHelpers.with_directory do |dir|
        with_checked_pool do |pool|
          store = ObjectStore::LocalObjectStore.new(root: dir)
          PathHelpers.create(store, path, pool)
          store.put("outside.parquet", Bytes[1]) unless path.in?("", ".")
          stray = Path[dir, path, "p=a", "stray.parquet"].normalize.to_s
          Dir.mkdir_p(File.dirname(stray))
          File.write(stray, "x")
          Arrow::Delta::DeltaTable.open(store, path, pool: pool).vacuum(retention: 0.seconds, pool: pool).size.should eq(1)
          File.exists?(stray).should be_false
          PathHelpers.rows(store, path, pool).should eq(PathHelpers::ROWS)
          store.exists?("outside.parquet").should be_true unless path.in?("", ".")
        end
      end
    end
  end

  it "knows a local table by its absolute path" do
    PathHelpers.with_directory do |dir|
      with_checked_pool do |pool|
        {dir, "/", ""}.each_with_index do |root, i|
          store = ObjectStore::LocalObjectStore.new(root: root)
          table = PathHelpers.create(store, "#{dir}//t#{i}", pool)
          table.vacuum(retention: 0.seconds, pool: pool).should be_empty
          PathHelpers.rows(store, "#{dir}/t#{i}", pool).should eq(PathHelpers::ROWS)
        end
      end
    end
  end

  it "keeps live files if the store leaves out a leading slash" do
    with_checked_pool do |pool|
      store = SlashlessStore.new(ObjectStore::MemoryObjectStore.new)
      table = PathHelpers.create(store, "/lake/t", pool)
      store.put("lake/t/stray.parquet", Bytes[1])
      table.vacuum(retention: 0.seconds, pool: pool).should eq(["stray.parquet"])
      PathHelpers.rows(store, "/lake/t", pool).should eq(PathHelpers::ROWS)
    end
  end

  it "vacuums nothing if the listing knows none of the live files" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      table = PathHelpers.create(store, "t", pool)
      store.put("t/stray.parquet", Bytes[1])
      table.active_files.each { |add| store.delete(table.log.data_file_path(add.path)) }
      expect_raises(Arrow::Delta::Error, /Nothing was vacuumed/) { table.vacuum(retention: 0.seconds, pool: pool) }
      store.exists?("t/stray.parquet").should be_true
    end
  end

  it "leaves other tables below its own directory alone" do
    with_checked_pool do |pool|
      store = ObjectStore::MemoryObjectStore.new
      outer = PathHelpers.create(store, "t", pool)
      PathHelpers.create(store, "t/inner", pool)
      PathHelpers.create(store, "t2", pool)
      outer.vacuum(retention: 0.seconds, pool: pool).should be_empty
      {"t", "t/inner", "t2"}.each { |path| PathHelpers.rows(store, path, pool).should eq(PathHelpers::ROWS) }
    end
  end

  {"a/../b.parquet" => "t/b.parquet", "./b.parquet" => "t/b.parquet", "a//b.parquet" => "t/a/b.parquet",
   "../u/b.parquet" => "u/b.parquet", "a%2F..%2Fb.parquet" => "t/b.parquet", "c%3A/b.parquet" => "t/c:/b.parquet",
   ".hidden.parquet" => "t/.hidden.parquet", "a/..b.parquet" => "t/a/..b.parquet"}.each do |name, place|
    it "finds #{name} as other engines do" do
      PathHelpers.with_directory do |dir|
        with_checked_pool do |pool|
          {ObjectStore::MemoryObjectStore.new, ObjectStore::LocalObjectStore.new(root: dir)}.each do |store|
            table = PathHelpers.create(store, "t", pool, partitioned: false)
            data = store.get(table.log.data_file_path(table.active_files.first.path))
            store.delete(table.log.data_file_path(table.active_files.first.path))
            store.put(place, data)
            PathHelpers.rename(store, table, name, pool)
            table = Arrow::Delta::DeltaTable.open(store, "t", pool: pool)
            table.log.data_file_path(table.active_files.first.path).should eq(place)
            table.vacuum(retention: 0.seconds, pool: pool).should be_empty
            TableHelpers.rows(table, pool).should eq(PathHelpers::ROWS)
          end
        end
      end
    end
  end

  it "refuses paths that leave the store" do
    log = Arrow::Delta::DeltaLog.new(ObjectStore::MemoryObjectStore.new, "a/t")
    log.data_file_path("../../b.parquet").should eq("b.parquet")
    {"../../../b.parquet", "x/../../../../b.parquet", "%2E%2E/../../b.parquet"}.each do |name|
      expect_raises(Arrow::UnsupportedError, /outside the object store/) { log.data_file_path(name) }
    end
  end
end

describe "Commits of Delta tables" do
  it "creates a table, or says what became of it, whatever fails" do
    with_checked_pool do |pool|
      clean = FailingStore.new(ObjectStore::MemoryObjectStore.new)
      schema = Arrow::Schema.new(PathHelpers::FIELDS)
      Arrow::Delta::DeltaTable.create(clean, "t", schema, pool: pool)
      FailingStore::Mode.each do |mode|
        clean.calls.times do |call|
          inner = ObjectStore::MemoryObjectStore.new
          message = begin
            Arrow::Delta::DeltaTable.create(FailingStore.new(inner, call, mode), "t", schema, pool: pool)
            "created"
          rescue ex : Arrow::Delta::CommitOutcomeUnknownError
            "unknown"
          rescue ex
            ex.message.to_s
          end
          next if message == "unknown"
          inner.exists?("t/_delta_log/#{"0" * 20}.json").should eq(message.includes?("created")), "#{mode} at #{call}: #{message}"
        end
      end
    end
  end

  it "catches up with its own commit that it could not load" do
    with_checked_pool do |pool|
      inner = ObjectStore::MemoryObjectStore.new
      PathHelpers.create(inner, "t", pool, partitioned: false)
      # The last call of an append is part of the reload.
      clean = FailingStore.new(FailingStore.copy(inner))
      TableHelpers.append(Arrow::Delta::DeltaTable.open(clean, "t", pool: pool), PathHelpers::FIELDS, [[5, "b"]], pool)
      store = FailingStore.new(inner, clean.calls - 1)
      table = Arrow::Delta::DeltaTable.open(store, "t", pool: pool)
      TableHelpers.append(table, PathHelpers::FIELDS, [[5, "b"]], pool)
      table.delete_where("k = 5", pool: pool)
      TableHelpers.rows(table, pool).should eq(PathHelpers::ROWS)
      table.snapshot.version.should eq(3)
    end
  end

  it "recognizes its own commit in a repeated request" do
    faults = [FaultyStore::Fault::Repeated]
    store = FaultyStore.new { faults.pop? || FaultyStore::Fault::None }
    log = Arrow::Delta::DeltaLog.new(store, "t")
    log.commit(0_i64, [Arrow::Delta::CommitInfo.new("WRITE", txn_id: "mine")] of Arrow::Delta::DeltaAction).should eq(0)
    expect_raises(Arrow::Delta::CommitConflictError) do
      log.commit(0_i64, [Arrow::Delta::CommitInfo.new("WRITE", txn_id: "other")] of Arrow::Delta::DeltaAction)
    end
  end

  it "keeps the files of a local commit that it can neither make nor look for" do
    PathHelpers.with_directory do |dir|
      with_checked_pool do |pool|
        PathHelpers.create(ObjectStore::LocalObjectStore.new(root: dir), "t", pool, partitioned: false)
        table = Arrow::Delta::DeltaTable.open(BrokenDisk.new(root: dir), "t", pool: pool)
        before = Dir.glob("#{dir}/t/*.parquet").size
        expect_raises(Arrow::Delta::CommitOutcomeUnknownError) { TableHelpers.append(table, PathHelpers::FIELDS, [[5, "b"]], pool) }
        Dir.glob("#{dir}/t/*.parquet").size.should eq(before + 1)
      end
    end
  end

  it "removes old sidecars if the store leaves out a leading slash" do
    with_checked_pool do |pool|
      store = SlashlessStore.new(ObjectStore::MemoryObjectStore.new)
      table = Arrow::Delta::DeltaTable.create(store, "/lake/t", Arrow::Schema.new(PathHelpers::FIELDS), configuration: {"delta.checkpointPolicy" => "v2", "delta.checkpointInterval" => "0"}, pool: pool)
      TableHelpers.append(table, PathHelpers::FIELDS, [[1, "a"]], pool)
      unused = "lake/t/_delta_log/_sidecars/unused.parquet"
      store.put(unused, Bytes[1])
      2.times { |i| TableHelpers.append(table, PathHelpers::FIELDS, [[2 + i, "a"]], pool) }
      table.checkpoint(pool: pool)
      table.log.clean_up_log(now: Time.utc + 90.days).should contain("_sidecars/unused.parquet")
      store.exists?(unused).should be_false
      Arrow::Delta::DeltaTable.open(store, "/lake/t", pool: pool).snapshot.version.should eq(3)
    end
  end

  {"memory", "local"}.each do |kind|
    it "does not take a gap after an old checkpoint for the end of the log (#{kind})" do
      PathHelpers.with_directory do |dir|
        with_checked_pool do |pool|
          store = kind == "local" ? ObjectStore::LocalObjectStore.new(root: dir) : ObjectStore::MemoryObjectStore.new
          table = PathHelpers.create(store, "t", pool, partitioned: false)
          table.checkpoint(pool: pool)
          pointer = store.get("t/_delta_log/_last_checkpoint")
          4.times { |i| TableHelpers.append(table, PathHelpers::FIELDS, [[5 + i, "b"]], pool) }
          all = TableHelpers.rows(table, pool)

          # Version 2 is gone, and nothing makes up for it.
          commit = store.get(table.log.commit_path(2_i64))
          store.delete(table.log.commit_path(2_i64))
          expect_raises(Arrow::Delta::VersionNotFoundError) { Arrow::Delta::DeltaTable.open(store, "t", pool: pool) }

          # A later checkpoint does, but the pointer does not lead to it.
          store.put(table.log.commit_path(2_i64), commit)
          Arrow::Delta::DeltaTable.open(store, "t", pool: pool).tap do |current|
            TableHelpers.append(current, PathHelpers::FIELDS, [[9, "b"]], pool)
            current.checkpoint(pool: pool)
          end
          store.put("t/_delta_log/_last_checkpoint", pointer)
          (2_i64..6_i64).each { |version| store.delete(table.log.commit_path(version)) }
          again = Arrow::Delta::DeltaTable.open(store, "t", pool: pool)
          again.snapshot.version.should eq(6)
          TableHelpers.rows(again, pool).should eq((all + ["9|b"]).sort)
        end
      end
    end
  end

  it "releases everything if a partition cannot be written" do
    # Values too fine for the table, and a type that is not the table's.
    {Arrow::TimeUnit::Nanosecond => /microseconds/, Arrow::TimeUnit::Microsecond => /declares/}.each do |unit, message|
      with_checked_pool do |pool|
        types = {unit, Arrow::TimeUnit::Nanosecond}.map { |u| Arrow::DataType.timestamp(u, "UTC") }
        declared, given = types.map { |type| [TableHelpers.text("p"), TableHelpers.field("at", type)] }
        table = Arrow::Delta::DeltaTable.create(ObjectStore::MemoryObjectStore.new, "t", Arrow::Schema.new(declared), partition_columns: ["p"], pool: pool)
        columns = [Arrow::Delta::Sql::Columns.build(given[0].data_type, ["a", "b", "a"].map(&.as(TableHelpers::Cell)), pool).as(Arrow::ColumnArray),
                   Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64], pool: pool, data_type: types[1]).as(Arrow::ColumnArray)]
        data = Arrow::RecordBatch.new(Arrow::Schema.new(given), columns, 3)
        begin
          expect_raises(Arrow::Error, message) { table.append([data], pool: pool) }
        ensure
          data.release
        end
      end
    end
  end

  it "clusters into files of any size" do
    with_checked_pool do |pool|
      table = Arrow::Delta::DeltaTable.create(ObjectStore::MemoryObjectStore.new, "t", Arrow::Schema.new(PathHelpers::FIELDS), configuration: {"delta.feature.clustering" => "supported"}, pool: pool)
      domain = Arrow::Delta::DomainMetadataAction.new("delta.clustering", {clusteringColumns: [["k"]], domainName: "delta.clustering"}.to_json)
      table.log.commit(1_i64, [domain] of Arrow::Delta::DeltaAction)
      table.refresh
      3.times { |i| TableHelpers.append(table, PathHelpers::FIELDS, [[i, "a"]], pool) }
      table.optimize(target_size: Int64::MAX, pool: pool)
      TableHelpers.rows(table, pool).should eq(%w[0|a 1|a 2|a])
      table.active_files.size.should eq(1)
    end
  end
end
