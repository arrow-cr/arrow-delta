require "./spec_helper"
require "./support/faulty_store"

private alias Fault = FaultyStore::Fault
private alias Reason = Arrow::Delta::ConcurrentModificationError::Reason

private FIELDS = [TableHelpers.int("k"), TableHelpers.int("v")]

private def create(store, name = "t", rows = [[0, 0]], pool = Arrow::MemoryPool.default, **options)
  data = TableHelpers.batch(FIELDS, rows, pool)
  Arrow::Delta::DeltaTable.create(store, name, Arrow::Schema.new(FIELDS), [data], pool, **options)
ensure
  data.try(&.release)
end

private def conflict(reason : Reason, &) : Nil
  error = expect_raises(Arrow::Delta::ConcurrentModificationError) { yield }
  error.reason.should eq(reason)
end

# Runs `other` after `table` has prepared its operation, but before it commits.
private class InterleavingStore < FaultyStore
  property before_commit : Proc(Nil)?

  def initialize
    super { Fault::None }
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    if hook = @before_commit
      @before_commit = nil
      hook.call
    end
    super
  end
end

describe "Delta commits" do
  {Fault::LostResponse, Fault::LostRequest, Fault::Repeated, Fault::Late}.each do |fault|
    it "commits exactly once when the store reports #{fault}" do
      with_checked_pool do |pool|
        faults = [] of Fault
        store = FaultyStore.new { faults.shift? || Fault::None }
        table = create(store, pool: pool)
        faults << fault
        TableHelpers.append(table, FIELDS, [[1, 1]], pool)
        faults << fault << fault
        table.update({"v" => "v + 1"}, pool: pool).version.should eq(2)
        sleep 5.milliseconds
        table.refresh
        table.snapshot.version.should eq(2)
        TableHelpers.rows(table, pool).should eq(["0|1", "1|2"])
      end
    end
  end

  it "reports a commit whose fate cannot be learned and keeps its files" do
    with_checked_pool do |pool|
      broken = false
      store = FaultyStore.new { broken ? Fault::LostRequest : Fault::None }
      table = create(store, pool: pool)
      broken = true
      error = expect_raises(Arrow::Delta::CommitOutcomeUnknownError) { TableHelpers.append(table, FIELDS, [[1, 1]], pool) }
      error.version.should eq(1)
      store.list("t/").count(&.ends_with?(".parquet")).should eq(2)
      broken = false
      Arrow::Delta::DeltaTable.open(store, "t").snapshot.version.should eq(0)
    end
  end

  it "mistakes no other writer's commit for its own" do
    with_checked_pool do |pool|
      store = InterleavingStore.new
      table = create(store, pool: pool)
      other = Arrow::Delta::DeltaTable.open(store, "t")
      store.before_commit = -> { TableHelpers.append(other, FIELDS, [[1, 1]], pool) }
      data = TableHelpers.batch(FIELDS, [[1, 1]], pool)
      expect_raises(Arrow::Delta::CommitConflictError) { table.append([data], pool: pool) }
      store.list("t/").count(&.ends_with?(".parquet")).should eq(2)
      store.before_commit = -> { TableHelpers.append(other, FIELDS, [[1, 1]], pool) }
      table.append([data], pool: pool, max_retries: 1)
      data.release
      table.snapshot.version.should eq(3)
      TableHelpers.rows(table, pool).should eq(["0|0", "1|1", "1|1", "1|1"])
    end
  end

  it "finds the latest version although listings lag behind" do
    with_checked_pool do |pool|
      store = FaultyStore.new { Fault::None }
      table = create(store, pool: pool)
      5.times { |i| TableHelpers.append(table, FIELDS, [[i + 1, 0]], pool) }
      store.hidden_commits = 4
      stale = Arrow::Delta::DeltaTable.open(store, "t")
      stale.snapshot.version.should eq(5)
      TableHelpers.append(stale, FIELDS, [[6, 0]], pool)
      TableHelpers.rows(Arrow::Delta::DeltaTable.open(store, "t"), pool, ["k"]).should eq(%w[0 1 2 3 4 5 6])
    end
  end

  it "opens and extends long logs without listing all of them" do
    with_checked_pool do |pool|
      store = FaultyStore.new { Fault::None }
      table = create(store, pool: pool)
      3.times { |i| TableHelpers.append(table, FIELDS, [[i + 1, 0]], pool) }
      table.checkpoint(pool: pool)
      TableHelpers.append(table, FIELDS, [[4, 0]], pool)
      before = store.listings
      again = Arrow::Delta::DeltaTable.open(store, "t")
      # The names of up to 2000 versions, however many there are.
      (store.listings - before).should be <= 2
      before = store.listings
      TableHelpers.append(again, FIELDS, [[5, 0]], pool)
      table.refresh
      table.log.changes_since(4_i64)[1].size.should eq(1)
      TableHelpers.rows(table, pool, ["k"]).should eq(%w[0 1 2 3 4 5])
      store.listings.should eq(before)
    end
  end

  it "notices commits that disappeared behind a handle" do
    with_checked_pool do |pool|
      store = FaultyStore.new { Fault::None }
      old = create(store, pool: pool)
      table = Arrow::Delta::DeltaTable.open(store, "t")
      5.times { |i| TableHelpers.append(table, FIELDS, [[i + 1, 0]], pool) }
      table.checkpoint(pool: pool)
      # Another engine is trimming the log, oldest commits last.
      (1_i64..4_i64).each { |v| store.delete(table.log.commit_path(v)) }
      Arrow::Delta::DeltaLog.new(store, "t").snapshot.version.should eq(5)
      TableHelpers.append(old, FIELDS, [[6, 0]], pool)
      old.snapshot.version.should eq(6)
      store.exists?(table.log.commit_path(1_i64)).should be_false

      2.times { |i| TableHelpers.append(old, FIELDS, [[7 + i, 0]], pool) }
      store.delete(old.log.commit_path(7_i64))
      expect_raises(Arrow::Delta::VersionNotFoundError) { Arrow::Delta::DeltaTable.open(store, "t") }
    end
  end

  it "loses and repeats no update when many writers meet an unreliable store" do
    with_checked_pool do |pool|
      random = Random.new(7)
      lock = Mutex.new
      reliable = true
      store = FaultyStore.new { reliable ? Fault::None : lock.synchronize { random.rand(3) == 0 ? Fault.values.sample(random) : Fault::None } }
      create(store, rows: (0...4).map { |k| [k, 0] }, pool: pool)
      reliable = false
      store.hidden_commits = 2
      done = Channel(Exception?).new
      4.times do |writer|
        spawn do
          log = Arrow::Delta::DeltaLog.new(store, "t")
          4.times do |i|
            if (writer + i).even?
              log.update({"v" => "v + 1"}, where: "k = #{i}", pool: pool, max_retries: 1000)
            else
              data = TableHelpers.batch(FIELDS, [[100 + writer * 10 + i, -1]], pool)
              log.append(data.schema, [data], pool: pool, max_retries: 1000)
              data.release
            end
          end
          done.send(nil)
        rescue ex
          done.send(ex)
        end
      end
      4.times { done.receive.should be_nil }
      sleep 5.milliseconds
      table = Arrow::Delta::DeltaTable.open(store, "t", pool: pool)
      table.snapshot.version.should eq(16)
      expected = (0...4).map { |k| "#{k}|2" }
      4.times { |writer| 4.times { |i| expected << "#{100 + writer * 10 + i}|-1" if (writer + i).odd? } }
      TableHelpers.rows(table, pool).should eq(expected.sort)
    end
  end

  it "refuses conflicting concurrent changes and orders the others" do
    with_checked_pool do |pool|
      {false, true}.each do |vectors|
        store = InterleavingStore.new
        config = vectors ? {"delta.enableDeletionVectors" => "true"} : {} of String => String
        table = create(store, rows: [[1, 1], [2, 2]], pool: pool, configuration: config)
        TableHelpers.append(table, FIELDS, [[10, 10], [11, 11]], pool)
        other = Arrow::Delta::DeltaTable.open(store, "t")

        # Two changes of one file conflict, even of different rows.
        store.before_commit = -> { other.delete_where("k = 1", pool: pool); nil }
        conflict(Reason::DeleteDelete) { table.delete_where("k = 2", pool: pool, max_retries: 1) }
        # ... and are repeated on the new version if allowed.
        store.before_commit = -> { other.update({"v" => "0"}, where: "k = 10", pool: pool); nil }
        table.delete_where("k = 11", pool: pool).deleted.should eq(1)
        TableHelpers.rows(table, pool).should eq(["10|0", "2|2"])

        # Changes of different files do not.
        store.before_commit = -> { other.delete_where("k = 2", pool: pool); nil }
        table.update({"v" => "5"}, where: "k = 10", pool: pool, max_retries: 1).updated.should eq(1)
        TableHelpers.rows(table, pool).should eq(["10|5"])

        # Appends conflict if they may hold matching rows.
        store.before_commit = -> { TableHelpers.append(other, FIELDS, [[20, 20]], pool) }
        table.delete_where("k < 15", pool: pool, max_retries: 1).deleted.should eq(1)
        store.before_commit = -> { TableHelpers.append(other, FIELDS, [[3, 3]], pool) }
        conflict(Reason::ConcurrentAppend) { table.update({"v" => "0"}, where: "k > 0", pool: pool, max_retries: 1) }

        # Schema changes conflict with everything.
        store.before_commit = -> { other.set_properties({"note" => "x"}); nil }
        conflict(Reason::Metadata) { table.delete_where("k = 3", pool: pool, max_retries: 1) }

        # Failed attempts leave no files behind.
        table.refresh
        known = (0_i64..table.snapshot.version).flat_map { |v| TableHelpers.commit(table, v).compact_map(&.["add"]?).map { |add| "t/#{add["path"]}" } }
        (store.list("t/").select(&.ends_with?(".parquet")) - known).should be_empty
      end
    end
  end

  it "orders blind appends after changes under WriteSerializable isolation" do
    with_checked_pool do |pool|
      store = InterleavingStore.new
      table = create(store, pool: pool, configuration: {"delta.isolationLevel" => "WriteSerializable"})
      other = Arrow::Delta::DeltaTable.open(store, "t")
      store.before_commit = -> { TableHelpers.append(other, FIELDS, [[0, 5]], pool) }
      table.update({"v" => "v + 1"}, pool: pool, max_retries: 1).version.should eq(2)
      TableHelpers.rows(table, pool).should eq(["0|1", "0|5"])
      # An overwrite reads the table and is no blind append.
      store.before_commit = -> { other.update({"v" => "9"}, where: "v = 5", pool: pool); nil }
      conflict(Reason::DeleteDelete) { table.delete_where("v > 0", pool: pool, max_retries: 1) }
    end
  end

  it "moves on past commits that a compaction of files makes in between" do
    with_checked_pool do |pool|
      store = InterleavingStore.new
      table = create(store, pool: pool)
      3.times { |i| TableHelpers.append(table, FIELDS, [[i + 1, 0]], pool) }
      other = Arrow::Delta::DeltaTable.open(store, "t")
      store.before_commit = -> { TableHelpers.append(other, FIELDS, [[9, 9]], pool) }
      table.optimize(pool: pool, max_retries: 1).version.should eq(5)
      store.before_commit = -> { other.optimize(pool: pool); nil }
      table.delete_where("k = 2", pool: pool).deleted.should eq(1)
      TableHelpers.rows(table, pool).should eq(["0|0", "1|0", "3|0", "9|9"])
    end
  end
end
