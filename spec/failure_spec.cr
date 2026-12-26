require "./spec_helper"
require "./support/failing_store"

# Fails every single store call of every operation in several ways, and compares what the table
# holds afterwards with what the operation reported.
private module FailureHelpers
  extend self
  alias D = Arrow::Delta
  alias H = TableHelpers

  FIELDS = [H.int("k"), H.int("v"), H.text("p")]

  # A table to start with: its properties, and whether it is partitioned.
  record Setup, configuration : Hash(String, String) = {} of String => String, partitioned : Bool = false

  record Operation, name : String, setup : Setup, run : Proc(D::DeltaTable, Arrow::MemoryPool, Nil),
    # Whether it leaves the contents alone.
    maintenance : Bool = false

  VECTORS = {"delta.enableDeletionVectors" => "true"}
  TRACKED = {"delta.enableRowTracking" => "true", "delta.enableInCommitTimestamps" => "true", "delta.enableChangeDataFeed" => "true"}

  def operations : Array(Operation)
    plain, feed = Setup.new, Setup.new(TRACKED)
    often = Setup.new({"delta.checkpointInterval" => "4"})
    vectors = Setup.new(VECTORS.merge({"delta.checkpointPolicy" => "v2"}), partitioned: true)
    result = [] of Operation
    add = ->(name : String, setup : Setup, run : Proc(D::DeltaTable, Arrow::MemoryPool, Nil), maintenance : Bool) { result << Operation.new(name, setup, run, maintenance) }
    add.call("append", plain, ->(t : D::DeltaTable, pool : Arrow::MemoryPool) { H.append(t, FIELDS, [[9, 9, "z"]], pool) }, false)
    add.call("append a stream", vectors, ->(t : D::DeltaTable, pool : Arrow::MemoryPool) {
      data = H.batch(FIELDS, [[9, 9, "z"], [8, 8, "a"]], pool)
      t.append_stream(Arrow::SingleBatchStream.new(data.schema, data), pool: pool)
      nil
    }, false)
    add.call("append with a checkpoint", often, ->(t : D::DeltaTable, pool : Arrow::MemoryPool) { H.append(t, FIELDS, [[9, 9, "z"]], pool) }, false)
    add.call("append to partitions", vectors, ->(t : D::DeltaTable, pool : Arrow::MemoryPool) { H.append(t, FIELDS, [[9, 9, "z"], [8, 8, "a"]], pool) }, false)
    add.call("overwrite", feed, ->(t : D::DeltaTable, pool : Arrow::MemoryPool) {
      data = H.batch(FIELDS, [[9, 9, "z"]], pool)
      begin
        t.overwrite([data], pool: pool)
      ensure
        data.release
      end
      nil
    }, false)
    add.call("remove", plain, ->(t : D::DeltaTable, pool : Arrow::MemoryPool) { t.remove(t.active_files.min_of(&.path), pool: pool); nil }, false)
    add.call("delete rows", plain, ->(t : D::DeltaTable, pool : Arrow::MemoryPool) { t.delete_where("k = 1", pool: pool); nil }, false)
    add.call("delete rows by vectors", vectors, ->(t : D::DeltaTable, pool : Arrow::MemoryPool) { t.delete_where("k = 1", pool: pool); nil }, false)
    add.call("update", feed, ->(t : D::DeltaTable, pool : Arrow::MemoryPool) { t.update({"v" => "v + 1"}, where: "k > 1", pool: pool); nil }, false)
    add.call("merge", vectors, ->(t : D::DeltaTable, pool : Arrow::MemoryPool) {
      data = H.batch(FIELDS, [[1, 7, "a"], [9, 9, "z"]], pool)
      begin
        t.merge(data, on: "target.k = source.k", pool: pool) { |m| m.when_matched_update_all; m.when_not_matched_insert_all }
      ensure
        data.release
      end
      nil
    }, false)
    add.call("optimize", vectors, ->(t : D::DeltaTable, pool : Arrow::MemoryPool) { t.optimize(pool: pool); nil }, false)
    add.call("restore", plain, ->(t : D::DeltaTable, pool : Arrow::MemoryPool) { t.restore(1_i64, pool: pool); nil }, false)
    add.call("properties", plain, ->(t : D::DeltaTable, _pool : Arrow::MemoryPool) { t.set_properties({"note" => "x"}); nil }, false)
    add.call("columns", plain, ->(t : D::DeltaTable, _pool : Arrow::MemoryPool) { t.add_columns([H.int("w")]); nil }, false)
    add.call("checkpoint", plain, ->(t : D::DeltaTable, pool : Arrow::MemoryPool) { t.checkpoint(pool: pool); nil }, true)
    add.call("checkpoint in parts", vectors, ->(t : D::DeltaTable, pool : Arrow::MemoryPool) { t.checkpoint(pool: pool); nil }, true)
    add.call("compact the log", plain, ->(t : D::DeltaTable, _pool : Arrow::MemoryPool) { t.log.compact_log(1_i64, 3_i64); nil }, true)
    add.call("clean up the log", Setup.new({"delta.checkpointInterval" => "2"}), ->(t : D::DeltaTable, _pool : Arrow::MemoryPool) { t.log.clean_up_log(now: Time.utc + 90.days); nil }, true)
    add.call("vacuum", vectors, ->(t : D::DeltaTable, pool : Arrow::MemoryPool) { t.vacuum(retention: 0.seconds, pool: pool); nil }, true)
    result
  end

  def prepare(setup : Setup, pool : Arrow::MemoryPool) : ObjectStore::MemoryObjectStore
    store = ObjectStore::MemoryObjectStore.new
    table = D::DeltaTable.create(store, "t", Arrow::Schema.new(FIELDS), partition_columns: setup.partitioned ? ["p"] : [] of String, configuration: setup.configuration, pool: pool)
    H.append(table, FIELDS, [[1, 1, "a"], [2, 2, "a"]], pool)
    H.append(table, FIELDS, [[3, 3, "b"], [4, 4, "a"], [5, 5, "a"]], pool)
    table.delete_where("k = 4", pool: pool)
    store
  end

  # Version, properties, and rows. Reading these fails if a file is missing.
  def state(store : ObjectStore, pool : Arrow::MemoryPool) : {Int64, Array(String), Array(String)}
    table = D::DeltaTable.open(store, "t", pool: pool)
    {table.snapshot.version, H.configuration(table).keys.sort!, H.rows(table, pool)}
  end

  # What the table can hold after an operation: nothing of it, with and without a commit of somebody
  # else, and all of it. The last one is missing if the other commit makes it impossible.
  record Outcomes, untouched : Array({Int64, Array(String), Array(String)}), finished : {Int64, Array(String), Array(String)}?, calls : Int32

  # Lets somebody else append a row just before the operation writes its first commit.
  def interfere(store : FailingStore, pool : Arrow::MemoryPool) : Nil
    store.rival = -> { H.append(D::DeltaTable.open(store.inner, "t", pool: pool), FIELDS, [[100, 100, "r"]], pool); nil }
  end

  def outcomes(operation : Operation, origin : ObjectStore::MemoryObjectStore, rival : Bool, pool : Arrow::MemoryPool) : Outcomes
    untouched = [state(origin, pool)]
    store = FailingStore.new(FailingStore.copy(origin))
    if rival
      other = FailingStore.copy(origin)
      H.append(D::DeltaTable.open(other, "t", pool: pool), FIELDS, [[100, 100, "r"]], pool)
      untouched << state(other, pool)
      interfere(store, pool)
    end
    begin
      operation.run.call(D::DeltaTable.open(store, "t", pool: pool), pool)
      Outcomes.new(untouched, state(store.inner, pool), store.calls)
    rescue ex : D::CommitConflictError
      raise ex unless rival
      Outcomes.new(untouched, nil, store.calls)
    end
  end

  # Runs `operation` on a copy of `origin` with a failure at `call`, and returns a description of
  # what went wrong, if anything.
  def problem(operation : Operation, origin : ObjectStore::MemoryObjectStore, expected : Outcomes, rival : Bool, call : Int32, mode : FailingStore::Mode, pool : Arrow::MemoryPool) : String?
    inner = FailingStore.copy(origin)
    store = FailingStore.new(inner, call, mode)
    interfere(store, pool) if rival
    outcome = begin
      operation.run.call(D::DeltaTable.open(store, "t", pool: pool), pool)
      "done"
    rescue D::CommitOutcomeUnknownError
      "unknown"
    rescue ex
      "failed (#{ex.class}: #{ex.message})"
    end
    found = state(inner, pool)
    allowed = outcome.starts_with?("failed") ? [] of {Int64, Array(String), Array(String)} : [expected.finished].compact
    allowed.concat(expected.untouched) unless outcome == "done"
    return "#{outcome}, but the table has #{found}" unless allowed.includes?(found)
    return if rival || !outcome.starts_with?("failed")
    # Nothing has happened, so that another attempt has to do it once.
    operation.run.call(D::DeltaTable.open(inner, "t", pool: pool), pool)
    "a second attempt after #{outcome} left #{state(inner, pool)}" unless state(inner, pool) == expected.finished
  end

  # All problems of one operation.
  def problems(operation : Operation, rival : Bool, pool : Arrow::MemoryPool) : Array(String)
    origin = prepare(operation.setup, pool)
    expected = outcomes(operation, origin, rival, pool)
    done = Channel(String?).new
    FailingStore::Mode.each do |mode|
      expected.calls.times do |call|
        spawn do
          text = begin
            problem(operation, origin, expected, rival, call, mode, pool)
          rescue ex
            "#{ex.class}: #{ex.message} at #{ex.backtrace.first(3).join(", ")}"
          end
          done.send(text.try { |what| "#{mode} at call #{call} of #{expected.calls}: #{what}" })
        end
      end
    end
    Array.new(FailingStore::Mode.values.size * expected.calls) { done.receive }.compact.sort!
  end
end

describe "Operations on a failing store" do
  FailureHelpers.operations.each do |operation|
    it "#{operation.name}: reports what happened and loses no committed file" do
      with_checked_pool do |pool|
        origin = FailureHelpers.prepare(operation.setup, pool)
        expected = FailureHelpers.outcomes(operation, origin, false, pool)
        expected.finished.not_nil![0].should eq(expected.untouched[0][0] + (operation.maintenance ? 0 : 1))
        FailureHelpers.problems(operation, false, pool).should be_empty
      end
    end

    next if operation.maintenance
    it "#{operation.name}: does the same while somebody else commits" do
      with_checked_pool { |pool| FailureHelpers.problems(operation, true, pool).should be_empty }
    end
  end

  it "change feed: never passes for complete after a failure" do
    with_checked_pool do |pool|
      origin = FailureHelpers.prepare(FailureHelpers::Setup.new(FailureHelpers::TRACKED), pool)
      clean = FailingStore.new(origin)
      Arrow::Delta::DeltaTable.open(clean, "t", pool: pool).change_feed(0_i64, pool: pool).each_batch(&.release)
      clean.calls.times do |call|
        store = FailingStore.new(origin, call)
        stream = begin
          Arrow::Delta::DeltaTable.open(store, "t", pool: pool).change_feed(0_i64, pool: pool)
        rescue FailingStore::Outage
          next
        end
        expect_raises(FailingStore::Outage) { stream.each_batch(&.release) }
        expect_raises(FailingStore::Outage) { stream.next_batch }
      end
    end
  end
end
