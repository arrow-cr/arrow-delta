# Object store that fails at a chosen call, counting calls of every kind.
class FailingStore
  include ObjectStore

  # Not a class that the library could know.
  class Glitch < Exception
  end

  class Outage < ObjectStore::Error
  end

  enum Mode
    # The call has no effect and fails.
    Before
    # The call takes effect, but fails.
    After
    # As `After`; a conditional write says that the object exists instead.
    Repeated
    # Like `Before` and `After`, with an exception of an unknown class.
    GlitchBefore
    GlitchAfter
    # Every call from the chosen one on fails, as in a process that is killed there.
    DeadBefore
    DeadAfter
  end

  getter inner : ObjectStore::MemoryObjectStore
  getter calls = 0
  # Runs before the first conditional write.
  property rival : Proc(Nil)?

  def initialize(@inner, @fail_at : Int32 = -1, @mode : Mode = Mode::Before, @burst : Int32 = 1)
  end

  # Copy of a store that can be changed on its own.
  def self.copy(store : ObjectStore::MemoryObjectStore) : ObjectStore::MemoryObjectStore
    result = ObjectStore::MemoryObjectStore.new
    store.list.each { |path| result.put(path, store.get(path)) }
    result
  end

  private def guard(conditional = false, &)
    call = @calls
    @calls += 1
    dead = @mode.dead_before? || @mode.dead_after?
    return yield if @fail_at < 0 || call < @fail_at || (!dead && call >= @fail_at + @burst)
    yield if (@mode.after? || @mode.repeated? || @mode.glitch_after? || @mode.dead_after?) && !(dead && call > @fail_at)
    return false if conditional && @mode.repeated?
    raise(@mode.glitch_before? || @mode.glitch_after? ? Glitch.new("glitch") : Outage.new("outage"))
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    if hook = @rival
      @rival = nil
      hook.call
    end
    guard(conditional: true) { @inner.put_if_absent(path, data) } == true
  end

  def get(path : String) : Bytes
    guard { @inner.get(path) }.as(Bytes)
  end

  def get_if_exists(path : String) : Bytes?
    guard { @inner.get_if_exists(path) }.as(Bytes?)
  end

  def put(path : String, data : Bytes) : Nil
    guard { @inner.put(path, data) }
  end

  def list(prefix : String = "") : Array(String)
    guard { @inner.list(prefix) }.as(Array(String))
  end

  def exists?(path : String) : Bool
    guard { @inner.exists?(path) } == true
  end

  def delete(path : String) : Nil
    guard { @inner.delete(path) }
  end

  def head(path : String) : ObjectStore::ObjectMeta
    guard { @inner.head(path) }.as(ObjectStore::ObjectMeta)
  end

  def head_size(path : String) : Int64
    guard { @inner.head_size(path) }.as(Int64)
  end

  def get_range(path : String, offset : Int64, length : Int64) : Bytes
    guard { @inner.get_range(path, offset, length) }.as(Bytes)
  end
end
