# Object store that behaves like the worse moments of a remote one: requests that time out
# after or before they took effect, retried requests that meet their own first attempt, writes
# that land late, and listings that lag behind.
class FaultyStore
  include ObjectStore

  class Timeout < ObjectStore::Error
  end

  enum Fault
    None
    # Applied, but the response is lost.
    LostResponse
    # Never applied.
    LostRequest
    # Applied, then repeated by the HTTP client, which reports that the object exists.
    Repeated
    # Reported as failed, but applied some time later.
    Late
  end

  getter inner = ObjectStore::MemoryObjectStore.new
  # Commits hidden from listings, counted from the newest.
  property hidden_commits = 0
  getter listings = 0
  # Fault of each conditional write.
  @plan : Proc(Fault)

  def initialize(&plan : -> Fault)
    @plan = plan
  end

  def put_if_absent(path : String, data : Bytes) : Bool
    Fiber.yield
    case @plan.call
    in .none?          then @inner.put_if_absent(path, data)
    in .lost_request?  then raise Timeout.new("timeout")
    in .lost_response? then @inner.put_if_absent(path, data); raise Timeout.new("timeout")
    in .repeated?      then @inner.put_if_absent(path, data); false
    in .late?
      copy = data.dup
      spawn do
        sleep 3.milliseconds
        @inner.put_if_absent(path, copy)
      end
      raise Timeout.new("timeout")
    end
  end

  def get(path : String) : Bytes
    Fiber.yield
    @inner.get(path)
  end

  def get_if_exists(path : String) : Bytes?
    Fiber.yield
    @inner.get_if_exists(path)
  end

  def put(path : String, data : Bytes) : Nil
    @inner.put(path, data)
  end

  def list(prefix : String = "") : Array(String)
    @listings += 1
    entries = @inner.list(prefix)
    commits = entries.select(/_delta_log\/\d{20}\.json$/).sort!
    entries - commits.last(@hidden_commits)
  end

  def exists?(path : String) : Bool
    Fiber.yield
    @inner.exists?(path)
  end

  def delete(path : String) : Nil
    @inner.delete(path)
  end

  def head(path : String) : ObjectStore::ObjectMeta
    @inner.head(path)
  end

  def head_size(path : String) : Int64
    @inner.head_size(path)
  end

  def get_range(path : String, offset : Int64, length : Int64) : Bytes
    @inner.get_range(path, offset, length)
  end
end
