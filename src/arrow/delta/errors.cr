module Arrow
  module Delta
    # Base exception class for Delta Lake transaction log, protocol, and table errors.
    class Error < Arrow::Error
    end

    # Raised when an atomic Delta log commit fails optimistic concurrency control
    # because the target log version already exists.
    #
    # Includes `Arrow::Dataset::ConflictError` and `Arrow::Dataset::AlreadyExistsError`
    # so callers can rescue conflicts uniformly across lakehouse formats.
    #
    # ```
    # begin
    #   log.commit(0_i64, actions)
    # rescue ex : Arrow::Dataset::ConflictError
    #   # retry or handle concurrent commit conflict
    # end
    # ```
    class CommitConflictError < Error
      include Arrow::Dataset::ConflictError
      include Arrow::Dataset::AlreadyExistsError

      getter version : Int64

      def initialize(@version : Int64, message : String? = nil)
        super(message || "Optimistic concurrency conflict: Delta commit version #{@version} already exists")
      end
    end

    # Raised when a requested Delta table version does not exist.
    #
    # Includes `Arrow::Dataset::NotFoundError` for uniform cross-format error handling.
    class VersionNotFoundError < Error
      include Arrow::Dataset::NotFoundError

      getter version : Int64

      def initialize(@version : Int64, message : String? = nil)
        super(message || "Delta version #{@version} does not exist")
      end
    end
  end
end
