module Arrow
  module Delta
    # Base exception class for Delta Lake transaction log, protocol, and table errors.
    class Error < Arrow::Error
    end

    # Raised when an atomic Delta log commit fails optimistic concurrency control
    # because the target log version already exists.
    class CommitConflictError < Error
      include Arrow::Dataset::ConflictError
      include Arrow::Dataset::AlreadyExistsError

      getter version : Int64

      def initialize(@version : Int64, message : String? = nil)
        super(message || "Optimistic concurrency conflict: Delta commit version #{@version} already exists")
      end
    end

    # Raised when a requested Delta table version does not exist.
    class VersionNotFoundError < Error
      include Arrow::Dataset::NotFoundError

      getter version : Int64

      def initialize(@version : Int64, message : String? = nil)
        super(message || "Delta version #{@version} does not exist")
      end
    end
  end
end
