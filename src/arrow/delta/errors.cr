module Arrow
  module Delta
    # Base exception class for Delta Lake transaction log, protocol, and table errors.
    #
    # ```
    # begin
    #   table = Arrow::Delta::DeltaTable.open(store, "lake/missing")
    # rescue ex : Arrow::Delta::Error
    #   puts "Delta error: #{ex.message}"
    # end
    # ```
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
    # rescue ex : Arrow::Delta::CommitConflictError
    #   puts "Conflict on version #{ex.version}"
    # end
    # ```
    class CommitConflictError < Error
      include Arrow::Dataset::ConflictError
      include Arrow::Dataset::AlreadyExistsError

      # The Delta transaction log version that experienced a commit conflict.
      getter version : Int64

      # Creates a new `CommitConflictError` for the conflicting `version` and
      # optional custom `message`.
      def initialize(@version : Int64, message : String? = nil)
        super(message || "Optimistic concurrency conflict: Delta commit version #{@version} already exists")
      end
    end

    # Raised when a requested Delta table version does not exist.
    #
    # Includes `Arrow::Dataset::NotFoundError` for uniform cross-format error handling.
    #
    # ```
    # begin
    #   table.at_version(999_i64)
    # rescue ex : Arrow::Delta::VersionNotFoundError
    #   puts "Missing version #{ex.version}"
    # end
    # ```
    class VersionNotFoundError < Error
      include Arrow::Dataset::NotFoundError

      # The requested Delta transaction log version that was not found.
      getter version : Int64

      # Creates a new `VersionNotFoundError` for the missing `version` and
      # optional custom `message`.
      def initialize(@version : Int64, message : String? = nil)
        super(message || "Delta version #{@version} does not exist")
      end
    end
  end
end
