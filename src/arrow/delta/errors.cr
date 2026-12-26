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

    # Raised when another writer committed changes that logically conflict with an
    # operation, so that it cannot be applied on top of them. `#reason` names the rule.
    class ConcurrentModificationError < CommitConflictError
      # Kind of logical conflict between two transactions.
      enum Reason
        # The table's metadata changed.
        Metadata
        # The table's protocol changed.
        Protocol
        # Files were added that this operation should have read.
        ConcurrentAppend
        # A file that this operation read was removed.
        DeleteRead
        # A file that this operation removes was removed already.
        DeleteDelete
        # The same application transaction was committed concurrently.
        Transaction
        # The same metadata domain was changed concurrently.
        Domain
      end

      # Rule that was violated.
      getter reason : Reason

      # Creates an error for the conflict with commit `version`.
      def initialize(version : Int64, @reason : Reason, message : String)
        super(version, message)
      end
    end

    # Raised when the object store failed in such a way that a commit may or may not
    # have been applied, and reading the log back did not settle it either. No data
    # files are deleted. Look for `#txn_id` in the log before running the operation again.
    class CommitOutcomeUnknownError < Error
      # Version that was being committed.
      getter version : Int64

      # `txnId` of the commit, if it recorded one.
      getter txn_id : String?

      # Creates an error for an unresolved commit of `version`.
      def initialize(@version : Int64, @txn_id : String?, cause : Exception?)
        super("The outcome of Delta commit #{@version}#{" (txnId #{@txn_id})" if @txn_id} is unknown: #{cause.try(&.message)}", cause)
      end
    end

    # Raised when written rows violate a NOT NULL column, a column invariant, a CHECK
    # constraint, or a generated or identity column of the table.
    class ConstraintViolationError < Error
      # Name of the violated constraint or column.
      getter constraint : String

      # Creates an error for `constraint`.
      def initialize(@constraint : String, message : String)
        super(message)
      end
    end

    # Raised when a SQL expression, given by the caller or stored in the table, cannot
    # be parsed, is not supported, or fails to evaluate.
    class ExpressionError < Error
      # SQL text of the expression.
      getter expression : String

      # Creates an error for `expression`.
      def initialize(@expression : String, reason : String)
        super("SQL expression #{@expression.inspect}: #{reason}")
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
