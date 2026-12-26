require "./alteration"
require "./change_feed"
require "./maintenance"
require "./merge"

module Arrow
  module Delta
    class DeltaTable
      # Deletes the rows for which `condition` holds, or all rows without one, and refreshes
      # this handle. See `DeltaLog#delete_where`.
      #
      # ```
      # table.delete_where("status = 'cancelled'").deleted # => number of rows
      # ```
      def delete_where(
        condition : Condition? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions? = nil,
        write_stats : Bool = true,
        deletion_vectors : Bool? = nil,
        max_retries : Int32 = 10,
        inline_vectors : Bool = false,
      ) : RowChanges
        change("delete from", pool) { @log.delete_where(condition, pool, options, write_stats, deletion_vectors, max_retries, inline_vectors) }
      end

      # Assigns SQL expressions to columns of the rows for which `where` holds, or of all
      # rows, and refreshes this handle. See `DeltaLog#update`.
      #
      # ```
      # table.update({"amount" => "amount * 2"}, where: "region = 'eu'")
      # ```
      def update(
        assignments : Hash(String, String),
        where : Condition? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions? = nil,
        write_stats : Bool = true,
        deletion_vectors : Bool? = nil,
        max_retries : Int32 = 10,
        inline_vectors : Bool = false,
      ) : RowChanges
        change("update", pool) { @log.update(assignments, where, pool, options, write_stats, deletion_vectors, max_retries, inline_vectors) }
      end

      # Merges source rows into the table by the rules given in the block, and refreshes this
      # handle. See `Merge`.
      def merge(
        source : Arrow::RecordBatch | Array(Arrow::RecordBatch),
        on : String,
        target_alias : String = "target",
        source_alias : String = "source",
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : Arrow::Parquet::WriterOptions? = nil,
        write_stats : Bool = true,
        deletion_vectors : Bool? = nil,
        max_retries : Int32 = 10,
        inline_vectors : Bool = false,
        & : Merge ->
      ) : RowChanges
        batches = source.is_a?(Array) ? source : [source]
        source_schema = batches.first?.try(&.schema) || @schema
        change("merge into", pool) do
          @log.merge(source_schema, batches, on, target_alias, source_alias, pool, options, write_stats, deletion_vectors, max_retries, inline_vectors) { |merge| yield merge }
        end
      end

      # Rewrites small files, and files with deletion vectors, into larger ones, and refreshes
      # this handle. See `DeltaLog#optimize`.
      def optimize(target_size : Int64? = nil, where : Condition? = nil, pool : Arrow::MemoryPool = Arrow::MemoryPool.default, max_retries : Int32 = 10) : OptimizeResult
        change("optimize", pool) { @log.optimize(target_size, where, pool, max_retries: max_retries) }
      end

      # Returns the table to the state of an earlier version, as a new version. See `DeltaLog#restore`.
      def restore(version : Int64, pool : Arrow::MemoryPool = Arrow::MemoryPool.default, max_retries : Int32 = 10) : RestoreResult
        change("restore", pool) { @log.restore(version, max_retries: max_retries) }
      end

      # Opens the row-level changes of versions `first` to `last` (default: the version of this
      # handle). See `ChangeFeedStream`.
      def change_feed(
        first : Int64,
        last : Int64? = nil,
        columns : Array(String)? = nil,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        cancellation : Arrow::CancellationToken? = nil,
      ) : ChangeFeedStream
        @log.change_feed(first, last || @snapshot.version, columns, pool, cancellation)
      end

      # Sets table properties. See `DeltaLog#set_properties`.
      def set_properties(properties : Hash(String, String)) : Int64
        change("alter") { @log.set_properties(properties) }
      end

      # Removes table properties. See `DeltaLog#unset_properties`.
      def unset_properties(keys : Array(String)) : Int64
        change("alter") { @log.unset_properties(keys) }
      end

      # Adds a CHECK constraint that all rows have to satisfy. See `DeltaLog#add_constraint`.
      def add_constraint(name : String, expression : String, pool : Arrow::MemoryPool = Arrow::MemoryPool.default) : Int64
        change("alter", pool) { @log.add_constraint(name, expression, pool) }
      end

      # Drops a CHECK constraint.
      def drop_constraint(name : String) : Int64
        change("alter") { @log.drop_constraint(name) }
      end

      # Appends nullable columns to the schema, or fields to the struct that `to` names. See
      # `DeltaLog#add_columns`.
      def add_columns(fields : Array(Arrow::Field), to : String? = nil) : Int64
        change("alter") { @log.add_columns(fields, to: to) }
      end

      # Changes a column to a wider type. See `DeltaLog#change_column_type`.
      def change_column_type(name : String, type : Arrow::DataType) : Int64
        change("alter") { @log.change_column_type(name, type) }
      end

      # Renames a column of a table with column mapping. See `DeltaLog#rename_column`.
      def rename_column(name : String, new_name : String) : Int64
        change("alter") { @log.rename_column(name, new_name) }
      end

      # Drops columns of a table with column mapping. See `DeltaLog#drop_columns`.
      def drop_columns(names : Array(String)) : Int64
        change("alter") { @log.drop_columns(names) }
      end

      # Sets or removes the SQL default of a column. See `DeltaLog#set_column_default`.
      def set_column_default(name : String, expression : String?) : Int64
        change("alter") { @log.set_column_default(name, expression) }
      end

      private def change(operation : String, pool : Arrow::MemoryPool = Arrow::MemoryPool.default, &)
        ensure_writable!(operation)
        result = yield
        catch_up(pool)
        result
      end
    end
  end
end
