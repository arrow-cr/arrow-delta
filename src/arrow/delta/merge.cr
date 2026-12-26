require "bit_array"
require "./row_changes"

module Arrow
  module Delta
    # Rules of a `merge`: what happens to target rows with and without a matching source row,
    # and to source rows without a target row. For every row, the first clause of the fitting
    # kind whose condition holds applies.
    #
    # Expressions are SQL and refer to both sides by their aliases, `target` and `source`
    # unless other names are given. Clauses for unmatched rows can only use the side that exists.
    #
    # ```
    # table.merge(updates, on: "target.id = source.id") do |merge|
    #   merge.when_matched_delete("source.deleted")
    #   merge.when_matched_update_all
    #   merge.when_not_matched_insert_all("NOT source.deleted")
    # end
    # ```
    class Merge
      # :nodoc:
      record Clause, condition : String?, delete : Bool, values : Hash(String, String)?

      # :nodoc:
      getter matched = [] of Clause
      # :nodoc:
      getter not_matched = [] of Clause
      # :nodoc:
      getter not_matched_by_source = [] of Clause

      # Updates matched target rows with SQL expressions by column name.
      def when_matched_update(values : Hash(String, String), condition : String? = nil) : self
        add(@matched, Clause.new(condition, false, values))
      end

      # Updates matched target rows with all same-named source columns.
      def when_matched_update_all(condition : String? = nil) : self
        add(@matched, Clause.new(condition, false, nil))
      end

      # Deletes matched target rows.
      def when_matched_delete(condition : String? = nil) : self
        add(@matched, Clause.new(condition, true, nil))
      end

      # Inserts source rows that match no target row with SQL expressions by column name.
      # Other columns get their default, identity, or generated value, or null.
      def when_not_matched_insert(values : Hash(String, String), condition : String? = nil) : self
        add(@not_matched, Clause.new(condition, false, values))
      end

      # Inserts source rows that match no target row.
      def when_not_matched_insert_all(condition : String? = nil) : self
        add(@not_matched, Clause.new(condition, false, nil))
      end

      # Updates target rows that match no source row.
      def when_not_matched_by_source_update(values : Hash(String, String), condition : String? = nil) : self
        add(@not_matched_by_source, Clause.new(condition, false, values))
      end

      # Deletes target rows that match no source row.
      def when_not_matched_by_source_delete(condition : String? = nil) : self
        add(@not_matched_by_source, Clause.new(condition, true, nil))
      end

      private def add(clauses : Array(Clause), clause : Clause) : self
        raise ArgumentError.new("Only the last clause of a kind may omit its condition") if clauses.last?.try(&.condition.nil?)
        raise ArgumentError.new("A clause must assign at least one column") if clause.values.try(&.empty?)
        clauses << clause
        self
      end

      # :nodoc:
      # Binds expressions by column name, each converted to the type of its column. `DEFAULT`
      # stands for the default value of the column. A dotted path assigns one field of a
      # struct and leaves the others alone.
      def self.assignments(change : RowChange, values : Hash(String, String), inputs : Array(Sql::Input)) : RowChange::Assignments
        result = RowChange::Assignments.new(change.schema.size, nil)
        inner = {} of Int32 => Array({Array(String), String})
        values.each do |name, sql|
          i, path = target(change.schema, name)
          raise ArgumentError.new("Column #{name.inspect} is assigned twice") if result[i] || (path.empty? && inner[i]?)
          change.writer.ensure_assignable!(i)
          next (inner[i] ||= [] of {Array(String), String}) << {path, sql} unless path.empty?
          if sql.strip.compare("DEFAULT", case_insensitive: true) == 0 && inputs.none?(&.schema.index_of?(sql.strip))
            sql = change.schema[i].metadata.try(&.[TableWriter::DEFAULT]?) || "NULL"
          end
          result[i] = Sql::Expression.parse(sql, inputs, target: Sql::Type.from_field(change.schema[i]))
        end
        inner.each do |i, parts|
          field = change.schema[i]
          source = parts.join(", ") { |path, sql| "#{field.name}.#{path.join('.')} = #{sql}" }
          known = parts.map { |path, sql| {path, Sql::Parser.parse(sql)} }
          # Unqualified, `field.name` could also be a column of the merge source.
          current = if inputs[0].schema.size == 0
                      Sql::Ast.new(Sql::Ast::Kind::Cast, name: "cast", args: [Sql::Ast.literal(nil, Sql::Type::NULL)], type: Sql::Type.from_field(field))
                    else
                      Sql::Ast.column([inputs[0].names.first? || "target", field.name])
                    end
          result[i] = Sql::Expression.new(source, with_fields(field, current, known, field.name), inputs, target: Sql::Type.from_field(field))
        end
        result
      end

      # The struct `current` of the type of `field` with other values for some of its fields.
      private def self.with_fields(field : Arrow::Field, current : Sql::Ast, values : Array({Array(String), Sql::Ast}), at : String) : Sql::Ast
        args = [] of Sql::Ast
        NestedColumns.children(field.data_type).each do |child|
          mine, rest = values.partition { |path, _| path[0].compare(child.name, case_insensitive: true, options: Unicode::CaseOptions::Fold) == 0 }
          values = rest
          name = Sql::Ast.literal(child.name, Sql::Type::STRING)
          value = Sql::Ast.call(".", [current, name])
          path = "#{at}.#{child.name}"
          if whole = mine.find { |parts, _| parts.size == 1 }
            raise ArgumentError.new("Column #{path.inspect} is assigned twice") if mine.size > 1
            value = whole[1]
          elsif !mine.empty?
            raise Arrow::SchemaError.new("Column #{path.inspect} is not a struct") if !child.data_type.struct? || DeltaSchemaCodec.variant?(child)
            value = with_fields(child, value, mine.map { |parts, ast| {parts[1..], ast} }, path)
          end
          args << name << value
        end
        values.first?.try { |path, _| raise Arrow::SchemaError.new("Column #{"#{at}.#{path.join('.')}".inspect} is not in the Delta table schema") }
        Sql::Ast.call("named_struct", args)
      end

      # The column that `name` is or lies in, and the path below it.
      private def self.target(schema : Arrow::Schema, name : String) : {Int32, Array(String)}
        NestedColumns.index(schema.fields, name).try { |i| return {i, [] of String} }
        parts = TableSchema.split_names(name).first? || [name]
        i = NestedColumns.index(schema.fields, parts[0]) if parts.size > 1
        # Fails with the message for unknown columns.
        return {column(schema, name), [] of String} unless i
        raise Arrow::SchemaError.new("Column #{parts[0].inspect} is not a struct") if !schema[i].data_type.struct? || DeltaSchemaCodec.variant?(schema[i])
        {i, parts[1..]}
      end

      # :nodoc:
      def self.column(schema : Arrow::Schema, name : String) : Int32
        schema.index_of?(name) ||
          schema.fields.index { |f| f.name.compare(name, case_insensitive: true, options: Unicode::CaseOptions::Fold) == 0 } ||
          raise Arrow::SchemaError.new("Column #{name.inspect} is not in the Delta table schema")
      end
    end

    # :nodoc:
    # Joins a target table with source rows held in memory and applies the clauses of a `Merge`.
    class MergeRun
      # Up to this many distinct keys, target files are skipped by an exact list of keys.
      private MAX_KEY_LIST = 1_000

      private record Bound, condition : Sql::Expression?, delete : Bool, action : UInt8, values : RowChange::Assignments? do
        def applies?(row : Sql::Row) : Bool
          (cond = @condition) ? cond.true?(row) : true
        end
      end

      # Equality of an expression over the target with one over the source.
      private record Key, target : Sql::Typed, source : Sql::Typed, column : Arrow::Field?

      alias KeyValue = Sql::Value | Array(Sql::Value)

      @updates = [] of RowChange::Assignments
      @heads = {} of KeyValue => Int32
      @nexts = [] of Int32

      def initialize(@change : RowChange, @merge : Merge, on : String, @source : Arrow::RecordBatch, target_name : String, source_name : String, @pool : Arrow::MemoryPool)
        none = Sql::Input.new(Arrow::Schema.new([] of Arrow::Field))
        target = Sql::Input.new(@change.schema, [target_name])
        source = Sql::Input.new(@source.schema, [source_name])
        @source_name = source_name
        @inputs = [target, source].as(Array(Sql::Input))
        @on = Sql::Expression.condition(on, @inputs)
        @matched = @merge.matched.map { |clause| bind(clause, @inputs) }.as(Array(Bound))
        @by_source = @merge.not_matched_by_source.map { |clause| bind(clause, [target, none]) }.as(Array(Bound))
        @inserts = @merge.not_matched.map { |clause| bind(clause, [none, source], insert: true) }.as(Array(Bound))
        @keys = equi_keys.as(Array(Key))
        @matches = BitArray.new(@source.row_count).as(BitArray)
        index_source
      end

      private def bind(clause : Merge::Clause, inputs : Array(Sql::Input), insert : Bool = false) : Bound
        condition = clause.condition.try { |sql| Sql::Expression.condition(sql, inputs) }
        return Bound.new(condition, true, RowChange::DELETE, nil) if clause.delete
        values = clause.values.try { |assigned| Merge.assignments(@change, assigned, inputs) } || all_columns(inputs)
        return Bound.new(condition, false, RowChange::KEEP, values) if insert
        raise ArgumentError.new("Too many update clauses") if @updates.size >= 200
        @updates << values
        Bound.new(condition, false, RowChange::UPDATE + (@updates.size - 1), values)
      end

      # Assigns every column of the target the source column of the same name.
      private def all_columns(inputs : Array(Sql::Input)) : RowChange::Assignments
        schema = @change.schema
        RowChange::Assignments.new(schema.size) do |i|
          name = schema[i].name
          unless found = @source.schema.fields.find { |f| f.name.compare(name, case_insensitive: true, options: Unicode::CaseOptions::Fold) == 0 }
            next if @change.writer.computed?(i)
            raise Arrow::SchemaError.new("Merge source has no column for #{name.inspect}; name the columns to assign")
          end
          @change.writer.ensure_assignable!(i)
          ast = Sql::Ast.new(Sql::Ast::Kind::Column, parts: [@source_name, found.name])
          Sql::Expression.new("#{@source_name}.#{found.name}", ast, inputs, target: Sql::Type.from_field(schema[i]))
        end
      end

      # Splits the join condition into comparable keys; the full condition is checked again
      # for every pair with equal keys.
      private def equi_keys : Array(Key)
        binder = Sql::Binder.new(@inputs, @on.now)
        keys = [] of Key
        @on.ast.conjuncts.each do |term|
          next unless term.call?("=")
          sides = term.args.map { |arg| side_of(arg, binder) }
          next unless sides[0] && sides[1] && sides[0] != sides[1]
          left, right = sides[0] == 0 ? {term.args[0], term.args[1]} : {term.args[1], term.args[0]}
          target, source = binder.bind(left), binder.bind(right)
          type = binder.common(target.type, source.type)
          raise ExpressionError.new(@on.source, "values of type #{type} cannot be compared") unless type.comparable?
          column = binder.column_of(left, 0) if type == target.type
          keys << Key.new(binder.cast(target, type), binder.cast(source, type), column)
        end
        keys
      end

      # The only input that `ast` reads, if there is exactly one.
      private def side_of(ast : Sql::Ast, binder : Sql::Binder) : Int32?
        sides = Set(Int32).new
        ast.each_column { |parts| sides << binder.resolve(parts, 0)[0] }
        sides.size == 1 ? sides.first : nil
      end

      private def index_source : Nil
        return if @keys.empty?
        row = Sql::Row.new([[] of Arrow::ColumnArray, @source.columns])
        rows = @source.row_count
        @nexts = Array(Int32).new(rows, -1)
        # Backwards, so that chains list the rows in order.
        (rows - 1).downto(0) do |s|
          row.index[1] = s
          key = key_of(row, &.source)
          next if key.nil?
          @nexts[s] = @heads[key]? || -1
          @heads[key] = s
        end
      end

      # Key of the current row, or `nil` if part of it is null and equals nothing.
      private def key_of(row : Sql::Row, & : Key -> Sql::Typed) : KeyValue
        if @keys.size == 1
          return normal(evaluate(yield(@keys[0]), row))
        end
        result = Array(Sql::Value).new(@keys.size)
        @keys.each do |key|
          value = evaluate(yield(key), row)
          return if value.nil?
          result << normal(value)
        end
        result
      end

      private def evaluate(typed : Sql::Typed, row : Sql::Row) : Sql::Value
        typed.eval.call(row)
      rescue ex : Sql::EvaluationError | OverflowError
        raise ExpressionError.new(@on.source, ex.message || "value is out of range")
      end

      # SQL equality treats all NaN alike, and both zeros.
      private def normal(value : Sql::Value) : Sql::Value
        return Sql::Composite.new(value.items.map { |item| normal(item) }, value.keys) if value.is_a?(Sql::Composite)
        return value unless value.is_a?(Float64)
        return "NaN" if value.nan?
        value == 0 ? 0.0 : value
      end

      def run : Nil
        merge_targets unless @matched.empty? && @by_source.empty? && @inserts.empty?
        insert_rows unless @inserts.empty?
      end

      private def merge_targets : Nil
        return if @source.row_count == 0 && @by_source.empty?
        @change.candidates(@by_source.empty? ? target_predicates : [] of Arrow::Predicate).each do |add|
          @change.open(add) do |file|
            sources = file.batches.map { |batch| Array(Int32).new(batch.row_count, -1) }
            file.batches.each_with_index { |batch, b| match(batch, file.actions[b], sources[b]) }
            @change.apply(file, @updates, @source.columns, sources)
          end
        end
      end

      # Restrictions on target rows that any match has to satisfy.
      private def target_predicates : Array(Arrow::Predicate)
        result = [] of Arrow::Predicate
        @on.to_predicate(0).try { |pred| result << pred }
        @keys.each do |key|
          next unless field = key.column
          next if field.data_type.nested? || field.data_type.kind.in?(Arrow::TypeKind::Float32, Arrow::TypeKind::Float64)
          values = source_keys(key)
          next if values.empty?
          min, max = values.minmax_by? { |v| Ordered.new(v) } || next
          result << if values.size <= MAX_KEY_LIST
            Arrow::Predicate.in_list(field.name, values.map { |v| predicate_value(v, field) })
          else
            Arrow::Predicate.gte(field.name, predicate_value(min, field)).and(Arrow::Predicate.lte(field.name, predicate_value(max, field)))
          end
        end
        result
      end

      private struct Ordered
        include Comparable(Ordered)
        getter value : Sql::Value

        def initialize(@value)
        end

        def <=>(other : Ordered) : Int32
          Sql::Binder.compare(@value, other.value)
        end
      end

      private def source_keys(key : Key) : Array(Sql::Value)
        row = Sql::Row.new([[] of Arrow::ColumnArray, @source.columns])
        values = Set(Sql::Value).new
        @source.row_count.times do |s|
          row.index[1] = s
          value = evaluate(key.source, row)
          values << value unless value.nil?
        end
        values.to_a
      end

      private def predicate_value(value : Sql::Value, field : Arrow::Field) : Arrow::PredicateValue
        case value
        in Int64
          case field.data_type.kind
          when .timestamp?
            # A value between two units equals none, and rounding it down keeps ranges whole.
            per_second = Delta.units_per_second(field.data_type)
            per_second > 1_000_000 ? value * (per_second // 1_000_000) : value // (1_000_000 // per_second)
          when .date32? then value.to_i32
          else               value
          end
        in Sql::Composite                            then raise Error.new("Column #{field.name.inspect} of type #{field.data_type} is not used to skip files")
        in Nil, Bool, Int128, Float64, String, Bytes then value
        end
      end

      private def match(batch : Arrow::RecordBatch, actions : Bytes, sources : Array(Int32)) : Nil
        row = Sql::Row.new([batch.columns, @source.columns])
        single_delete = @matched.size == 1 && @matched[0].delete && @matched[0].condition.nil?
        actions.size.times do |r|
          next if actions[r] == RowChange::DEAD
          row.index[0] = r
          found = false
          applied = nil
          each_source(row) do |s|
            row.index[1] = s
            next unless @on.true?(row)
            found = true
            @matches[s] = true
            next unless clause = @matched.find(&.applies?(row))
            if applied && !single_delete
              raise Error.new("Merge source rows #{sources[r]} and #{s} both match and change the same target row")
            end
            next if applied
            applied = clause
            sources[r] = s
          end
          unless found || @by_source.empty?
            row.index[1] = -1
            applied = @by_source.find(&.applies?(row))
          end
          actions[r] = applied.action if applied
        end
      end

      private def each_source(row : Sql::Row, & : Int32 ->) : Nil
        if @keys.empty?
          @source.row_count.times { |s| yield s }
          return
        end
        key = key_of(row, &.target)
        return if key.nil?
        s = @heads[key]? || -1
        while s >= 0
          yield s
          s = @nexts[s]
        end
      end

      private def insert_rows : Nil
        picked = @inserts.map { [] of Int32 }
        row = Sql::Row.new([[] of Arrow::ColumnArray, @source.columns])
        @source.row_count.times do |s|
          next if @matches[s]
          row.index[1] = s
          @inserts.index(&.applies?(row)).try { |c| picked[c] << s }
        end
        @inserts.each_with_index do |clause, c|
          values = clause.values
          next if picked[c].empty? || values.nil?
          fields = [] of Arrow::Field
          columns = [] of Arrow::ColumnArray
          begin
            values.each_with_index do |expr, i|
              next unless expr
              field = @change.schema[i]
              fields << Arrow::Field.new(field.name, field.data_type, nullable: true)
              columns << Sql::Columns.build(field.data_type, picked[c].map { |s| row.index[1] = s; expr.eval(row) }, @pool)
            end
            batch = Arrow::RecordBatch.new(Arrow::Schema.new(fields), columns, picked[c].size)
          rescue ex
            columns.each(&.release)
            raise ex
          end
          begin
            check_nulls(batch)
            @change.insert(batch)
          ensure
            batch.release
          end
        end
      end

      # Explicit nulls are not replaced by defaults.
      private def check_nulls(batch : Arrow::RecordBatch) : Nil
        batch.schema.fields.each_with_index do |field, i|
          next if batch.columns[i].null_count == 0 || @change.schema[@change.schema.index_of(field.name)].nullable?
          raise ConstraintViolationError.new(field.name, "NOT NULL column #{field.name.inspect} was given null values")
        end
      end
    end

    class DeltaLog
      # Merges source rows into the table: updates, deletes, and inserts depending on whether
      # `on` finds a counterpart, all in one commit. The rules are given in the block, see `Merge`.
      #
      # Raises if several source rows would change the same target row. Does not consume `batches`.
      def merge(
        schema : Arrow::Schema,
        batches : Array(Arrow::RecordBatch),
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
        merge = Merge.new
        yield merge
        if merge.matched.empty? && merge.not_matched.empty? && merge.not_matched_by_source.empty?
          raise ArgumentError.new("Merge has no clauses")
        end
        raise ArgumentError.new("Merge needs different aliases for target and source") if target_alias.compare(source_alias, case_insensitive: true) == 0
        source = batches.empty? ? empty_batch(schema, pool) : Arrow::Kernels.concat_batches(batches, schema, pool)
        begin
          change_rows("MERGE", {"predicate" => [on].to_json}, pool, options, write_stats, deletion_vectors, max_retries, inline_vectors) do |change|
            MergeRun.new(change, merge, on, source, target_alias, source_alias, pool).run
          end
        ensure
          source.release
        end
      end

      private def empty_batch(schema : Arrow::Schema, pool : Arrow::MemoryPool) : Arrow::RecordBatch
        columns = schema.fields.map { |f| Sql::Columns.build(f.data_type, [] of Sql::Value, pool).as(Arrow::ColumnArray) }
        Arrow::RecordBatch.new(schema, columns, 0)
      end
    end
  end
end
