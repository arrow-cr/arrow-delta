# Helpers to build and inspect small tables.
module TableHelpers
  extend self

  alias Cell = Arrow::Delta::Sql::Value

  def int(name : String, nullable = true, metadata : Hash(String, String)? = nil) : Arrow::Field
    Arrow::Field.new(name, Arrow::DataType.int64, nullable: nullable, metadata: metadata)
  end

  def text(name : String, metadata : Hash(String, String)? = nil) : Arrow::Field
    Arrow::Field.new(name, Arrow::DataType.utf8_view, metadata: metadata)
  end

  def field(name : String, type : Arrow::DataType, metadata : Hash(String, String)? = nil) : Arrow::Field
    Arrow::Field.new(name, type, metadata: metadata)
  end

  # Batch from rows of cells in the binder's representation (integers as Int64 and so on).
  def batch(fields : Array(Arrow::Field), rows : Array, pool) : Arrow::RecordBatch
    columns = fields.map_with_index do |f, i|
      Arrow::Delta::Sql::Columns.build(f.data_type, rows.map { |row| cell(row[i]).as(Cell) }, pool).as(Arrow::ColumnArray)
    end
    Arrow::RecordBatch.new(Arrow::Schema.new(fields.map { |f| Arrow::Field.new(f.name, f.data_type) }), columns, rows.size)
  end

  private def cell(value) : Cell
    (value.is_a?(Int32) ? value.to_i64 : value).as(Cell)
  end

  def append(table : Arrow::Delta::DeltaTable, fields : Array(Arrow::Field), rows : Array, pool) : Nil
    data = batch(fields, rows, pool)
    table.append([data], pool: pool)
  ensure
    data.try(&.release)
  end

  # Rows as text, sorted, because files are read in no fixed order.
  def rows(batches : Array(Arrow::RecordBatch), columns : Array(String)? = nil) : Array(String)
    result = [] of String
    batches.each do |b|
      wanted = columns ? columns.map { |name| b.schema.index_of(name) } : (0...b.columns.size).to_a
      b.row_count.times do |k|
        i = b.selection.try(&.[k].to_i32) || k
        result << wanted.join('|') { |c| show(b.columns[c], i) }
      end
      b.release
    end
    result.sort!
  end

  def rows(table : Arrow::Delta::DeltaTable, pool, columns : Array(String)? = nil, predicates = [] of Arrow::Predicate) : Array(String)
    rows(table.read_batches(predicates: predicates, pool: pool), columns)
  end

  private def show(column : Arrow::ColumnArray, i : Int32) : String
    value = Arrow::Delta::Sql::Columns.get(column, i)
    return "∅" if value.nil?
    return value.to_s if value.is_a?(Bool)
    Arrow::Delta::Sql::Binder.stringify(value, Arrow::Delta::Sql::Type.from_arrow(column.data_type))
  end

  def configuration(table : Arrow::Delta::DeltaTable) : Hash(String, String)
    (table.snapshot.metadata || raise "no metadata").configuration
  end

  # Raw actions of a commit.
  def commit(table : Arrow::Delta::DeltaTable, version = table.snapshot.version) : Array(JSON::Any)
    String.new(table.log.store.get(table.log.commit_path(version.to_i64))).lines.map { |line| JSON.parse(line) }
  end
end
