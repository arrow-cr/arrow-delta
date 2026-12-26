require "./spec_helper"

# Expressions with their type and values as computed by Spark 4.3 in ANSI mode, `!` for an error.
module SparkExpressions
  extend self

  private alias Sql = Arrow::Delta::Sql

  FIXTURES = File.join(__DIR__, "fixtures")
  TYPES    = {
    "id" => "int", "b" => "tinyint", "sh" => "smallint", "i" => "int", "j" => "int", "l" => "bigint", "f" => "float", "d" => "double",
    "n1" => "decimal(10,2)", "n2" => "decimal(38,10)", "n3" => "decimal(5,5)", "n4" => "decimal(28,0)", "s" => "string", "ns" => "string",
    "dt" => "date", "ts" => "timestamp", "tn" => "timestamp_ntz", "bo" => "boolean", "bp" => "boolean", "bi" => "binary",
  }
  ROWS = <<-SQL.lines
    0;1;2;3;4;5;1.5;2.5;12.34;1.0000000000;0.12345;1234567890123456789012345678;'abc';'1';2024-02-29;2024-02-29 12:34:56.789;2024-02-29 01:02:03;true;false;x'6162'
    1;;;;;;;;;;;;;;;;;;;
    2;-128;-32768;-2147483648;-1;-9223372036854775808;-0.0;-0.0;-99999999.99;-1234567890123456789012345678.1234567891;-0.99999;-9999999999999999999999999999;'';'';1900-01-01;1900-01-01 00:00:00;1969-12-31 23:59:59.999999;false;true;x''
    3;127;32767;2147483647;0;9223372036854775807;3.4E38;1.7E308;99999999.99;9999999999999999999999999999.9999999999;0.99999;9999999999999999999999999999;'ABC';'-7';9999-12-31;9999-12-31 23:59:59.999999;2024-12-31 23:59:59;true;true;x'ff00'
    4;0;0;0;7;0;0.0;0.0;0.00;0.0000000000;0.00000;0;'héllo wörld';'12.5';1970-01-01;1970-01-01 00:00:00;1970-01-01 00:00:00;false;false;x'00'
    5;-3;-7;-10;;-3;NaN;NaN;-0.05;0.0000000005;-0.00005;-1;' pad ';'2024-02-29';1969-12-31;1969-12-31 23:59:59.5;;;true;
    6;7;100;16777217;3;9007199254740993;inf;-inf;0.05;3.1415926536;0.50000;5;'a%b_c';'true';2024-12-30;2024-12-30 00:00:00.000001;2023-03-31 10:00:00;;;x'616263'
    7;5;;1;1;1;0.1;0.1;2.50;;0.12500;;'Zebra';'abc';;;1582-10-15 00:00:00;true;;x'c3a9'
    SQL

  def fixture(name : String) : Array(Array(String?))
    File.read_lines(File.join(FIXTURES, name)).map { |line| Array(String?).from_json(line) }
  end

  def constant(sql : String) : Sql::Value
    Sql::Expression.parse(sql, [] of Sql::Input).eval(Sql::Row.empty)
  end

  # One batch with the rows above.
  def batch(pool) : Arrow::RecordBatch
    names = TYPES.keys
    fields = names.map do |name|
      type = Arrow::Delta::DeltaSchemaCodec.primitive_type({"tinyint" => "byte", "smallint" => "short", "bigint" => "long"}.fetch(TYPES[name], TYPES[name]))
      Arrow::Field.new(name, type)
    end
    rows = ROWS.map do |line|
      line.split(';').map_with_index do |cell, i|
        cell.empty? ? nil.as(Sql::Value) : constant(cell.includes?('\'') ? cell : "cast('#{cell}' as #{TYPES[names[i]]})")
      end
    end
    TableHelpers.batch(fields, rows, pool)
  end

  # Results of `sql` for all rows, or its type along with them.
  def evaluate(sql : String, batch : Arrow::RecordBatch?) : {String, Array(String?)}
    inputs = batch ? [Sql::Input.new(batch.schema)] : [] of Sql::Input
    count = batch.try(&.row_count) || 1
    begin
      expression = Sql::Expression.parse(sql, inputs)
    rescue Arrow::Delta::ExpressionError
      return {"error", Array(String?).new(count, "!")}
    end
    row = batch ? Sql::Row.new([batch.columns.to_a]) : Sql::Row.empty
    values = Array(String?).new(count) do |i|
      row.index[0] = i if batch
      value = expression.eval(row)
      value.nil? ? nil : Sql::Binder.stringify(value, expression.type)
    rescue Arrow::Delta::ExpressionError
      "!"
    end
    type = expression.type.to_s.downcase.delete(' ')
    {type == "null" ? "void" : type, values}
  end
end

describe "Delta SQL expressions compared with Spark" do
  SparkExpressions.fixture("spark_constants.jsonl").each do |(sql, type, value)|
    it "evaluates #{sql}" do
      found, values = SparkExpressions.evaluate(sql || "", nil)
      values.should eq([value])
      found.should eq(type) unless value == "!"
    end
  end

  it "evaluates random expressions over columns of all types" do
    with_checked_pool do |pool|
      data = SparkExpressions.batch(pool)
      begin
        SparkExpressions.fixture("spark_expressions.jsonl").each do |expected|
          sql = expected[0] || ""
          found, values = SparkExpressions.evaluate(sql, data)
          {sql, found, values}.should eq({sql, expected[1], expected[2..]})
        end
      ensure
        data.release
      end
    end
  end

  it "raises its own error for any text that is cast" do
    ["9223372036854775808", "９", "1e99999999", "9999999-99-99", "2024-01-01 1:1:1 Nowhere/Land", "2024-01-01 1:1:1 ../../etc", "\u0000"].each do |text|
      SparkExpressions::TYPES.values.uniq!.each do |type|
        SparkExpressions.evaluate("cast('#{text}' as #{type})", nil)
        SparkExpressions.evaluate("cast(cast('#{text}' as string) as #{type})", nil)[1].size.should eq(1)
      end
    end
  end
end
