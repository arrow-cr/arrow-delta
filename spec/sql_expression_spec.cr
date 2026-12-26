require "./spec_helper"

private alias Sql = Arrow::Delta::Sql

private FIELDS = [TableHelpers.int("a"), TableHelpers.text("s"), TableHelpers.field("d", Arrow::DataType.decimal128(10, 2)), TableHelpers.field("t", Arrow::DataType.timestamp(Arrow::TimeUnit::Microsecond, "UTC")), TableHelpers.int("odd name")]

private def evaluate(source : String, pool) : String
  data = TableHelpers.batch(FIELDS, [[7, "abc", 1250_i128, 1_709_210_096_789_000_i64, nil]], pool)
  expression = Sql::Expression.parse(source, [Sql::Input.new(data.schema, ["t"])])
  value = expression.eval(Sql::Row.new([data.columns]))
  value.nil? ? "NULL" : Sql::Binder.stringify(value, expression.type)
ensure
  data.try(&.release)
end

describe "Delta SQL expressions" do
  # Expected values as computed by Spark 4.3.
  {
    "a + 1"                                      => "8",
    "-a % 3"                                     => "-1",
    "7/2"                                        => "3.5",
    "10.5/3.25"                                  => "3.230769",
    "d * 1.5"                                    => "18.750",
    "cast('12.345' as decimal(6,2))"             => "12.35",
    "cast(-3.7D as int)"                         => "-3",
    "try_cast('abc' as int)"                     => "NULL",
    "null and false"                             => "false",
    "3 in (1,2,null)"                            => "NULL",
    "a between 7 and 8"                          => "true",
    "s like 'a_c'"                               => "true",
    "`odd name` is null"                         => "true",
    "t.a <=> null"                               => "false",
    "case when a = 1 then 'x' else upper(s) end" => "ABC",
    "coalesce(`odd name`, a)"                    => "7",
    "substring(s, 2, 1) || '\\n'"                => "b\n",
    "year(t) * 100 + month(t)"                   => "202402",
    "cast(t as date)"                            => "2024-02-29",
    "date_trunc('HOUR', t)"                      => "2024-02-29 12:00:00",
    "round(d, '1')"                              => "12.5",
    "date'2024-03-01' > cast(t as date)"         => "true",
    "NOT (a > 5 OR s = 'q')"                     => "false",
  }.each do |source, expected|
    it "evaluates #{source}" do
      with_checked_pool { |pool| evaluate(source, pool).should eq(expected) }
    end
  end

  {
    "cast('abc' as int)"           => /cast/i,
    "2147483647+1"                 => /does not fit INT/,
    "nosuch(a)"                    => /nosuch/,
    "missing > 1"                  => /missing/,
    "a +"                          => /expected|end/i,
    "a > 'x' extra"                => /extra/,
    "(select 1)"                   => /./,
    "'open"                        => /./,
    "(" * 5000 + "1"               => /deep|nest/i,
    "now(a)"                       => /takes 0 arguments/,
    "and(true)"                    => /expected|unexpected|takes 2/,
    "isnan()"                      => /takes 1 argument/,
    "greatest()"                   => /arguments/,
    "timestampadd(a)"              => /takes 3 arguments/,
    "timestampadd('age', 1, t)"    => /unknown unit of time "age"/,
    "timestampdiff(1, t, t)"       => /unknown unit of time "1"/,
    "round(d, a)"                  => /constant number of digits/,
    "cast(repeat('9', 60) as int)" => /does not fit INT/,
  }.each do |source, message|
    it "refuses #{source[0, 20]}" do
      with_checked_pool do |pool|
        expect_raises(Arrow::Delta::ExpressionError, message) { evaluate(source, pool) }
      end
    end
  end

  it "survives arbitrary input" do
    random = Random.new(3)
    words = %w[a s d t ( ) + - * / % = <> < > <=> and or not in is null like between case when then else end cast as int string decimal(5,2) date ' ` " 1 2.5 1e5 0x \\ ; -- /* */ || ! ~ interval year coalesce concat] << ","
    with_checked_pool do |pool|
      2000.times do
        source = Array.new(random.rand(1..12)) { words.sample(random) }.join(random.rand(4) == 0 ? "" : " ")
        begin
          evaluate(source, pool)
        rescue Arrow::Delta::ExpressionError
        end
      end
    end
  end
end
