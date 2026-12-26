require "./values"

module Arrow
  module Delta
    module Sql
      # Date and timestamp helpers; the session time zone is UTC.
      module Temporal
        extend self

        MICROS_PER_DAY = 86_400_000_000_i64
        private DAY_NAMES      = %w(Monday Tuesday Wednesday Thursday Friday Saturday Sunday)
        private MONTH_NAMES    = %w(January February March April May June July August September October November December)
        private DATE_PATTERN   = /\A\s*([+-]?[0-9]{4,7})(?:-([0-9]{1,2})(?:-([0-9]{1,2})(?:[ T](.*))?)?)?\s*\z/
        private TIME_PATTERN   = /\A([0-9]{1,2})(?::([0-9]{1,2})(?::([0-9]{1,2})(?:\.([0-9]*))?)?)?\s*(\S+)?\s*\z/
        private OFFSET_PATTERN = /\A(?:UTC|GMT|UT)?([+-])([0-9]{1,2})(?::?([0-9]{2})(?::?([0-9]{2}))?)?\z/

        # Day of the proleptic Gregorian calendar, which `Time` only has for four-digit years.
        record Day, year : Int64, month : Int32, day : Int32

        # Time of a day.
        record Clock, hour : Int32, minute : Int32, second : Int32, micros : Int32

        # "chrono-Compatible Low-Level Date Algorithms", H. Hinnant: years start in March,
        # and the calendar repeats every 400 of them.
        def date(days : Int64) : Day
          era, rest = (days + 719_468).divmod(146_097)
          year = (rest - rest // 1_460 + rest // 36_524 - rest // 146_096) // 365
          day = rest - (365 * year + year // 4 - year // 100)
          part = (5 * day + 2) // 153
          month = (part < 10 ? part + 3 : part - 9).to_i32
          Day.new(year + era * 400 + (month <= 2 ? 1 : 0), month, (day - (153 * part + 2) // 5 + 1).to_i32)
        end

        # Days since 1970 of a day that may not exist.
        def days?(year : Int64, month : Int32, day : Int32) : Int64?
          return unless 1 <= month <= 12 && 1 <= day <= days_in_month(year, month)
          shifted = month <= 2 ? year - 1 : year
          era, rest = shifted.divmod(400)
          of_year = (153 * (month > 2 ? month - 3 : month + 9) + 2) // 5 + day - 1
          era * 146_097 + rest * 365 + rest // 4 - rest // 100 + of_year - 719_468
        end

        private def days(year : Int64, month : Int32, day : Int32) : Int64
          days?(year, month, day) || raise OverflowError.new
        end

        def days_in_month(year : Int64, month : Int32) : Int32
          return month.in?(4, 6, 9, 11) ? 30 : 31 unless month == 2
          year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) ? 29 : 28
        end

        def day_of_year(day : Day) : Int32
          (days(day.year, day.month, day.day) - days(day.year, 1, 1) + 1).to_i32
        end

        # From 1 for Monday to 7 for Sunday.
        def weekday(days : Int64) : Int32
          ((days + 3) % 7).to_i32 + 1
        end

        # Number of the ISO week, whose Thursday decides about the year.
        def week(days : Int64) : Int32
          (day_of_year(date(days - weekday(days) + 4)) - 1) // 7 + 1
        end

        def clock(micros : Int64) : Clock
          seconds, rest = (micros % MICROS_PER_DAY).divmod(1_000_000)
          Clock.new((seconds // 3600).to_i32, (seconds // 60 % 60).to_i32, (seconds % 60).to_i32, rest.to_i32)
        end

        def days(time : Time) : Int64
          time.to_unix // 86_400
        end

        def micros(time : Time) : Int64
          time.to_unix * 1_000_000 + time.nanosecond // 1_000
        end

        def parse_date?(text : ::String) : Int64?
          m = text.match(DATE_PATTERN) || return
          days?(m[1].to_i64, (m[2]? || "1").to_i, (m[3]? || "1").to_i)
        end

        # Without `zoned`, the time zone in `text` is of no interest: the result is a local time.
        def parse_timestamp?(text : ::String, zoned : Bool = true) : Int64?
          m = text.match(DATE_PATTERN) || return
          base = (days?(m[1].to_i64, (m[2]? || "1").to_i, (m[3]? || "1").to_i) || return) * MICROS_PER_DAY
          rest = m[4]? || return base
          return base if rest.blank?
          t = rest.match(TIME_PATTERN) || return
          hour, minute, second = t[1].to_i64, (t[2]? || "0").to_i64, (t[3]? || "0").to_i64
          return if hour > 23 || minute > 59 || second > 59
          fraction = (t[4]? || "").ljust(6, '0')[0, 6].to_i64
          local = base + (hour * 3600 + minute * 60 + second) * 1_000_000 + fraction
          offset = (zone = t[5]?) ? offset?(zone, local) || return : 0
          zoned ? local - offset * 1_000_000 : local
        rescue OverflowError
          nil
        end

        # Seconds by which local time in `zone` is ahead of UTC.
        private def offset?(zone : ::String, local : Int64) : Int64?
          return 0_i64 if zone.in?("Z", "UTC", "GMT", "UT")
          if m = zone.match(OFFSET_PATTERN)
            hours, minutes, seconds = m[2].to_i64, (m[3]? || "0").to_i64, (m[4]? || "0").to_i64
            size = hours * 3600 + minutes * 60 + seconds
            return if minutes > 59 || seconds > 59 || size > 18 * 3600
            return m[1] == "-" ? -size : size
          end
          return unless zone.includes?('/')
          d, t = date(local // MICROS_PER_DAY), clock(local)
          Time.local(d.year.to_i, d.month, d.day, t.hour, t.minute, t.second, location: Time::Location.load(zone)).offset.to_i64
        rescue Time::Location::InvalidLocationNameError | Time::Location::InvalidTZDataError | IO::Error | ArgumentError
          nil
        end

        def format_date(days : Int64) : ::String
          d = date(days)
          "#{format_year(d.year)}-#{pad(d.month)}-#{pad(d.day)}"
        end

        # As Java writes them: years beyond 9999 have a sign.
        private def format_year(year : Int64, width : Int32 = 4) : ::String
          return "-#{(-year).to_s.rjust(width, '0')}" if year < 0
          text = year.to_s.rjust(width, '0')
          text.size > width && width >= 4 ? "+#{text}" : text
        end

        private def pad(value : Int, width : Int32 = 2) : ::String
          value.to_s.rjust(width, '0')
        end

        def format_timestamp(micros : Int64) : ::String
          t = clock(micros)
          text = "#{format_date(micros // MICROS_PER_DAY)} #{pad(t.hour)}:#{pad(t.minute)}:#{pad(t.second)}"
          fraction = micros % 1_000_000
          fraction == 0 ? text : "#{text}.#{fraction.to_s.rjust(6, '0').rstrip('0')}"
        end

        def add_months(days : Int64, months : Int64) : Int64
          d = date(days)
          year, month = (d.year * 12 + d.month - 1 + months).divmod(12)
          days(year, month.to_i + 1, Math.min(d.day, days_in_month(year, month.to_i + 1)))
        end

        # Start of the `unit` containing `micros`, or `nil` for an unknown unit.
        def truncate(micros : Int64, unit : ::String) : Int64?
          case unit.downcase
          when "microsecond" then return micros
          when "millisecond" then return micros // 1_000 * 1_000
          when "second"      then return micros // 1_000_000 * 1_000_000
          when "minute"      then return micros // 60_000_000 * 60_000_000
          when "hour"        then return micros // 3_600_000_000 * 3_600_000_000
          when "day", "dd"   then return micros // MICROS_PER_DAY * MICROS_PER_DAY
          end
          truncate_date(micros // MICROS_PER_DAY, unit).try(&.*(MICROS_PER_DAY))
        end

        def truncate_date(days : Int64, unit : ::String) : Int64?
          d = date(days)
          case unit.downcase
          when "week"               then days - (weekday(days) - 1)
          when "month", "mon", "mm" then days(d.year, d.month, 1)
          when "quarter"            then days(d.year, (d.month - 1) // 3 * 3 + 1, 1)
          when "year", "yyyy", "yy" then days(d.year, 1, 1)
          end
        end

        # Formats with the common subset of Java's DateTimeFormatter patterns.
        def format(micros : Int64, pattern : ::String) : ::String?
          at = micros // MICROS_PER_DAY
          d, t = date(at), clock(micros)
          chars = pattern.chars
          i = 0
          ::String.build do |io|
            while c = chars[i]?
              if c == '\''
                j = i + 1
                if chars[j]? == '\''
                  io << '\''
                  i += 2
                  next
                end
                while (k = chars[j]?) && k != '\''
                  io << k
                  j += 1
                end
                i = j + 1
                next
              end
              unless c.ascii_letter?
                io << c
                i += 1
                next
              end
              n = 1
              while chars[i + n]? == c
                n += 1
              end
              i += n
              case c
              when 'y', 'u' then io << (n == 2 ? pad(d.year % 100) : format_year(d.year, n))
              when 'M', 'L'
                io << case n
                when 1, 2 then pad(d.month, n)
                when 3    then MONTH_NAMES[d.month - 1][0, 3]
                else           MONTH_NAMES[d.month - 1]
                end
              when 'd'           then io << pad(d.day, n)
              when 'D'           then io << pad(day_of_year(d), n)
              when 'H'           then io << t.hour.to_s.rjust(n, '0')
              when 'k'           then io << (t.hour == 0 ? 24 : t.hour).to_s.rjust(n, '0')
              when 'K'           then io << (t.hour % 12).to_s.rjust(n, '0')
              when 'h'           then io << (t.hour % 12 == 0 ? 12 : t.hour % 12).to_s.rjust(n, '0')
              when 'm'           then io << t.minute.to_s.rjust(n, '0')
              when 's'           then io << t.second.to_s.rjust(n, '0')
              when 'S'           then io << pad(t.micros, 6).ljust(n, '0')[0, n]
              when 'a'           then io << (t.hour < 12 ? "AM" : "PM")
              when 'E'           then io << (n < 4 ? DAY_NAMES[weekday(at) - 1][0, 3] : DAY_NAMES[weekday(at) - 1])
              when 'Q', 'q'      then io << quarter((d.month - 1) // 3 + 1, n)
              when 'X', 'z', 'V' then io << (c == 'X' ? "Z" : "UTC")
              when 'Z', 'x'      then io << (c == 'x' && n == 3 ? "+00:00" : "+0000")
              else                    return nil
              end
            end
          end
        end

        private def quarter(number : Int32, width : Int32) : ::String
          case width
          when 1, 2 then pad(number, width)
          when 3    then "Q#{number}"
          else           "#{number}#{{"st", "nd", "rd", "th"}[number - 1]} quarter"
          end
        end

        # Parses with fixed-width numeric patterns such as `yyyyMMdd HH:mm:ss.SSS`.
        def parse?(text : ::String, pattern : ::String) : Int64?
          fields = {'y' => 1970, 'M' => 1, 'd' => 1, 'H' => 0, 'm' => 0, 's' => 0}
          fraction = 0_i64
          ti = i = 0
          while c = pattern[i]?
            if c == '\''
              close = pattern.index('\'', i + 1) || return
              literal = pattern[(i + 1)...close]
              return unless text[ti, literal.size]? == literal
              ti += literal.size
              i = close + 1
              next
            end
            unless c.ascii_letter?
              return unless text[ti]? == c
              ti += 1
              i += 1
              next
            end
            n = 1
            while pattern[i + n]? == c
              n += 1
            end
            i += n
            if c == 'M' && n > 2
              rest = text[ti..]
              month = MONTH_NAMES.index { |name| rest.starts_with?(n == 3 ? name[0, 3] : name) } || return
              ti += n == 3 ? 3 : MONTH_NAMES[month].size
              fields[c] = month + 1
              next
            end
            width = n == 1 ? 2 : n
            start = ti
            while ti - start < width && text[ti]?.try(&.ascii_number?)
              ti += 1
            end
            digits = text[start...ti]
            return if digits.empty? || (n > 1 && digits.size != n && c != 'S')
            if c == 'S'
              fraction = digits.ljust(6, '0')[0, 6].to_i64
            elsif fields.has_key?(c)
              fields[c] = c == 'y' && n == 2 ? 2000 + digits.to_i : digits.to_i
            else
              return
            end
          end
          return unless ti == text.size
          micros(Time.utc(fields['y'], fields['M'], fields['d'], fields['H'], fields['m'], fields['s'])) + fraction
        rescue ArgumentError
          nil
        end
      end
    end
  end
end
