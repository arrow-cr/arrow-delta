require "digest/crc32"
require "uuid"
require "object-store"
require "./errors"

module Arrow
  module Delta
    # Descriptor of a Delta deletion vector: the set of physical row indexes that
    # are logically deleted from the data file it is attached to.
    struct DeletionVector
      # Storage kind: `"u"` (relative file with UUID name), `"p"` (absolute path), or `"i"` (inline).
      getter storage_type : String

      # Base85-encoded UUID or inline payload, or an absolute path, depending on `#storage_type`.
      getter path_or_inline_dv : String

      # Byte offset of the vector inside its file (`nil` for inline vectors).
      getter offset : Int32?

      # Size in bytes of the serialized bitmap (before Base85 encoding when inline).
      getter size_in_bytes : Int32

      # Number of rows deleted by this vector.
      getter cardinality : Int64

      # Creates a deletion vector descriptor.
      def initialize(
        @storage_type : String,
        @path_or_inline_dv : String,
        @size_in_bytes : Int32,
        @cardinality : Int64,
        @offset : Int32? = nil,
      )
      end

      # Creates an inline vector of the ascending row `positions`.
      def self.inline(positions : Array(Int64)) : DeletionVector
        payload = RoaringPositions.encode(positions)
        # Base85 works on groups of four bytes; the true size is recorded separately.
        padded = Bytes.new((payload.size + 3) // 4 * 4)
        payload.copy_to(padded)
        new("i", Z85.encode(padded), payload.size, positions.size.to_i64)
      end

      # Stores one vector per list of ascending row positions in a new deletion vector file
      # below `table_path`, returning the descriptors in the same order.
      def self.write_file(store : ::ObjectStore, table_path : String, vectors : Array(Array(Int64))) : Array(DeletionVector)
        return [] of DeletionVector if vectors.empty?
        be = IO::ByteFormat::BigEndian
        uuid = UUID.random
        io = IO::Memory.new
        io.write_byte(1_u8) # format version
        encoded_id = Z85.encode(uuid.bytes.to_slice)
        result = vectors.map do |positions|
          payload = RoaringPositions.encode(positions)
          offset = io.pos.to_i32
          io.write_bytes(payload.size, be)
          io.write(payload)
          io.write_bytes(Digest::CRC32.checksum(payload), be)
          new("u", encoded_id, payload.size, positions.size.to_i64, offset)
        end
        store.put(Arrow::Dataset::StorePaths.join(table_path, "deletion_vector_#{uuid}.bin"), io.to_slice)
        result
      end

      # Table-relative or absolute path of the file holding this vector, or `nil` when it is inline.
      def file_path : String?
        case @storage_type
        when "u" then relative_file_path
        when "p" then @path_or_inline_dv
        end
      end

      # Identifier that, together with the data file path, forms the primary key
      # of a logical file in the Delta log.
      def unique_id : String
        if off = @offset
          "#{@storage_type}#{@path_or_inline_dv}@#{off}"
        else
          "#{@storage_type}#{@path_or_inline_dv}"
        end
      end

      # :nodoc:
      def to_json(json : JSON::Builder) : Nil
        json.object do
          json.field "storageType", @storage_type
          json.field "pathOrInlineDv", @path_or_inline_dv
          if off = @offset
            json.field "offset", off
          end
          json.field "sizeInBytes", @size_in_bytes
          json.field "cardinality", @cardinality
        end
      end

      # Loads and decodes the ascending physical row positions deleted by this
      # vector. The block resolves a table-relative or absolute path to its
      # location in `store`.
      def read_positions(store : ::ObjectStore, & : String -> String) : Array(Int64)
        payload = case @storage_type
                  when "i"
                    raw = Z85.decode(@path_or_inline_dv)
                    raise Error.new("Delta deletion vector is truncated") if @size_in_bytes < 0 || raw.size < @size_in_bytes
                    raw[0, @size_in_bytes]
                  when "u" then read_file_payload(store, yield relative_file_path)
                  when "p" then read_file_payload(store, yield @path_or_inline_dv)
                  else          raise Arrow::UnsupportedError.new("Unknown Delta deletion vector storage type: #{@storage_type.inspect}")
                  end
        positions = RoaringPositions.decode(payload, @cardinality)
        unless positions.size == @cardinality
          raise Error.new("Delta deletion vector holds #{positions.size} rows, expected #{@cardinality}")
        end
        positions
      rescue ex : IndexError | OverflowError
        raise Error.new("Delta deletion vector is corrupt: #{ex.message}")
      end

      private def relative_file_path : String
        encoded = @path_or_inline_dv
        raise Error.new("Invalid Delta deletion vector path: #{encoded.inspect}") if encoded.bytesize < 20
        prefix = encoded.byte_slice(0, encoded.bytesize - 20)
        uuid = UUID.new(Z85.decode(encoded.byte_slice(encoded.bytesize - 20, 20)))
        name = "deletion_vector_#{uuid}.bin"
        prefix.empty? ? name : "#{prefix}/#{name}"
      end

      private def read_file_payload(store : ::ObjectStore, path : String) : Bytes
        bytes = store.get(path)
        off = @offset || 0
        size = @size_in_bytes
        if off < 0 || size < 0 || off.to_i64 + 8_i64 + size > bytes.size
          raise Error.new("Delta deletion vector file #{path.inspect} is truncated")
        end
        stored = IO::ByteFormat::BigEndian.decode(Int32, bytes[off, 4])
        raise Error.new("Delta deletion vector size mismatch in #{path.inspect}: #{stored} != #{size}") unless stored == size
        payload = bytes[off + 4, size]
        checksum = IO::ByteFormat::BigEndian.decode(UInt32, bytes[off + 4 + size, 4])
        raise Error.new("Delta deletion vector checksum mismatch in #{path.inspect}") unless checksum == Digest::CRC32.checksum(payload)
        payload
      end
    end

    # :nodoc:
    # ZeroMQ Base85 codec used by Delta for UUIDs and inline deletion vectors.
    module Z85
      ALPHABET = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#"

      private LOOKUP = begin
        table = StaticArray(Int32, 256).new(-1)
        ALPHABET.each_byte.with_index { |b, i| table[b] = i }
        table
      end

      # Encodes `data`, whose size must be a multiple of four.
      def self.encode(data : Bytes) : String
        raise ArgumentError.new("Base85 input size must be a multiple of 4, got #{data.size}") unless data.size.divisible_by?(4)
        alphabet = ALPHABET.to_slice
        String.new(data.size // 4 * 5) do |buffer|
          (data.size // 4).times do |g|
            value = IO::ByteFormat::BigEndian.decode(UInt32, data[g * 4, 4])
            4.downto(0) do |i|
              value, digit = value.divmod(85_u32)
              buffer[g * 5 + i] = alphabet[digit]
            end
          end
          {data.size // 4 * 5, data.size // 4 * 5}
        end
      end

      def self.decode(text : String) : Bytes
        raise Error.new("Invalid Base85 length: #{text.bytesize}") unless text.bytesize.divisible_by?(5)
        out_bytes = Bytes.new(text.bytesize // 5 * 4)
        src = text.to_slice
        (text.bytesize // 5).times do |g|
          acc = 0_u64
          5.times do |i|
            digit = LOOKUP[src[g * 5 + i]]
            raise Error.new("Invalid Base85 character in Delta deletion vector") if digit < 0
            acc = acc * 85_u64 + digit
          end
          raise Error.new("Invalid Base85 group in Delta deletion vector") if acc > UInt32::MAX
          IO::ByteFormat::BigEndian.encode(acc.to_u32, out_bytes[g * 4, 4])
        end
        out_bytes
      end
    end

    # :nodoc:
    # Codec for Delta's portable 64-bit RoaringBitmapArray serialization.
    module RoaringPositions
      MAGIC                 = 1681511377_u32
      COOKIE_NO_RUNS        =          12346
      COOKIE_RUNS           =          12347
      NO_OFFSET_THRESHOLD   =              4
      ARRAY_MAX_CARDINALITY =           4096

      # Serializes ascending, distinct, non-negative `positions`.
      def self.encode(positions : Array(Int64)) : Bytes
        positions.each_with_index do |pos, i|
          raise ArgumentError.new("Deletion vector rows must be ascending and non-negative") if pos < 0 || (i > 0 && positions[i - 1] >= pos)
        end
        le = IO::ByteFormat::LittleEndian
        io = IO::Memory.new
        io.write_bytes(MAGIC, le)
        bitmaps = split(positions) { |pos| pos >> 32 }
        io.write_bytes(bitmaps.size.to_u64, le)
        bitmaps.each do |key, from, to|
          io.write_bytes(key.to_u32, le)
          encode_bitmap(io, positions, from, to)
        end
        io.to_slice
      end

      # Ranges of `positions` sharing the same key, as `{key, from, to}`.
      private def self.split(positions : Array(Int64), from : Int32 = 0, to : Int32 = positions.size, & : Int64 -> Int64) : Array({Int64, Int32, Int32})
        ranges = [] of {Int64, Int32, Int32}
        i = from
        while i < to
          key = yield positions.unsafe_fetch(i)
          j = i + 1
          while j < to && (yield positions.unsafe_fetch(j)) == key
            j += 1
          end
          ranges << {key, i, j}
          i = j
        end
        ranges
      end

      private def self.encode_bitmap(io : IO::Memory, positions : Array(Int64), from : Int32, to : Int32) : Nil
        le = IO::ByteFormat::LittleEndian
        containers = split(positions, from, to) { |pos| (pos & 0xFFFF_FFFF_i64) >> 16 }
        sizes = containers.map do |_, first, last|
          card = last - first
          runs = 1
          (first + 1).upto(last - 1) { |i| runs += 1 if positions.unsafe_fetch(i) != positions.unsafe_fetch(i - 1) + 1 }
          plain = card <= ARRAY_MAX_CARDINALITY ? card * 2 : 8192
          2 + runs * 4 < plain ? {2 + runs * 4, runs} : {plain, 0}
        end
        has_runs = sizes.any? { |_, runs| runs > 0 }
        start = io.pos
        if has_runs
          io.write_bytes((COOKIE_RUNS | ((containers.size - 1) << 16)).to_u32!, le)
          flags = Bytes.new((containers.size + 7) // 8)
          sizes.each_with_index { |(_, runs), i| flags[i // 8] |= 1_u8 << (i % 8) if runs > 0 }
          io.write(flags)
        else
          io.write_bytes(COOKIE_NO_RUNS.to_u32, le)
          io.write_bytes(containers.size.to_u32, le)
        end
        containers.each do |key, first, last|
          io.write_bytes(key.to_u16, le)
          io.write_bytes((last - first - 1).to_u16, le)
        end
        if !has_runs || containers.size >= NO_OFFSET_THRESHOLD
          offset = (io.pos - start).to_u32 + containers.size.to_u32 * 4
          sizes.each do |size, _|
            io.write_bytes(offset, le)
            offset += size
          end
        end
        containers.each_with_index do |(_, first, last), c|
          runs = sizes[c][1]
          if runs > 0
            io.write_bytes(runs.to_u16, le)
            i = first
            while i < last
              j = i + 1
              while j < last && positions.unsafe_fetch(j) == positions.unsafe_fetch(j - 1) + 1
                j += 1
              end
              io.write_bytes((positions.unsafe_fetch(i) & 0xFFFF).to_u16, le)
              io.write_bytes((j - i - 1).to_u16, le)
              i = j
            end
          elsif last - first <= ARRAY_MAX_CARDINALITY
            first.upto(last - 1) { |idx| io.write_bytes((positions.unsafe_fetch(idx) & 0xFFFF).to_u16, le) }
          else
            bits = Bytes.new(8192)
            first.upto(last - 1) do |idx|
              low = (positions.unsafe_fetch(idx) & 0xFFFF).to_i32
              bits[low // 8] |= 1_u8 << (low % 8)
            end
            io.write(bits)
          end
        end
      end

      # Decodes `data`, refusing to materialize more than `limit` positions.
      def self.decode(data : Bytes, limit : Int64) : Array(Int64)
        le = IO::ByteFormat::LittleEndian
        magic = le.decode(UInt32, data[0, 4])
        raise Error.new("Unsupported Delta deletion vector format (magic #{magic})") unless magic == MAGIC
        bitmap_count = le.decode(UInt64, data[4, 8])
        raise Error.new("Delta deletion vector has too many bitmaps") if bitmap_count > data.size
        positions = Array(Int64).new
        pos = 12
        previous_key = -1_i64
        bitmap_count.times do
          key = le.decode(UInt32, data[pos, 4]).to_i64
          raise Error.new("Delta deletion vector bitmap keys are not ascending") unless key > previous_key
          previous_key = key
          pos = decode_bitmap(data, pos + 4, key << 32, positions, limit)
        end
        positions
      end

      private def self.decode_bitmap(data : Bytes, pos : Int32, base : Int64, positions : Array(Int64), limit : Int64) : Int32
        cookie = u32(data, pos)
        pos += 4
        runs = Bytes.empty
        if (cookie & 0xFFFF_u32) == COOKIE_RUNS
          count = (cookie >> 16).to_i32 + 1
          runs = data[pos, (count + 7) // 8]
          pos += runs.size
        elsif cookie == COOKIE_NO_RUNS
          count = u32(data, pos).to_i32
          raise Error.new("Delta deletion vector has too many containers") if count > 65_536
          pos += 4
        else
          raise Error.new("Unsupported roaring bitmap cookie #{cookie}")
        end

        header = data[pos, count * 4]
        pos += header.size
        pos += count * 4 if runs.empty? || count >= NO_OFFSET_THRESHOLD

        previous_key = -1
        count.times do |c|
          key = u16(header, c * 4)
          raise Error.new("Delta deletion vector container keys are not ascending") unless key > previous_key
          previous_key = key
          card = u16(header, c * 4 + 2) + 1
          high = base | (key.to_i64 << 16)
          if !runs.empty? && runs[c // 8].bit(c % 8) == 1
            pos = decode_runs(data, pos, high, positions, limit)
          else
            check_limit(positions, card, limit)
            pos = card <= ARRAY_MAX_CARDINALITY ? decode_array(data, pos, card, high, positions) : decode_bits(data, pos, high, positions)
          end
        end
        pos
      end

      private def self.decode_runs(data : Bytes, pos : Int32, high : Int64, positions : Array(Int64), limit : Int64) : Int32
        run_count = u16(data, pos)
        pos += 2
        next_low = 0
        run_count.times do
          start = u16(data, pos)
          length = u16(data, pos + 2) + 1
          pos += 4
          raise Error.new("Delta deletion vector runs are invalid") if start < next_low || start + length > 65_536
          next_low = start + length
          check_limit(positions, length, limit)
          length.times { |i| positions << (high | (start + i)) }
        end
        pos
      end

      private def self.decode_array(data : Bytes, pos : Int32, card : Int32, high : Int64, positions : Array(Int64)) : Int32
        previous = -1
        card.times do |i|
          low = u16(data, pos + i * 2)
          raise Error.new("Delta deletion vector rows are not ascending") unless low > previous
          previous = low
          positions << (high | low)
        end
        pos + card * 2
      end

      private def self.decode_bits(data : Bytes, pos : Int32, high : Int64, positions : Array(Int64)) : Int32
        1024.times do |w|
          word = IO::ByteFormat::LittleEndian.decode(UInt64, data[pos + w * 8, 8])
          while word != 0_u64
            positions << (high | (w * 64 + word.trailing_zeros_count))
            word &= word &- 1_u64
          end
        end
        pos + 8192
      end

      private def self.check_limit(positions : Array(Int64), extra : Int32, limit : Int64) : Nil
        raise Error.new("Delta deletion vector holds more than #{limit} rows") if positions.size.to_i64 + extra > limit
      end

      private def self.u16(data : Bytes, pos : Int32) : Int32
        IO::ByteFormat::LittleEndian.decode(UInt16, data[pos, 2]).to_i32
      end

      private def self.u32(data : Bytes, pos : Int32) : UInt32
        IO::ByteFormat::LittleEndian.decode(UInt32, data[pos, 4])
      end
    end
  end
end
