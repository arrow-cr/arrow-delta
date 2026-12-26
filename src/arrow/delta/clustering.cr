require "uuid"
require "arrow-row"
require "arrow-select"
require "./actions"
require "./column_layout"
require "./nested_columns"

module Arrow
  module Delta
    # :nodoc:
    # Order of the rows of clustered tables ("Clustered Table" in the Delta protocol).
    # `optimize` sorts groups of files, called cubes, along a Hilbert curve through the values
    # of the clustering columns, so that each file covers a small part of all of them.
    module Clustering
      extend self

      # Name of this implementation, by which it knows the files that it may arrange again.
      PROVIDER = "arrow-delta"

      # Tags of clustered files: the cube that they belong to, and how large it was.
      CUBE_ID   = "ARROW_DELTA_CUBE_ID"
      CUBE_SIZE = "ARROW_DELTA_CUBE_SIZE"

      # Files that make up a cube, as a multiple of the target file size.
      FILES_PER_CUBE = 4

      # Groups of files to arrange together. Leaves out cubes that are large enough, and files
      # that other implementations have clustered.
      def cubes(files : Array(AddAction), target : Int64) : Array(Array(AddAction))
        limit = target > Int64::MAX // FILES_PER_CUBE ? Int64::MAX : target * FILES_PER_CUBE
        open = files.reject do |add|
          next true unless add.clustering_provider.in?(nil, PROVIDER)
          add.deletion_vector.nil? && (cube_size?(add) || 0_i64) >= limit // 2
        end
        result = [] of Array(AddAction)
        cube = [] of AddAction
        bytes = 0_i64
        # Files of a cube stay together.
        open.sort_by! { |add| cube_id?(add) || "" }.each do |add|
          if bytes + add.size > limit && !cube.empty?
            result << cube
            cube = [] of AddAction
            bytes = 0_i64
          end
          cube << add
          bytes += add.size
        end
        result << cube unless cube.empty?
        result.reject { |group| arranged?(group) }
      end

      # Whether arranging `files` again would lead to the same.
      private def arranged?(files : Array(AddAction)) : Bool
        id = cube_id?(files[0]) || return false
        files.all? { |add| add.deletion_vector.nil? && cube_id?(add) == id }
      end

      private def cube_id?(add : AddAction) : String?
        add.tags.try(&.[CUBE_ID]?) if add.clustering_provider == PROVIDER
      end

      private def cube_size?(add : AddAction) : Int64?
        add.tags.try(&.[CUBE_SIZE]?).try(&.to_i64?) if add.clustering_provider == PROVIDER
      end

      # Marks `adds` as one cube.
      def label(adds : Array(AddAction)) : Array(AddAction)
        tags = PartitionValues{CUBE_ID => UUID.random.to_s, CUBE_SIZE => adds.sum(0_i64, &.size).to_s}
        adds.map { |add| add.copy_with(clustering_provider: PROVIDER, tags: tags) }
      end

      # Order in which rows that are close in all of `columns` follow each other.
      def order(columns : Array(Arrow::ColumnArray), rows : Int32, pool : Arrow::MemoryPool) : Arrow::SelectionVector
        return Arrow::RowEncoder.sort_indices(columns, rows, pool: pool) if columns.size == 1 || rows < 2
        # Each column takes part with its highest bits.
        bits = Math.min(16, 64 // columns.size)
        return Arrow::RowEncoder.sort_indices(columns, rows, pool: pool) if bits < 2
        places = columns.map { |column| ranks(column, rows, bits, pool) }
        point = Array(UInt32).new(columns.size, 0_u32)
        keys = Array(UInt64).new(rows) do |row|
          places.each_with_index { |ranks, i| point[i] = ranks[row] }
          curve_position(point, bits)
        end
        distances = Arrow::UInt64Array.from_values(keys, pool: pool)
        begin
          Arrow::RowEncoder.sort_indices([distances] of Arrow::ColumnArray, rows, pool: pool)
        ensure
          distances.release
        end
      end

      # Position of each row among all values of `column`, scaled to `bits`. Equal values have
      # the same.
      private def ranks(column : Arrow::ColumnArray, rows : Int32, bits : Int32, pool : Arrow::MemoryPool) : Array(UInt32)
        encoded = Arrow::RowEncoder.encode_sortable([column], rows, pool: pool)
        begin
          order = encoded.sort_indices(pool)
          begin
            result = Array(UInt32).new(rows, 0_u32)
            first = 0
            rows.times do |i|
              first = i if i > 0 && encoded.row_bytes(order[i].to_i32) != encoded.row_bytes(order[i - 1].to_i32)
              result[order[i]] = ((first.to_u64 << bits) // rows).to_u32
            end
            result
          ensure
            order.release
          end
        ensure
          encoded.release
        end
      end

      # Distance along the Hilbert curve at which it reaches `point`, whose coordinates have
      # `bits` each (J. Skilling, "Programming the Hilbert curve", 2004). Changes `point`.
      def curve_position(point : Array(UInt32), bits : Int32) : UInt64
        q = 1_u32 << (bits - 1)
        while q > 1
          mask = q &- 1
          point.size.times do |i|
            if point[i] & q != 0
              point[0] ^= mask
            else
              swapped = (point[0] ^ point[i]) & mask
              point[0] ^= swapped
              point[i] ^= swapped
            end
          end
          q >>= 1
        end
        (1...point.size).each { |i| point[i] ^= point[i - 1] }
        flip = 0_u32
        q = 1_u32 << (bits - 1)
        while q > 1
          flip ^= q &- 1 if point.last & q != 0
          q >>= 1
        end
        distance = 0_u64
        (bits - 1).downto(0) do |bit|
          point.each { |coordinate| distance = (distance << 1) | (((coordinate ^ flip) >> bit) & 1) }
        end
        distance
      end

      # The column at the dotted `path` of names as in the table schema.
      def column(batch : Arrow::RecordBatch, layout : ColumnLayout, path : String) : Arrow::ColumnArray
        root = layout.root_index?(path) || raise Arrow::SchemaError.new("Clustering column #{path.inspect} is not in the Delta table schema")
        column = batch.columns[root]
        return column if layout.logical[root].name == path
        rest = path[(layout.logical[root].name.size + 1)..]
        until rest.empty?
          fields = NestedColumns.children(column.data_type)
          i = fields.index { |field| rest == field.name || rest.starts_with?("#{field.name}.") } ||
              raise Arrow::SchemaError.new("Clustering column #{path.inspect} is not in the Delta table schema")
          column = column.as(Arrow::StructArray).children[i]
          rest = rest.size > fields[i].name.size ? rest[(fields[i].name.size + 1)..] : ""
        end
        column
      end
    end
  end
end
