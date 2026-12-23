# encoding: UTF-8
# frozen_string_literal: true

# The gem's entry file requires this before the extension; these checks embed the extension alone.
require 'bigdecimal'

# Complete logical-value oracles for the native Ruby builder/reader and field descriptions.
module RubyProperties
  NX = Nervix::Client
  SCALARS = [
    ['U8', 1], ['I8', 1], ['U16', 2], ['I16', 2], ['U32', 4], ['I32', 4],
    ['U64', 8], ['I64', 8], ['F32', 4], ['F64', 8], ['BOOL', 1], ['DATETIME', 8], ['DURATION', 8]
  ].freeze
  # The types a field's innermost level takes without parameters. A DECIMAL is drawn apart, with
  # its digits.
  LEAVES = (SCALARS.map(&:first) + %w[STRING BYTES]).freeze

  def self.check(condition, message)
    raise message unless condition
  end

  def self.byte(input, index)
    input.empty? ? 0 : input.getbyte(index % input.bytesize)
  end

  # The digits of a DECIMAL drawn at `index`: any precision of the range, and any scale up to it.
  def self.digits(input, index, range)
    precision = range.begin + byte(input, index) % range.size
    [precision, byte(input, index + 1) % (precision + 1)]
  end

  # Adds a field by its levels, a DECIMAL one through the calls that name its digits.
  def self.add(fields, name, levels, nullable:, sensitive:)
    type, length, precision, scale = levels.first
    if precision.nil?
      fields.add(name, type, length, nullable: nullable, sensitive: sensitive)
    else
      fields.add_decimal(name, precision, scale, nullable: nullable, sensitive: sensitive)
    end
    levels.drop(1).each do |inner, inner_length, inner_precision, inner_scale|
      if inner_precision.nil?
        fields.element(inner, inner_length)
      else
        fields.element_decimal(inner_precision, inner_scale)
      end
    end
  end

  # Every fact of each field of `schema`, its levels' digits included.
  def self.descriptions(schema)
    schema.fields.map do |field|
      levels = field.levels.map { |level| [level.type, level.length, level.precision, level.scale] }
      [field.name, field.type, field.nullable, field.sensitive, levels]
    end
  end

  # The unscaled integer of a value of `precision` digits: the largest, the smallest, zero, or one
  # the input draws.
  def self.unscaled(input, index, precision)
    bound = 10**precision
    case byte(input, index) % 4
    when 0 then bound - 1
    when 1 then 1 - bound
    when 2 then 0
    else
      drawn = Array.new(32) { |offset| byte(input, index + offset + 1) }.inject { |value, part| value * 256 + part }
      (drawn - 2**255).remainder(bound)
    end
  end

  # `value` as a copied DECIMAL column holds it: two's complement of 16 bytes up to 38 digits and 32
  # above, in native byte order.
  def self.words(value, precision)
    count = precision <= 38 ? 2 : 4
    parts = Array.new(count) { |index| (value >> (64 * index)) & 0xffff_ffff_ffff_ffff }
    little = parts.pack('Q<*')
    [1].pack('S') == [1].pack('S<') ? little : little.reverse
  end

  def self.fields(input)
    fields = NX::Fields.new
    expected = []
    (byte(input, 0) % 8).times do |index|
      levels = []
      (byte(input, index + 2) % 4).times do |depth|
        if byte(input, index + depth + 3).even?
          levels << [NX::FieldType::LIST, 0, nil, nil]
        else
          levels << [NX::FieldType::FIXED_LIST, 1 + byte(input, index + depth + 4) % 4, nil, nil]
        end
      end
      leaf = byte(input, index + 1) % (LEAVES.size + 1)
      levels << if leaf < LEAVES.size
                  [NX::FieldType.const_get(LEAVES[leaf]), 0, nil, nil]
                else
                  [NX::FieldType::DECIMAL, 0, *digits(input, index + 7, 1..76)]
                end
      name = "field_#{index}"
      nullable = byte(input, index + 5).odd?
      sensitive = byte(input, index + 6).odd?
      add(fields, name, levels, nullable: nullable, sensitive: sensitive)
      expected << [name, levels.first.first, nullable, sensitive, levels]
    end
    schema = fields.schema
    check(descriptions(schema) == expected, 'a complete field description changed')
    check(schema.key_fields.empty? && schema.parametrizer.nil?, 'row fields acquired a parametrizer')
    fields.add('additional', NX::FieldType::U8)
    check(schema.fields.size == expected.size, 'a field snapshot changed after a draft edit')
  end

  def self.columns(input)
    rows = byte(input, 0) % 8
    fields = NX::Fields.new
    SCALARS.each { |name, _| fields.add(name.downcase, NX::FieldType.const_get(name), nullable: true, sensitive: byte(input, name.size).odd?) }
    fields.add('text', NX::FieldType::STRING, nullable: true)
    fields.add('raw', NX::FieldType::BYTES, nullable: true)
    fields.add('lists', NX::FieldType::LIST, nullable: true)
    fields.element(NX::FieldType::FIXED_LIST, 2)
    fields.element(NX::FieldType::I16)
    # A DECIMAL of each storage width: 128 bits hold up to 38 digits, and 256 up to 76.
    decimal_digits = [digits(input, 8, 1..38), digits(input, 10, 39..76)]
    decimal_digits.each_with_index { |digits, index| fields.add_decimal("decimal_#{index}", *digits, nullable: true) }
    first_decimal = SCALARS.size + 3
    schema = fields.schema
    builder = NX::BatchBuilder.new(schema, rows)
    presence = Array.new(rows) { |row| byte(input, row + 1).even? }
    scalar_bytes = SCALARS.each_with_index.map do |(name, width), column|
      data = Array.new(rows * width) { |offset| byte(input, offset + column + 2) }.pack('C*')
      data = data.bytes.map { |value| value % 2 }.pack('C*') if name == 'BOOL'
      builder.states(column, presence)
      builder.fixed(column, 0, data)
      data
    end
    text = Array.new(rows) { |row| [0, byte(input, row + 3), 0x100 + byte(input, row + 4)].pack('U*') }
    binary = Array.new(rows) { |row| Array.new(byte(input, row + 5) % 8) { |index| byte(input, index + row) }.pack('C*') }
    [text, binary].each_with_index do |values, index|
      offsets = [0]
      values.each { |value| offsets << offsets.last + value.bytesize }
      builder.states(SCALARS.size + index, presence)
      builder.varlen(SCALARS.size + index, 0, offsets, values.join.b)
    end
    list_offsets = [0]
    rows.times { |row| list_offsets << list_offsets.last + byte(input, row + 6) % 3 }
    list_values = Array.new(list_offsets.last * 2) { |index| byte(input, index + 7) - 128 }
    builder.states(SCALARS.size + 2, presence)
    builder.offsets(SCALARS.size + 2, 0, list_offsets)
    builder.fixed(SCALARS.size + 2, 2, list_values.pack('s*'))
    numbers = decimal_digits.each_with_index.map do |(precision, _), index|
      values = Array.new(rows) { |row| unscaled(input, 12 + index * 7 + row * 33, precision) }
      builder.states(first_decimal + index, presence)
      builder.fixed(first_decimal + index, 0, values.map { |value| words(value, precision) }.join.b)
      values
    end
    batch = builder.finish
    decoded = NX::Batch.decode(schema, batch.ipc.get_string, rows)
    [batch, decoded].each do |current|
      check(current.row_count == rows, 'row count changed')
      check(descriptions(current.schema) == descriptions(schema), 'a complete field description changed')
      SCALARS.each_with_index do |(name, width), column|
        actual = current.fixed(column, 0)
        typed = current.column(column)
        states = current.states(column)
        directive = { 'U8' => 'C', 'I8' => 'c', 'U16' => 'S', 'I16' => 's',
                      'U32' => 'L', 'I32' => 'l', 'U64' => 'Q', 'I64' => 'q',
                      'F32' => 'f', 'F64' => 'd', 'BOOL' => 'C', 'DATETIME' => 'q',
                      'DURATION' => 'q' }.fetch(name)
        expected = scalar_bytes[column].unpack("#{directive}*")
        rows.times do |row|
          check(states[row] == (presence[row] ? NX::CellState::VALUE : NX::CellState::NULL), 'scalar validity changed')
          unless presence[row]
            check(typed[row].nil?, 'a scalar null became a value')
            next
          end
          check(actual.byteslice(row * width, width) == scalar_bytes[column].byteslice(row * width, width), 'complete scalar bits changed')
          value = name == 'BOOL' ? expected[row] != 0 : expected[row]
          if value.is_a?(Float)
            if value.nan?
              check(typed[row].is_a?(Float) && typed[row].nan?, 'a typed NaN changed')
            else
              check([typed[row]].pack('d') == [value].pack('d'), 'a typed float or signed zero changed')
            end
          else
            check(typed[row] == value, 'a complete typed scalar changed')
          end
        end
      end
      [text, binary].each_with_index do |values, index|
        offsets, data = current.varlen(SCALARS.size + index, 0)
        actual = current.column(SCALARS.size + index)
        rows.times do |row|
          if presence[row]
            check(actual[row].b == values[row].b, 'a typed variable value changed')
            check(data.byteslice(offsets[row]...offsets[row + 1]) == values[row].b, 'a bulk variable value changed')
          else
            check(actual[row].nil?, 'a variable null became a value')
          end
        end
      end
      check(current.offsets(SCALARS.size + 2, 0) == list_offsets, 'list shape changed')
      actual = current.column(SCALARS.size + 2)
      rows.times do |row|
        expected = if presence[row]
                     list_values.slice(list_offsets[row] * 2...list_offsets[row + 1] * 2).each_slice(2).to_a
                   end
        check(actual[row] == expected, 'nested logical values or validity changed')
      end
      decimal_digits.each_with_index do |(precision, scale), index|
        bits = current.fixed(first_decimal + index, 0)
        typed = current.column(first_decimal + index)
        width = precision <= 38 ? 16 : 32
        rows.times do |row|
          unless presence[row]
            check(typed[row].nil?, 'a decimal null became a value')
            next
          end
          value = numbers[index][row]
          check(bits.byteslice(row * width, width) == words(value, precision), 'complete decimal bits changed')
          check(typed[row].is_a?(BigDecimal) && typed[row].to_r == Rational(value, 10**scale), 'an exact decimal changed')
        end
      end
    end
  end
end
