import { checkName, fold } from './catalog.js';
import { partitionKeys } from './partition.js';
import type { ArrowInput, ColumnDefinition, Table } from './types.js';
import { normalizeValue, observePromises, validateType, type DataType, type Row, type Value } from './values.js';

// Arrow Type and Precision IDs, as exposed by Apache Arrow JS. A dictionary
// vector's get() already returns its logical value rather than its index.
function arrowType(type: unknown, name: string): DataType {
  if (typeof type === 'string' && /^(?:u?int(?:8|16|32|64)|float(?:32|64))$/.test(type)) {
    return validateType(type);
  }
  const descriptor = type as { typeId?: number; dictionary?: unknown; bitWidth?: number;
    isSigned?: boolean; precision?: number; kind?: string } | null;
  switch (typeof type === 'string' ? type : descriptor?.typeId ?? descriptor?.kind) {
    case 'null': case 1: return 'null';
    case 'bool': case 6: return 'boolean';
    case 'utf8': case 'largeUtf8': case 'utf8View':
    case 5: case 20: case 24: return 'varchar';
    case 'binary': case 'largeBinary': case 'binaryView': case 'fixedSizeBinary':
    case 4: case 15: case 19: case 23: return 'blob';
    case 2: {
      const { isSigned, bitWidth } = descriptor!;
      if (typeof isSigned === 'boolean' && typeof bitWidth === 'number') {
        return validateType((isSigned ? 'int' : 'uint') + bitWidth);
      }
      break;
    }
    case 3:
      if (descriptor!.precision === 1) { return 'float32'; }
      if (descriptor!.precision === 2) { return 'float64'; }
      break;
    case -1:
      if ((descriptor!.dictionary as { typeId?: number } | null)?.typeId !== -1) {
        return arrowType(descriptor!.dictionary, name);
      }
  }
  throw new TypeError('Unsupported Arrow type for column ' + name);
}

export interface ArrowBatch {
  columns: ColumnDefinition[];
  values: Value[][];
  length: number;
}

// Capture before joining the catalog queue. Reading the vector instead of its
// backing buffer honors offsets, null bitmaps and record batch boundaries.
export function captureArrow(input: ArrowInput): ArrowBatch {
  const { numRows: length, numCols, schema: { fields } } = input;
  if (!Number.isSafeInteger(length) || length < 0 || !Array.isArray(fields) || fields.length !== numCols || !numCols) {
    throw new TypeError('Invalid Arrow table dimensions');
  }
  const names = new Set<string>();
  const columns = Array.from(fields, ({ name, type, nullable }) => {
    const key = fold(checkName(name));
    if (names.has(key)) { throw new Error('Duplicate Arrow column: ' + name); }
    if (typeof nullable !== 'boolean') { throw new TypeError('Expected boolean nullable for ' + name); }
    names.add(key);
    return { name, type: arrowType(type, name), nullable };
  });
  const values = columns.map(({ name, type, nullable }, index) => {
    const vector = input.getChildAt(index);
    if (!vector || vector.length !== length || arrowType(vector.type, name) !== type) {
      throw new Error('Arrow vector does not match field ' + name);
    }
    const data = new Array<Value>(length);
    for (let i = 0; i < length; i++) {
      const value = vector.get(i);
      if (value === null && !nullable) { throw new Error('Column ' + name + ' is required'); }
      try { data[i] = normalizeValue(type, value); }
      catch (error) {
        observePromises(value, 0);
        throw error;
      }
    }
    return data;
  });
  return { columns, values, length };
}

export function bindArrow(entry: Table, batch: ArrowBatch): Value[][] {
  const indexes = new Map(batch.columns.map(({ name }, i) => [name, i]));
  const values = entry.columns.map(({ name, type, nullable, defaultValue }) => {
    const index = indexes.get(name);
    if (index === undefined) {
      if (batch.length && !nullable && defaultValue === null) { throw new Error('Column ' + name + ' is required'); }
      return new Array<Value>(batch.length).fill(defaultValue);
    }
    indexes.delete(name);
    const source = batch.columns[index].type;
    if (source !== type && source !== 'null') {
      throw new TypeError(`Arrow column ${name} has type ${source}, expected ${type}`);
    }
    const data = batch.values[index];
    if (!nullable && data.includes(null)) { throw new Error('Column ' + name + ' is required'); }
    return data;
  });
  if (indexes.size) { throw new Error('Unknown column: ' + indexes.keys().next().value); }
  return values;
}

export function* arrowPartitions(entry: Table, values: Value[][], length: number) {
  if (!entry.partitionBy.length) {
    yield { keys: [], values, length };
    return;
  }
  const keys = partitionKeys(entry);
  const sources = [...new Set(entry.partitionBy)].map(name => ({
    name, data: values[entry.columns.findIndex(column => column.name === name)],
  }));
  const row: Row = Object.create(null);
  const groups = new Map<string, { keys: (string | null)[]; positions: number[] }>();
  for (let i = 0; i < length; i++) {
    for (const { name, data } of sources) { row[name] = data[i]; }
    const parts = keys.map(key => key(row));
    const key = JSON.stringify(parts);
    let group = groups.get(key);
    if (!group) { groups.set(key, group = { keys: parts, positions: [] }); }
    group.positions.push(i);
  }
  for (const { keys, positions } of groups.values()) {
    const data = positions.length === length ? values : values.map(column => positions.map(i => column[i]));
    yield { keys, values: data, length: positions.length };
  }
}
