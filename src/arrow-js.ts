import { exactArrowType, type ArrowConversion } from './arrow-exact.js';
import type { ArrowInput } from './types.js';

type Vector = NonNullable<ReturnType<ArrowInput['getChildAt']>>;
type ReadTicks = (row: number) => bigint | null;
const units = ['s', 'ms', 'us', 'ns'] as const;

// Find the first exclusive end greater than the index, skipping empty chunks.
function chunkIndex(ends: number[], row: number) {
  let lo = 0;
  let hi = ends.length;
  while (lo < hi) {
    const mid = Math.floor((lo + hi) / 2);
    if (row < ends[mid]) { hi = mid; }
    else { lo = mid + 1; }
  }
  return lo;
}

// Apache Arrow JS get() returns milliseconds as a number for every timestamp unit.
// Its Data chunks already slice values at the logical offset. Chunk validity uses the original bitmap offset.
function timestampReader(vector: Vector, indexed = false): ReadTicks {
  const descriptor = vector.type as { typeId: number; dictionary?: { unit: number; timezone?: string } };
  const dictionaries = descriptor.typeId === -1 ? new Map<Vector, ReadTicks>() : undefined;
  const chunks = 'data' in vector && vector.data;
  if (!Array.isArray(chunks)) { throw new TypeError('Expected an Arrow timestamp buffer'); }
  const ends: number[] | undefined = indexed && chunks.length > 1 ? [] : undefined;
  let start = 0;
  let index = 0;
  for (const chunk of chunks) {
    if (!Number.isSafeInteger(chunk?.length) || chunk.length < 0 ||
        !chunk.values || chunk.values.length < chunk.length) {
      throw new TypeError('Invalid Arrow timestamp buffer');
    }
    if (dictionaries) {
      const dict = chunk.dictionary;
      const expected = descriptor.dictionary;
      if (!expected || dict?.type?.typeId !== 10 || dict.type.unit !== expected.unit ||
          dict.type.timezone !== expected.timezone || typeof chunk.getValid !== 'function') {
        throw new TypeError('Invalid Arrow timestamp dictionary');
      }
      // Indices can arrive in any order. Batches can share a dictionary.
      if (!dictionaries.has(dict)) {
        dictionaries.set(dict, timestampReader(dict, true));
      }
    } else if (!(chunk.values instanceof BigInt64Array)) {
      throw new TypeError('Invalid Arrow timestamp buffer');
    }
    start += chunk.length;
    ends?.push(start);
  }
  if (start !== vector.length) { throw new RangeError('Arrow timestamp buffer length mismatch'); }
  start = 0;
  return (row: number) => {
    if (ends) {
      index = chunkIndex(ends, row);
      start = index ? ends[index - 1] : 0;
    } else {
      while (row >= start + chunks[index].length) { start += chunks[index++].length; }
    }
    const chunk = chunks[index];
    const local = row - start;
    const valid = typeof chunk.getValid === 'function' ? chunk.getValid(local) : vector.get(row) !== null;
    if (!valid) { return null; }
    const value = chunk.values[local];
    if (!dictionaries) { return value; }
    if (!Number.isSafeInteger(value) || value < 0 || value >= chunk.dictionary.length) {
      throw new RangeError('Invalid Arrow timestamp dictionary index');
    }
    return dictionaries.get(chunk.dictionary)!(value);
  };
}

function unscaled(value: unknown, width: number) {
  if (!(value instanceof Uint32Array) || value.length !== width / 32) {
    throw new TypeError('Expected Arrow decimal words');
  }
  // The high word is signed. Remaining words are unsigned, least significant first.
  let result = BigInt(value[value.length - 1] | 0);
  for (let i = value.length - 2; i >= 0; i--) { result = (result << 32n) | BigInt(value[i]); }
  return result;
}

export function apacheConversion(type: object): ArrowConversion | undefined {
  const { typeId, unit, timezone, precision, scale, bitWidth } = type as Record<string, unknown>;
  if (typeId === 7 && typeof bitWidth === 'number' && [32, 64, 128, 256].includes(bitWidth)) {
    const decimal = exactArrowType({ kind: 'decimal', precision, scale });
    if (decimal) { return { ...decimal, decode: value => decimal.decode(unscaled(value, bitWidth)) }; }
  }
  if (typeof unit !== 'number' || !Number.isInteger(unit)) { return; }
  if (typeId === 8 && (unit === 0 || unit === 1)) {
    // Both DateDay and DateMillisecond getters expose epoch milliseconds.
    return exactArrowType('date64');
  }
  if (typeId === 9) { return exactArrowType({ kind: 'time', unit: units[unit] }); }
  if (typeId === 10) {
    const stamp = exactArrowType({ kind: 'timestamp', unit: units[unit], timezone });
    if (stamp) { return { ...stamp, reader: timestampReader }; }
  }
  return undefined;
}
