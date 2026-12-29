import type { PartitionTransform, Table } from './types.js';
import { formatLiteral, type DataType, type Row, type Value } from './values.js';

const transforms = new Set<PartitionTransform>([
  'identity', 'year', 'month', 'day', 'hour', 'epoch_year', 'epoch_month', 'epoch_day', 'epoch_hour',
]);

export function validatePartition(type: DataType, transform: string) {
  if (type === 'null') throw new Error('Cannot partition by a null column');
  if (transform === 'identity') return;
  if (!transforms.has(transform as PartitionTransform)) throw new Error('Unsupported partition transform: ' + transform);
  const supported = type === 'date' ? transform !== 'hour'
    : type === 'timestamptz_ns' ? transform.startsWith('epoch_')
    : type.startsWith('timestamp');
  if (!supported) {
    throw new Error('Invalid partition transform ' + transform + ' for ' + type);
  }
}

export function partitionKeys(entry: Table) {
  return entry.partitionBy.map((name, i) => {
    const { type } = entry.columns.find(column => column.name === name)!;
    const transform = entry.transforms[i];
    validatePartition(type, transform);
    return (row: Row) => {
      const value = partitionValue(type, row[name], transform);
      if (value?.includes('\0')) throw new Error('A partition value cannot contain NUL');
      return value;
    };
  });
}

// DuckLake stores calendar components and epoch offsets as decimal text. A
// negative sub-millisecond timestamp still belongs to the preceding UTC hour.
function partitionValue(type: DataType, value: Value, transform: string): string | null {
  // Signed zeros compare equal and belong to the same identity partition.
  if (transform === 'identity') return formatLiteral(type, value === 0 ? 0 : value);
  if (value === null) return null;
  let hour: number;
  if (typeof value === 'number') {
    if (Math.abs(value) === 2147483647) return null;
    hour = value * 24;
  } else if (typeof value === 'bigint') {
    if (value === 9223372036854775807n || value === -9223372036854775807n) return null;
    // DuckDB extracts calendar dates from TIMESTAMP_NS through a rounded
    // microsecond timestamp. Hour and epoch transforms use the original instant.
    const calendarDate = transform === 'year' || transform === 'month' || transform === 'day';
    const nanos = type.endsWith('_ns');
    const stamp = nanos && calendarDate ? (value + (value < 0n ? -500n : 500n)) / 1000n : value;
    const scale = nanos && !calendarDate ? 3_600_000_000_000n : 3_600_000_000n;
    hour = Number(stamp < 0n ? (stamp + 1n) / scale - 1n : stamp / scale);
  } else throw new TypeError('Expected a normalized date or timestamp');
  if (transform === 'epoch_hour') return String(hour);
  if (transform === 'epoch_day') return String(Math.floor(hour / 24));
  const date = new Date(hour * 3_600_000);
  if (Number.isNaN(date.getTime())) throw new RangeError('Partition date is outside the supported calendar');
  const year = date.getUTCFullYear();
  switch (transform) {
    case 'year': return String(year);
    case 'month': return String(date.getUTCMonth() + 1);
    case 'day': return String(date.getUTCDate());
    case 'hour': return String(date.getUTCHours());
    case 'epoch_year': return String(year - 1970);
    case 'epoch_month': return String((year - 1970) * 12 + date.getUTCMonth());
    default: throw new Error('Unsupported partition transform: ' + transform);
  }
}
