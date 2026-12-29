import { isPromise } from 'node:util/types';

const primitiveTypes = [
  'boolean', 'null', 'int8', 'int16', 'int32', 'int64', 'uint8', 'uint16', 'uint32', 'uint64',
  'float32', 'float64', 'varchar', 'json', 'uuid', 'blob', 'date', 'time',
  'timestamp', 'timestamptz', 'timestamp_s', 'timestamp_ms', 'timestamp_ns', 'timestamptz_ns',
] as const;

export type DataType = typeof primitiveTypes[number] | `decimal(${number},${number})` | `decimal(${number}, ${number})`;
export type Value = null | boolean | number | bigint | string | Uint8Array;
export type Row = Record<string, Value>;

// Blob views, including Buffer slices, are the only mutable scalar values.
export function copyValue(value: Value): Value {
  if (isPromise(value)) {
    void Promise.prototype.then.call(value, undefined, () => {});
    throw new TypeError('Resolve the column value before submitting the row');
  }
  return value instanceof Uint8Array ? new Uint8Array(value) : value;
}

// Keep the decoded row for projection or for merging the explicit patch.
export function callWithRow<T>(callback: (row: Readonly<Row>) => T, row: Readonly<Row>, expected: string): T {
  const input = { ...row };
  for (const key of Object.keys(input)) input[key] = copyValue(input[key]);
  const result = callback(input);
  if (result && typeof result === 'object' && 'then' in result && typeof result.then === 'function') {
    // Observe a rejected promise even though the operation fails synchronously.
    void Promise.resolve(result).catch(() => {});
    throw new TypeError(expected + ' synchronously');
  }
  return result;
}

// A failed batch may still contain pending rows or cells. Observe native
// promises in the remaining inputs without running application getters.
export function observePromises(input: unknown, depth: number) {
  if (!input || typeof input !== 'object' || ArrayBuffer.isView(input)) return;
  try {
    if (isPromise(input)) void Promise.prototype.then.call(input, undefined, () => {});
    else if (depth) for (const key of Reflect.ownKeys(input)) {
      const property = Object.getOwnPropertyDescriptor(input, key);
      if (property && 'value' in property) observePromises(property.value, depth - 1);
    }
  } catch {
    // Preserve the original error if a proxy refuses inspection.
  }
}

export function copyRow(input: Readonly<Row>, expected = 'Expected a plain row object'): Row {
  try {
    if (!input || typeof input !== 'object') throw new TypeError(expected);
    const prototype = Object.getPrototypeOf(input);
    if (prototype !== Object.prototype && prototype !== null) throw new TypeError(expected);
    const row: Row = Object.create(null);
    // Capture every own field, including hidden columns, so a filter cannot become empty.
    for (const key of Reflect.ownKeys(input)) {
      if (typeof key !== 'string') throw new TypeError(expected + ' with string column names');
      row[key] = copyValue(input[key]);
    }
    return row;
  } catch (error) {
    observePromises(input, 1);
    throw error;
  }
}

export interface Column {
  id: number;
  name: string;
  type: DataType;
  nullable: boolean;
  initialDefault: Value;
  defaultValue: Value;
}

export function validateType(type: string): DataType {
  if (primitiveTypes.some(t => t === type)) return type as DataType;
  const match = /^decimal\((\d{1,2}), *(\d{1,2})\)$/.exec(type);
  if (match) {
    const precision = Number(match[1]);
    const scale = Number(match[2]);
    if (precision > 0 && precision <= 38 && scale <= precision) return `decimal(${precision},${scale})`;
  }
  throw new Error(`Unsupported DuckLake type: ${type}`);
}

export function decimalParts(type: string) {
  const [, precision, scale] = type.split(/[(),]/);
  return { precision: Number(precision), scale: Number(scale) };
}

function decimal(type: DataType, value: unknown): string {
  const { precision, scale } = decimalParts(type);
  const parts = typeof value === 'string' && /^([+-]?)(\d+)(?:\.(\d+))?$/.exec(value);
  if (!parts) throw new TypeError(`Expected a decimal string for ${type}`);
  const whole = parts[2].replace(/^0+/, '');
  const fraction = parts[3] ?? '';
  if (whole.length > precision - scale || /[1-9]/.test(fraction.slice(scale))) {
    throw new RangeError(`Value exceeds the precision or scale of ${type}`);
  }
  const sign = parts[1] === '-' && (whole || /[1-9]/.test(fraction)) ? '-' : '';
  return sign + (whole || '0') + (scale ? '.' + fraction.slice(0, scale).padEnd(scale, '0') : '');
}

const dayMillis = 86_400_000;
const maxLong = (1n << 63n) - 1n;

function dateText(days: number) {
  const date = new Date(days * dayMillis);
  if (Number.isNaN(date.getTime())) throw new RangeError('Date is outside the supported calendar');
  return date.toISOString().split('T')[0];
}

function parseDate(text: string) {
  const days = Date.parse(text + 'T00:00:00Z') / dayMillis;
  if (!Number.isInteger(days) || dateText(days) !== text) throw new TypeError('Invalid date');
  return days;
}

function parseClock(text: string, precision: number): bigint {
  const match = /^(\d\d):(\d\d):(\d\d)(?:\.(\d{1,9}))?$/.exec(text);
  if (!match || +match[1] >= 24 || +match[2] >= 60 || +match[3] >= 60) throw new TypeError('Invalid time');
  const fraction = match[4] ?? '';
  if (/[1-9]/.test(fraction.slice(precision))) throw new RangeError('Time exceeds declared precision');
  const seconds = +match[1] * 3600 + +match[2] * 60 + +match[3];
  return BigInt(seconds) * 10n ** BigInt(precision) + BigInt(fraction.slice(0, precision).padEnd(precision, '0'));
}

function parseTimestamp(type: DataType, text: string) {
  const match = /^(.+?)[T ](\d\d:\d\d:\d\d(?:\.\d+)?)(Z|([+-])(\d\d)(?::?(\d\d))?)?$/.exec(text);
  if (!match || Boolean(match[3]) !== type.startsWith('timestamptz')) throw new TypeError(`Invalid ${type}`);
  const hours = Number(match[5] ?? 0);
  const minutes = Number(match[6] ?? 0);
  if (hours >= 24 || minutes >= 60) throw new RangeError('Invalid timestamp offset');
  const offset = (hours * 3600 + minutes * 60) * (match[4] === '-' ? -1 : 1);
  const precision = type.endsWith('_ns') ? 9 : 6;
  const seconds = BigInt(parseDate(match[1]) * 86_400 - offset);
  return seconds * 10n ** BigInt(precision) + parseClock(match[2], precision);
}

function temporalText(type: DataType, value: bigint) {
  const precision = type.endsWith('_ns') ? 9 : 6;
  const scale = 10n ** BigInt(precision);
  const day = 86_400n * scale;
  const clock = (value % day + day) % day;
  const seconds = Number(clock / scale);
  const text = new Date(seconds * 1000).toISOString().slice(11, 19);
  const fraction = String(clock % scale).padStart(precision, '0').replace(/0+$/, '');
  const time = text + (fraction ? '.' + fraction : '');
  if (type === 'time') return time;
  return dateText(Number((value - clock) / day)) + ' ' + time + (type.startsWith('timestamptz') ? '+00' : '');
}

function integer64(type: DataType, value: unknown) {
  if (typeof value === 'number' && Number.isSafeInteger(value)) value = BigInt(value);
  if (typeof value !== 'bigint') throw new TypeError(`Expected bigint or a safe integer for ${type}`);
  const encoded = type === 'uint64' ? BigInt.asUintN(64, value) : BigInt.asIntN(64, value);
  if (encoded !== value) throw new RangeError(`Value out of range for ${type}`);
  return value;
}

export function normalizeValue(type: DataType, value: unknown): Value {
  if (value === null) return null;
  switch (type) {
    case 'boolean':
      if (typeof value === 'boolean') return value;
      break;
    case 'varchar':
    case 'json':
      if (typeof value === 'string' && !/[\uD800-\uDFFF]/u.test(value)) {
        if (type === 'json') JSON.parse(value);
        return value;
      }
      break;
    case 'uuid':
      if (typeof value === 'string' && /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/i.test(value)) {
        return value.toLowerCase();
      }
      break;
    case 'blob':
      if (value instanceof Uint8Array) return new Uint8Array(value);
      break;
    case 'float32':
    case 'float64':
      if (typeof value === 'number') return type === 'float32' ? Math.fround(value) : value;
      break;
    case 'int64':
    case 'uint64': return integer64(type, value);
    case 'date':
      if (value === 'infinity') return 2147483647;
      if (value === '-infinity') return -2147483647;
      if (typeof value === 'string') return parseDate(value);
      if (typeof value === 'number' && Number.isInteger(value) && Math.abs(value) <= 2147483647) return value;
      break;
    case 'time': {
      const time = typeof value === 'string' ? parseClock(value, 6) : integer64(type, value);
      if (time < 0n || time >= 86_400_000_000n) throw new RangeError('Time must be within one day');
      return time;
    }
    case 'timestamp':
    case 'timestamp_s':
    case 'timestamp_ms':
    case 'timestamptz':
    case 'timestamp_ns':
    case 'timestamptz_ns': {
      if (value === 'infinity') return maxLong;
      if (value === '-infinity') return -maxLong;
      const stamp = integer64(type, typeof value === 'string' ? parseTimestamp(type, value) : value);
      if (stamp === maxLong || stamp === -maxLong) return stamp;
      if (type === 'timestamp_s' && stamp % 1_000_000n || type === 'timestamp_ms' && stamp % 1000n) {
        throw new RangeError(`Timestamp exceeds the precision of ${type}`);
      }
      return stamp;
    }
    case 'null': break;
    default: {
      if (type.startsWith('decimal(')) return decimal(type, value);
      const unsigned = type.startsWith('uint');
      const bits = Number(type.slice(unsigned ? 4 : 3));
      const limit = 2 ** (unsigned ? bits : bits - 1);
      if (typeof value === 'number' && Number.isInteger(value) && value >= (unsigned ? 0 : -limit) && value < limit) {
        return value;
      }
    }
  }
  throw new TypeError(`Invalid value for ${type}`);
}

export function parseLiteral(type: DataType, text: string | null): Value {
  if (text === null) return null;
  if (type === 'boolean') {
    if (text === '1' || text.toLowerCase() === 'true') return true;
    if (text === '0' || text.toLowerCase() === 'false') return false;
  } else if (/^u?int/.test(type) && /^[+-]?\d+$/.test(text)) {
    return normalizeValue(type, type.endsWith('64') ? BigInt(text) : Number(text));
  } else if (type === 'float32' || type === 'float64') {
    if (/^[+\-]?inf(inity)?$/i.test(text)) return text.startsWith('-') ? -Infinity : Infinity;
    if (/^nan$/i.test(text)) return NaN;
    if (text.trim() && !Number.isNaN(Number(text))) return normalizeValue(type, Number(text));
  } else if (type === 'blob') {
    if (/[^\x20-\x7e]|\\(?!x[\da-fA-F]{2})/.test(text)) throw new Error('Invalid blob literal');
    const bytes = text.replace(/\\x([\da-fA-F]{2})/g, (_, hex) => String.fromCharCode(parseInt(hex, 16)));
    return new Uint8Array(Buffer.from(bytes, 'latin1'));
  }
  return normalizeValue(type, text);
}

export function formatLiteral(type: DataType, value: Value): string | null {
  if (value === null) return null;
  if (value instanceof Uint8Array) {
    return Array.from(value, byte => byte >= 32 && byte < 127 && byte !== 92
      ? String.fromCharCode(byte) : '\\x' + byte.toString(16).padStart(2, '0').toUpperCase()).join('');
  }
  if (type === 'date' && typeof value === 'number') {
    if (Math.abs(value) === 2147483647) return value < 0 ? '-infinity' : 'infinity';
    return dateText(value);
  }
  if (type.startsWith('time') && typeof value === 'bigint') {
    if (value === maxLong || value === -maxLong) return value < 0 ? '-infinity' : 'infinity';
    return temporalText(type, value);
  }
  if (value === Infinity) return 'inf';
  if (value === -Infinity) return '-inf';
  if (type.startsWith('float') && Object.is(value, -0)) return '-0';
  return String(value);
}

export function parseStat(type: DataType, text: string | null): Value {
  if (type === 'blob' && text !== null) {
    if (!/^(?:[\da-fA-F]{2})*$/.test(text)) throw new Error('Invalid blob statistic');
    return new Uint8Array(Buffer.from(text, 'hex'));
  }
  return parseLiteral(type, text);
}

export function formatStat(type: DataType, value: Value): string | null {
  if (value instanceof Uint8Array) return Buffer.from(value).toString('hex').toUpperCase();
  if (typeof value === 'boolean') return value ? '1' : '0';
  return formatLiteral(type, value);
}

export function compareValues(type: DataType, a: Value, b: Value): number {
  if (a === b) return 0;
  if (a === null) return -1;
  if (b === null) return 1;
  if (a instanceof Uint8Array && b instanceof Uint8Array) return Buffer.compare(a, b);
  if (typeof a === 'string' && typeof b === 'string') {
    if (!type.startsWith('decimal(')) return Buffer.compare(Buffer.from(a), Buffer.from(b));
    a = BigInt(a.replace('.', ''));
    b = BigInt(b.replace('.', ''));
  }
  if (Number.isNaN(a)) return Number.isNaN(b) ? 0 : 1;
  if (Number.isNaN(b)) return -1;
  return a < b ? -1 : a > b ? 1 : 0;
}
