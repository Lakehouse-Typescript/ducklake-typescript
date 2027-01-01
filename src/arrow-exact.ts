import type { ArrowInput } from './types.js';
import { validateType, type DataType } from './values.js';

export interface ArrowConversion {
  type: DataType;
  encoding: string;
  reader?(vector: NonNullable<ReturnType<ArrowInput['getChildAt']>>): (index: number) => unknown;
  decode(value: unknown): bigint | number | string;
}

function ticks(value: unknown): bigint {
  if (typeof value === 'bigint') { return value; }
  if (typeof value === 'number' && Number.isSafeInteger(value)) { return BigInt(value); }
  throw new TypeError('Expected bigint or a safe integer for Arrow ticks');
}

function decimal(precision: number, scale: number): ArrowConversion {
  const width = Math.max(precision - Math.min(scale, 0), scale);
  if (!Number.isInteger(precision) || !Number.isInteger(scale) || precision < 1 || width > 38) {
    throw new RangeError('Arrow decimal requires more than 38 digits or has an invalid scale');
  }
  const type = validateType(`decimal(${width},${Math.max(scale, 0)})`);
  const factor = scale < 0 ? 10n ** BigInt(-scale) : 1n;
  return {
    type, encoding: `decimal:${precision}:${scale}`,
    decode(value) {
      if (typeof value !== 'bigint') { throw new TypeError('Expected an unscaled Arrow decimal bigint'); }
      const digits = (value < 0n ? -value : value).toString();
      if (digits.length > precision) { throw new RangeError('Arrow decimal exceeds declared precision'); }
      if (scale <= 0) { return String(value * factor); }
      const text = digits.padStart(scale + 1, '0');
      return (value < 0n ? '-' : '') + text.slice(0, -scale) + '.' + text.slice(-scale);
    },
  };
}

export function exactArrowType(input: unknown): ArrowConversion | undefined {
  if (input === 'date32' || input === 'date64') {
    return {
      type: 'date', encoding: input,
      decode(value) {
        const count = ticks(value);
        if (input === 'date64' && count % 86400000n) { throw new RangeError('Arrow date64 must be midnight UTC'); }
        const days = input === 'date64' ? count / 86400000n : count;
        if (days === 2147483647n || days === -2147483647n) {
          throw new RangeError('Arrow date collides with DuckLake infinity');
        }
        return Number(days);
      },
    };
  }
  if (!input || typeof input !== 'object' || !('kind' in input)) { return; }
  if (input.kind === 'decimal' && 'precision' in input && 'scale' in input &&
      typeof input.precision === 'number' && typeof input.scale === 'number') {
    return decimal(input.precision, input.scale);
  }
  if (!('unit' in input)) { return; }
  const { unit } = input;
  if (unit !== 's' && unit !== 'ms' && unit !== 'us' && unit !== 'ns') { return; }
  const factor = { s: 1000000n, ms: 1000n, us: 1n, ns: 1n }[unit];
  if (input.kind === 'time') {
    return {
      type: 'time', encoding: 'time:' + unit,
      decode(value) {
        const count = ticks(value);
        if (unit !== 'ns') { return count * factor; }
        if (count % 1000n) { throw new RangeError('Arrow time exceeds microsecond precision'); }
        return count / 1000n;
      },
    };
  }
  if (input.kind !== 'timestamp') { return; }
  const zoned = 'timezone' in input && Boolean(input.timezone);
  let type: DataType;
  if (zoned) { type = unit === 'ns' ? 'timestamptz_ns' : 'timestamptz'; }
  else { type = unit === 'us' ? 'timestamp' : `timestamp_${unit}`; }
  return {
    type, encoding: type + ':' + unit,
    decode(value) {
      const result = ticks(value) * factor;
      if (result === 9223372036854775807n || result === -9223372036854775807n) {
        throw new RangeError('Arrow timestamp collides with DuckLake infinity');
      }
      return result;
    },
  };
}
