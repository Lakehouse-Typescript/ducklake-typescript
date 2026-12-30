import { readParquetLayout, streamParquet, type ParquetFileLayout, type RangeFile } from 'parquet-typescript';
import { memoryFile } from './storage.js';
import type { ReadOptions } from './types.js';
import { parquetReadBuffer, parquetReadChunks, parquetWrite, type parquetTypes } from 'parquet-typescript/internal';
import { compareValues, copyValue, decimalParts, formatStat, normalizeValue } from './values.js';
import type { Column, DataType, Row, Value } from './values.js';

export interface ColumnStats {
  columnId: number;
  valueCount: number;
  nullCount: number;
  min: string | null;
  max: string | null;
  containsNaN: boolean;
  sizeBytes: number | null;
}

export interface FileSummary {
  sizeBytes: number;
  footerSize: number;
  rowGroupCount: number;
  stats: ColumnStats[];
}

export interface EncodedFile extends FileSummary {
  bytes: Uint8Array;
}

// DuckLake uses the reserved Iceberg field IDs for file positions and row lineage.
const FILE_PATH = 2147483546;
const POSITION = 2147483545;
const ROW_ID = 2147483540;
const SNAPSHOT_ID = 2147483539;
const rowIdName = '_ducklake_internal_row_id';

type Field = Pick<Column, 'name' | 'id' | 'type'>;
type Element = parquetTypes.SchemaElement;

const timestampInfinity = (1n << 63n) - 1n;

function isInfiniteTimestamp(value: bigint) {
  return value === timestampInfinity || value === -timestampInfinity;
}

function timestampUnit(field: Element) {
  if (field.logical_type?.type === 'TIMESTAMP') return field.logical_type.unit;
  if (field.converted_type === 'TIMESTAMP_MILLIS') return 'MILLIS';
  if (field.converted_type === 'TIMESTAMP_MICROS') return 'MICROS';
  return undefined;
}

function physicalType(type: DataType): Omit<Element, 'name'> {
  switch (type) {
    case 'null': return { type: 'INT32', logical_type: { type: 'NULL' } };
    case 'boolean': return { type: 'BOOLEAN' };
    case 'float32': return { type: 'FLOAT' };
    case 'float64': return { type: 'DOUBLE' };
    case 'varchar': return { type: 'BYTE_ARRAY', converted_type: 'UTF8', logical_type: { type: 'STRING' } };
    case 'json': return { type: 'BYTE_ARRAY', converted_type: 'JSON', logical_type: { type: 'JSON' } };
    case 'blob': return { type: 'BYTE_ARRAY' };
    case 'uuid': return { type: 'FIXED_LEN_BYTE_ARRAY', type_length: 16, logical_type: { type: 'UUID' } };
    case 'date': return { type: 'INT32', converted_type: 'DATE', logical_type: { type: 'DATE' } };
    case 'time':
      return {
        type: 'INT64', converted_type: 'TIME_MICROS',
        logical_type: { type: 'TIME', isAdjustedToUTC: false, unit: 'MICROS' },
      };
    case 'timestamp':
    case 'timestamp_s':
    case 'timestamp_ms':
    case 'timestamptz':
    case 'timestamp_ns':
    case 'timestamptz_ns':
      return {
        type: 'INT64',
        logical_type: {
          type: 'TIMESTAMP', isAdjustedToUTC: type.startsWith('timestamptz'),
          unit: type.endsWith('_ns') ? 'NANOS' : type === 'timestamp_ms' ? 'MILLIS' : 'MICROS',
        },
      };
    default: {
      if (type.startsWith('decimal(')) {
        const { precision, scale } = decimalParts(type);
        return {
          type: precision <= 9 ? 'INT32' : precision <= 18 ? 'INT64' : 'FIXED_LEN_BYTE_ARRAY',
          ...(precision > 18 && { type_length: 16 }),
          precision, scale, converted_type: 'DECIMAL', logical_type: { type: 'DECIMAL', precision, scale },
        };
      }
      const isSigned = type.startsWith('int');
      const bitWidth = Number(type.slice(isSigned ? 3 : 4)) as 8 | 16 | 32 | 64;
      return {
        type: bitWidth === 64 ? 'INT64' : 'INT32',
        converted_type: `${isSigned ? 'INT' : 'UINT'}_${bitWidth}`,
        logical_type: { type: 'INTEGER', isSigned, bitWidth },
      };
    }
  }
}

function physicalValue(type: DataType, value: Value) {
  if (value === null) return null;
  if (type === 'timestamp_ms' && typeof value === 'bigint' && !isInfiniteTimestamp(value)) return value / 1000n;
  if (type === 'uint32' && typeof value === 'number') return value | 0;
  if (type === 'uint64' && typeof value === 'bigint') return BigInt.asIntN(64, value);
  if (typeof value === 'string') {
    if (type === 'json') return Buffer.from(value);
    if (type === 'uuid') return Buffer.from(value.replaceAll('-', ''), 'hex');
    if (type.startsWith('decimal(')) return BigInt(value.replace('.', ''));
  }
  return value;
}

export function columnStatistics({ id, type }: Field) {
  let min: Value = null;
  let max: Value = null;
  let valueCount = 0;
  let nullCount = 0;
  let containsNaN = false;
  return {
    add(value: Value) {
      if (value === null) {
        nullCount++;
        return;
      }
      valueCount++;
      if (Number.isNaN(value)) containsNaN = true;
      else {
        if (min === null || compareValues(type, value, min) < 0) min = value;
        if (max === null || compareValues(type, value, max) > 0) max = value;
      }
    },
    finish(): ColumnStats {
      // SQL text parameters can lose bytes after a NUL. Keep both bounds unknown in that case.
      const unknown = typeof min === 'string' && min.includes('\0') || typeof max === 'string' && max.includes('\0');
      return {
        columnId: id, valueCount, nullCount, containsNaN, sizeBytes: null,
        min: unknown ? null : formatStat(type, min), max: unknown ? null : formatStat(type, max),
      };
    },
  };
}

export function statistics(field: Field, values: Value[]): ColumnStats {
  const stats = columnStatistics(field);
  for (const value of values) stats.add(value);
  return stats.finish();
}

export function encodeColumns(fields: Field[], values: Value[][]): EncodedFile {
  const schema: Element[] = [{ name: 'ducklake', num_children: fields.length }];
  const properties: Record<string, string> = { 'write.parquet.compression-codec': 'snappy' };
  const stats: ColumnStats[] = [];
  const columns = fields.map((field, index) => {
    const { name, type, id } = field;
    const internal = id === ROW_ID || id === FILE_PATH || id === POSITION;
    schema.push({
      name, field_id: id, repetition_type: internal ? 'REQUIRED' : 'OPTIONAL', ...physicalType(type),
    });
    if (!internal) stats.push(statistics(field, values[index]));
    // The physical encoder orders signed words. Keep unsigned bounds only in the catalog.
    if (type === 'uint32' || type === 'uint64') properties['write.parquet.stats-enabled.column.' + name] = 'false';
    return { name, data: values[index].map(value => physicalValue(type, value)) };
  });
  const { bytes, metadata } = parquetWrite.encodeParquetColumns({ schema, columns, properties });
  const footerSize = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(bytes.length - 8, true);
  for (const [index, stat] of stats.entries()) {
    stat.sizeBytes = metadata.row_groups.reduce((size, group) =>
      size + Number(group.columns[index].meta_data!.total_compressed_size), 0);
  }
  return { bytes, sizeBytes: bytes.length, footerSize, rowGroupCount: metadata.row_groups.length, stats };
}

export async function encodeData(columns: Column[], rows: Row[], rowIds?: number[]): Promise<EncodedFile> {
  const fields: Field[] = [...columns];
  const values = columns.map(column => rows.map(row => normalizeValue(column.type, row[column.name])));
  if (rowIds) {
    if (rowIds.length !== rows.length) throw new Error('Expected one row id per row');
    fields.push({ id: ROW_ID, name: rowIdName, type: 'int64' });
    values.push(rowIds.map(id => BigInt(identifier(id, 'row id'))));
  }
  return encodeColumns(fields, values);
}

export async function encodeDeletes(dataPath: string, positions: number[]): Promise<EncodedFile> {
  const sorted = [...new Set(positions)].sort((a, b) => a - b);
  return encodeColumns([
    { id: FILE_PATH, name: 'file_path', type: 'varchar' },
    { id: POSITION, name: 'pos', type: 'int64' },
  ], [sorted.map(() => dataPath), sorted.map(pos => BigInt(identifier(pos, 'position')))]);
}

function identifier(value: unknown, label: string): number {
  if (typeof value === 'bigint') value = Number(value);
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
    throw new Error(`Invalid Parquet ${label}`);
  }
  return value;
}

interface ReaderOptions extends Pick<ReadOptions, 'readLimits' | 'signal' | 'limit'> {
  expectedCount?: number;
  layout?: ParquetFileLayout;
}

async function readFields(file: RangeFile, ids: number[], options: ReaderOptions, mapping?: Record<string, number>) {
  const { signal, readLimits, limit, expectedCount } = options;
  const { tree, metadata } = options.layout ?? await readParquetLayout(file, { signal, readLimits });
  if (expectedCount !== undefined && metadata.num_rows !== BigInt(expectedCount)) {
    throw new Error(ids.includes(POSITION) ? 'Parquet delete count differs from the catalog' : 'Parquet row count differs from the catalog');
  }
  const fields = new Map<number, Element>();
  for (const { element } of tree.children) {
    // A registered file can carry unrelated IDs or extra columns ignored at import.
    if (mapping && !Object.hasOwn(mapping, element.name)) continue;
    const id = mapping ? mapping[element.name] : element.field_id;
    if (id === undefined) throw new Error(`Missing DuckLake field ID for ${element.name}`);
    if (mapping && (!Number.isSafeInteger(id) || id <= 0 || id >= SNAPSHOT_ID || fields.has(id))) {
      throw new Error(`Invalid DuckLake column mapping for ${element.name}`);
    }
    if (fields.has(id)) throw new Error('Duplicate Parquet field ID: ' + id);
    fields.set(id, element);
  }
  const selected: string[] = [];
  const millis: string[] = [];
  for (const id of ids) {
    const field = fields.get(id);
    if (!field) continue;
    if (timestampUnit(field) === 'MILLIS') millis.push(field.name);
    else selected.push(field.name);
  }
  if (readLimits?.rowGroupBytes !== undefined) {
    const budget = readLimits.rowGroupBytes;
    if (!Number.isSafeInteger(budget) || budget <= 0) throw new RangeError('Invalid rowGroupBytes');
    const names = new Set([...selected, ...millis]);
    let offset = 0;
    for (const group of metadata.row_groups) {
      if (limit !== undefined && offset >= limit) break;
      let bytes = 0n;
      for (const { meta_data: column } of group.columns) {
        if (column && names.has(column.path_in_schema[0])) bytes += column.total_uncompressed_size;
      }
      if (bytes > BigInt(budget)) throw new RangeError('Projected Parquet row group exceeds rowGroupBytes');
      offset += Number(group.num_rows);
    }
  }
  async function* records() {
    const count = Math.min(identifier(metadata.num_rows, 'row count'), limit ?? Infinity);
    const normal = selected.length ? streamParquet(file, {
      columns: selected, limit, signal, readLimits, rowGroupConcurrency: 1,
    })[Symbol.asyncIterator]() : undefined;
    // Decode the raw INT64 millis one group at a time to retain DuckDB's infinity sentinels.
    const buffer = parquetReadBuffer.parquetRangeBuffer({
      size: file.size,
      async read(offset, length, request) {
        const data = await file.read(offset, length, request);
        return Buffer.from(data.buffer, data.byteOffset, data.byteLength);
      },
    }, signal);
    let remaining = count;
    try {
      for (const group of metadata.row_groups) {
        if (!remaining) break;
        const length = identifier(group.num_rows, 'row group length');
        const take = Math.min(length, remaining);
        if (!take) continue;
        const chunks = millis.length ? await parquetReadChunks.readFullParquetChunks(
          buffer, { ...metadata, row_groups: [group], num_rows: group.num_rows }, length, millis,
          { parquetReadSignal: signal, readLimits }, millis, undefined, undefined, undefined, take,
        ) : undefined;
        const raw = Array.from(chunks ?? [], ([name, pages]) => ({ name, pages, index: 0 }));
        for (let i = 0; i < take; i++) {
          signal?.throwIfAborted();
          const next = await normal?.next();
          if (next?.done) throw new Error('Parquet data ended before the declared row count');
          const record = next?.value ?? {};
          for (const column of raw) {
            while (column.pages[column.index].rowEnd <= i) column.index++;
            const { columnData, rowStart } = column.pages[column.index];
            const value = columnData[i - rowStart];
            if (value !== null && typeof value !== 'bigint') throw new Error('Expected INT64 millisecond timestamp');
            Object.defineProperty(record, column.name, {
              value: value === null || isInfiniteTimestamp(value) ? value : value * 1000n, enumerable: true,
            });
          }
          yield record;
        }
        remaining -= take;
      }
      if (remaining || (normal && !(await normal.next()).done)) throw new Error('Parquet row count mismatch');
    } finally { await normal?.return?.(); }
  }
  return { fields, rows: records() };
}

function visible(record: Record<string, unknown>, snapshot: Element | undefined, snapshotId: number) {
  return !snapshot || identifier(record[snapshot.name], 'snapshot id') <= snapshotId;
}

function promote(type: DataType, field: Element, value: unknown) {
  if (typeof value === 'number' && (field.logical_type?.type ?? field.converted_type) === 'DATE'
      && type.startsWith('timestamp')) {
    if (Math.abs(value) === 2147483647) return value < 0 ? -timestampInfinity : timestampInfinity;
    const scale = type.endsWith('_ns') ? 1_000_000_000n : 1_000_000n;
    value = BigInt(value) * 86_400n * scale;
  }
  const unit = timestampUnit(field);
  if (typeof value === 'bigint' && type.endsWith('_ns') && unit && unit !== 'NANOS' && !isInfiniteTimestamp(value)) {
    value *= 1000n;
  }
  return normalizeValue(type, value);
}

export interface DecodedRow { row: Row; position: number; rowId?: number }

export async function* streamData(file: RangeFile, columns: Column[], snapshotId: number,
  mapping?: Record<string, number>, partialMax?: number | null, options: ReaderOptions = {}): AsyncGenerator<DecodedRow> {
  const ids = columns.map(column => column.id);
  const { fields, rows } = await readFields(file, [...ids, ROW_ID, SNAPSHOT_ID], options, mapping);
  const rowId = fields.get(ROW_ID);
  const snapshot = fields.get(SNAPSHOT_ID);
  if (!snapshot && partialMax != null && partialMax > snapshotId) throw new Error('Missing partial file snapshot IDs');
  let position = -1;
  for await (const record of rows) {
    position++;
    if (!visible(record, snapshot, snapshotId)) continue;
    const row: Row = Object.fromEntries(columns.map(column => {
      const field = fields.get(column.id);
      const value = field ? promote(column.type, field, record[field.name]) : copyValue(column.initialDefault);
      if (value === null && !column.nullable) throw new Error(`Unexpected null for ${column.name}`);
      return [column.name, value];
    }));
    yield { row, position, ...(rowId && { rowId: identifier(record[rowId.name], 'row id') }) };
  }
}

export async function decodeData(bytes: Uint8Array, columns: Column[], snapshotId: number,
  mapping?: Record<string, number>, partialMax?: number | null): Promise<DecodedRow[]> {
  const result: DecodedRow[] = [];
  for await (const row of streamData(memoryFile(bytes), columns, snapshotId, mapping, partialMax)) result.push(row);
  return result;
}

export async function* streamDeletes(file: RangeFile, snapshotId: number, partialMax?: number | null,
  options: ReaderOptions = {}) {
  const { fields, rows } = await readFields(file, [POSITION, SNAPSHOT_ID], options);
  const pos = fields.get(POSITION);
  if (!pos || !fields.has(FILE_PATH)) throw new Error('Invalid DuckLake positional delete file');
  const snapshot = fields.get(SNAPSHOT_ID);
  if (!snapshot && partialMax != null && partialMax > snapshotId) throw new Error('Missing partial file snapshot IDs');
  for await (const record of rows) {
    if (visible(record, snapshot, snapshotId)) yield identifier(record[pos.name], 'delete position');
  }
}

export async function decodeDeletes(bytes: Uint8Array, snapshotId: number, partialMax?: number | null): Promise<number[]> {
  const result: number[] = [];
  for await (const pos of streamDeletes(memoryFile(bytes), snapshotId, partialMax)) result.push(pos);
  return result;
}
