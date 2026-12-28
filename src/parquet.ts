import { readParquet, readParquetLayout } from 'parquet-typescript';
import { parquetReadBuffer, parquetReadChunks, parquetWrite, type parquetTypes } from 'parquet-typescript/internal';
import { compareValues, decimalParts, formatStat, normalizeValue } from './values.js';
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

export interface EncodedFile {
  bytes: Uint8Array;
  footerSize: number;
  rowGroupCount: number;
  stats: ColumnStats[];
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

export function statistics({ id, type }: Field, values: Value[]): ColumnStats {
  let min: Value = null;
  let max: Value = null;
  let nullCount = 0;
  let containsNaN = false;
  for (const value of values) {
    if (value === null) nullCount++;
    else if (Number.isNaN(value)) containsNaN = true;
    else {
      if (min === null || compareValues(type, value, min) < 0) min = value;
      if (max === null || compareValues(type, value, max) > 0) max = value;
    }
  }
  // SQL text parameters can lose bytes after a NUL. Keep both bounds unknown in that case.
  if (typeof min === 'string' && min.includes('\0') || typeof max === 'string' && max.includes('\0')) {
    min = max = null;
  }
  return {
    columnId: id, valueCount: values.length - nullCount, nullCount,
    min: formatStat(type, min), max: formatStat(type, max), containsNaN, sizeBytes: null,
  };
}

function encode(fields: Field[], values: Value[][]): EncodedFile {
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
  return { bytes, footerSize, rowGroupCount: metadata.row_groups.length, stats };
}

export async function encodeData(columns: Column[], rows: Row[], rowIds?: number[]): Promise<EncodedFile> {
  const fields: Field[] = [...columns];
  const values = columns.map(column => rows.map(row => normalizeValue(column.type, row[column.name])));
  if (rowIds) {
    if (rowIds.length !== rows.length) throw new Error('Expected one row id per row');
    fields.push({ id: ROW_ID, name: rowIdName, type: 'int64' });
    values.push(rowIds.map(id => BigInt(identifier(id, 'row id'))));
  }
  return encode(fields, values);
}

export async function encodeDeletes(dataPath: string, positions: number[]): Promise<EncodedFile> {
  const sorted = [...new Set(positions)].sort((a, b) => a - b);
  return encode([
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

async function readFields(bytes: Uint8Array, ids: number[], mapping?: Record<string, number>) {
  const { tree, metadata } = await readParquetLayout(bytes);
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
  const rows = await readParquet(bytes, { columns: selected });
  if (millis.length && rows.length) {
    // Read raw INT64 values before conversion. The generic timestamp decoder
    // scales every millisecond value, including DuckDB's infinity sentinels.
    const chunks = await parquetReadChunks.readFullParquetChunks(
      parquetReadBuffer.parquetBytesBuffer(bytes), metadata, rows.length, millis, {}, millis,
    );
    for (const [name, pages] of chunks) {
      for (const { rowStart, rowEnd, columnData } of pages) {
        for (let i = rowStart; i < rowEnd; i++) {
          const raw = columnData[i - rowStart];
          if (raw !== null && typeof raw !== 'bigint') throw new Error('Expected INT64 millisecond timestamp');
          const value = raw === null || isInfiniteTimestamp(raw) ? raw : raw * 1000n;
          Object.defineProperty(rows[i], name, { value, enumerable: true });
        }
      }
    }
  }
  return { fields, rows };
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

export async function decodeData(bytes: Uint8Array, columns: Column[], snapshotId: number,
  mapping?: Record<string, number>, partialMax?: number | null): Promise<DecodedRow[]> {
  const ids = columns.map(column => column.id);
  const { fields, rows } = await readFields(bytes, [...ids, ROW_ID, SNAPSHOT_ID], mapping);
  const rowId = fields.get(ROW_ID);
  const snapshot = fields.get(SNAPSHOT_ID);
  if (!snapshot && partialMax != null && partialMax > snapshotId) throw new Error('Missing partial file snapshot IDs');
  const result: DecodedRow[] = [];
  for (const [position, record] of rows.entries()) {
    if (!visible(record, snapshot, snapshotId)) continue;
    const row: Row = Object.fromEntries(columns.map(column => {
      const field = fields.get(column.id);
      const value = field ? promote(column.type, field, record[field.name]) : column.initialDefault;
      if (value === null && !column.nullable) throw new Error(`Unexpected null for ${column.name}`);
      return [column.name, value];
    }));
    result.push({ row, position, ...(rowId && { rowId: identifier(record[rowId.name], 'row id') }) });
  }
  return result;
}

export async function decodeDeletes(bytes: Uint8Array, snapshotId: number, partialMax?: number | null): Promise<number[]> {
  const { fields, rows } = await readFields(bytes, [POSITION, SNAPSHOT_ID]);
  const pos = fields.get(POSITION);
  if (!pos || !fields.has(FILE_PATH)) throw new Error('Invalid DuckLake positional delete file');
  const snapshot = fields.get(SNAPSHOT_ID);
  if (!snapshot && partialMax != null && partialMax > snapshotId) throw new Error('Missing partial file snapshot IDs');
  return rows.filter(record => visible(record, snapshot, snapshotId))
    .map(record => identifier(record[pos.name], 'delete position'));
}
