import type { Table } from './types.js';
import { quote, tableStats } from './catalog.js';
import { saveStats } from './files.js';
import { statistics } from './parquet.js';
import type { Commit } from './snapshots.js';
import { updateGlobalStats } from './stats.js';
import { formatLiteral, type DataType, type Row, type Value } from './values.js';

function storageType(type: DataType, postgres: boolean): string {
  if (!postgres) {
    if (type === 'blob') return 'BLOB';
    if (type === 'boolean' || (type.includes('int') && type !== 'uint64')) return 'BIGINT';
    return type === 'null' ? 'INTEGER' : 'VARCHAR';
  }
  switch (type) {
    case 'boolean': return 'BOOLEAN';
    case 'int8':
    case 'int16': return 'SMALLINT';
    case 'null':
    case 'uint8':
    case 'uint16':
    case 'int32': return 'INTEGER';
    case 'uint32':
    case 'int64': return 'BIGINT';
    case 'float32': return 'REAL';
    case 'float64': return 'DOUBLE PRECISION';
    case 'time': return 'TIME';
    case 'uuid': return 'UUID';
    case 'varchar':
    case 'json':
    case 'blob': return 'BYTEA';
    default: return type.startsWith('decimal(') ? type : 'VARCHAR';
  }
}

function encode(type: DataType, value: Value, postgres: boolean): Value {
  if (value === null) return null;
  if (postgres && (type === 'varchar' || type === 'json')) return Buffer.from(String(value));
  // Both drivers stringify numeric -0 as 0. Bind its signed literal explicitly.
  if (type === 'uint64' || type === 'date' || type.startsWith('time')
      || (type.startsWith('float') && (!postgres || Object.is(value, -0)))) return formatLiteral(type, value);
  return value;
}

async function relation(tx: Commit, entry: Table, postgres: boolean) {
  const version = await tx.schemaVersion(entry.id);
  const prefix = 'ducklake_inlined_data_' + entry.id + '_';
  // The reference writer can create an inline table after the schema was
  // committed, assigning a newer version to the same column layout.
  const [registered] = await tx.sql.all<{ table_name: string; schema_version: number }>(
    `SELECT table_name, schema_version FROM ducklake_inlined_data_tables
     WHERE table_id = ? AND schema_version >= ? ORDER BY schema_version DESC LIMIT 1`, entry.id, version);
  if (registered) {
    if (registered.table_name !== prefix + registered.schema_version) throw new Error('Invalid inline registration');
    return registered.table_name;
  }
  const name = prefix + version;
  const fields = entry.columns.map(column => {
    if (postgres && Buffer.byteLength(column.name) > 63) throw new Error('Inline column name exceeds 63 bytes');
    return quote(column.name) + ' ' + storageType(column.type, postgres);
  });
  await tx.sql.run(`CREATE TABLE ${quote(name)} (_ducklake_row_id BIGINT, _ducklake_begin_snapshot BIGINT,
    _ducklake_end_snapshot BIGINT, ${fields.join(', ')})`);
  await tx.sql.run(`INSERT INTO ducklake_inlined_data_tables
    (table_id, table_name, schema_version) VALUES (?, ?, ?)`, entry.id, name, version);
  tx.changeSchema('inlined_insert:' + entry.id);
  return name;
}

export async function inline(tx: Commit, entry: Table, rows: Row[]): Promise<void> {
  const { sql } = tx;
  if (!sql.dialect) throw new Error('Inlining requires a SQL dialect');
  const postgres = sql.dialect === 'postgres';
  const stats = await tableStats(tx, entry.id);
  const nextRowId = stats.nextRowId + rows.length;
  if (!Number.isSafeInteger(nextRowId)) throw new RangeError('Row id exceeds safe integer range');

  // Inline commits advance the statistics cache key even without a file.
  const change = 'inlined_insert:' + entry.id;
  if (!tx.changes.has(change)) tx.fileId();
  const name = await relation(tx, entry, postgres);
  const names = entry.columns.map(column => quote(column.name)).join(', ');
  const width = entry.columns.length + 2;
  const batchSize = Math.max(1, Math.floor(16_000 / width));
  const tuple = '(' + Array(width).fill('?').join(', ') + ')';
  let rowId = stats.nextRowId;
  for (let start = 0; start < rows.length; start += batchSize) {
    const batch = rows.slice(start, start + batchSize);
    const params = batch.flatMap(row => [
      rowId++, tx.id, ...entry.columns.map(col => encode(col.type, row[col.name], postgres)),
    ]);
    await sql.run(`INSERT INTO ${quote(name)} (_ducklake_row_id, _ducklake_begin_snapshot, ${names})
      VALUES ${Array(batch.length).fill(tuple).join(', ')}`, ...params);
  }
  for (const column of entry.columns) {
    const values = rows.map(row => row[column.name]);
    await updateGlobalStats(sql, entry.id, column, statistics(column, values), stats.recordCount);
  }
  await saveStats(tx, entry.id, { ...stats, recordCount: stats.recordCount + rows.length, nextRowId });
  tx.changes.add(change);
}
