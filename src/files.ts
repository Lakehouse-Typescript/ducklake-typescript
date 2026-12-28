import { resolve } from 'node:path';
import { readParquetLayout } from 'parquet-typescript';
import type { parquetTypes } from 'parquet-typescript/internal';
import { lookup, tableStats } from './catalog.js';
import { decodeData, statistics, type EncodedFile } from './parquet.js';
import { plan } from './scan.js';
import type { Commit } from './snapshots.js';
import { writeStats } from './stats.js';
import type { TableStats, Table } from './types.js';
import type { DataType } from './values.js';

export async function register(tx: Commit, entry: Table, stats: TableStats,
  path: string, count: number, data: EncodedFile, keys: (string | null)[], mappingId: number | null = null) {
  const fileId = tx.fileId();
  await tx.sql.run(`INSERT INTO ducklake_data_file
    (data_file_id, table_id, begin_snapshot, path, path_is_relative, file_format, record_count,
     file_size_bytes, footer_size, row_id_start, partition_id, row_group_count, mapping_id)
    VALUES (?, ?, ?, ?, ?, 'parquet', ?, ?, ?, ?, ?, ?, ?)`,
    fileId, entry.id, tx.id, path, mappingId === null, count, data.bytes.length,
    data.footerSize, stats.nextRowId, entry.partitionId, data.rowGroupCount, mappingId);
  for (const [index, value] of keys.entries()) {
    await tx.sql.run(`INSERT INTO ducklake_file_partition_value
      (data_file_id, table_id, partition_key_index, partition_value) VALUES (?, ?, ?, ?)`,
      fileId, entry.id, index, value);
  }
  for (const [index, column] of entry.columns.entries()) {
    await writeStats(tx.sql, entry.id, fileId, column, data.stats[index], stats.recordCount);
  }
  stats.recordCount += count;
  stats.nextRowId += count;
  stats.fileSizeBytes += data.bytes.length;
  if (!Object.values(stats).every(Number.isSafeInteger)) throw new RangeError('Table counter exceeds safe integer range');
}

export async function saveStats(tx: Commit, id: number, stats: TableStats) {
  await tx.sql.run('DELETE FROM ducklake_table_stats WHERE table_id = ?', id);
  await tx.sql.run(`INSERT INTO ducklake_table_stats (table_id, record_count, next_row_id, file_size_bytes)
    VALUES (?, ?, ?, ?)`, id, stats.recordCount, stats.nextRowId, stats.fileSizeBytes);
}

function sourceType(field: parquetTypes.SchemaElement): string | undefined {
  const logical = field.logical_type;
  if (logical?.type === 'INTEGER') return (logical.isSigned ? 'int' : 'uint') + logical.bitWidth;
  if (logical?.type === 'DECIMAL') return `decimal(${logical.precision},${logical.scale})`;
  if (logical?.type === 'TIMESTAMP') {
    const zone = logical.isAdjustedToUTC ? 'timestamptz' : 'timestamp';
    return zone + (logical.unit === 'NANOS' ? '_ns' : logical.unit === 'MILLIS' && !logical.isAdjustedToUTC ? '_ms' : '');
  }
  if (logical?.type === 'TIME') return logical.unit === 'MICROS' && !logical.isAdjustedToUTC ? 'time' : undefined;
  if (logical?.type === 'STRING') return 'varchar';
  if (logical) return logical.type.toLowerCase();
  if (field.converted_type === 'DECIMAL') return `decimal(${field.precision},${field.scale})`;
  if (field.converted_type === 'UTF8') return 'varchar';
  if (field.converted_type) return field.converted_type.toLowerCase().replace('_', '');
  return ({ INT32: 'int32', INT64: 'int64', BYTE_ARRAY: 'blob', FLOAT: 'float32', DOUBLE: 'float64',
    BOOLEAN: 'boolean' } as Record<string, DataType>)[field.type ?? ''];
}

/** Register existing immutable Parquet objects. Never add them to the rollback cleanup list. */
export async function addFiles(tx: Commit, name: string, paths: readonly string[]) {
  if (!Array.isArray(paths)) throw new TypeError('Expected an array of Parquet paths');
  const { entry, files } = await plan(tx, name, {}, false);
  if (entry.partitionId !== null) throw new Error('File registration requires an unpartitioned table');
  if (!paths.length) return;
  const stats = await tableStats(tx, entry.id);
  const registered = new Set(files.map(file => file.path));
  for (const input of paths) {
    if (typeof input !== 'string' || !input || input.includes('\0')) throw new Error('Invalid Parquet path');
    const path = /^[a-z][a-z\d+.-]*:\/\//i.test(input) ? input : resolve(input);
    if (registered.has(path)) throw new Error('File is already registered: ' + path);
    registered.add(path);
    const bytes = await tx.storage.read(path);
    const { tree, metadata } = await readParquetLayout(bytes);
    const mapping = Object.create(null) as Record<string, number>;
    const found = new Set<number>();
    const mappingId = tx.fileId();
    await tx.sql.run(`INSERT INTO ducklake_column_mapping (mapping_id, table_id, "type")
      VALUES (?, ?, 'map_by_name')`, mappingId, entry.id);
    for (const [index, { element }] of tree.children.entries()) {
      const column = lookup(entry.columns, element.name, 'Column');
      if (found.has(column.id)) throw new Error('Ambiguous Parquet field: ' + element.name);
      if (element.repetition_type === 'REPEATED' || element.unsupportedLogicalType || sourceType(element) !== column.type) {
        throw new Error(`Expected ${column.type} for Parquet field ${element.name}`);
      }
      found.add(column.id);
      mapping[element.name] = column.id;
      await tx.sql.run(`INSERT INTO ducklake_name_mapping
        (mapping_id, column_id, source_name, target_field_id, is_partition) VALUES (?, ?, ?, ?, ?)`,
        mappingId, index, element.name, column.id, false);
    }
    if (found.size !== entry.columns.length) throw new Error('Missing Parquet columns');
    const rows = await decodeData(bytes, entry.columns, tx.id, mapping);
    if (BigInt(rows.length) !== metadata.num_rows || !rows.length) throw new Error('Invalid Parquet row count');
    await register(tx, entry, stats, path, rows.length, {
      bytes, footerSize: metadata.metadata_length, rowGroupCount: metadata.row_groups.length,
      stats: entry.columns.map(column => statistics(column, rows.map(({ row }) => row[column.name]))),
    }, [], mappingId);
  }
  await saveStats(tx, entry.id, stats);
  tx.changes.add('inserted_into_table:' + entry.id);
}
