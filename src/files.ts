import { resolve } from 'node:path';
import { readParquetLayout } from 'parquet-typescript';
import type { parquetTypes } from 'parquet-typescript/internal';
import { lookup, table, tableStats, visible } from './catalog.js';
import { columnStatistics, streamData, type FileSummary } from './parquet.js';
import { partitionKeys } from './partition.js';
import type { Commit } from './snapshots.js';
import { writeStats } from './stats.js';
import { childPath, openFile } from './storage.js';
import type { AddFilesOptions, TableStats, Table } from './types.js';
import type { DataType } from './values.js';

export async function register(tx: Commit, entry: Table, stats: TableStats,
  path: string, count: number, data: FileSummary, keys: (string | null)[], mappingId: number | null = null) {
  const fileId = tx.fileId();
  await tx.sql.run(`INSERT INTO ducklake_data_file
    (data_file_id, table_id, begin_snapshot, path, path_is_relative, file_format, record_count,
     file_size_bytes, footer_size, row_id_start, partition_id, row_group_count, mapping_id)
    VALUES (?, ?, ?, ?, ?, 'parquet', ?, ?, ?, ?, ?, ?, ?)`,
    fileId, entry.id, tx.id, path, mappingId === null, count, data.sizeBytes,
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
  stats.fileSizeBytes += data.sizeBytes;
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
  if (logical?.type === 'TIME') {
    const local = !logical.isAdjustedToUTC && (logical.unit === 'MICROS' || logical.unit === 'MILLIS');
    return local ? 'time' : undefined;
  }
  if (logical?.type === 'STRING') return 'varchar';
  if (logical) return logical.type.toLowerCase();
  if (field.converted_type === 'DECIMAL') return `decimal(${field.precision},${field.scale})`;
  if (field.converted_type === 'UTF8') return 'varchar';
  // DuckDB reads converted-only timestamps as local. Explicit logical types
  // above take precedence when a writer supplies both annotations.
  if (field.converted_type === 'TIMESTAMP_MILLIS' && field.type === 'INT64') return 'timestamp_ms';
  if (field.converted_type === 'TIMESTAMP_MICROS' && field.type === 'INT64') return 'timestamp';
  if (field.converted_type === 'TIME_MILLIS' && field.type === 'INT32') return 'time';
  if (field.converted_type === 'TIME_MICROS' && field.type === 'INT64') return 'time';
  if (field.converted_type) return field.converted_type.toLowerCase().replace('_', '');
  return ({ INT32: 'int32', INT64: 'int64', BYTE_ARRAY: 'blob', FLOAT: 'float32', DOUBLE: 'float64',
    BOOLEAN: 'boolean' } as Record<string, DataType>)[field.type ?? ''];
}

/** Register existing immutable Parquet objects. Never add them to the rollback cleanup list. */
export async function addFiles(tx: Commit, name: string, paths: readonly string[],
  { signal, readLimits }: Pick<AddFilesOptions, 'signal' | 'readLimits'>) {
  signal?.throwIfAborted();
  if (!Array.isArray(paths)) throw new TypeError('Expected an array of Parquet paths');
  const entry = await table(tx, name);
  if (!paths.length) return;
  const keys = partitionKeys(entry);
  const stats = await tableStats(tx, entry.id);
  // Duplicate detection only needs visible paths, even for tables with many inlined deletes.
  const files = await tx.sql.all<{ path: string; path_is_relative: boolean }>(
    `SELECT path, path_is_relative FROM ducklake_data_file WHERE table_id = ? AND ${visible}`, entry.id, tx.id, tx.id);
  const registered = new Set(files.map(file => childPath(entry.path, file.path, file.path_is_relative)));
  for (const input of paths) {
    if (typeof input !== 'string' || !input || input.includes('\0')) throw new Error('Invalid Parquet path');
    const path = /^[a-z][a-z\d+.-]*:\/\//i.test(input) ? input : resolve(input);
    if (registered.has(path)) throw new Error('File is already registered: ' + path);
    registered.add(path);
    await using opened = await openFile(tx.storage, path, undefined, signal);
    const layout = await readParquetLayout(opened.file, { signal, readLimits });
    const { tree, metadata } = layout;
    const mapping = Object.create(null) as Record<string, number>;
    const found = new Set<number>();
    const mappingId = tx.fileId();
    await tx.sql.run(`INSERT INTO ducklake_column_mapping (mapping_id, table_id, "type")
      VALUES (?, ?, 'map_by_name')`, mappingId, entry.id);
    for (const [index, { element }] of tree.children.entries()) {
      const column = lookup(entry.columns, element.name, 'Column');
      if (found.has(column.id)) throw new Error('Ambiguous Parquet field: ' + element.name);
      const type = sourceType(element);
      // Local millis widen exactly to micros. streamData checks whole seconds for timestamp_s.
      const compatible = type === column.type || (type === 'timestamp_ms' && column.type === 'timestamp')
        || ((type === 'timestamp' || type === 'timestamp_ms') && column.type === 'timestamp_s');
      if (element.repetition_type === 'REPEATED' || element.unsupportedLogicalType || !compatible) {
        throw new Error(`Expected ${column.type} for Parquet field ${element.name}`);
      }
      found.add(column.id);
      mapping[element.name] = column.id;
      await tx.sql.run(`INSERT INTO ducklake_name_mapping
        (mapping_id, column_id, source_name, target_field_id, is_partition) VALUES (?, ?, ?, ?, ?)`,
        mappingId, index, element.name, column.id, false);
    }
    if (found.size !== entry.columns.length) throw new Error('Missing Parquet columns');
    const columns = entry.columns.map(columnStatistics);
    const rows = streamData(opened.file, entry.columns, tx.id, mapping, null, { layout, signal, readLimits });
    const values: (string | null)[] = [];
    let count = 0;
    for await (const { row } of rows) {
      // Each immutable file gets one partition tuple, even when it spans many row groups.
      for (let i = 0; i < keys.length; i++) {
        const value = keys[i](row);
        if (!count) values.push(value);
        else if (values[i] !== value) {
          const column = JSON.stringify(entry.partitionBy[i]);
          throw new Error(`Parquet file spans multiple partitions: ${path} ` +
            `(row ${count + 1}, column ${column}, transform ${entry.transforms[i]})`);
        }
      }
      for (let i = 0; i < columns.length; i++) columns[i].add(row[entry.columns[i].name]);
      count++;
    }
    if (BigInt(count) !== metadata.num_rows || !count) throw new Error('Invalid Parquet row count');
    await register(tx, entry, stats, path, count, {
      sizeBytes: opened.file.size, footerSize: metadata.metadata_length, rowGroupCount: metadata.row_groups.length,
      stats: columns.map(column => column.finish()),
    }, values, mappingId);
  }
  signal?.throwIfAborted();
  await saveStats(tx, entry.id, stats);
  tx.changes.add('inserted_into_table:' + entry.id);
}
