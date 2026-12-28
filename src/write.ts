import { randomUUID } from 'node:crypto';
import { quote, table, tableStats } from './catalog.js';
import { encodeData, encodeDeletes } from './parquet.js';
import { matches, plan, readFileRows } from './scan.js';
import type { Commit } from './snapshots.js';
import { inline } from './inline.js';
import { register, saveStats } from './files.js';
import { childPath } from './storage.js';
import type { DataFile, Predicate, Table } from './types.js';
import { partitionValue, validatePartition } from './partition.js';
import { normalizeValue, type Row } from './values.js';

function normalize(entry: Table, input: Row) {
  if (!input || typeof input !== 'object' || Array.isArray(input)) throw new TypeError('Expected a row object');
  for (const key of Object.keys(input)) {
    if (!entry.columns.some(c => c.name === key)) throw new Error(`Unknown column: ${key}`);
  }
  return Object.fromEntries(entry.columns.map(col => {
    const value = Object.hasOwn(input, col.name) ? normalizeValue(col.type, input[col.name]) : col.defaultValue;
    if (value === null && !col.nullable) throw new Error(`Column ${col.name} is required`);
    return [col.name, value];
  }));
}

interface Batch {
  keys: (string | null)[];
  rows: Row[];
  ids: number[];
}

function partition(entry: Table, rows: readonly Row[], rowIds?: number[]) {
  const groups = new Map<string, Batch>();
  const keys = entry.partitionBy.map(key => entry.columns.find(col => col.name === key)!);
  keys.forEach((column, i) => validatePartition(column.type, entry.transforms[i]));
  for (const [index, input] of rows.entries()) {
    const row = normalize(entry, input);
    const values = keys.map((col, i) => partitionValue(col.type, row[col.name], entry.transforms[i]));
    if (values.some(value => value?.includes('\0'))) throw new Error('A partition value cannot contain NUL');
    const key = JSON.stringify(values);
    let batch = groups.get(key);
    if (!batch) groups.set(key, batch = { keys: values, rows: [], ids: [] });
    batch.rows.push(row);
    if (rowIds) batch.ids.push(rowIds[index]);
  }
  return groups.values();
}

async function insert(tx: Commit, entry: Table, rows: readonly Row[], rowIds?: number[]) {
  if (!rows.length) return;
  const stats = await tableStats(tx, entry.id);
  for (const batch of partition(entry, rows, rowIds)) {
    const data = await encodeData(entry.columns, batch.rows, rowIds ? batch.ids : undefined);
    const dir = batch.keys.map((val, i) => encodeURIComponent(
      entry.transforms[i] === 'identity' ? entry.partitionBy[i] : entry.transforms[i]) + '='
      + encodeURIComponent(val ?? '__HIVE_DEFAULT_PARTITION__') + '/').join('');
    const path = dir + 'ducklake-' + randomUUID() + '.parquet';
    await tx.write(childPath(entry.path, path, true), data.bytes);
    await register(tx, entry, stats, path, batch.rows.length, data, batch.keys);
  }
  await saveStats(tx, entry.id, stats);
  tx.changes.add('inserted_into_table:' + entry.id);
}

export async function append(tx: Commit, name: string, rows: readonly Row[], inlined = false) {
  if (!Array.isArray(rows)) throw new TypeError('Expected an array of rows');
  const entry = await table(tx, name);
  if (inlined && rows.length) return inline(tx, entry, rows.map(row => normalize(entry, row)));
  await insert(tx, entry, rows);
}

async function markDeleted(tx: Commit, entry: Table, file: DataFile, positions: number[]) {
  if (file.deleteFile) {
    await tx.sql.run('UPDATE ducklake_delete_file SET end_snapshot = ? WHERE delete_file_id = ?',
      tx.id, file.deleteFile.id);
  }
  const data = await encodeDeletes(file.path, positions);
  const path = 'ducklake-' + randomUUID() + '-delete.parquet';
  await tx.write(childPath(entry.path, path, true), data.bytes);
  await tx.sql.run(`INSERT INTO ducklake_delete_file
    (delete_file_id, table_id, begin_snapshot, data_file_id, path, path_is_relative, format,
     delete_count, file_size_bytes, footer_size, row_group_count) VALUES (?, ?, ?, ?, ?, ?, 'parquet', ?, ?, ?, ?)`,
    tx.fileId(), entry.id, tx.id, file.id, path, true, positions.length,
    data.bytes.length, data.footerSize, data.rowGroupCount);
  tx.changes.add('deleted_from_table:' + entry.id);
}

export type Update = (row: Readonly<Row>) => Row;

export async function modify(tx: Commit, name: string, predicate: Predicate, update?: Update) {
  if (typeof predicate !== 'function') throw new Error('Expected a predicate');
  const { entry, files, inline, inlineDeletes } = await plan(tx, name, {});
  const replacements: Row[] = [];
  const ids: number[] = [];
  function replace(row: Row, id: number) {
    if (!update) return;
    const patch = update(row);
    if (!patch || typeof patch !== 'object' || Array.isArray(patch) || 'then' in patch && typeof patch.then === 'function') {
      throw new Error('An update must return a row or partial row');
    }
    replacements.push({ ...row, ...patch });
    ids.push(id);
  }
  for (const file of files) {
    const prior: number[] = [];
    const rows = readFileRows(tx.storage, file, entry.columns, tx.id, { inlineDeletes: inlineDeletes(file) }, prior);
    const positions: number[] = [];
    for await (const { row, position, rowId } of rows) {
      if (!matches(predicate, row)) continue;
      positions.push(position);
      if (update && rowId === undefined && file.rowIdStart === null) throw new Error('Missing row ID');
      replace(row, rowId ?? (file.rowIdStart ?? 0) + position);
    }
    if (positions.length) await markDeleted(tx, entry, file, [...prior, ...positions]);
  }
  for await (const { row, rowId, relation } of inline) {
    if (!matches(predicate, row)) continue;
    replace(row, rowId);
    await tx.sql.run(`UPDATE ${quote(relation)} SET _ducklake_end_snapshot = ?
      WHERE _ducklake_row_id = ? AND _ducklake_end_snapshot IS NULL`, tx.id, rowId);
    tx.changes.add('inlined_delete:' + entry.id);
  }
  if (update) await insert(tx, entry, replacements, ids);
}
