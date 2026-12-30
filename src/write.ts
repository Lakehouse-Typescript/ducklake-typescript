import { randomUUID } from 'node:crypto';
import { arrowPartitions, bindArrow, type ArrowBatch } from './arrow.js';
import { quote, table, tableStats } from './catalog.js';
import { encodeColumns, encodeData, encodeDeletes, type EncodedFile } from './parquet.js';
import { matches, plan, readFileRows } from './scan.js';
import type { Commit } from './snapshots.js';
import { inline } from './inline.js';
import { register, saveStats } from './files.js';
import { childPath } from './storage.js';
import type { DataFile, Predicate, Table } from './types.js';
import { partitionKeys } from './partition.js';
import { callWithRow, copyRow, normalizeValue, type Row } from './values.js';

function normalize(entry: Table, input: Row, names: Set<string>) {
  if (!input || typeof input !== 'object' || Array.isArray(input)) throw new TypeError('Expected a row object');
  for (const key of Object.keys(input)) {
    if (!names.has(key)) throw new Error(`Unknown column: ${key}`);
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

async function parquetWriter(tx: Commit, entry: Table, signal?: AbortSignal) {
  const stats = await tableStats(tx, entry.id);
  const names = new Set(entry.columns.map(c => c.name));
  const groups = new Map<string, Batch>();
  const keys = partitionKeys(entry);
  function add(input: Row, rowId?: number) {
    const row = normalize(entry, input, names);
    const values = keys.map(key => key(row));
    const key = keys.length ? JSON.stringify(values) : '';
    let batch = groups.get(key);
    if (!batch) groups.set(key, batch = { keys: values, rows: [], ids: [] });
    batch.rows.push(row);
    if (rowId !== undefined) batch.ids.push(rowId);
  }

  async function write(keys: (string | null)[], count: number, data: EncodedFile) {
    const dir = keys.map((val, i) => encodeURIComponent(
      entry.transforms[i] === 'identity' ? entry.partitionBy[i] : entry.transforms[i]) + '='
      + encodeURIComponent(val ?? '__HIVE_DEFAULT_PARTITION__') + '/').join('');
    const path = dir + 'ducklake-' + randomUUID() + '.parquet';
    signal?.throwIfAborted();
    await tx.write(childPath(entry.path, path, true), data.bytes);
    await register(tx, entry, stats, path, count, data, keys);
    signal?.throwIfAborted();
  }

  async function flush() {
    for (const batch of groups.values()) {
      signal?.throwIfAborted();
      const data = await encodeData(entry.columns, batch.rows, batch.ids.length ? batch.ids : undefined);
      await write(batch.keys, batch.rows.length, data);
    }
    groups.clear();
  }

  async function finish() {
    await flush();
    await saveStats(tx, entry.id, stats);
    signal?.throwIfAborted();
    tx.changes.add('inserted_into_table:' + entry.id);
  }
  return { add, write, flush, finish };
}

async function insert(tx: Commit, entry: Table, rows: readonly Row[], rowIds?: number[]) {
  if (!rows.length) return;
  const writer = await parquetWriter(tx, entry);
  for (const [i, row] of rows.entries()) writer.add(row, rowIds?.[i]);
  await writer.finish();
}

export async function append(tx: Commit, name: string, rows: readonly Row[], inlined = false) {
  const entry = await table(tx, name);
  if (inlined && rows.length) {
    const names = new Set(entry.columns.map(c => c.name));
    return inline(tx, entry, rows.map(row => normalize(entry, row, names)));
  }
  await insert(tx, entry, rows);
}

export async function appendArrow(tx: Commit, name: string, batch: ArrowBatch, inlined = false) {
  const entry = await table(tx, name);
  const values = bindArrow(entry, batch);
  if (!batch.length) { return; }
  if (inlined) {
    const rows = Array.from({ length: batch.length }, (_, i) =>
      Object.fromEntries(entry.columns.map(({ name }, j) => [name, values[j][i]])));
    return inline(tx, entry, rows);
  }
  const writer = await parquetWriter(tx, entry);
  for (const group of arrowPartitions(entry, values, batch.length)) {
    await writer.write(group.keys, group.length, encodeColumns(entry.columns, group.values));
  }
  await writer.finish();
}

export async function appendStream(tx: Commit, name: string, rows: AsyncIterable<Row> | Iterable<Row>,
  batchSize: number, signal?: AbortSignal) {
  signal?.throwIfAborted();
  const writer = await parquetWriter(tx, await table(tx, name), signal);
  signal?.throwIfAborted();
  let count = 0;
  for await (const row of rows) {
    signal?.throwIfAborted();
    writer.add(copyRow(row));
    if (++count % batchSize === 0) await writer.flush();
    signal?.throwIfAborted();
  }
  signal?.throwIfAborted();
  if (count) await writer.finish();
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
    const expected = 'An update must return a row or partial row';
    const patch = callWithRow(update, row, expected);
    replacements.push({ ...row, ...copyRow(patch, expected) });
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
