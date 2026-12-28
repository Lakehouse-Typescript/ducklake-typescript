import { randomUUID } from 'node:crypto';
import { checkName, fold, lookup, quote, schema, schemas, splitName, table, tables, tableStats, visible } from './catalog.js';
import type { Commit } from './snapshots.js';
import { defaultStats, widenFloatStats } from './stats.js';
import { directoryName } from './storage.js';
import { validatePartition } from './partition.js';
import type { ColumnDefinition, PartitionKey } from './types.js';
import { formatLiteral, normalizeValue, validateType, type Column, type DataType, type Value } from './values.js';

function unique(names: readonly string[], name: string) {
  const key = fold(name);
  if (names.some(other => fold(other) === key)) {
    throw new Error(`Name already exists: ${name}`);
  }
}

function columnName(name: string) {
  if (/^_ducklake_/i.test(checkName(name))) throw new Error(`Reserved column name: ${name}`);
  return name;
}

export async function createSchema(tx: Commit, qualified: string) {
  const parts = qualified.split('.').map(checkName);
  const name = parts.pop()!;
  const all = await schemas(tx);
  unique(all.map(s => s.name), qualified);
  const parent = parts.length ? lookup(all, parts.join('.'), 'Schema') : null;
  const uuid = randomUUID();
  await tx.sql.run(`INSERT INTO ducklake_schema
    (schema_id, schema_uuid, begin_snapshot, schema_name, path, path_is_relative, parent_schema_id)
    VALUES (?, ?, ?, ?, ?, ?, ?)`,
    tx.catalogId(), uuid, tx.id, name, directoryName(parent ? uuid : name), true, parent?.id ?? null);
  tx.changeSchema('created_schema:' + qualified.split('.').map(quote).join('.'));
}

export async function dropSchema(tx: Commit, name: string) {
  const entry = await schema(tx, name);
  if (entry.id === 0) throw new Error('The main schema is required');
  for (const [relation, key] of [['schema', 'parent_schema_id'], ['table', 'schema_id'],
    ['view', 'schema_id'], ['macro', 'schema_id']]) {
    if ((await tx.sql.all(`SELECT 1 FROM ducklake_${relation} WHERE ${key} = ? AND end_snapshot IS NULL LIMIT 1`,
      entry.id)).length) throw new Error(`Schema is not empty: ${name}`);
  }
  await tx.sql.run('UPDATE ducklake_schema SET end_snapshot = ? WHERE schema_id = ?', tx.id, entry.id);
  tx.changeSchema('dropped_schema:' + entry.id);
}

function define(input: ColumnDefinition, id: number): Column {
  const name = columnName(input.name);
  const type = validateType(input.type);
  if (input.nullable !== undefined && typeof input.nullable !== 'boolean') throw new Error('Expected boolean nullable');
  if (type === 'null' && input.nullable === false) throw new Error('A null column must allow nulls');
  const value = normalizeValue(type, input.default ?? null);
  return { id, name, type, nullable: input.nullable ?? true, defaultValue: value, initialDefault: value };
}

async function insertColumn(tx: Commit, tableId: number, col: Column, order = col.id) {
  let value = formatLiteral(col.type, col.defaultValue);
  if (col.type === 'blob' && value === 'NULL') value = '\\x4EULL';
  if (value?.includes('\0')) throw new Error('A text default cannot contain NUL');
  const escaped = value === 'NULL' && col.type === 'varchar';
  await tx.sql.run(`INSERT INTO ducklake_column (column_id, begin_snapshot, table_id, column_order,
    column_name, column_type, initial_default, default_value, nulls_allowed, default_value_type, default_value_dialect)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    col.id, tx.id, tableId, order, col.name, col.type, formatLiteral(col.type, col.initialDefault),
    escaped ? "'NULL'" : value ?? 'NULL', col.nullable, escaped ? 'expression' : 'literal', 'duckdb');
}

async function available(tx: Commit, namespace: string, name: string) {
  const entry = await schema(tx, namespace);
  unique((await tables(tx, entry)).map(t => t.name), name);
  const views = await tx.sql.all<{view_name: string}>(
    'SELECT view_name FROM ducklake_view WHERE schema_id = ? AND end_snapshot IS NULL', entry.id);
  unique(views.map(v => v.view_name), name);
  return entry;
}

export async function createTable(tx: Commit, qualified: string, input: readonly ColumnDefinition[],
  partitionBy: readonly PartitionKey[] = []) {
  const { schema: namespace, name } = splitName(qualified);
  const entry = await available(tx, namespace, name);
  if (!input.length) throw new Error('Expected at least one column');
  const columns = input.map((col, i) => define(col, i + 1));
  const tableId = tx.catalogId();
  await tx.sql.run(`INSERT INTO ducklake_table
    (table_id, table_uuid, begin_snapshot, schema_id, table_name, path, path_is_relative)
    VALUES (?, ?, ?, ?, ?, ?, ?)`, tableId, randomUUID(), tx.id, entry.id, name, directoryName(name), true);
  for (const [index, col] of columns.entries()) {
    unique(columns.slice(0, index).map(c => c.name), col.name);
    await insertColumn(tx, tableId, col);
  }
  if (partitionBy.length) await insertPartition(tx, tableId, columns, partitionBy);
  tx.changeSchema('created_table:' + [...entry.name.split('.'), name].map(quote).join('.'), tableId);
}

async function insertPartition(tx: Commit, id: number, columns: Column[], keys: readonly PartitionKey[]) {
  const partition = tx.catalogId();
  await tx.sql.run('INSERT INTO ducklake_partition_info (partition_id, table_id, begin_snapshot) VALUES (?, ?, ?)',
    partition, id, tx.id);
  const seen = new Set<string>();
  for (const [index, key] of keys.entries()) {
    const { column, transform } = typeof key === 'string' ? { column: key, transform: 'identity' } : key;
    const col = lookup(columns, checkName(column), 'Column');
    validatePartition(col.type, transform);
    const pair = col.id + ':' + transform;
    if (seen.has(pair)) throw new Error('Duplicate partition key: ' + column + ' (' + transform + ')');
    seen.add(pair);
    await tx.sql.run(`INSERT INTO ducklake_partition_column
      (partition_id, table_id, partition_key_index, column_id, transform) VALUES (?, ?, ?, ?, ?)`,
      partition, id, index, col.id, transform);
  }
}

export async function setPartitioning(tx: Commit, name: string, keys: readonly PartitionKey[]) {
  const { id, columns } = await table(tx, name);
  await tx.sql.run('UPDATE ducklake_partition_info SET end_snapshot = ? WHERE table_id = ? AND end_snapshot IS NULL',
    tx.id, id);
  if (keys.length) await insertPartition(tx, id, columns, keys);
  tx.changeSchema('altered_table:' + id, id);
}

export async function dropTable(tx: Commit, name: string) {
  const { id } = await table(tx, name);
  for (const relation of ['table', 'column', 'data_file', 'delete_file', 'partition_info', 'sort_info', 'column_tag']) {
    await tx.sql.run(`UPDATE ducklake_${relation} SET end_snapshot = ? WHERE table_id = ? AND end_snapshot IS NULL`,
      tx.id, id);
  }
  await tx.sql.run('UPDATE ducklake_tag SET end_snapshot = ? WHERE object_id = ? AND end_snapshot IS NULL', tx.id, id);
  tx.changeSchema('dropped_table:' + id);
}

export async function renameTable(tx: Commit, name: string, to: string) {
  const entry = await table(tx, name);
  await available(tx, entry.schema, checkName(to));
  await tx.sql.run(`INSERT INTO ducklake_table
    (table_id, table_uuid, begin_snapshot, schema_id, table_name, path, path_is_relative)
    SELECT table_id, table_uuid, ?, schema_id, ?, path, path_is_relative
    FROM ducklake_table WHERE table_id = ? AND end_snapshot IS NULL`, tx.id, to, entry.id);
  await tx.sql.run(`UPDATE ducklake_table SET end_snapshot = ? WHERE table_id = ?
    AND end_snapshot IS NULL AND table_name = ?`, tx.id, entry.id, entry.name);
  tx.changeSchema('created_table:' + [...entry.schema.split('.'), to].map(quote).join('.'), entry.id);
}

export async function addColumn(tx: Commit, name: string, input: ColumnDefinition) {
  const { id, columns } = await table(tx, name);
  unique(columns.map(c => c.name), columnName(input.name));
  const [last] = await tx.sql.all<{max_id: number; max_order: number}>(
    'SELECT max(column_id) AS max_id, max(column_order) AS max_order FROM ducklake_column WHERE table_id = ?', id);
  const col = define(input, last.max_id + 1);
  const { recordCount } = await tableStats(tx, id);
  if (!col.nullable && col.initialDefault === null && recordCount > 0) {
    throw new Error('A required column needs a default for existing rows');
  }
  await insertColumn(tx, id, col, last.max_order + 1);
  if (recordCount > 0) await defaultStats(tx.sql, id, col);
  tx.changeSchema('altered_table:' + id, id);
}

export type Alteration = { rename: string } | { drop: true } | { default: Value } | { type: DataType };

export async function alterColumn(tx: Commit, name: string, field: string, change: Alteration) {
  const { id, columns, partitionBy } = await table(tx, name);
  const col = lookup(columns, field, 'Column');
  const [previous] = await tx.sql.all<{column_order: number}>(
    'SELECT column_order FROM ducklake_column WHERE table_id = ? AND column_id = ? AND end_snapshot IS NULL',
    id, col.id);
  if ('drop' in change || 'rename' in change) {
    const sorts = await tx.sql.all(`SELECT 1 FROM ducklake_sort_info WHERE table_id = ? AND ${visible}`, id, tx.id, tx.id);
    if (sorts.length) throw new Error('Change the sort order before altering columns');
  }
  if ('drop' in change) {
    if (columns.length === 1) throw new Error('A table needs at least one column');
    if (partitionBy.includes(col.name)) throw new Error('Cannot drop a partition column');
    await tx.sql.run(`UPDATE ducklake_column_tag SET end_snapshot = ?
      WHERE table_id = ? AND column_id = ? AND end_snapshot IS NULL`, tx.id, id, col.id);
  } else if ('rename' in change) {
    unique(columns.filter(c => c !== col).map(c => c.name), columnName(change.rename));
    col.name = change.rename;
  } else if ('default' in change) {
    col.defaultValue = normalizeValue(col.type, change.default);
  } else {
    const type = validateType(change.type);
    const paths: string[][] = [['int8','int16','int32','int64'], ['uint8','uint16','uint32','uint64'],
      ['float32','float64']];
    const widening = paths.some(path => path.includes(col.type) && path.indexOf(type) > path.indexOf(col.type));
    if (!widening && !(col.type === 'null' && type !== 'null')) {
      throw new Error(`Invalid promotion: ${col.type} to ${type}`);
    }
    if (col.type === 'float32' && type === 'float64') await widenFloatStats(tx.sql, id, col.id);
    col.type = type;
    col.initialDefault = normalizeValue(type, col.initialDefault);
    col.defaultValue = normalizeValue(type, col.defaultValue);
  }
  await tx.sql.run(`UPDATE ducklake_column SET end_snapshot = ?
    WHERE table_id = ? AND column_id = ? AND end_snapshot IS NULL`, tx.id, id, col.id);
  if (!('drop' in change)) await insertColumn(tx, id, col, previous.column_order);
  tx.changeSchema('altered_table:' + id, id);
}
