import type { Context } from './snapshots.js';
import { childPath } from './storage.js';
import type { Schema, Table, TableStats } from './types.js';
import { parseLiteral, validateType, type Column } from './values.js';

export const visible = 'begin_snapshot <= ? AND (end_snapshot IS NULL OR end_snapshot > ?)';

export function quote(name: string) {
  return '"' + name.replaceAll('"', '""') + '"';
}

// DuckDB folds ASCII identifiers only. Unicode case folding would conflate distinct objects.
export function fold(name: string) {
  return name.replace(/[A-Z]/g, letter => letter.toLowerCase());
}

export function checkName(name: string) {
  if (typeof name !== 'string' || !name.trim() || /[.\0\uD800-\uDFFF]/u.test(name)) {
    throw new Error(`Invalid name: ${name}`);
  }
  return name;
}

export function splitName(qualified: string) {
  const parts = qualified.split('.').map(checkName);
  const name = parts.pop()!;
  return { schema: parts.join('.') || 'main', name };
}

export function lookup<T extends { name: string }>(items: T[], name: string, kind: string): T {
  const key = fold(name);
  const matches = items.filter(item => fold(item.name) === key);
  if (matches.length > 1) throw new Error(`Ambiguous ${kind}: ${name}`);
  const found = matches[0];
  if (!found) throw new Error(`${kind} not found: ${name}`);
  return found;
}

interface SchemaRow {
  schema_id: number;
  schema_name: string;
  parent_schema_id: number | null;
  path: string;
  path_is_relative: boolean;
}

export async function schemas({ sql, id, basePath }: Context): Promise<Schema[]> {
  const rows = await sql.all<SchemaRow>(`SELECT * FROM ducklake_schema WHERE ${visible} ORDER BY schema_id`, id, id);
  const byId = new Map(rows.map(row => [row.schema_id, row]));
  return rows.map(row => {
    const parts = [row.schema_name];
    let current = row;
    while (current.parent_schema_id !== null) {
      const parent = byId.get(current.parent_schema_id);
      if (!parent || parts.length >= rows.length) throw new Error('Invalid schema ancestry');
      parts.unshift(parent.schema_name);
      current = parent;
    }
    return { id: row.schema_id, name: parts.join('.'), path: childPath(basePath, row.path, row.path_is_relative) };
  });
}

export async function schema(ctx: Context, name: string) {
  return lookup(await schemas(ctx), name, 'Schema');
}

interface TableRow {
  table_id: number;
  table_name: string;
  path: string;
  path_is_relative: boolean;
}

export async function tables({ sql, id }: Context, namespace: Schema) {
  const rows = await sql.all<TableRow>(
    `SELECT * FROM ducklake_table WHERE schema_id = ? AND ${visible} ORDER BY table_id`,
    namespace.id, id, id);
  return rows.map(row => ({
    id: row.table_id, name: row.table_name, schema: namespace.name,
    path: childPath(namespace.path, row.path, row.path_is_relative),
  }));
}

interface ColumnRow {
  column_id: number;
  column_name: string;
  column_type: string;
  initial_default: string | null;
  default_value: string | null;
  default_value_type: string | null;
  nulls_allowed: boolean;
}

export async function columnsAt({ sql, id }: Context, tableId: number): Promise<Column[]> {
  const rows = await sql.all<ColumnRow>(
    `SELECT * FROM ducklake_column WHERE table_id = ? AND parent_column IS NULL AND ${visible}
     ORDER BY column_order`, tableId, id, id);
  return rows.map(row => {
    const type = validateType(row.column_type);
    let literal = row.default_value === 'NULL' ? null : row.default_value;
    if (row.default_value_type === 'expression') {
      if (type === 'varchar' && literal === "'NULL'") literal = 'NULL';
      else if (type === 'blob' && literal === "'NULL'::BLOB") literal = 'NULL';
      else throw new Error(`Unsupported expression default for ${row.column_name}`);
    }
    return {
      id: row.column_id, name: row.column_name, type, nullable: !!row.nulls_allowed,
      initialDefault: parseLiteral(type, row.initial_default), defaultValue: parseLiteral(type, literal),
    };
  });
}

export async function table(ctx: Context, qualified: string): Promise<Table> {
  const { schema: namespace, name } = splitName(qualified);
  const entry = lookup(await tables(ctx, await schema(ctx, namespace)), name, 'Table');
  const columns = await columnsAt(ctx, entry.id);
  const partitions = await ctx.sql.all<{partition_id: number; column_id: number; transform: string}>(
    `SELECT p.partition_id, c.column_id, c.transform FROM ducklake_partition_info p
     JOIN ducklake_partition_column c ON p.partition_id = c.partition_id AND p.table_id = c.table_id
     WHERE p.table_id = ? AND ${visible} ORDER BY c.partition_key_index`, entry.id, ctx.id, ctx.id);
  const partitionBy = partitions.map(p => {
    const column = columns.find(c => c.id === p.column_id);
    if (!column) throw new Error('Missing partition column');
    return column.name;
  });
  return { ...entry, columns, partitionBy, partitionId: partitions[0]?.partition_id ?? null,
    transforms: partitions.map(p => p.transform) };
}

export async function tableStats({ sql }: Context, tableId: number): Promise<TableStats> {
  const [stats] = await sql.all<{record_count: number; next_row_id: number; file_size_bytes: number}>(
    'SELECT * FROM ducklake_table_stats WHERE table_id = ?', tableId);
  return { recordCount: stats?.record_count ?? 0, nextRowId: stats?.next_row_id ?? 0,
    fileSizeBytes: stats?.file_size_bytes ?? 0 };
}
