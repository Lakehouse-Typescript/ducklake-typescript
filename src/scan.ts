import { columnsAt, lookup, quote, table, visible } from './catalog.js';
import { decodeData, decodeDeletes } from './parquet.js';
import type { Context } from './snapshots.js';
import { childPath, type FileStore } from './storage.js';
import type { DataFile, Predicate, ReadOptions, Table } from './types.js';
import { compareValues, normalizeValue, parseLiteral, parseStat, type Column, type Row, type Value } from './values.js';

interface FileRow {
  data_file_id: number;
  path: string;
  path_is_relative: boolean;
  file_format: string;
  mapping_id: number | null;
  encryption_key: string | null;
  record_count: number;
  file_size_bytes: number;
  row_id_start: number | null;
  footer_size: number | null;
  row_group_count: number | null;
  partial_max: number | null;
  partition_id: number | null;
  delete_size: number;
  delete_footer: number | null;
  delete_groups: number | null;
  delete_partial_max: number | null;
  begin_snapshot: number;
  delete_file_id: number | null;
  delete_path: string;
  delete_relative: boolean;
  delete_count: number;
  delete_key: string | null;
  format: string;
}

interface Bounds {
  data_file_id: number;
  min_value: string | null;
  max_value: string | null;
  null_count: number | null;
  value_count: number | null;
}

type Equality = { column: Column; value: Value };

function excluded({ column, value }: Equality, stats: Bounds) {
  if (value === null) return stats.null_count === 0;
  if (stats.value_count === 0) return true;
  if (Number.isNaN(value)) return false;
  try {
    const min = parseStat(column.type, stats.min_value);
    const max = parseStat(column.type, stats.max_value);
    return (min !== null && compareValues(column.type, value, min) < 0)
      || (max !== null && compareValues(column.type, value, max) > 0);
  } catch {
    // Optional bounds from other writers may use an unfamiliar encoding.
    return false;
  }
}

async function files({ sql, id }: Context, entry: Table, filters: Equality[]) {
  const rows = await sql.all<FileRow>(`SELECT f.*, d.delete_file_id, d.path AS delete_path,
    d.path_is_relative AS delete_relative, d.format, d.encryption_key AS delete_key, d.delete_count,
    d.file_size_bytes AS delete_size, d.footer_size AS delete_footer, d.row_group_count AS delete_groups,
    d.partial_max AS delete_partial_max
    FROM (SELECT * FROM ducklake_data_file WHERE table_id = ? AND ${visible}) f
    LEFT JOIN (SELECT * FROM ducklake_delete_file WHERE table_id = ? AND ${visible}) d
    ON f.data_file_id = d.data_file_id ORDER BY f.file_order, f.data_file_id`,
    entry.id, id, id, entry.id, id, id);
  const skip = new Set<number>();
  for (const filter of filters) {
    const stats = await sql.all<Bounds>(`SELECT data_file_id, min_value, max_value, null_count, value_count
      FROM ducklake_file_column_stats WHERE table_id = ? AND column_id = ?`, entry.id, filter.column.id);
    for (const item of stats) if (excluded(filter, item)) skip.add(item.data_file_id);
  }
  const mapped = new Set(rows.map(r => r.mapping_id).filter(id => id !== null));
  const mappings = new Map<number, Record<string, number>>();
  if (mapped.size) {
    const entries = await sql.all<{
      mapping_id: number; source_name: string; target_field_id: number; is_partition: boolean;
    }>(`SELECT n.mapping_id, n.source_name, n.target_field_id, n.is_partition
        FROM ducklake_name_mapping n JOIN ducklake_column_mapping c ON c.mapping_id = n.mapping_id
        WHERE c.table_id = ? AND c.type = 'map_by_name' AND n.parent_column IS NULL`, entry.id);
    for (const item of entries) {
      if (!mapped.has(item.mapping_id)) continue;
      if (item.is_partition) throw new Error('Hive directory column mappings require partition extraction');
      if (!mappings.has(item.mapping_id)) mappings.set(item.mapping_id, Object.create(null));
      mappings.get(item.mapping_id)![item.source_name] = item.target_field_id;
    }
  }
  const plan = new Map<number, DataFile>();
  for (const row of rows) {
    if (skip.has(row.data_file_id)) continue;
    if (plan.has(row.data_file_id)) throw new Error('Multiple active delete files for one data file');
    if (row.encryption_key || row.delete_key) throw new Error('Encrypted files require an encryption provider');
    const mapping = row.mapping_id === null ? undefined : mappings.get(row.mapping_id);
    if (row.mapping_id !== null && !mapping) throw new Error('Unknown DuckLake column mapping');
    if (row.file_format !== 'parquet' || (row.delete_file_id !== null && row.format !== 'parquet')) {
      throw new Error('Expected Parquet data and delete files');
    }
    plan.set(row.data_file_id, {
      ...(mapping && { mapping }), id: row.data_file_id, path: childPath(entry.path, row.path, row.path_is_relative),
      beginSnapshot: row.begin_snapshot, recordCount: row.record_count, sizeBytes: row.file_size_bytes,
      rowIdStart: row.row_id_start, inlineDeletes: [], partitionId: row.partition_id, partitionValues: [],
      footerSize: row.footer_size, rowGroupCount: row.row_group_count, partialMax: row.partial_max,
      deleteFile: row.delete_file_id === null ? null : {
        id: row.delete_file_id, path: childPath(entry.path, row.delete_path, row.delete_relative),
        deleteCount: row.delete_count, sizeBytes: row.delete_size, footerSize: row.delete_footer,
        rowGroupCount: row.delete_groups, partialMax: row.delete_partial_max,
      },
    });
  }
  if (rows.some(row => row.partition_id !== null)) {
    const partitions = await sql.all<{ data_file_id: number; partition_key_index: number; partition_value: string | null }>(
      `SELECT p.data_file_id, p.partition_key_index, p.partition_value
       FROM ducklake_file_partition_value p JOIN ducklake_data_file f ON p.data_file_id = f.data_file_id
       WHERE p.table_id = ? AND ${visible}`, entry.id, id, id);
    for (const item of partitions) {
      const file = plan.get(item.data_file_id);
      if (file) file.partitionValues[item.partition_key_index] = item.partition_value;
    }
  }
  const deletes = 'ducklake_inlined_delete_' + entry.id;
  if (plan.size && await sql.tableExists(deletes)) {
    const positions = await sql.all<{file_id: number; row_id: number}>(
      `SELECT file_id, row_id FROM ${quote(deletes)} WHERE begin_snapshot <= ?`, id);
    for (const pos of positions) plan.get(pos.file_id)?.inlineDeletes.push(pos.row_id);
  }
  return [...plan.values()];
}

const utf8 = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

interface InlineRow {
  row: Row;
  rowId: number;
  relation: string;
}

async function inlineRows(ctx: Context, entry: Table) {
  const { sql, id } = ctx;
  const versions = await sql.all<{ table_name: string; begin_snapshot: number }>(
    `SELECT d.table_name, v.begin_snapshot FROM ducklake_inlined_data_tables d
     JOIN ducklake_schema_versions v ON v.table_id = d.table_id AND v.schema_version = (
       SELECT max(s.schema_version) FROM ducklake_schema_versions s
       WHERE s.table_id = d.table_id AND s.schema_version <= d.schema_version)
     WHERE d.table_id = ? AND v.begin_snapshot <= ? ORDER BY v.begin_snapshot`, entry.id, id);
  const result: InlineRow[] = [];
  for (const { table_name: relation, begin_snapshot } of versions) {
    if (!new RegExp('^ducklake_inlined_data_' + entry.id + '_[0-9]+$').test(relation)) {
      throw new Error('Unexpected inline data table name');
    }
    const original = await columnsAt({ ...ctx, id: begin_snapshot }, entry.id);
    const fields = entry.columns.map(c => original.find(old => old.id === c.id));
    const select = fields.map((field, i) => {
      if (!field) return 'NULL AS c' + i;
      const name = quote(field.name);
      // Older node:sqlite releases truncate TEXT at the first NUL. Read the full UTF-8 bytes.
      if (sql.dialect === 'sqlite' && (field.type === 'varchar' || field.type === 'json')) {
        return `CAST(${name} AS BLOB) AS c${i}`;
      }
      // Preserve BIGINT precision through SQL drivers that return JS numbers.
      const expression = field.type.endsWith('int64') ? `CAST(${name} AS TEXT)` : name;
      return expression + ' AS c' + i;
    });
    const values = await sql.all<Record<string, Value>>(`SELECT ${['_ducklake_row_id', ...select].join(', ')}
      FROM ${quote(relation)} WHERE _ducklake_begin_snapshot <= ?
      AND (_ducklake_end_snapshot IS NULL OR _ducklake_end_snapshot > ?) ORDER BY _ducklake_row_id`, id, id);
    for (const cells of values) {
      const row = Object.fromEntries(entry.columns.map((col, index) => {
        let value = cells['c' + index];
        if (value instanceof Uint8Array && (col.type === 'varchar' || col.type === 'json')) {
          // The PostgreSQL extension stores these as BYTEA so they can contain NUL.
          value = utf8.decode(value);
        }
        let parsed = col.initialDefault;
        if (fields[index]) {
          parsed = typeof value === 'string' || (col.type === 'boolean' && typeof value === 'number')
            ? parseLiteral(col.type, String(value)) : normalizeValue(col.type, value);
        }
        return [col.name, parsed];
      }));
      result.push({ row, rowId: Number(cells._ducklake_row_id), relation });
    }
  }
  return result;
}

export function matches(predicate: Predicate, row: Row): boolean {
  const result = predicate(row);
  if (typeof result !== 'boolean') throw new TypeError('A predicate must return a boolean');
  return result;
}

export async function plan(ctx: Context, name: string, options: ReadOptions, includeInline = true) {
  const entry = await table(ctx, name);
  const { where, limit } = options;
  if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 0)) throw new Error('Invalid row limit');
  const projection = options.columns?.map(key => lookup(entry.columns, key, 'Column').name);
  const filters = typeof where === 'function' ? [] : Object.entries(where ?? {}).map(([key, expected]) => {
    const column = lookup(entry.columns, key, 'Column');
    return { column, value: normalizeValue(column.type, expected) };
  });
  const predicate: Predicate = typeof where === 'function' ? where :
    row => filters.every(({ column, value }) => compareValues(column.type, value, row[column.name]) === 0);
  // A callback may access any field. Equality filters only need their keys and the projection.
  const needed = projection && typeof where !== 'function'
    ? new Set([...projection, ...filters.map(filter => filter.column.name)]) : undefined;
  const columns = needed ? entry.columns.filter(column => needed.has(column.name)) : entry.columns;
  return {
    entry, columns, id: ctx.id, storage: ctx.storage, predicate, projection, limit,
    files: await files(ctx, entry, filters),
    inline: includeInline && limit !== 0 ? await inlineRows(ctx, { ...entry, columns }) : [],
  };
}

export type Plan = Awaited<ReturnType<typeof plan>>;

export async function readFileRows(storage: FileStore, file: DataFile, columns: Column[], id: number) {
  const data = await decodeData(await storage.read(file.path), columns, id, file.mapping, file.partialMax);
  if ((file.partialMax === null || file.partialMax <= id) && data.length !== file.recordCount) {
    throw new Error('Parquet row count differs from the catalog: ' + file.path);
  }
  const del = file.deleteFile;
  const prior = del ? await decodeDeletes(await storage.read(del.path), id, del.partialMax) : [];
  if (del && (del.partialMax === null || del.partialMax <= id) && prior.length !== del.deleteCount) {
    throw new Error('Parquet delete count differs from the catalog: ' + del.path);
  }
  const hidden = new Set([...prior, ...file.inlineDeletes]);
  for (const pos of hidden) {
    if (!Number.isSafeInteger(pos) || pos < 0 || pos >= file.recordCount) throw new Error('Invalid delete position');
  }
  return { prior, rows: data.filter(item => !hidden.has(item.position)) };
}

export async function* scanRows(input: Plan) {
  const { storage, files, inline, columns, id, predicate, projection, limit } = input;
  if (limit === 0) return;
  let count = 0;
  function project(row: Row) {
    return projection ? Object.fromEntries(projection.map(name => [name, row[name]])) : row;
  }
  for (const file of files) {
    const { rows } = await readFileRows(storage, file, columns, id);
    for (const { row } of rows) {
      if (!matches(predicate, row)) continue;
      yield project(row);
      if (++count === limit) return;
    }
  }
  for (const { row } of inline) {
    if (!matches(predicate, row)) continue;
    yield project(row);
    if (++count === limit) return;
  }
}

export async function collect(input: Plan) {
  const rows: Row[] = [];
  for await (const row of scanRows(input)) rows.push(row);
  return rows;
}
