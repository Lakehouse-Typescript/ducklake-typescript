import { columnsAt, lookup, quote, table, visible } from './catalog.js';
import { streamData, streamDeletes } from './parquet.js';
import type { Context } from './snapshots.js';
import { textReader, type SqlCatalog } from './sql.js';
import { statBounds } from './stats.js';
import { childPath, openFile, type FileStore } from './storage.js';
import type { DataFile, Predicate, ReadOptions, Table } from './types.js';
import { callWithRow, compareValues, copyValue, normalizeValue, parseLiteral, parseStat, type Column, type Row, type Value } from './values.js';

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
  source_type?: string | null;
  min_value: string | null;
  max_value: string | null;
  null_count: number | null;
  value_count: number | null;
}

type Equality = { column: Column; value: Value };

function excluded({ column, value }: Equality, stats: Bounds, decode: (value: string | null) => string | null) {
  if (value === null) return stats.null_count === 0;
  if (stats.value_count === 0) return true;
  if (Number.isNaN(value)) return false;
  try {
    // Older catalogs can retain short FLOAT bounds after widening. Use the
    // type at file creation, even if the column was renamed in the meantime.
    if (column.type === 'float64' && stats.source_type !== 'float32' && stats.source_type !== 'float64') return false;
    const type = column.type === 'float64' && stats.source_type === 'float32' ? 'float32' : column.type;
    const min = parseStat(type, decode(stats.min_value));
    const max = parseStat(type, decode(stats.max_value));
    return (min !== null && compareValues(column.type, value, min) < 0)
      || (max !== null && compareValues(column.type, value, max) > 0);
  } catch {
    // Optional bounds from other writers may use an unfamiliar encoding.
    return false;
  }
}

async function files({ sql, id }: Context, entry: Table, filters: Equality[], deferred?: Set<number>) {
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
    const bounds = statBounds(sql, filter.column);
    const stats = await sql.all<Bounds>(filter.column.type === 'float64'
      ? `SELECT s.data_file_id, s.min_value, s.max_value, s.null_count, s.value_count, c.column_type AS source_type
         FROM ducklake_file_column_stats s JOIN ducklake_data_file f ON f.data_file_id = s.data_file_id
         LEFT JOIN ducklake_column c ON c.table_id = s.table_id AND c.column_id = s.column_id
           AND c.begin_snapshot <= f.begin_snapshot AND (c.end_snapshot IS NULL OR c.end_snapshot > f.begin_snapshot)
         WHERE s.table_id = ? AND s.column_id = ?`
      : `SELECT data_file_id, ${bounds.select}, null_count, value_count
         FROM ducklake_file_column_stats WHERE table_id = ? AND column_id = ?`, entry.id, filter.column.id);
    for (const item of stats) if (excluded(filter, item, bounds.decode)) skip.add(item.data_file_id);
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
    if (deferred) {
      const affected = await sql.all<{ file_id: number }>(
        `SELECT DISTINCT file_id FROM ${quote(deletes)} WHERE begin_snapshot <= ?`, id);
      for (const { file_id } of affected) if (plan.has(file_id)) deferred.add(file_id);
    } else {
      // planFiles() exposes the actual positions. Scans page them only when reaching an affected file.
      const positions = await sql.all<{ file_id: number; row_id: number }>(
        `SELECT file_id, row_id FROM ${quote(deletes)} WHERE begin_snapshot <= ?`, id);
      for (const pos of positions) plan.get(pos.file_id)?.inlineDeletes.push(pos.row_id);
    }
  }
  return [...plan.values()];
}

const pageSize = 512;

async function* inlinePositions(ctx: Context, tableId: number, file: DataFile, catalog?: SqlCatalog, signal?: AbortSignal) {
  const relation = quote('ducklake_inlined_delete_' + tableId);
  let after: number | undefined;
  for (;;) {
    signal?.throwIfAborted();
    const query = (sql: Context['sql']) => sql.all<{ row_id: number }>(
      `SELECT row_id FROM ${relation} WHERE file_id = ? AND begin_snapshot <= ?
       ${after === undefined ? '' : 'AND row_id > ?'} ORDER BY row_id LIMIT ${pageSize}`,
      file.id, ctx.id, ...(after === undefined ? [] : [after]));
    const positions = catalog ? await catalog.transaction('read', query) : await query(ctx.sql);
    for (const { row_id } of positions) {
      signal?.throwIfAborted();
      if (!Number.isSafeInteger(row_id) || row_id < 0 || row_id >= file.recordCount) {
        throw new Error('Invalid delete position');
      }
      after = row_id;
      yield row_id;
    }
    if (positions.length < pageSize) return;
  }
}

const utf8 = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });

interface InlineRow {
  row: Row;
  rowId: number;
  relation: string;
}

async function inlineRows(ctx: Context, entry: Table, catalog?: SqlCatalog) {
  const { sql, id } = ctx;
  const versions = await sql.all<{ table_name: string; begin_snapshot: number }>(
    `SELECT d.table_name, v.begin_snapshot FROM ducklake_inlined_data_tables d
     JOIN ducklake_schema_versions v ON v.table_id = d.table_id AND v.schema_version = (
       SELECT max(s.schema_version) FROM ducklake_schema_versions s
       WHERE s.table_id = d.table_id AND s.schema_version <= d.schema_version)
     WHERE d.table_id = ? AND v.begin_snapshot <= ? ORDER BY v.begin_snapshot`, entry.id, id);
  const sources: { relation: string; select: string[]; fields: (Column | undefined)[] }[] = [];
  for (const { table_name: relation, begin_snapshot } of versions) {
    if (!new RegExp('^ducklake_inlined_data_' + entry.id + '_[0-9]+$').test(relation)) {
      throw new Error('Unexpected inline data table name');
    }
    const original = await columnsAt({ ...ctx, id: begin_snapshot }, entry.id);
    const fields = entry.columns.map(c => original.find(old => old.id === c.id));
    const select = fields.map((field, i) => {
      if (!field) return 'NULL AS c' + i;
      const name = quote(field.name);
      // Preserve BIGINT precision through SQL drivers that return JS numbers.
      const expression = field.type.endsWith('int64')
        ? `CAST(${name} AS TEXT)` : textReader(sql, field.type).select(name);
      return expression + ' AS c' + i;
    });
    sources.push({ relation, select, fields });
  }
  async function* rows(): AsyncGenerator<InlineRow> {
    for (const { select, relation, fields } of sources) {
      let after = -1;
      for (;;) {
        // Reopen short read transactions at the pinned snapshot so paused scans release the catalog.
        const query = (session: typeof sql) => session.all<Record<string, Value>>(
          `SELECT ${['_ducklake_row_id', ...select].join(', ')}
           FROM ${quote(relation)} WHERE _ducklake_begin_snapshot <= ?
           AND (_ducklake_end_snapshot IS NULL OR _ducklake_end_snapshot > ?)
           AND _ducklake_row_id > ? ORDER BY _ducklake_row_id LIMIT ${pageSize}`, id, id, after);
        const values = catalog ? await catalog.transaction('read', query) : await query(sql);
        for (const cells of values) {
          const row = Object.fromEntries(entry.columns.map((col, index) => {
            let parsed: Value;
            const field = fields[index];
            if (field) {
              let value = cells['c' + index];
              if (field.type === 'varchar' || field.type === 'json') {
                // PostgreSQL uses BYTEA so these values can contain NUL.
                if (value instanceof Uint8Array) value = utf8.decode(value);
                else if (typeof value === 'string') value = textReader(sql, field.type).decode(value);
              }
              // A short FLOAT literal must round at its original precision before widening to DOUBLE.
              const type = field.type === 'float32' && col.type === 'float64' ? field.type : col.type;
              parsed = typeof value === 'string' || (type === 'boolean' && typeof value === 'number')
                ? parseLiteral(type, String(value)) : normalizeValue(type, value);
            } else parsed = copyValue(col.initialDefault);
            return [col.name, parsed];
          }));
          after = Number(cells._ducklake_row_id);
          yield { row, rowId: after, relation };
        }
        if (values.length < pageSize) break;
      }
    }
  }
  return rows();
}

export function matches(predicate: Predicate, row: Row): boolean {
  const expected = 'A predicate must return a boolean';
  const result = callWithRow(predicate, row, expected);
  if (typeof result !== 'boolean') throw new TypeError(expected);
  return result;
}

export async function plan(ctx: Context, source: string | Table, options: ReadOptions, includeInline = true, catalog?: SqlCatalog) {
  options.signal?.throwIfAborted();
  const entry = typeof source === 'string' ? await table(ctx, source) : source;
  const { where, limit } = options;
  if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 0)) throw new Error('Invalid row limit');
  const projection = options.columns?.map(key => lookup(entry.columns, key, 'Column').name);
  const filters = typeof where === 'function' ? [] : Object.entries(where ?? {}).map(([key, expected]) => {
    const column = lookup(entry.columns, key, 'Column');
    return { column, value: normalizeValue(column.type, expected) };
  });
  const predicate: Predicate = typeof where === 'function' ? row => matches(where, row) :
    row => filters.every(({ column, value }) => compareValues(column.type, value, row[column.name]) === 0);
  // A callback may access any field. Equality filters only need their keys and the projection.
  const needed = projection && typeof where !== 'function'
    ? new Set([...projection, ...filters.map(filter => filter.column.name)]) : undefined;
  const columns = needed ? entry.columns.filter(column => needed.has(column.name)) : entry.columns;
  const deferred = new Set<number>();
  return {
    entry, columns, id: ctx.id, storage: ctx.storage, predicate, projection, limit,
    signal: options.signal, readLimits: options.readLimits, filtered: typeof where === 'function' || filters.length > 0,
    files: includeInline && limit === 0 ? [] : await files(ctx, entry, filters, includeInline ? deferred : undefined),
    inlineDeletes: (file: DataFile) => deferred.has(file.id)
      ? inlinePositions(ctx, entry.id, file, catalog, options.signal) : undefined,
    inline: includeInline && limit !== 0 ? await inlineRows(ctx, { ...entry, columns }, catalog) : [],
  };
}

export type Plan = Awaited<ReturnType<typeof plan>>;

type FileOptions = Pick<ReadOptions, 'limit' | 'signal' | 'readLimits'> & {
  inlineDeletes?: AsyncGenerator<number, void>;
};

async function* deletePositions(storage: FileStore, file: DataFile, id: number,
  { signal, readLimits }: FileOptions) {
  const del = file.deleteFile;
  if (!del) return;
  await using opened = await openFile(storage, del.path, del.sizeBytes, signal);
  let previous = -1;
  for await (const position of streamDeletes(opened.file, id, del.partialMax, {
    signal, readLimits,
    expectedCount: del.partialMax === null || del.partialMax <= id ? del.deleteCount : undefined,
  })) {
    if (position < previous || position >= file.recordCount) throw new Error('Invalid delete position or order');
    previous = position;
    yield position;
  }
}

/** Merge sorted deletes with physical row positions. Retain prior positions only for a replacement delete file. */
export async function* readFileRows(storage: FileStore, file: DataFile, columns: Column[], id: number,
  options: FileOptions = {}, prior?: number[]) {
  const { signal, readLimits, limit, inlineDeletes } = options;
  const deletes = deletePositions(storage, file, id, options);
  async function advance(positions?: AsyncGenerator<number, void>, keep?: number[]) {
    const next = await positions?.next();
    if (!next || next.done) return Infinity;
    keep?.push(next.value);
    return next.value;
  }
  const partial = file.partialMax !== null && file.partialMax > id;
  try {
    let removed = await advance(deletes, prior);
    let inlined = await advance(inlineDeletes);
    await using opened = await openFile(storage, file.path, file.sizeBytes, signal);
    for await (const item of streamData(opened.file, columns, id, file.mapping, file.partialMax, {
      signal, readLimits, expectedCount: partial ? undefined : file.recordCount,
      limit: !partial && !inlineDeletes && !file.deleteFile ? limit : undefined,
    })) {
      while (removed < item.position) removed = await advance(deletes, prior);
      while (inlined < item.position) inlined = await advance(inlineDeletes);
      if (removed !== item.position && inlined !== item.position) yield item;
    }
    while (removed !== Infinity) removed = await advance(deletes, prior);
    while (inlined !== Infinity) inlined = await advance(inlineDeletes);
  } finally {
    await inlineDeletes?.return();
    await deletes.return();
  }
}

export async function* scanRows(input: Plan) {
  const { storage, files, inline, columns, id, predicate, projection, limit } = input;
  if (limit === 0) return;
  let count = 0;
  function project(row: Row) {
    return projection ? Object.fromEntries(projection.map(name => [name, row[name]])) : row;
  }
  for (const file of files) {
    const rows = readFileRows(storage, file, columns, id, {
      signal: input.signal, readLimits: input.readLimits, inlineDeletes: input.inlineDeletes(file),
      limit: !input.filtered && limit !== undefined ? limit - count : undefined,
    });
    for await (const { row } of rows) {
      if (!predicate(row)) continue;
      yield project(row);
      if (++count === limit) return;
    }
  }
  input.signal?.throwIfAborted();
  for await (const { row } of inline) {
    input.signal?.throwIfAborted();
    if (!predicate(row)) continue;
    yield project(row);
    if (++count === limit) return;
  }
}

export async function collect(input: Plan) {
  const rows: Row[] = [];
  for await (const row of scanRows(input)) rows.push(row);
  return rows;
}
