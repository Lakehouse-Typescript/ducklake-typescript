import { randomUUID } from 'node:crypto';
import type { SqlSession } from './sql.js';
import { rootPath } from './storage.js';

// Keep the physical column order of the 1.1 specification. Other writers use
// positional INSERTs, including when adding data files and column statistics.
const tables = {
  metadata: '"key" VARCHAR NOT NULL, "value" VARCHAR NOT NULL, "scope" VARCHAR, scope_id BIGINT',
  snapshot: `snapshot_id BIGINT PRIMARY KEY, snapshot_time TIMESTAMPTZ, schema_version BIGINT,
    next_catalog_id BIGINT, next_file_id BIGINT`,
  snapshot_changes: `snapshot_id BIGINT PRIMARY KEY, changes_made VARCHAR, author VARCHAR,
    commit_message VARCHAR, commit_extra_info VARCHAR`,
  schema: `schema_id BIGINT PRIMARY KEY, schema_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT,
    schema_name VARCHAR, path VARCHAR, path_is_relative BOOLEAN, parent_schema_id BIGINT`,
  table: `table_id BIGINT, table_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT, schema_id BIGINT,
    table_name VARCHAR, path VARCHAR, path_is_relative BOOLEAN`,
  view: `view_id BIGINT, view_uuid UUID, begin_snapshot BIGINT, end_snapshot BIGINT, schema_id BIGINT,
    view_name VARCHAR, dialect VARCHAR, "sql" VARCHAR, column_aliases VARCHAR`,
  column: `column_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, table_id BIGINT, column_order BIGINT,
    column_name VARCHAR, column_type VARCHAR, initial_default VARCHAR, default_value VARCHAR, nulls_allowed BOOLEAN,
    parent_column BIGINT, default_value_type VARCHAR, default_value_dialect VARCHAR`,
  schema_versions: 'begin_snapshot BIGINT, schema_version BIGINT, table_id BIGINT',
  tag: 'object_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT, "key" VARCHAR, "value" VARCHAR',
  column_tag: `table_id BIGINT, column_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT,
    "key" VARCHAR, "value" VARCHAR`,
  view_column_tag: `view_id BIGINT, column_name VARCHAR, begin_snapshot BIGINT, end_snapshot BIGINT,
    "key" VARCHAR, "value" VARCHAR`,
  macro: 'schema_id BIGINT, macro_id BIGINT, macro_name VARCHAR, begin_snapshot BIGINT, end_snapshot BIGINT',
  macro_impl: 'macro_id BIGINT, impl_id BIGINT, dialect VARCHAR, "sql" VARCHAR, "type" VARCHAR',
  macro_parameters: `macro_id BIGINT, impl_id BIGINT, column_id BIGINT, parameter_name VARCHAR,
    parameter_type VARCHAR, default_value VARCHAR, default_value_type VARCHAR`,
  data_file: `data_file_id BIGINT PRIMARY KEY, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT,
    file_order BIGINT, path VARCHAR, path_is_relative BOOLEAN, file_format VARCHAR, record_count BIGINT,
    file_size_bytes BIGINT, footer_size BIGINT, row_id_start BIGINT, partition_id BIGINT, encryption_key VARCHAR,
    mapping_id BIGINT, partial_max BIGINT, row_group_count BIGINT`,
  delete_file: `delete_file_id BIGINT PRIMARY KEY, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT,
    data_file_id BIGINT, path VARCHAR, path_is_relative BOOLEAN, format VARCHAR, delete_count BIGINT,
    file_size_bytes BIGINT, footer_size BIGINT, encryption_key VARCHAR, partial_max BIGINT, row_group_count BIGINT`,
  files_scheduled_for_deletion: 'data_file_id BIGINT, path VARCHAR, path_is_relative BOOLEAN, schedule_start TIMESTAMPTZ',
  inlined_data_tables: 'table_id BIGINT, table_name VARCHAR, schema_version BIGINT',
  column_mapping: 'mapping_id BIGINT, table_id BIGINT, "type" VARCHAR',
  name_mapping: `mapping_id BIGINT, column_id BIGINT, source_name VARCHAR, target_field_id BIGINT,
    parent_column BIGINT, is_partition BOOLEAN`,
  table_stats: 'table_id BIGINT, record_count BIGINT, next_row_id BIGINT, file_size_bytes BIGINT',
  table_column_stats: `table_id BIGINT, column_id BIGINT, contains_null BOOLEAN, contains_nan BOOLEAN,
    min_value VARCHAR, max_value VARCHAR, extra_stats VARCHAR, min_is_exact BOOLEAN, max_is_exact BOOLEAN`,
  file_column_stats: `data_file_id BIGINT, table_id BIGINT, column_id BIGINT, column_size_bytes BIGINT,
    value_count BIGINT, null_count BIGINT, min_value VARCHAR, max_value VARCHAR, contains_nan BOOLEAN,
    extra_stats VARCHAR, min_is_exact BOOLEAN, max_is_exact BOOLEAN`,
  file_variant_stats: `data_file_id BIGINT, table_id BIGINT, column_id BIGINT, variant_path VARCHAR,
    shredded_type VARCHAR, column_size_bytes BIGINT, value_count BIGINT, null_count BIGINT, min_value VARCHAR,
    max_value VARCHAR, contains_nan BOOLEAN, extra_stats VARCHAR`,
  partition_info: 'partition_id BIGINT, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT',
  partition_column: 'partition_id BIGINT, table_id BIGINT, partition_key_index BIGINT, column_id BIGINT, "transform" VARCHAR',
  file_partition_value: 'data_file_id BIGINT, table_id BIGINT, partition_key_index BIGINT, partition_value VARCHAR',
  sort_info: 'sort_id BIGINT, table_id BIGINT, begin_snapshot BIGINT, end_snapshot BIGINT',
  sort_expression: `sort_id BIGINT, table_id BIGINT, sort_key_index BIGINT, expression VARCHAR,
    dialect VARCHAR, sort_direction VARCHAR, null_order VARCHAR`,
};

const indexes = {
  table: 'schema_id, begin_snapshot',
  column: 'table_id, begin_snapshot',
  data_file: 'table_id, begin_snapshot',
  delete_file: 'table_id, data_file_id, begin_snapshot',
  file_column_stats: 'table_id, column_id, data_file_id',
  table_column_stats: 'table_id, column_id',
  table_stats: 'table_id',
  file_partition_value: 'table_id, data_file_id',
};

async function bootstrap(sql: SqlSession, dataPath: string) {
  for (const [table, columns] of Object.entries(tables)) {
    // Use the same affinities as the DuckDB SQLite scanner.
    const ddl = sql.dialect === 'sqlite'
      ? columns.replace(/UUID|TIMESTAMPTZ/g, 'VARCHAR').replaceAll('BOOLEAN', 'BIGINT')
      : columns;
    await sql.run(`CREATE TABLE ducklake_${table} (${ddl})`);
  }
  for (const [table, columns] of Object.entries(indexes)) {
    await sql.run(`CREATE INDEX ducklake_${table}_idx ON ducklake_${table} (${columns})`);
  }

  await sql.run(`INSERT INTO ducklake_metadata ("key", "value") VALUES
    ('version', '1.1'), ('created_by', 'ducklake-typescript'), ('data_path', ?), ('encrypted', 'false')`, dataPath);
  await sql.run('INSERT INTO ducklake_snapshot VALUES (0, ?, 0, 1, 0)', new Date().toISOString());
  await sql.run(`INSERT INTO ducklake_snapshot_changes (snapshot_id, changes_made) VALUES (0, 'created_schema:"main"')`);
  await sql.run(`INSERT INTO ducklake_schema VALUES (0, ?, 0, NULL, 'main', 'main/', ?, NULL)`, randomUUID(), true);
}

/** Call from the same transaction that checks whether a catalog already exists. */
export async function initialize(sql: SqlSession, dataPath: string | undefined, create: boolean): Promise<string> {
  if (!await sql.tableExists('ducklake_metadata')) {
    if (!create) throw new Error('DuckLake catalog does not exist');
    if (!dataPath) throw new Error('A data path is required to create a DuckLake catalog');
    const path = rootPath(dataPath);
    await bootstrap(sql, path);
    return path;
  }

  const rows = await sql.all<{ key: string; value: string }>(
    `SELECT "key", "value" FROM ducklake_metadata WHERE "scope" IS NULL
      AND "key" IN ('version', 'data_path', 'encrypted')`);
  const settings = new Map<string, string>();
  for (const { key, value } of rows) {
    if (settings.has(key)) throw new Error(`Duplicate DuckLake metadata key: ${key}`);
    settings.set(key, value);
  }
  const version = settings.get('version');
  if (version !== '1.1') throw new Error(`Unsupported DuckLake version: ${version ?? 'missing'}`);
  if (settings.get('encrypted') !== 'false') throw new Error('Expected an unencrypted DuckLake catalog');
  const stored = settings.get('data_path');
  if (!stored) throw new Error('DuckLake catalog is missing data_path');
  const path = rootPath(stored);
  if (dataPath !== undefined && rootPath(dataPath) !== path) {
    throw new Error(`Data path does not match the catalog path: ${path}`);
  }
  if (!(await sql.all('SELECT 1 FROM ducklake_snapshot LIMIT 1')).length) {
    throw new Error('DuckLake catalog has no snapshots');
  }
  return path;
}
