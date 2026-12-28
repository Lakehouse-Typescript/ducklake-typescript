import type { ColumnStats } from './parquet.js';
import type { SqlSession } from './sql.js';
import { compareValues, formatStat, parseStat, type Column } from './values.js';

interface GlobalStats {
  contains_null: boolean | null;
  contains_nan: boolean | null;
  min_value: string | null;
  max_value: string | null;
  min_is_exact: boolean | null;
  max_is_exact: boolean | null;
}

function combine(column: Column, old: string | null, added: string | null, direction: number) {
  if (old === null || added === null) return null;
  return compareValues(column.type, parseStat(column.type, old), parseStat(column.type, added)) * direction > 0
    ? old : added;
}

export async function writeStats(sql: SqlSession, table: number, file: number, column: Column,
  stats: ColumnStats, priorRows: number) {
  const { columnId, sizeBytes, valueCount, nullCount, min, max, containsNaN } = stats;
  const nan = column.type.startsWith('float') ? containsNaN : null;
  await sql.run(`INSERT INTO ducklake_file_column_stats
    (data_file_id, table_id, column_id, column_size_bytes, value_count, null_count, min_value, max_value,
     contains_nan, min_is_exact, max_is_exact) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    file, table, columnId, sizeBytes, valueCount, nullCount, min, max, nan,
    min === null ? null : true, max === null ? null : true);
  await updateGlobalStats(sql, table, column, stats, priorRows);
}

export async function updateGlobalStats(sql: SqlSession, table: number, column: Column,
  stats: ColumnStats, priorRows: number) {
  const { columnId, valueCount, nullCount, min, max, containsNaN } = stats;
  const nan = column.type.startsWith('float') ? containsNaN : null;
  const [old] = await sql.all<GlobalStats>(
    'SELECT * FROM ducklake_table_column_stats WHERE table_id = ? AND column_id = ?', table, columnId);
  if (old && priorRows) {
    const low = valueCount ? combine(column, old.min_value, min, -1) : old.min_value;
    const high = valueCount ? combine(column, old.max_value, max, 1) : old.max_value;
    await sql.run(`UPDATE ducklake_table_column_stats SET contains_null = ?, contains_nan = ?,
      min_value = ?, max_value = ?, min_is_exact = ?, max_is_exact = ? WHERE table_id = ? AND column_id = ?`,
      nullCount > 0 || old.contains_null, nan === true || old.contains_nan, low, high,
      low === null ? null : old.min_is_exact, high === null ? null : old.max_is_exact, table, columnId);
  } else {
    if (old) await sql.run('DELETE FROM ducklake_table_column_stats WHERE table_id = ? AND column_id = ?', table, columnId);
    // Statistics may be absent on imported tables. Never narrow bounds to just the new file.
    await sql.run(`INSERT INTO ducklake_table_column_stats
      (table_id, column_id, contains_null, contains_nan, min_value, max_value, min_is_exact, max_is_exact)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, table, columnId, priorRows > 0 || nullCount > 0,
      priorRows ? null : nan, priorRows ? null : min, priorRows ? null : max,
      priorRows || min === null ? null : true, priorRows || max === null ? null : true);
  }
}

export async function defaultStats(sql: SqlSession, table: number, column: Column) {
  const value = column.initialDefault;
  const bound = Number.isNaN(value) ? null : formatStat(column.type, value);
  await sql.run(`INSERT INTO ducklake_table_column_stats
    (table_id, column_id, contains_null, contains_nan, min_value, max_value, min_is_exact, max_is_exact)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?)`, table, column.id, value === null,
    column.type.startsWith('float') ? Number.isNaN(value) : null, bound, bound,
    bound === null ? null : true, bound === null ? null : true);
}
