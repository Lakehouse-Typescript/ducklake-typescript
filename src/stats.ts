import type { ColumnStats } from './parquet.js';
import { textReader, type SqlSession } from './sql.js';
import { compareValues, formatStat, parseStat, type Column } from './values.js';

interface GlobalStats {
  contains_null: boolean | null;
  contains_nan: boolean | null;
  min_value: string | null;
  max_value: string | null;
  min_is_exact: boolean | null;
  max_is_exact: boolean | null;
}

export function statBounds(sql: SqlSession, column: Column) {
  const { select, decode } = textReader(sql, column.type);
  return {
    select: `${select('min_value')} AS min_value, ${select('max_value')} AS max_value`,
    decode,
  };
}

// A short FLOAT literal such as 0.1 round-trips through FLOAT, but has a
// different value when another engine starts reading it directly as DOUBLE.
function widenBound(text: string | null) {
  try {
    const value = parseStat('float32', text);
    return Number.isNaN(value) ? null : formatStat('float64', value);
  } catch {
    // An unfamiliar statistic is optional. Leave that side unbounded.
    return null;
  }
}

export async function widenFloatStats(sql: SqlSession, table: number, column: number) {
  const [global] = await sql.all<GlobalStats>(
    'SELECT * FROM ducklake_table_column_stats WHERE table_id = ? AND column_id = ?', table, column);
  if (global) {
    const low = widenBound(global.min_value);
    const high = widenBound(global.max_value);
    await sql.run(`UPDATE ducklake_table_column_stats SET min_value = ?, max_value = ?,
      min_is_exact = ?, max_is_exact = ? WHERE table_id = ? AND column_id = ?`,
      low, high, low === null ? null : global.min_is_exact, high === null ? null : global.max_is_exact,
      table, column);
  }

  // Page by file ID so a large table needs bounded memory and SQL parameters.
  const batch = 256;
  let after = -1;
  for (;;) {
    const files = await sql.all<{ data_file_id: number; min_value: string | null; max_value: string | null }>(
      `SELECT data_file_id, min_value, max_value FROM ducklake_file_column_stats
       WHERE table_id = ? AND column_id = ? AND data_file_id > ? ORDER BY data_file_id LIMIT ${batch}`,
      table, column, after);
    const changes = files.map(f => ({
      file: f, low: widenBound(f.min_value), high: widenBound(f.max_value),
    })).filter(({ file, low, high }) => low !== file.min_value || high !== file.max_value);
    if (changes.length) {
      const tuples = changes.map(() => '(CAST(? AS BIGINT), ?, ?)').join(', ');
      await sql.run(`WITH bounds (id, lo, hi) AS (VALUES ${tuples})
        UPDATE ducklake_file_column_stats AS s SET min_value = b.lo, max_value = b.hi,
        min_is_exact = CASE WHEN b.lo IS NULL THEN NULL ELSE s.min_is_exact END,
        max_is_exact = CASE WHEN b.hi IS NULL THEN NULL ELSE s.max_is_exact END
        FROM bounds b WHERE s.data_file_id = b.id AND s.table_id = ? AND s.column_id = ?`,
        ...changes.flatMap(({ file, low, high }) => [file.data_file_id, low, high]), table, column);
    }
    if (files.length < batch) return;
    after = files.at(-1)!.data_file_id;
  }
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
  const bounds = statBounds(sql, column);
  const [old] = await sql.all<GlobalStats>(
    `SELECT contains_null, contains_nan, min_is_exact, max_is_exact, ${bounds.select}
     FROM ducklake_table_column_stats WHERE table_id = ? AND column_id = ?`, table, columnId);
  if (old && priorRows) {
    const oldMin = bounds.decode(old.min_value);
    const oldMax = bounds.decode(old.max_value);
    const low = valueCount ? combine(column, oldMin, min, -1) : oldMin;
    const high = valueCount ? combine(column, oldMax, max, 1) : oldMax;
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
