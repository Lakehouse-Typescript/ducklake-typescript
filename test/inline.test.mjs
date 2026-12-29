import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { DuckLake, PostgreSQLCatalog } from '../dist/index.js';

const inline = { inline: true };
const byId = (a, b) => a.id - b.id;

test('inline appends register one SQL table per layout and preserve old row versions', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'ducklake-inline-'));
  const file = join(dir, 'lake.sqlite');
  const lake = await DuckLake.open(file);
  t.after(async () => {
    await lake.close();
    await rm(dir, { recursive: true });
  });

  const original = [{ id: 1, row_id: 'one' }, { id: 2, row_id: null }];
  const first = await lake.transaction(async tx => {
    await tx.createTable('items', [
      { name: 'id', type: 'int32', nullable: false }, { name: 'row_id', type: 'varchar' },
    ]);
    await tx.append('items', original, inline);
    assert.deepEqual(await tx.read('items'), original);
  });
  assert.match(first.changes, /inlined_insert:1/);
  assert.equal(first.nextFileId, 1);
  assert.deepEqual(await lake.planFiles('items'), []);
  assert.deepEqual(await lake.stats('items'), { recordCount: 2, nextRowId: 2, fileSizeBytes: 0 });
  const changed = await lake.transaction(async tx => {
    await tx.append('items', [{ id: 3, row_id: 'three' }], inline);
    await tx.renameColumn('items', 'row_id', 'label');
    await tx.addColumn('items', { name: 'region', type: 'varchar', default: 'east' });
    await tx.append('items', [{ id: 4, label: 'four', region: 'west' }], inline);
    assert.equal((await tx.read('items')).length, 4);
  });
  assert.equal(changed.nextFileId, 2);
  const expected = [
    { id: 1, label: 'one', region: 'east' }, { id: 2, label: null, region: 'east' },
    { id: 3, label: 'three', region: 'east' }, { id: 4, label: 'four', region: 'west' },
  ];
  assert.deepEqual(await lake.read('items'), expected);
  assert.deepEqual(await lake.read('items', { snapshot: first.id }), original);
  await lake.delete('items', row => row.id < 3);
  await lake.update('items', row => row.id === 4, () => ({ label: 'updated' }));
  await lake.close();
  const reader = await DuckLake.open({ catalog: file, readOnly: true });
  try {
    assert.deepEqual((await reader.read('items')).sort(byId), [expected[2], { ...expected[3], label: 'updated' }]);
    assert.deepEqual(await reader.read('items', { snapshot: changed.id }), expected);
  } finally {
    await reader.close();
  }
  const raw = new DatabaseSync(file, { readOnly: true });
  try {
    assert.deepEqual(raw.prepare('SELECT * FROM ducklake_inlined_data_tables ORDER BY schema_version')
      .all().map(row => row.table_name), ['ducklake_inlined_data_1_1', 'ducklake_inlined_data_1_2']);
    const stats = raw.prepare('SELECT * FROM ducklake_table_column_stats WHERE column_id = 1').get();
    assert.equal(stats.min_value, '1');
    assert.equal(stats.max_value, '4');
    assert.equal(raw.prepare('SELECT COUNT(*) AS n FROM ducklake_data_file').get().n, 1);
  } finally {
    raw.close();
  }
});

test('inline FLOAT values keep their original precision after widening to DOUBLE', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'ducklake-float-'));
  const file = join(dir, 'lake.sqlite');
  const lake = await DuckLake.open(file);
  t.after(async () => {
    await lake.close();
    await rm(dir, { recursive: true });
  });
  await lake.createTable('measurements', [{ name: 'value', type: 'float32' }]);
  const first = await lake.append('measurements', [{ value: 0.1 }, { value: null }], inline);
  // DuckDB writes the shortest round-tripping FLOAT literal to SQLite.
  const sql = new DatabaseSync(file);
  try { sql.exec("UPDATE ducklake_inlined_data_1_1 SET value = '0.1' WHERE value IS NOT NULL"); }
  finally { sql.close(); }
  await lake.promoteColumn('measurements', 'value', 'float64');
  await lake.append('measurements', [{ value: 0.1 }], inline);
  const original = [{ value: Math.fround(0.1) }, { value: null }];
  assert.deepEqual(await lake.read('measurements', { snapshot: first.id }), original);
  assert.deepEqual(await lake.read('measurements'), [...original, { value: 0.1 }]);
  assert.deepEqual(await lake.read('measurements', { where: original[0] }), [original[0]]);
});

test('an incompatible second layout at the same version rolls the transaction back', async t => {
  const lake = await DuckLake.open({ catalog: ':memory:', dataPath: 'memory://test/' });
  t.after(() => lake.close());
  await assert.rejects(lake.transaction(async tx => {
    await tx.createTable('items', [{ name: 'id', type: 'int32' }]);
    await tx.append('items', [{ id: 1 }], inline);
    await tx.addColumn('items', { name: 'label', type: 'varchar' });
  }), /schema changes/);
  assert.equal((await lake.currentSnapshot()).id, 0);
  assert.deepEqual(await lake.listTables(), []);
});

async function scalarTypes(lake) {
  const fields = [
    ['row_id', 'int64', -9007199254740993n],
    ['begin_snapshot', 'uint64', 18446744073709551615n],
    ['end_snapshot', 'uint32', 4294967295],
    ['price', 'decimal(22,3)', '123456789123456789.123'],
    ['flag', 'boolean', true],
    ['name"?', 'varchar', 'café\0east'],
    ['raw', 'blob', Uint8Array.of(0, 1, 255)],
    ['details', 'json', '{"n":5}'],
    ['amount', 'float32', NaN],
    ['ratio', 'float64', Infinity],
    ['zero32', 'float32', -0],
    ['zero64', 'float64', -0],
    ['day', 'date', 20000],
    ['wall', 'time', 123456789n],
    ['instant', 'timestamptz', -1760000000000123n],
    ['event', 'timestamp_ns', 1760000000000123456n],
    ['uuid', 'uuid', '01234567-1234-5678-9abc-0123456789ab'],
  ];
  const row = Object.fromEntries(fields.map(([name, , value]) => [name, value]));
  const empty = Object.fromEntries(fields.map(([name]) => [name, null]));
  await lake.createTable('types', fields.map(([name, type]) => ({ name, type })));
  await lake.append('types', [row, empty], inline);
  assert.deepEqual(await lake.read('types'), [row, empty]);
  assert.deepEqual(await lake.planFiles('types'), []);
  assert.equal((await lake.stats('types')).fileSizeBytes, 0);
}

test('SQLite inline rows round-trip scalar values and quoted identifiers', async t => {
  const lake = await DuckLake.open({ catalog: ':memory:', dataPath: 'memory://test/' });
  t.after(() => lake.close());
  await scalarTypes(lake);
});

if (process.env.DUCKLAKE_TEST_POSTGRES) {
  test('PostgreSQL inline rows round-trip scalar values and quoted identifiers', async () => {
    const { Pool } = await import('pg');
    const schema = 'ducklake_inline_' + randomUUID().replaceAll('-', '');
    const pool = new Pool({ options: '-c search_path=' + schema });
    try {
      await pool.query(`CREATE SCHEMA ${schema}`);
      const lake = await DuckLake.open({ catalog: new PostgreSQLCatalog(pool), dataPath: 'memory://test/' });
      try {
        await scalarTypes(lake);
      } finally {
        await lake.close();
      }
    } finally {
      try { await pool.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`); }
      finally { await pool.end(); }
    }
  });
}
