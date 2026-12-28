import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { PostgreSQLCatalog } from '../dist/postgres.js';
import { initialize } from '../dist/schema.js';
import { CommitOutcomeUnknownError, SQLiteCatalog } from '../dist/sql.js';

const dataPath = "s3://example/one's data/";

async function catalogContract(first, second) {
  await assert.rejects(first.transaction('read', sql => initialize(sql, undefined, false)), /does not exist/);
  await assert.rejects(first.transaction('write', async sql => {
    await initialize(sql, dataPath, true);
    throw new Error('abort setup');
  }), /abort setup/);
  assert.equal(await second.transaction('read', sql => sql.tableExists('ducklake_metadata')), false);

  const setup = db => db.transaction('write', sql => initialize(sql, dataPath, true));
  assert.deepEqual(await Promise.all([setup(first), setup(second)]), [dataPath, dataPath]);
  await first.transaction('read', async sql => {
    assert.equal(await initialize(sql, undefined, false), dataPath);
    const [initial] = await sql.all('SELECT * FROM ducklake_snapshot');
    assert.equal(initial.snapshot_id, 0);
    assert.equal(initial.next_catalog_id, 1);
    assert.equal(initial.next_file_id, 0);
    assert.equal(initial.schema_version, 0);
    assert.ok(Number.isFinite(new Date(initial.snapshot_time).getTime()));
    const [schema] = await sql.all('SELECT * FROM ducklake_schema');
    assert.equal(schema.schema_name, 'main');
    assert.equal(schema.path, 'main/');
    assert.equal(Boolean(schema.path_is_relative), true);
    const [summary] = await sql.all('SELECT * FROM ducklake_snapshot_changes');
    assert.equal(summary.changes_made, 'created_schema:"main"');
    await assert.rejects(initialize(sql, 's3://other/', true), /does not match/);
  });
  await assert.rejects(first.transaction('read', sql => sql.run('DELETE FROM ducklake_snapshot')), /read.?only/i);
  await assert.rejects(first.transaction('read', sql => sql.all('SELECT 9007199254740993 AS too_big')), RangeError);

  let calls = 0;
  function increment(db) {
    return db.transaction('write', async sql => {
      calls++;
      const [before] = await sql.all('SELECT value FROM ducklake_metadata WHERE "key" = ?', 'counter');
      await delay(5);
      await sql.run('UPDATE ducklake_metadata SET "value" = ? WHERE "key" = ?', String(+before.value + 1), 'counter');
    });
  }
  await first.transaction('write', sql =>
    sql.run('INSERT INTO ducklake_metadata ("key","value") VALUES (?, ?)', 'counter', '0'));
  await Promise.all([increment(first), increment(second), increment(first), increment(second)]);
  assert.equal(calls, 4);
  const count = async sql => (await sql.all('SELECT value FROM ducklake_metadata WHERE "key" = ?', 'counter'))[0].value;
  await first.transaction('read', async sql => {
    assert.equal(await count(sql), '4');
    await increment(second);
    assert.equal(await count(sql), '4');
  });
  assert.equal(await first.transaction('read', count), '5');
}

test('SQLite initializes 29 catalog tables and isolates readers and competing writers', async t => {
  const dir = await mkdtemp(join(tmpdir(), 'ducklake-sql-'));
  const file = join(dir, 'lake.sqlite');
  const first = new SQLiteCatalog(file);
  const second = new SQLiteCatalog(file);
  t.after(async () => {
    await Promise.all([first.close(), second.close()]);
    await rm(dir, { recursive: true });
  });
  await catalogContract(first, second);
  await first.transaction('read', async sql => {
    const tables = await sql.all("SELECT name FROM sqlite_schema WHERE type = 'table' AND name LIKE 'ducklake_%'");
    assert.equal(tables.length, 29);
  });
  const readOnly = new SQLiteCatalog(file, { readOnly: true });
  try {
    assert.equal(await readOnly.transaction('read', sql => initialize(sql, undefined, false)), dataPath);
    await assert.rejects(readOnly.transaction('write', sql => sql.run('DELETE FROM ducklake_metadata')), /readonly/i);
  } finally {
    await readOnly.close();
  }
});

test('catalog validation rejects incompatible metadata without replacing it', async t => {
  const catalog = new SQLiteCatalog(':memory:');
  t.after(() => catalog.close());
  await catalog.transaction('write', sql => initialize(sql, dataPath, true));
  for (const [key, value, pattern] of [
    ['version', '2.0', /version/], ['encrypted', 'true', /unencrypted/], ['data_path', '', /data_path/],
  ]) {
    await assert.rejects(catalog.transaction('write', async sql => {
      await sql.run('UPDATE ducklake_metadata SET "value" = ? WHERE "key" = ?', value, key);
      await initialize(sql, dataPath, true);
    }), pattern);
  }
  assert.equal(await catalog.transaction('read', sql => initialize(sql, undefined, false)), dataPath);
});

test('SQLite sessions expire after the callback and close waits for queued work', async () => {
  const catalog = new SQLiteCatalog(':memory:');
  const pending = catalog.transaction('read', async sql => sql);
  const closed = catalog.close();
  const oldSession = await pending;
  await assert.rejects(oldSession.all('SELECT 1'), /ended/);
  await closed;
  await catalog.close();
  await assert.rejects(catalog.transaction('read', async () => 1), /closed/);
});

test('PostgreSQL flags uncertain commits and discards the broken connection', async () => {
  let destroyed;
  const catalog = new PostgreSQLCatalog({
    async connect() {
      return {
        async query(sql) {
          if (sql === 'COMMIT') throw new Error('Connection terminated');
          return { rows: [], fields: [] };
        },
        release(destroy) { destroyed = destroy; },
      };
    },
  });
  await assert.rejects(catalog.transaction('write', async () => 1), CommitOutcomeUnknownError);
  assert.equal(destroyed, true);
});

async function postgresPool(t) {
  const { Pool } = await import('pg');
  const schema = 'ducklake_test_' + randomUUID().replaceAll('-', '');
  const admin = new Pool();
  const pool = new Pool({ options: '-c search_path=' + schema });
  t.after(async () => {
    await pool.end();
    try {
      await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    } finally {
      await admin.end();
    }
  });
  await admin.query(`CREATE SCHEMA ${schema}`);
  return pool;
}

if (process.env.DUCKLAKE_TEST_POSTGRES) {
  test('PostgreSQL widens short FLOAT bounds on Parquet files and table statistics', async t => {
    const { DuckLake } = await import('../dist/index.js');
    const pool = await postgresPool(t);
    const directory = await mkdtemp(join(tmpdir(), 'ducklake-pg-float-'));
    t.after(() => rm(directory, { recursive: true }));
    const lake = await DuckLake.open({ catalog: new PostgreSQLCatalog(pool), dataPath: directory });
    try {
      await lake.createTable('samples', [{ name: 'value', type: 'float32' }]);
      await lake.append('samples', [{ value: 0.1 }]);
      for (const stats of ['file', 'table']) {
        await pool.query(`UPDATE ducklake_${stats}_column_stats SET min_value = '0.1', max_value = '0.1'`);
      }
      await lake.promoteColumn('samples', 'value', 'float64');
      const value = Math.fround(0.1);
      assert.deepEqual(await lake.read('samples', { where: { value } }), [{ value }]);
      for (const stats of ['file', 'table']) {
        const result = await pool.query(`SELECT min_value, max_value FROM ducklake_${stats}_column_stats`);
        assert.deepEqual(result.rows, [{ min_value: String(value), max_value: String(value) }]);
      }
    } finally { await lake.close(); }
  });

  test('PostgreSQL initializes and isolates a DuckLake catalog in the current schema', async t => {
    const pool = await postgresPool(t);
    const first = new PostgreSQLCatalog(pool);
    const second = new PostgreSQLCatalog(pool);
    await catalogContract(first, second);
    await first.transaction('read', async sql => {
      const [row] = await sql.all(`SELECT '?' AS "a?", ?::VARCHAR AS b -- ?`, '???');
      assert.deepEqual(row, { 'a?': '?', b: '???' });
    });
    await Promise.all([first.close(), second.close()]);
  });

  test('PostgreSQL supports partitioned Parquet writes, mutations, schema evolution and time travel', async t => {
    const { DuckLake } = await import('../dist/index.js');
    const pool = await postgresPool(t);
    const directory = await mkdtemp(join(tmpdir(), 'ducklake-pg-'));
    t.after(() => rm(directory, { recursive: true }));
    const lake = await DuckLake.open({ catalog: new PostgreSQLCatalog(pool), dataPath: directory });
    const rows = [
      { id: 1, region: 'east', note: 'first' },
      { id: 2, region: 'east', note: null },
      { id: 3, region: 'west', note: 'third' },
    ];
    const byId = (a, b) => a.id - b.id;
    let before;
    try {
      await lake.createTable('orders', [
        { name: 'id', type: 'int32', nullable: false },
        { name: 'region', type: 'varchar' },
        { name: 'note', type: 'varchar' },
      ], { partitionBy: ['region'] });
      before = await lake.append('orders', rows);
      assert.deepEqual((await lake.read('orders')).sort(byId), rows);
      await lake.delete('orders', row => row.id === 1);
      await lake.renameColumn('orders', 'note', 'label');
      await lake.addColumn('orders', { name: 'quantity', type: 'int32', default: 1 });
      await lake.update('orders', row => row.id === 3, row => ({ ...row, quantity: 5 }));
    } finally {
      await lake.close();
    }
    const other = await DuckLake.open({ catalog: new PostgreSQLCatalog(pool), create: false });
    try {
      assert.deepEqual((await other.read('orders', { snapshot: before.id })).sort(byId), rows);
      assert.deepEqual((await other.read('orders')).sort(byId), [
        { id: 2, region: 'east', label: null, quantity: 1 },
        { id: 3, region: 'west', label: 'third', quantity: 5 },
      ]);
    } finally {
      await other.close();
    }
  });
}

test('SQLite accepts the next write after a failed callback or a constraint rollback', async t => {
  const catalog = new SQLiteCatalog(':memory:');
  t.after(() => catalog.close());
  await catalog.transaction('write', sql => sql.run('CREATE TABLE orders (id INTEGER PRIMARY KEY)'));
  const failure = new Error('cancel order');
  await assert.rejects(catalog.transaction('write', async sql => {
    await sql.run('INSERT INTO orders VALUES (1)');
    throw failure;
  }), error => error === failure);
  await assert.rejects(catalog.transaction('write', async sql => {
    await sql.run('INSERT INTO orders VALUES (2)');
    await sql.run('INSERT OR ROLLBACK INTO orders VALUES (2)');
  }), /UNIQUE constraint failed/);
  await catalog.transaction('write', sql => sql.run('INSERT INTO orders VALUES (3)'));
  const rows = await catalog.transaction('read', sql => sql.all('SELECT id FROM orders'));
  assert.deepEqual(rows.map(row => row.id), [3]);
});
