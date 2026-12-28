import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { Pool } from 'pg';
import { DuckLake, PostgreSQLCatalog } from '../dist/index.js';

const schema = 'ducklake_ref_' + randomUUID().replaceAll('-', '');
const admin = new Pool();
const pool = new Pool({ options: '-c search_path=' + schema });
const directory = await mkdtemp(join(tmpdir(), 'ducklake-postgres-'));
const original = [
  { id: 1, region: 'east', note: 'first' },
  { id: 2, region: 'east', note: null },
  { id: 3, region: 'west', note: 'third' },
];

async function roundtrip() {
  const lake = await DuckLake.open({ catalog: new PostgreSQLCatalog(pool), dataPath: directory });
  let before, current;
  try {
    await lake.createTable('orders', [
      { name: 'id', type: 'int32', nullable: false },
      { name: 'region', type: 'varchar' },
      { name: 'note', type: 'varchar' },
    ], { partitionBy: ['region'] });
    before = await lake.append('orders', original);
    await lake.delete('orders', row => row.id === 1);
    await lake.renameColumn('orders', 'note', 'label');
    await lake.addColumn('orders', { name: 'quantity', type: 'int32', default: 1 });
    current = await lake.update('orders', row => row.id === 3, () => ({ quantity: 5 }));
    await lake.transaction(async tx => {
      await tx.createTable('outbox', [
        { name: 'label', type: 'varchar' }, { name: 'payload', type: 'blob' },
        { name: 'price', type: 'decimal(20,3)' }, { name: 'seq', type: 'uint64' },
      ]);
      await tx.append('outbox', [{
        label: 'north\0west', payload: Uint8Array.of(1, 254),
        price: '9876543210123.456', seq: 18446744073709551615n,
      }], { inline: true });
    });
  } finally {
    await lake.close();
  }

  const script = fileURLToPath(new URL('./postgres-reference.py', import.meta.url));
  const output = execFileSync(process.env.PYTHON || 'python3', [script, schema, String(before.id), String(current.id)], {
    encoding: 'utf8', stdio: ['ignore', 'pipe', 'inherit'],
  });
  const duckdb = JSON.parse(output);
  assert.deepEqual(duckdb.outbox, [['north\0west', '01FE', '9876543210123.456', '18446744073709551615']]);
  assert.deepEqual(duckdb.before, original);
  assert.deepEqual(duckdb.current, [
    { id: 2, region: 'east', label: null, quantity: 1 },
    { id: 3, region: 'west', label: 'third', quantity: 5 },
  ]);
  assert.deepEqual(duckdb.rowIds, [[2, 1], [3, 2]]);
  const inline = await pool.query(`SELECT 1 FROM ducklake_inlined_data_tables d
    JOIN ducklake_table t USING (table_id) WHERE t.table_name = 'inbox' LIMIT 1`);
  assert.equal(inline.rowCount, 1, 'DuckDB should inline the inbox fixture');
  const reopened = await DuckLake.open({ catalog: new PostgreSQLCatalog(pool), create: false });
  try {
    const byId = (a, b) => a.id - b.id;
    assert.deepEqual((await reopened.read('orders')).sort(byId), [
      ...duckdb.current, { id: 4, region: 'west', label: 'fourth', quantity: 1 },
    ]);
    assert.deepEqual((await reopened.read('orders', { snapshot: before.id })).sort(byId), original);
    assert.deepEqual(await reopened.read('inbox'), [
      { label: 'café\0east', payload: Uint8Array.of(0, 255), amount: '123.456', seq: 9007199254740993n },
    ]);
  } finally {
    await reopened.close();
  }
}

try {
  await admin.query(`CREATE SCHEMA ${schema}`);
  try {
    await roundtrip();
  } finally {
    await admin.query(`DROP SCHEMA ${schema} CASCADE`);
  }
  console.log('PostgreSQL round trip matched DuckDB snapshots, row IDs, defaults and inlined values.');
} finally {
  await Promise.all([admin.end(), pool.end(), rm(directory, { recursive: true, force: true })]);
}
