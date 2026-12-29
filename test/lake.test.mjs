import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import test from 'node:test';
import { DuckLake, LocalFileStore } from '../dist/index.js';

const columns = [{ name: 'id', type: 'int32', nullable: false }, { name: 'name', type: 'varchar' }];
const rows = [{ id: 1, name: 'one' }, { id: 2, name: 'two' }, { id: 3, name: null }];

async function fixture(t, options = {}) {
  const directory = await mkdtemp(join(tmpdir(), 'ducklake-test-'));
  const path = join(directory, 'lake.sqlite');
  const lake = await DuckLake.open({ catalog: path, ...options });
  t.after(async () => {
    await lake.close();
    await rm(directory, { recursive: true, force: true });
  });
  return { lake, path, directory };
}

function metadata(path, query) {
  const sql = new DatabaseSync(path, { readOnly: true });
  try { return sql.prepare(query).all().map(r => ({ ...r })); }
  finally { sql.close(); }
}

test('one multi-table commit is visible after reopen, with stable schema and file IDs', async t => {
  const { lake, path } = await fixture(t);
  const first = await lake.transaction(async tx => {
    await tx.createSchema('sales');
    await tx.createSchema('sales.eu');
    await tx.createTable('sales.eu.orders', columns);
    await tx.createTable('summary', [{ name: 'count', type: 'int64' }]);
    await Promise.all([tx.append('sales.eu.orders', rows), tx.append('summary', [{ count: 3n }])]);
    assert.deepEqual(await tx.read('sales.eu.orders'), rows);
    assert.deepEqual(await tx.listTables('main', { snapshot: 0 }), []);
  }, { author: 'Ada', message: 'Initial dataset', extraInfo: 'batch A', expectedSnapshot: 0 });
  assert.equal(first.schemaVersion, 1);
  assert.equal(first.id, 1);
  assert.equal(first.nextFileId, 2);
  assert.equal(first.nextCatalogId, 5);
  assert.match(first.changes, /created_table:"sales"."eu"."orders"/);
  await lake.close();
  const reader = await DuckLake.open({ catalog: path, readOnly: true });
  try {
    assert.deepEqual(await reader.currentSnapshot(), first);
    assert.deepEqual(await reader.read('summary'), [{ count: 3n }]);
    assert.deepEqual(await reader.read('sales.eu.orders', { snapshot: first.time }), rows);
    assert.deepEqual((await reader.listSchemas()).map(s => s.name), ['main', 'sales', 'sales.eu']);
    assert.deepEqual((await reader.listTables('sales.eu')).map(s => s.name), ['orders']);
    await assert.rejects(reader.append('summary', [{ count: 4n }]), /read-only/);
    await assert.rejects(reader.read('summary', { snapshot: 0 }), /Table not found/);
    await assert.rejects(reader.read('summary', { snapshot: 99 }), /Snapshot not found/);
    await assert.rejects(reader.read('summary', { snapshot: new Date(0) }), /Snapshot not found/);
  } finally { await reader.close(); }
});

test('transaction failures roll back SQL and remove only files staged by that transaction', async t => {
  const { lake, directory } = await fixture(t);
  await lake.createTable('orders', columns);
  const before = await lake.append('orders', rows);
  const parquet = async () => (await readdir(directory, { recursive: true })).filter(name => name.endsWith('.parquet'));
  const files = await parquet();
  let expired;
  await assert.rejects(lake.transaction(async tx => {
    expired = tx;
    await tx.renameColumn('orders', 'name', 'label');
    await tx.delete('orders', row => row.id === 1);
    await tx.append('orders', [{ id: 5 }]);
    throw new Error('abort commit');
  }), /abort commit/);
  await assert.rejects(expired.read('orders'), /ended/);
  await assert.rejects(lake.transaction(async tx => {
    await tx.append('orders', [{ id: 4 }]);
    await tx.append('orders', [{ name: 'missing id' }]).catch(() => {});
  }), /required/);
  await assert.rejects(lake.transaction(async () => { await lake.read('orders'); }), /transaction handle/);
  assert.deepEqual(await lake.currentSnapshot(), before);
  assert.deepEqual(await lake.read('orders'), rows);
  assert.deepEqual(await parquet(), files);
});

test('competing connections commit once and stale writers fail before writing', async t => {
  const { lake, path } = await fixture(t);
  const other = await DuckLake.open(path);
  try {
    const created = await lake.createTable('orders', columns);
    const results = await Promise.allSettled([lake, other].map(db =>
      db.append('orders', [{ id: 1 }], { expectedSnapshot: created.id })));
    assert.equal(results.filter(r => r.status === 'fulfilled').length, 1);
    assert.match(results.find(r => r.status === 'rejected').reason.message, /conflict/);
    await Promise.all(Array.from({ length: 12 }, (_, i) =>
      (i % 2 ? other : lake).append('orders', [{ id: i + 2 }])));
    assert.deepEqual((await lake.read('orders')).map(r => r.id).sort((a,b) => a-b),
      Array.from({ length: 13 }, (_, i) => i + 1));
    assert.equal((await other.currentSnapshot()).nextFileId, 13);
    assert.equal((await lake.snapshots()).length, 15);
  } finally { await other.close(); }
});

test('different initial and current defaults, promotions and reused names preserve history', async t => {
  const { lake, path } = await fixture(t);
  await lake.createTable('items', columns);
  const original = await lake.append('items', rows);
  await lake.renameColumn('items', 'name', 'label');
  await lake.addColumn('items', { name: 'region', type: 'varchar', default: 'east' });
  await lake.setDefault('items', 'region', 'west');
  await lake.promoteColumn('items', 'id', 'int64');
  await lake.dropColumn('items', 'label');
  await lake.addColumn('items', { name: 'label', type: 'varchar', default: 'NULL' });
  await lake.append('items', [{ id: 4n, label: 'new' }]);
  await lake.renameTable('items', 'orders');
  assert.deepEqual(await lake.read('items', { snapshot: original.id }), rows);
  assert.deepEqual(await lake.read('orders'), [
    ...rows.map(r => ({ id: BigInt(r.id), region: 'east', label: 'NULL' })),
    { id: 4n, region: 'west', label: 'new' },
  ]);
  assert.deepEqual((await lake.getTable('orders')).columns.map(c => c.id), [1, 3, 4]);
  const regions = metadata(path, 'SELECT min_value, max_value FROM ducklake_table_column_stats WHERE column_id = 3');
  assert.deepEqual(regions, [{ min_value: 'east', max_value: 'west' }]);
  await assert.rejects(lake.promoteColumn('orders', 'id', 'int8'), /promotion/);
  await assert.rejects(lake.addColumn('orders', { name: 'required', type: 'int32', nullable: false }), /default/);
});

test('FLOAT promotion preserves exact file and table bounds through renames and mixed precision writes', async t => {
  const { lake, path } = await fixture(t);
  await lake.createTable('measurements', [{ name: 'reading', type: 'float32' }]);
  await lake.append('measurements', [{ reading: -0.1 }]);
  const before = await lake.append('measurements', [{ reading: 0.1 }]);
  const value = Math.fround(0.1);
  const raw = new DatabaseSync(path);
  try {
    // DuckDB writes the shortest decimal that round-trips at the source precision.
    raw.exec(`UPDATE ducklake_file_column_stats SET
      min_value = CASE WHEN data_file_id = 0 THEN '-0.1' ELSE '0.1' END,
      max_value = CASE WHEN data_file_id = 0 THEN '-0.1' ELSE '0.1' END;
      UPDATE ducklake_table_column_stats SET min_value = '-0.1', max_value = '0.1'`);
    await lake.renameColumn('measurements', 'reading', 'value');
    const bounds = () => metadata(path, 'SELECT min_value, max_value FROM ducklake_table_column_stats');
    await assert.rejects(lake.transaction(async tx => {
      await tx.promoteColumn('measurements', 'value', 'float64');
      throw new Error('rollback');
    }), /rollback/);
    assert.deepEqual(bounds(), [{ min_value: '-0.1', max_value: '0.1' }]);
    await lake.promoteColumn('measurements', 'value', 'float64');
    assert.deepEqual(metadata(path, 'SELECT min_value, max_value FROM ducklake_file_column_stats ORDER BY data_file_id'),
      [-value, value].map(n => ({ min_value: String(n), max_value: String(n) })));
    await lake.append('measurements', [{ value: 0.1 }]);
    assert.deepEqual(bounds(), [{ min_value: String(-value), max_value: String(value) }]);
    assert.deepEqual(await lake.read('measurements', { snapshot: before.id, where: { reading: 0.1 } }),
      [{ reading: value }]);
    // A catalog promoted by an older writer still has short bounds on the FLOAT files.
    raw.exec("UPDATE ducklake_file_column_stats SET min_value = '0.1', max_value = '0.1' WHERE data_file_id = 1");
    for (const n of [-value, value, 0.1]) {
      const where = { value: n };
      assert.equal((await lake.planFiles('measurements', { where })).length, 1);
      assert.deepEqual(await lake.read('measurements', { where }), [where]);
    }
  } finally { raw.close(); }
});

test('signed floating zeros survive defaults and inline updates while sharing one partition', async t => {
  const { lake } = await fixture(t);
  for (const type of ['float32', 'float64']) {
    const name = 'samples_' + type;
    await lake.createTable(name, [{ name: 'id', type: 'int32' }]);
    await lake.append(name, [{ id: 1 }]);
    await lake.append(name, [{ id: 2 }], { inline: true });
    await lake.addColumn(name, { name: 'v', type, default: -0 });
    await lake.setPartitioning(name, ['v']);
    const before = await lake.append(name, [{ id: 3, v: -0 }, { id: 4, v: 0 }, { id: 5 }]);
    const partitions = (await lake.planFiles(name)).filter(file => file.partitionId !== null);
    assert.deepEqual(partitions.map(file => file.partitionValues), [['0']]);
    await lake.setDefault(name, 'v', 0);
    await lake.append(name, [{ id: 6, v: -0 }, { id: 7 }], { inline: true });
    if (type === 'float32') await lake.promoteColumn(name, 'v', 'float64');
    const values = async options => (await lake.read(name, options)).sort((a, b) => a.id - b.id).map(row => row.v);
    assert.deepEqual(await values({ snapshot: before.id }), [-0, -0, -0, 0, -0]);
    const expected = [-0, -0, -0, 0, -0, -0, 0];
    assert.deepEqual(await values({ where: { v: 0 } }), expected);
    await lake.update(name, row => row.id === 6, () => ({}));
    assert.deepEqual(await values({ where: { v: -0 } }), expected);
  }
});

test('dropping and recreating an object preserves its historical identity and files', async t => {
  const { lake } = await fixture(t);
  await lake.createSchema('shop');
  await lake.createTable('shop.inventory', columns);
  const before = await lake.append('shop.inventory', rows);
  const old = await lake.getTable('shop.inventory');
  await assert.rejects(lake.dropSchema('shop'), /not empty/);
  await lake.dropTable('shop.inventory');
  await lake.dropSchema('shop');
  await lake.createSchema('shop');
  await lake.createTable('shop.inventory', columns);
  assert.notEqual((await lake.getTable('shop.inventory')).id, old.id);
  assert.deepEqual(await lake.read('shop.inventory'), []);
  assert.deepEqual(await lake.read('shop.inventory', { snapshot: before.id }), rows);
});

test('position deletes accumulate, update retains row IDs and historical files remain readable', async t => {
  const { lake, path } = await fixture(t);
  await lake.createTable('orders', columns);
  const original = await lake.append('orders', rows);
  const one = await lake.delete('orders', row => row.id === 1);
  const two = await lake.delete('orders', row => row.id === 2);
  const changed = await lake.update('orders', row => row.id === 3, () => ({ name: 'three' }));
  assert.deepEqual(await lake.read('orders'), [{ id: 3, name: 'three' }]);
  assert.deepEqual(await lake.read('orders', { snapshot: original.id }), rows);
  assert.deepEqual(await lake.read('orders', { snapshot: one.id }), rows.slice(1));
  assert.deepEqual(await lake.read('orders', { snapshot: two.time }), rows.slice(2));
  assert.equal((await lake.stats('orders')).recordCount, 4);
  assert.equal((await lake.planFiles('orders'))[0].deleteFile.deleteCount, 3);
  assert.deepEqual(metadata(path, 'SELECT delete_count FROM ducklake_delete_file ORDER BY delete_file_id')
    .map(r => r.delete_count), [1, 2, 3]);
  assert.deepEqual(await lake.delete('orders', () => false), changed);
  assert.deepEqual(await lake.append('orders', []), changed);
});

test('partition evolution, typed file pruning, projection and streaming limits', async t => {
  const reads = [];
  class CountingStore extends LocalFileStore {
    async openRangeSource(path, options) { reads.push(path); return super.openRangeSource(path, options); }
  }
  const { lake, path } = await fixture(t, { storage: new CountingStore() });
  await lake.createTable('orders', columns, { partitionBy: ['name'] });
  const before = await lake.append('orders', [...rows, { id: 12, name: 'two' }]);
  assert.equal((await lake.planFiles('orders')).length, 3);
  assert.equal(reads.length, 0);
  assert.deepEqual(await lake.read('orders', { where: { id: 12 }, columns: ['name'] }), [{ name: 'two' }]);
  assert.equal(reads.length, 1);
  assert.deepEqual(await lake.read('orders', { where: { name: null } }), [rows[2]]);
  assert.equal(reads.length, 2);
  assert.deepEqual(await lake.read('orders', { where: { id: 30 } }), []);
  assert.equal(reads.length, 2);
  const stream = lake.scan('orders', { limit: 1 });
  assert.deepEqual((await stream.next()).value, rows[0]);
  assert.ok((await stream.next()).done);
  assert.equal(reads.length, 3);
  await assert.rejects(lake.dropColumn('orders', 'name'), /partition/);
  await lake.setPartitioning('orders', []);
  await lake.append('orders', [{ id: 20 }, { id: 21 }]);
  assert.equal((await lake.planFiles('orders')).length, 4);
  assert.deepEqual((await lake.getTable('orders', { snapshot: before.id })).partitionBy, ['name']);
  assert.deepEqual((await lake.getTable('orders')).partitionBy, []);
  assert.deepEqual(metadata(path, 'SELECT partition_value FROM ducklake_file_partition_value ORDER BY data_file_id')
    .map(r => r.partition_value), ['one', 'two', null]);
});

test('a scan pins its snapshot even when the table changes between files', async t => {
  const { lake } = await fixture(t);
  await lake.createTable('orders', columns);
  await lake.append('orders', [rows[0]]);
  await lake.append('orders', rows.slice(1));
  const stream = lake.scan('orders');
  assert.deepEqual((await stream.next()).value, rows[0]);
  await lake.delete('orders', () => true);
  assert.deepEqual(await Array.fromAsync(stream), rows.slice(1));
  assert.deepEqual(await lake.read('orders'), []);
});

test('invalid schema, input, predicate and projection errors leave the snapshot unchanged', async t => {
  const { lake } = await fixture(t);
  await assert.rejects(lake.createTable('bad', [...columns, { name: 'ID', type: 'int8' }]), /already exists/);
  await assert.rejects(lake.createTable('bad', [{ name: '_DuckLake_row_id', type: 'int32' }]), /Reserved/);
  await assert.rejects(lake.createTable('bad', [{ name: 'a', type: 'mystery' }]), /Unsupported/);
  await lake.createTable('orders', columns);
  const before = await lake.append('orders', rows);
  await assert.rejects(lake.append('orders', [{ id: 3.5 }]), /int32/);
  await assert.rejects(lake.append('orders', [{ id: 3, extra: 'oops' }]), /Unknown column/);
  await assert.rejects(lake.read('orders', { columns: ['nope'] }), /Column not found/);
  await assert.rejects(lake.read('orders', { limit: -1 }), /limit/);
  await assert.rejects(lake.delete('orders', async () => false), /boolean/);
  await assert.rejects(lake.update('orders', () => true, () => ({ id: null })), /required/);
  assert.deepEqual(await lake.currentSnapshot(), before);
  assert.deepEqual(await lake.read('orders'), rows);
});

test('custom storage uses full object paths and a failed partition write cleans up staged objects', async t => {
  const objects = new Map();
  let fail = true;
  const storage = {
    async read(path) { return objects.get(path); },
    async write(path, bytes) {
      if (objects.size && fail) throw new Error('out of space');
      objects.set(path, bytes);
    },
    async remove(path) { objects.delete(path); },
  };
  const { lake } = await fixture(t, { dataPath: 's3://example/lake', storage });
  await lake.createTable('orders', columns, { partitionBy: ['name'] });
  await assert.rejects(lake.append('orders', rows), /out of space/);
  assert.equal(objects.size, 0);
  assert.deepEqual(await lake.planFiles('orders'), []);
  fail = false;
  await lake.append('orders', rows);
  for (const path of objects.keys()) assert.match(path, /^s3:\/\/example\/lake\/main\/orders\//);
  assert.deepEqual(await lake.read('orders'), rows);
});

test('ASCII case folding keeps distinct non-ASCII tables and fields separate', async t => {
  const { lake } = await fixture(t);
  await lake.createTable('Ä', columns);
  await lake.append('Ä', rows);
  await lake.createTable('ä', [{ name: 'Ä', type: 'int32' }, { name: 'ä', type: 'int32' }]);
  await lake.append('ä', [{ Ä: 3, ä: 4 }]);
  assert.deepEqual(await lake.read('ä', { where: { ä: 4 }, columns: ['ä'] }), [{ ä: 4 }]);
  await lake.delete('ä', () => true);
  assert.deepEqual(await lake.read('Ä'), rows);
  await assert.rejects(lake.createTable('\ud800', columns), /Invalid name/);
  await lake.createTable('q"uote', [{ name: 'strange ?', type: 'blob', default: Buffer.from('NULL') }]);
  await lake.append('Q"UOTE', [{}]);
  assert.deepEqual(await lake.read('q"uote'), [{ 'strange ?': Uint8Array.from(Buffer.from('NULL')) }]);
});

test('timestamp_s imports whole seconds from Parquet and rolls back fractional batches', async t => {
  const { lake } = await fixture(t);
  const seconds = [{ name: 'ts', type: 'timestamp_s' }];
  await lake.createTable('source', seconds);
  const rows = [{ ts: -1_000_000n }, { ts: 0n }, { ts: 2_000_000n }, { ts: null }];
  await lake.append('source', rows);
  const [valid] = await lake.planFiles('source');
  await lake.createTable('micros', [{ name: 'ts', type: 'timestamp' }]);
  for (const ts of [-1n, 1_000_001n]) await lake.append('micros', [{ ts: 0n }, { ts }]);
  await lake.createTable('zoned', [{ name: 'ts', type: 'timestamptz' }]);
  await lake.append('zoned', [{ ts: 0n }]);
  const before = await lake.createTable('target', seconds);
  for (const invalid of await lake.planFiles('micros')) {
    await assert.rejects(lake.addFiles('target', [valid.path, invalid.path]), /precision of timestamp_s/);
    assert.deepEqual(await lake.currentSnapshot(), before);
    assert.deepEqual(await lake.planFiles('target'), []);
  }
  const [zoned] = await lake.planFiles('zoned');
  await assert.rejects(lake.addFiles('target', [zoned.path]), /Expected timestamp_s/);
  await lake.addFiles('target', [valid.path]);
  assert.deepEqual(await lake.read('target'), rows);
  assert.deepEqual(await lake.read('target', { where: rows[0] }), [rows[0]]);
});

test('registering a Parquet file maps by name, survives renames and never removes external data on rollback', async t => {
  const { lake, directory } = await fixture(t);
  const { writeParquet } = await import('parquet-typescript');
  const { writeFile, readFile } = await import('node:fs/promises');
  const external = join(directory, 'input.parquet');
  const bytes = writeParquet([{ name: 'NAME', type: 'string' }, { name: 'ID', type: 'int' }],
    rows.map(r => ({ NAME: r.name, ID: r.id })));
  await writeFile(external, bytes);
  await lake.createTable('orders', columns);
  await assert.rejects(lake.addFiles('orders', [external, external]), /already registered/);
  assert.deepEqual(await lake.planFiles('orders'), []);
  assert.deepEqual(new Uint8Array(await readFile(external)), new Uint8Array(bytes));
  const initial = await lake.addFiles('orders', [external]);
  assert.equal(initial.nextFileId, 2);
  await lake.renameColumn('orders', 'name', 'label');
  await lake.delete('orders', row => row.id === 2);
  assert.deepEqual(await lake.read('orders', { snapshot: initial.id }), rows);
  assert.deepEqual(await lake.read('orders'), [{ id: 1, label: 'one' }, { id: 3, label: null }]);
  assert.equal((await lake.planFiles('orders'))[0].path, external);
});

test('registered files use the active partition transforms and keep their layout across schema changes', async t => {
  const { lake, directory } = await fixture(t);
  const { writeParquet } = await import('parquet-typescript');
  const { writeFile } = await import('node:fs/promises');
  const fields = [{ name: 'TS', type: 'timestamp' }, { name: 'NAME', type: 'string' }, { name: 'ID', type: 'int' }];
  const keys = ['name', { column: 'ts', transform: 'year' }, { column: 'ts', transform: 'epoch_month' }];
  const created = await lake.createTable('events', [...columns, { name: 'ts', type: 'timestamp' }], { partitionBy: keys });
  assert.deepEqual(await lake.addFiles('events', []), created);
  const input = [
    { id: 1, name: 'east', ts: -86_400_000_000n },
    { id: 2, name: 'east', ts: -1n },
    { id: 3, name: null, ts: null },
  ];
  const files = [join(directory, 'first.parquet'), join(directory, 'second.parquet')];
  for (const [i, batch] of [input.slice(0, 2), input.slice(2)].entries()) {
    await writeFile(files[i], writeParquet(fields, batch.map(({ id, name, ts }) => ({ ID: id, NAME: name, TS: ts }))));
  }
  const imported = await lake.addFiles('events', files);
  const plan = await lake.planFiles('events');
  const partitionId = (await lake.getTable('events')).partitionId;
  assert.deepEqual(plan.map(f => f.partitionId), [partitionId, partitionId]);
  assert.deepEqual(plan.map(f => f.partitionValues), [['east', '1969', '-1'], [null, null, null]]);
  assert.deepEqual(await lake.read('events', { snapshot: created.id }), []);
  assert.deepEqual((await lake.planFiles('events', { where: { name: 'east' } })).map(f => f.path), [files[0]]);
  await lake.renameColumn('events', 'name', 'region');
  await lake.setPartitioning('events', ['region']);
  await lake.update('events', row => row.id === 1, () => ({ region: 'west' }));
  assert.deepEqual((await lake.planFiles('events')).map(f => f.partitionValues), [
    ['east', '1969', '-1'], [null, null, null], ['west'],
  ]);
  assert.deepEqual(await lake.read('events', { where: { region: 'west' } }), [{ id: 1, region: 'west', ts: input[0].ts }]);
  assert.deepEqual(await lake.read('events', { snapshot: imported.id }), input);
  assert.deepEqual(await lake.planFiles('events', { snapshot: imported.id }), plan);
});

test('the projection keeps filter fields available across both storage formats', async t => {
  const { lake } = await fixture(t);
  await lake.createTable('orders', columns);
  await lake.append('orders', [rows[0]]);
  await lake.append('orders', rows.slice(1), { inline: true });
  assert.deepEqual(await lake.read('orders', { columns: [] }), [{}, {}, {}]);
  assert.deepEqual(await lake.read('orders', { columns: ['name'], where: { id: 2 } }), [{ name: 'two' }]);
  assert.deepEqual(await lake.read('orders', { columns: ['id'], where: r => r.name !== null }), [{ id: 1 }, { id: 2 }]);
  await lake.addColumn('orders', { name: 'region', type: 'varchar', default: 'north' });
  assert.deepEqual(await lake.read('orders', { columns: ['region'] }), rows.map(() => ({ region: 'north' })));
});

test('file plans expose SQL metadata and reject inconsistent data before committing a mutation', async t => {
  const { lake, path } = await fixture(t);
  await lake.createTable('items', columns, { partitionBy: ['name'] });
  await lake.append('items', [{ id: 1, name: 'a' }, { id: 2, name: 'a' }]);
  const changed = await lake.delete('items', row => row.id === 2);
  const [file] = await lake.planFiles('items');
  assert.deepEqual(file.partitionValues, ['a']);
  assert.equal(file.partitionId, (await lake.getTable('items')).partitionId);
  for (const item of [file, file.deleteFile]) {
    assert.equal(item.rowGroupCount, 1);
    assert.ok(item.sizeBytes > item.footerSize && item.footerSize > 0);
    assert.equal(item.partialMax, null);
  }
  const raw = new DatabaseSync(path);
  try {
    raw.exec('UPDATE ducklake_delete_file SET delete_count = 2');
    await assert.rejects(lake.update('items', () => true, () => ({ id: 10 })), /delete count/);
    raw.exec('UPDATE ducklake_delete_file SET delete_count = 1; UPDATE ducklake_data_file SET record_count = 5');
    await assert.rejects(lake.read('items'), /row count/);
    raw.exec('UPDATE ducklake_data_file SET record_count = 2, partial_max = 10');
    await assert.rejects(lake.read('items'), /partial file snapshot/);
    assert.deepEqual(await lake.currentSnapshot(), changed);
  } finally { raw.close(); }
});

test('promoting a null type preserves historical values in both storage formats', async t => {
  const { lake } = await fixture(t);
  await lake.createTable('inbox', [{ name: 'value', type: 'null' }]);
  await lake.append('inbox', [{}], { inline: true });
  const before = await lake.append('inbox', [{}]);
  await lake.promoteColumn('inbox', 'value', 'varchar');
  await lake.append('inbox', [{ value: 'ready' }]);
  assert.deepEqual(await lake.read('inbox', { snapshot: before.id }), [{ value: null }, { value: null }]);
  assert.deepEqual(await lake.read('inbox', { where: { value: 'ready' } }), [{ value: 'ready' }]);
  assert.equal((await lake.read('inbox', { where: { value: null } })).length, 2);
});

test('a required commit message is enforced atomically, including staged files', async t => {
  const { lake, path, directory } = await fixture(t);
  await lake.createTable('orders', columns);
  const raw = new DatabaseSync(path);
  try {
    raw.exec("INSERT INTO ducklake_metadata (key, value) VALUES ('require_commit_message', 'true')");
  } finally { raw.close(); }
  await assert.rejects(lake.append('orders', rows), /requires a commit message/);
  assert.deepEqual((await readdir(directory, { recursive: true })).filter(name => name.endsWith('.parquet')), []);
  assert.equal((await lake.currentSnapshot()).id, 1);
  assert.equal((await lake.append('orders', rows, { message: 'Load orders' })).id, 2);
});

test('calendar keys share a timestamp, survive renames and move rows across partitions', async t => {
  const { lake } = await fixture(t);
  const keys = ['year', 'month', 'day', 'hour'].map(transform => ({ column: 'ts', transform }));
  await lake.createTable('events', [...columns, { name: 'ts', type: 'timestamptz' }],
    { partitionBy: ['name', ...keys] });
  const before = await lake.append('events', [
    { id: 1, name: 'east', ts: '2024-03-01 00:30:00+01' },
    { id: 2, name: 'east', ts: '2024-02-29 23:58:43Z' },
    { id: 3, name: 'west', ts: null },
  ]);
  const files = await lake.planFiles('events');
  assert.deepEqual(files.map(f => f.partitionValues), [
    ['east', '2024', '2', '29', '23'], ['west', null, null, null, null],
  ]);
  assert.match(files[0].path, /name=east\/year=2024\/month=2\/day=29\/hour=23\//);
  await lake.renameColumn('events', 'ts', 'created');
  await lake.update('events', r => r.id === 1, () => ({ created: '2024-03-01 00:00:00Z' }));
  const changed = await lake.planFiles('events', { where: { created: '2024-03-01 00:00:00Z' } });
  assert.deepEqual(changed.map(f => f.partitionValues), [['east', '2024', '3', '1', '0']]);
  const history = await lake.read('events', { snapshot: before.id, columns: ['id'], where: { ts: '2024-02-29 23:30:00Z' } });
  assert.deepEqual(history, [{ id: 1 }]);
  assert.deepEqual(await lake.read('events', { columns: ['id'], where: { created: '2024-03-01 00:00:00Z' } }), [{ id: 1 }]);
});

test('nanosecond calendar dates match DuckDB rounding while hours retain the original instant', async t => {
  const { lake } = await fixture(t);
  const keys = ['year', 'month', 'day', 'hour', 'epoch_day'].map(transform => ({ column: 'ts', transform }));
  await lake.createTable('events', [{ name: 'ts', type: 'timestamp_ns' }], { partitionBy: keys });
  await lake.append('events', [{ ts: -500n }, { ts: -499n }, { ts: -1n }, { ts: 86_399_999_999_500n }]);
  const files = await lake.planFiles('events');
  assert.deepEqual(files.map(f => f.partitionValues), [
    ['1969', '12', '31', '23', '-1'],
    ['1970', '1', '1', '23', '-1'],
    ['1970', '1', '2', '23', '0'],
  ]);
  assert.equal(files[1].recordCount, 2);
});

test('DuckLake 1.1 epoch keys floor negative nanoseconds, keep infinities and support partition evolution', async t => {
  const { lake } = await fixture(t);
  await lake.createTable('events', [{ name: 'ts', type: 'timestamp_ns' }]);
  const original = await lake.append('events', [{ ts: 1n }]);
  const keys = ['epoch_year', 'epoch_month', 'epoch_day', 'epoch_hour'].map(transform => ({ column: 'ts', transform }));
  await lake.setPartitioning('events', keys);
  await lake.append('events', [{ ts: -1n }, { ts: -3_600_000_000_000n }, { ts: 0n },
    { ts: '2024-02-01 01:20:02' }, { ts: null }, { ts: 'infinity' }, { ts: '-infinity' }]);
  const files = await lake.planFiles('events');
  assert.deepEqual(files.map(f => f.partitionValues), [[], ['-1', '-1', '-1', '-1'], ['0', '0', '0', '0'],
    ['54', '649', '19754', '474097'], [null, null, null, null]]);
  assert.equal(files[1].recordCount, 2);
  assert.equal(files[4].recordCount, 3);
  assert.deepEqual(await lake.read('events', { snapshot: original.id }), [{ ts: 1n }]);
  assert.deepEqual((await lake.getTable('events')).transforms, keys.map(k => k.transform));
});

test('date keys validate input types and reject repeated pairs atomically', async t => {
  const { lake } = await fixture(t);
  await lake.createTable('events', [{ name: 'd', type: 'date' }, { name: 'n', type: 'int32' }],
    { partitionBy: [{ column: 'd', transform: 'month' }, { column: 'd', transform: 'epoch_hour' }] });
  const base = await lake.append('events', [{ d: '1969-12-31', n: 3 }]);
  assert.deepEqual((await lake.planFiles('events'))[0].partitionValues, ['12', '-24']);
  for (const keys of [
    [{ column: 'd', transform: 'hour' }], [{ column: 'n', transform: 'month' }], [{ column: 'd', transform: 'unknown' }],
    [{ column: 'D', transform: 'day' }, { column: 'd', transform: 'day' }], ['n', { column: 'N', transform: 'identity' }],
  ]) await assert.rejects(lake.setPartitioning('events', keys), /partition/i);
  assert.equal((await lake.currentSnapshot()).id, base.id);
  assert.deepEqual((await lake.getTable('events')).transforms, ['month', 'epoch_hour']);
});
