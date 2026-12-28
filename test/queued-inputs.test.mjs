import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DuckLake } from 'ducklake-typescript';
import { writeParquet } from 'parquet-typescript';

async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'ducklake-queue-'));
  const catalog = join(dir, 'lake.sqlite');
  const lake = await DuckLake.open(catalog);
  t.after(async () => {
    await lake.close();
    await rm(dir, { recursive: true, force: true });
  });
  await lake.createTable('orders', [{ name: 'tenant', type: 'varchar' }, { name: 'id', type: 'int32' }]);
  return { lake, dir, catalog };
}

test('reusing filters, projections and limits keeps each submitted read and file plan separate', async t => {
  const { lake } = await fixture(t);
  await lake.setPartitioning('orders', ['tenant']);
  await lake.append('orders', [{ tenant: 'A', id: 1 }, { tenant: 'B', id: 2 }]);
  await lake.append('orders', [{ tenant: 'A', id: 3 }], { inline: true });
  async function check(db) {
    const options = { columns: ['id'], where: { tenant: 'A' }, readLimits: {}, limit: 1 };
    const plans = db.planFiles('orders', options);
    const first = db.read('orders', options);
    options.where.tenant = 'B';
    options.columns[0] = 'tenant';
    const second = db.read('orders', options);
    options.limit = 0;
    options.readLimits.rowGroupBytes = 1;
    assert.deepEqual((await plans).map(file => file.partitionValues), [['A']]);
    assert.deepEqual(await first, [{ id: 1 }]);
    assert.deepEqual(await second, [{ tenant: 'B' }]);
  }
  await check(lake);
  await lake.transaction(check);
});

test('binary equality values and time travel dates survive reuse on table and transaction reads', async t => {
  const { lake } = await fixture(t);
  await lake.addColumn('orders', { name: 'key', type: 'blob' });
  const key = Buffer.from([0, 4, 0]).subarray(1, 2);
  const before = await lake.append('orders', [{ id: 1, key }]);
  const after = await lake.renameTable('orders', 'renamed');
  async function check(db) {
    const when = new Date(before.time);
    const at = { snapshot: when };
    key[0] = 4;
    const promises = [
      db.getTable('orders', at), db.listTables('main', at),
      db.read('orders', { ...at, where: { key }, columns: ['id'] }),
    ];
    key[0] = 5;
    when.setTime(after.time.getTime());
    at.snapshot = after.id;
    const [table, tables, rows] = await Promise.all(promises);
    assert.equal(table.name, 'orders');
    assert.deepEqual(tables.map(item => item.name), ['orders']);
    assert.deepEqual(rows, [{ id: 1 }]);
  }
  await check(lake);
  await lake.transaction(check);
});

test('the first scan pull captures options while predicates and cancellation stay live', async t => {
  const { lake } = await fixture(t);
  await lake.append('orders', [{ id: 1 }, { id: 2 }]);
  const options = { columns: ['tenant'], where: () => false };
  const scan = lake.scan('orders', options);
  options.columns[0] = 'id';
  options.where = row => row.id === 2;
  const next = scan.next();
  options.columns[0] = 'tenant';
  options.where = () => false;
  assert.deepEqual(await next, { done: false, value: { id: 2 } });
  await scan.return();

  const controller = new AbortController();
  const pending = lake.read('orders', { signal: controller.signal });
  controller.abort(new Error('stop reading'));
  await assert.rejects(pending, /stop reading/);
});

test('partition keys, file paths and read limits persist as submitted across reopen', async t => {
  const { lake, dir, catalog } = await fixture(t);
  const files = ['A', 'B'].map(tenant => join(dir, tenant + '.parquet'));
  const schema = [{ name: 'tenant', type: 'string' }, { name: 'id', type: 'int' }];
  for (const [id, file] of files.entries()) {
    await writeFile(file, writeParquet(schema, [{ tenant: id ? 'B' : 'A', id }]));
  }
  const keys = [{ column: 'tenant', transform: 'identity' }];
  const setting = lake.setPartitioning('orders', keys);
  keys[0].column = 'id';
  await setting;
  await lake.transaction(async tx => {
    const paths = [files[0]];
    const readLimits = { rowGroupBytes: 4096 };
    const pending = tx.addFiles('orders', paths, { readLimits });
    paths[0] = files[1];
    readLimits.rowGroupBytes = 1;
    await pending;
  });
  await lake.close();
  const reopened = await DuckLake.open({ catalog, readOnly: true });
  try {
    const [file] = await reopened.planFiles('orders');
    assert.equal(file.path, files[0]);
    assert.deepEqual(file.partitionValues, ['A']);
    assert.deepEqual(await reopened.read('orders'), [{ tenant: 'A', id: 0 }]);
  } finally { await reopened.close(); }
});

test('commit checks and attribution use the options submitted with the operation', async t => {
  const { lake } = await fixture(t);
  const stale = { expectedSnapshot: 0 };
  const pending = lake.transaction(() => assert.fail('stale writer ran'), stale);
  stale.expectedSnapshot = 1;
  await assert.rejects(pending, /Snapshot conflict/);
  const options = { expectedSnapshot: 1, author: 'A', message: 'first', extraInfo: 'original' };
  const writing = lake.addColumn('orders', { name: 'quantity', type: 'int32' }, options);
  Object.assign(options, { expectedSnapshot: 2, author: 'B', message: 'second', extraInfo: 'other' });
  const { author, message, extraInfo } = await writing;
  assert.deepEqual([author, message, extraInfo], ['A', 'first', 'original']);
  await assert.rejects(lake.transaction(async tx => {
    const invalid = { message: 'nested' };
    const operation = tx.dropTable('orders', invalid);
    delete invalid.message;
    await operation;
  }), /Supply commit options/);
  assert.equal((await lake.currentSnapshot()).id, 2);
});

test('a caught failure while capturing a read or write rolls back queued changes', async t => {
  const { lake } = await fixture(t);
  const fail = () => { throw new Error('input failed'); };
  for (const submit of [
    tx => tx.read('orders', { where: { get id() { return fail(); } } }),
    tx => tx.addFiles('orders', ['unused'], { get readLimits() { return fail(); } }),
  ]) {
    await assert.rejects(lake.transaction(async tx => {
      await tx.append('orders', [{ id: 1 }]);
      await assert.rejects(async () => submit(tx), /input failed/);
    }), /input failed/);
    assert.deepEqual(await lake.read('orders'), []);
  }
});
