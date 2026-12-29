import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DuckLake } from '../dist/index.js';

async function open(t) {
  const dir = await mkdtemp(join(tmpdir(), 'ducklake-rows-'));
  const lake = await DuckLake.open(join(dir, 'lake.sqlite'));
  t.after(async () => {
    await lake.close();
    await rm(dir, { recursive: true, force: true });
  });
  return lake;
}

const id = { name: 'id', type: 'int32', nullable: false };
const blob = { name: 'data', type: 'blob' };
const bytes = n => Uint8Array.of(n);
const byId = (a, b) => a.id - b.id;

for (const inline of [false, true]) {
  const mode = inline ? 'inline' : 'Parquet';
  test(mode + ' invalid rows and equality filters preserve the previous snapshot', async t => {
    const lake = await open(t);
    await lake.createTable('items', [{ ...id, nullable: true }, { name: 'region', type: 'varchar', default: 'EU' }]);
    const first = await lake.append('items', [{ id: 1 }, { id: 2, region: 'US' }], { inline });
    for (const input of [new Map([['id', 1]]), new Set([1]), new Date(), Promise.resolve({ id: 1 }),
      Object.create({ id: 1 }), { [Symbol('id')]: 1 }, [], new Uint8Array()]) {
      await assert.rejects(lake.append('items', [{ id: 3 }, input], { inline }), TypeError);
      await assert.rejects(lake.read('items', { where: input }), TypeError);
      await assert.rejects(lake.planFiles('items', { where: input }), TypeError);
      await assert.rejects(lake.scan('items', { where: input }).next(), TypeError);
    }
    assert.deepEqual(await lake.currentSnapshot(), first);
    const where = Object.defineProperty(Object.create(null), 'id', { value: 2 });
    assert.deepEqual(await lake.read('items', { where }), [{ id: 2, region: 'US' }]);
    await lake.update('items', row => row.id === 2, () => Object.defineProperty({}, 'region', { value: 'UK' }));
    assert.deepEqual((await lake.read('items')).sort(byId), [{ id: 1, region: 'EU' }, { id: 2, region: 'UK' }]);
  });

  test(mode + ' appends capture the batch, rows and byte views as submitted', async t => {
    const lake = await open(t);
    await lake.createTable('items', [id, blob]);
    const data = Buffer.from([4, 1, 9]).subarray(1, 2);
    const row = { id: 1, data };
    const batch = [row];
    const pending = lake.append('items', batch, { inline });
    data[0] = row.id = 2;
    batch.push(row);
    const first = await pending;
    await lake.transaction(async tx => {
      const next = tx.append('items', [row], { inline });
      data[0] = row.id = 3;
      await next;
    });
    const original = { id: 1, data: bytes(1) };
    assert.deepEqual(await lake.read('items', { snapshot: first.id }), [original]);
    assert.deepEqual((await lake.read('items')).sort(byId), [original, { id: 2, data: bytes(2) }]);
  });

  test(mode + ' defaults and callback results belong to each row', async t => {
    const lake = await open(t);
    await lake.createTable('items', [id]);
    await lake.append('items', [{ id: 1 }, { id: 2 }], { inline });
    const buffer = Buffer.from([7]);
    const adding = lake.addColumn('items', { ...blob, default: buffer });
    buffer[0] = 8;
    const added = await adding;
    const rows = await lake.read('items');
    rows[0].data[0] = 99;
    assert.deepEqual(rows[1].data, bytes(7));
    for await (const row of lake.scan('items', { columns: ['data'] })) {
      assert.deepEqual(row.data, bytes(7));
      row.data[0] = 100;
    }
    await lake.update('items', () => true, row => {
      buffer[0] = row.id;
      return { data: buffer };
    });
    assert.deepEqual((await lake.read('items')).sort(byId), [{ id: 1, data: bytes(1) }, { id: 2, data: bytes(2) }]);
    assert.deepEqual((await lake.read('items', { snapshot: added.id })).map(r => r.data), [bytes(7), bytes(7)]);
  });

  test(mode + ' predicates and patches see independent copies of the original row', async t => {
    const lake = await open(t);
    await lake.createTable('items', [id, blob, { name: 'amount', type: 'int32' }]);
    const original = { id: 1, data: bytes(7), amount: 12 };
    const first = await lake.append('items', [original], { inline });
    const select = row => {
      assert.deepEqual(row, original);
      row.id = 99;
      row.data[0] = 88;
      return true;
    };
    assert.deepEqual(await lake.read('items', { where: select }), [original]);
    const projected = await Array.fromAsync(lake.scan('items', { columns: ['data'], where: select }));
    assert.deepEqual(projected, [{ data: bytes(7) }]);
    await lake.update('items', select, row => {
      assert.deepEqual(row, original);
      row.data[0] = 22;
      row.id = 2;
      return { amount: row.amount + 1 };
    });
    assert.deepEqual(await lake.read('items'), [{ ...original, amount: 13 }]);
    assert.deepEqual(await lake.read('items', { snapshot: first.id }), [original]);

    await lake.update('items', () => true, row => {
      row.data[0]++;
      return { data: row.data };
    });
    assert.deepEqual(await lake.read('items'), [{ ...original, amount: 13, data: bytes(8) }]);
  });

  test(mode + ' invalid callbacks roll back every earlier change in the transaction', async t => {
    const lake = await open(t);
    await lake.createTable('items', [id, blob]);
    const first = await lake.append('items', [{ id: 1, data: bytes(7) }], { inline });
    const fail = async () => { throw new Error('async callback'); };
    await assert.rejects(lake.read('items', { where: fail }), /boolean/);
    await assert.rejects(lake.delete('items', fail), /boolean/);
    for (const patch of [fail, () => new Map([['id', 3]]), () => bytes(3)]) {
      await assert.rejects(lake.transaction(async tx => {
        await tx.append('items', [{ id: 2 }], { inline });
        await tx.update('items', () => true, patch);
      }), /row or partial row/);
      assert.deepEqual(await lake.currentSnapshot(), first);
      assert.deepEqual(await lake.read('items'), [{ id: 1, data: bytes(7) }]);
    }
  });
}

test('queued schema changes retain their submitted binary defaults', async t => {
  const lake = await open(t);
  const data = new Uint8Array(new SharedArrayBuffer(1));
  data[0] = 1;
  const creating = lake.createTable('items', [id, { ...blob, default: data }]);
  data[0] = 2;
  await creating;
  await lake.append('items', [Object.defineProperty({}, 'id', { value: 1 })]);
  const changing = lake.setDefault('items', 'data', data);
  data[0] = 3;
  await changing;
  await lake.append('items', [{ id: 2 }]);
  assert.deepEqual((await lake.read('items')).sort(byId), [{ id: 1, data: bytes(1) }, { id: 2, data: bytes(2) }]);
});

test('a failed row capture aborts the whole transaction even when caught', async t => {
  const lake = await open(t);
  await lake.createTable('items', [id]);
  await assert.rejects(lake.transaction(async tx => {
    await tx.append('items', [{ id: 1 }]);
    await assert.rejects(tx.append('items', [{ get id() { throw new Error('reading id'); } }]), /reading id/);
  }), /reading id/);
  assert.deepEqual(await lake.read('items'), []);
});

test('a rejected asynchronous batch and caught filter errors leave the transaction unchanged', async t => {
  const lake = await open(t);
  await lake.createTable('items', [{ ...id, nullable: true }]);
  const original = await lake.currentSnapshot();
  await assert.rejects(lake.append('items', Promise.reject(new Error('batch'))), /array of rows/);
  await assert.rejects(lake.append('items', [
    Promise.reject(new Error('first')), Promise.reject(new Error('next')), { id: Promise.reject(new Error('id')) },
  ]), TypeError);
  await assert.rejects(lake.transaction(async tx => {
    await tx.append('items', [{ id: 1 }]);
    await assert.rejects(tx.read('items', { where: new Map([['id', 1]]) }), TypeError);
  }), TypeError);
  assert.deepEqual(await lake.currentSnapshot(), original);
  assert.deepEqual(await lake.read('items'), []);
});
