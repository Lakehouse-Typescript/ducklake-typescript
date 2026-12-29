import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DuckLake, LocalFileStore } from '../dist/index.js';

async function fixture(t, partitionBy = []) {
  const dir = await mkdtemp(join(tmpdir(), 'ducklake-stream-'));
  const files = new Set();
  const storage = new LocalFileStore();
  const write = storage.write.bind(storage);
  const remove = storage.remove.bind(storage);
  storage.write = async (path, bytes) => { await write(path, bytes); files.add(path); };
  storage.remove = async path => { await remove(path); files.delete(path); };
  const lake = await DuckLake.open({ catalog: join(dir, 'lake.sqlite'), storage });
  t.after(async () => {
    await lake.close();
    await rm(dir, { recursive: true, force: true });
  });
  const created = await lake.createTable('events', [
    { name: 'id', type: 'uint64', nullable: false },
    { name: 'price', type: 'decimal(28,4)' },
    { name: 'payload', type: 'blob' },
    { name: 'day', type: 'int32', default: 1 },
  ], { partitionBy });
  return { lake, files, storage, created };
}

test('appendStream copies cursor buffers before advancing and publishes all batches together', async t => {
  const { lake, files, created } = await fixture(t, ['day']);
  const start = 18446744073709551611n;
  const price = '123456789012345678901234.1234';
  async function* rows() {
    const buffer = Buffer.from([0xff, 0, 0xff]);
    const row = { payload: buffer.subarray(1, 2), price };
    for (let i = 0; i < 5; i++) {
      assert.equal(files.size, 2 * Math.floor(i / 2));
      row.id = start + BigInt(i);
      row.day = i % 2;
      buffer[1] = i;
      yield row;
    }
    buffer.fill(255);
  }
  const options = { batchSize: 2, expectedSnapshot: created.id, message: 'Import events' };
  const pending = lake.appendStream('events', rows(), options);
  options.batchSize = 10;
  const saved = await pending;
  assert.equal(saved.id, created.id + 1);
  assert.equal(saved.message, 'Import events');
  assert.equal(files.size, 5);
  assert.deepEqual((await lake.planFiles('events')).map(file => file.rowIdStart).sort(), [0, 1, 2, 3, 4]);
  assert.equal((await lake.stats('events')).nextRowId, 5);
  assert.deepEqual(await lake.read('events', { snapshot: created.id }), []);
  const rowsRead = (await lake.read('events')).sort((a, b) => Number(a.id - b.id));
  assert.deepEqual(rowsRead, Array.from({ length: 5 }, (_, i) =>
    ({ id: start + BigInt(i), price, payload: Uint8Array.of(i), day: i % 2 })));
});

test('source errors and invalid rows roll back earlier files and close the iterator', async t => {
  const { lake, files, created } = await fixture(t);
  let closed = 0;
  async function* source(invalid) {
    try {
      yield { id: 1n };
      assert.equal(files.size, 1);
      if (!invalid) throw new Error('cursor failed');
      yield { id: 2n, extra: true };
      assert.fail('pulled past invalid row');
    } finally { closed++; }
  }
  await assert.rejects(lake.appendStream('events', source(false), { batchSize: 1 }), /cursor failed/);
  await assert.rejects(lake.appendStream('events', source(true), { batchSize: 1 }), /Unknown column/);
  assert.equal(files.size, 0);
  assert.equal(closed, 2);
  assert.equal((await lake.currentSnapshot()).id, created.id);
  assert.equal((await lake.stats('events')).recordCount, 0);
  assert.deepEqual(await lake.planFiles('events'), []);
});

test('abort during a file write stops the producer and cleans up even on a partial final batch', async t => {
  const { lake, files, storage, created } = await fixture(t);
  const write = storage.write;
  for (const batchSize of [1, 10]) {
    const controller = new AbortController();
    const reason = new Error('stop transfer');
    storage.write = async (...args) => { await write(...args); controller.abort(reason); };
    let closed = false;
    function* cursor() {
      try {
        yield { id: 1n };
        assert.equal(batchSize, 10);
      } finally { closed = true; }
    }
    await assert.rejects(lake.appendStream('events', cursor(), { batchSize, signal: controller.signal }),
      error => error === reason);
    assert.equal(closed, true);
    assert.equal(files.size, 0);
    assert.equal((await lake.currentSnapshot()).id, created.id);
  }
});

test('validation and optimistic concurrency run before pulling, empty streams preserve the snapshot', async t => {
  const { lake, created } = await fixture(t);
  function* unused() { assert.fail('opened cursor'); }
  for (const batchSize of [0, -1, 1.5, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    await assert.rejects(lake.appendStream('events', unused(), { batchSize }), /batchSize/);
  }
  await assert.rejects(lake.appendStream('events', unused(), { expectedSnapshot: created.id - 1 }), /conflict/);
  await assert.rejects(lake.appendStream('events', unused(), { signal: AbortSignal.abort() }), { name: 'AbortError' });
  assert.equal((await lake.appendStream('events', [])).id, created.id);
});

test('transaction reads flushed rows and rolls back a caught stream error', async t => {
  const { lake, files } = await fixture(t);
  await assert.rejects(lake.transaction(async tx => {
    await tx.appendStream('events', [{ id: 1n }, { id: 2n }, { id: 3n }], { batchSize: 2 });
    assert.equal((await tx.read('events')).length, 3);
    assert.equal(files.size, 2);
    await assert.rejects(tx.appendStream('events', [{ id: null }]), /required/);
  }), /required/);
  assert.equal(files.size, 0);
  assert.deepEqual(await lake.read('events'), []);
});

test('a cursor cannot wait on its own transaction, while independent callers can queue work', { timeout: 5000 }, async t => {
  const { lake, files, created } = await fixture(t);
  await assert.rejects(lake.transaction(async tx => {
    async function* nested() {
      yield { id: 1n };
      yield* await tx.read('events');
    }
    await tx.appendStream('events', nested(), { batchSize: 1 });
  }), /independent source/);
  assert.equal(files.size, 0);
  assert.equal((await lake.currentSnapshot()).id, created.id);

  await lake.transaction(async tx => {
    const started = Promise.withResolvers();
    const resume = Promise.withResolvers();
    async function* cursor() {
      started.resolve();
      await resume.promise;
      yield { id: 2n };
    }
    const ingest = tx.appendStream('events', cursor());
    await started.promise;
    const read = tx.read('events');
    resume.resolve();
    await ingest;
    assert.deepEqual((await read).map(row => row.id), [2n]);
  });
});
