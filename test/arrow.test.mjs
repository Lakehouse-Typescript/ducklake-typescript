import assert from 'node:assert/strict';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DuckLake } from 'ducklake-typescript';

async function fixture(t) {
  const dir = await mkdtemp(join(tmpdir(), 'ducklake-arrow-'));
  const lake = await DuckLake.open(join(dir, 'lake.sqlite'));
  t.after(async () => {
    await lake.close();
    await rm(dir, { recursive: true, force: true });
  });
  return lake;
}

// Model only the vector surface. Row conversion would bypass the column path.
function batch(...columns) {
  return {
    numRows: columns[0][2].length,
    numCols: columns.length,
    schema: { fields: columns.map(([name, type, , nullable = true]) => ({ name, type, nullable })) },
    getChildAt(index) {
      const [, type, values] = columns[index];
      return { type, length: values.length, get: i => values[i] };
    },
    [Symbol.iterator]() { throw new Error('Unexpected row iteration'); },
  };
}

test('Arrow creation and append capture exact IDs and mutable inputs before the catalog queue', async t => {
  const lake = await fixture(t);
  const id = 9223372036854775807n;
  const ids = new BigInt64Array([id, -id - 1n, 0n]);
  const bytes = Buffer.from([2, 7, 3]).subarray(1, 2);
  const input = batch(['id', 'int64', ids, false], ['city', 'utf8', ['東京', 'Zürich', '東京']],
    ['receipt', 'binary', [null, bytes, new Uint8Array()]]);
  const options = { partitionBy: ['city'], message: 'First batch' };
  const pending = lake.createTableFromArrow('orders', input, options);
  options.partitionBy.length = 0;
  input.schema.fields[0].name = 'changed';
  ids.fill(23n);
  bytes.fill(9);
  const first = await pending;
  assert.equal(first.message, 'First batch');
  const table = await lake.getTable('orders');
  assert.deepEqual(table.columns.map(({ name, type, nullable }) => [name, type, nullable]),
    [['id', 'int64', false], ['city', 'varchar', true], ['receipt', 'blob', true]]);
  assert.deepEqual(table.partitionBy, ['city']);
  const original = [
    { id, city: '東京', receipt: null }, { id: 0n, city: '東京', receipt: new Uint8Array() },
    { id: -id - 1n, city: 'Zürich', receipt: Uint8Array.of(7) },
  ];
  assert.deepEqual(await lake.read('orders'), original);
  assert.equal((await lake.planFiles('orders', { where: { city: 'Zürich' } })).length, 1);
  assert.deepEqual(await lake.read('orders', { where: { id: -id - 1n } }), original.slice(-1));

  await lake.addColumn('orders', { name: 'active', type: 'boolean', default: true, nullable: false });
  await lake.transaction(async tx => {
    const page = batch(['city', 'utf8', ['秦皇岛', null]], ['id', 'int64', ids.subarray(0, 2)]);
    const append = tx.appendArrow('orders', page);
    ids.fill(8n);
    await append;
    assert.deepEqual(await tx.read('orders', { where: { id: 23n } }), [
      { id: 23n, city: '秦皇岛', receipt: null, active: true },
      { id: 23n, city: null, receipt: null, active: true },
    ]);
    await tx.appendArrow('orders', batch(['id', 'int64', [9n]], ['active', 'bool', [false]]), { inline: true });
  });
  assert.deepEqual(await lake.read('orders', { snapshot: first.id }), original);
  assert.deepEqual(await lake.read('orders', { where: { id: 9n } }),
    [{ id: 9n, city: null, receipt: null, active: false }]);
});

test('empty Arrow batches preserve the declared schema and the current snapshot', async t => {
  const lake = await fixture(t);
  const empty = batch(['k', 'uint64', [], false], ['value', 'largeUtf8', []]);
  const first = await lake.createTableFromArrow('records', empty);
  assert.equal((await lake.appendArrow('records', empty)).id, first.id);
  assert.deepEqual(await lake.planFiles('records'), []);
  await assert.rejects(lake.appendArrow('records', batch(['k', 'int64', []])), /expected uint64/);
  const top = 2n ** 64n - 1n;
  await lake.appendArrow('records', batch(['k', 'uint64', [top]], ['value', 'null', [null]]));
  assert.deepEqual(await lake.read('records'), [{ k: top, value: null }]);
  assert.deepEqual(await lake.read('records', { snapshot: first.id }), []);
});

test('Apache Arrow logical type IDs and dictionary values bind by name', async t => {
  const lake = await fixture(t);
  await lake.createTableFromArrow('records', batch(
    ['id', { typeId: 2, bitWidth: 64, isSigned: true }, [9007199254740993n]],
    ['name', { typeId: -1, dictionary: { typeId: 5 } }, ['café']],
    ['ratio', { typeId: 3, precision: 1 }, [0.1]],
    ['__proto__', { typeId: 6 }, [false]],
    ['key', { typeId: 4 }, [Uint8Array.of(1, 2)]],
  ));
  assert.deepEqual(await lake.read('records'), [{
    id: 9007199254740993n, name: 'café', ratio: Math.fround(0.1), ['__proto__']: false, key: Uint8Array.of(1, 2),
  }]);
});

test('invalid Arrow inputs roll back earlier writes even when a transaction catches the error', async t => {
  const lake = await fixture(t);
  const first = await lake.createTableFromArrow('items', batch(['id', 'int64', [], false]));
  const malformed = batch(['id', 'int64', [1n]]);
  malformed.numRows = 2;
  const broken = batch(['id', 'int64', [1n]]);
  broken.getChildAt = () => { throw new Error('unavailable chunk'); };
  for (const [input, error] of [
    [malformed, /vector/],
    [broken, /unavailable chunk/],
    [batch(['id', 'int64', [null], false]), /required/],
    [batch(['id', 'int64', [null]]), /required/],
    [batch(['id', 'int64', [1n]], ['ID', 'int64', [2n]]), /Duplicate Arrow/],
    [batch(['id', 'int64', [1n]], ['extra', 'utf8', ['x']]), /Unknown column/],
    [batch(['id', 'int64', [2 ** 54]]), /safe integer/],
    [batch(['id', 'int64', [2n ** 63n]]), /out of range/],
    [batch(['id', { kind: 'list' }, [[1n]]]), /Unsupported Arrow type/],
    [batch(['id', 'uint64', [1n]]), /expected int64/],
  ]) {
    await assert.rejects(lake.transaction(async tx => {
      await tx.appendArrow('items', batch(['id', 'int64', [1n]]));
      await assert.rejects(tx.appendArrow('items', input), error);
    }), error);
  }
  assert.equal((await lake.currentSnapshot()).id, first.id);
  assert.deepEqual(await lake.read('items'), []);
  assert.deepEqual((await readdir(lake.dataPath, { recursive: true })).filter(f => f.endsWith('.parquet')), []);
});
