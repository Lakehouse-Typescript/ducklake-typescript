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

test('Arrow runs use logical values for creation and plain appends', async t => {
  const lake = await fixture(t);
  const type = {
    kind: 'runEndEncoded',
    fields: [{ type: 'int16', nullable: false }, { type: 'int64', nullable: true }],
  };
  const id = 9007199254740993n;
  await lake.createTableFromArrow('runs', batch(['id', type, [id, id, null]]));
  await lake.appendArrow('runs', batch(['id', 'int64', [id + 1n]]));
  assert.deepEqual((await lake.read('runs')).map(row => row.id), [id, id, null, id + 1n]);
  await assert.rejects(lake.appendArrow('runs', batch(['id', { ...type, fields: [] }, [1]])),
    /Unsupported Arrow type/);
});

test('Arrow decimal, date, time and timestamp units survive Parquet and inline writes', async t => {
  const lake = await fixture(t);
  const input = batch(
    ['amount', { kind: 'decimal', precision: 38, scale: 9 }, [-12345678901234567890123456789123456789n, 1n]],
    ['balance', { kind: 'decimal', precision: 4, scale: -2 }, [12n, null]],
    ['day', 'date32', [-1, null]],
    ['midnight', 'date64', [-86400000n, null]],
    ['clock', { kind: 'time', unit: 'ns' }, [123000n, null]],
    ['second', { kind: 'timestamp', unit: 's' }, [-1n, null]],
    ['millis', { kind: 'timestamp', unit: 'ms' }, [-1n, null]],
    ['wall', { kind: 'timestamp', unit: 'ns' }, [-1n, null]],
    ['instant', { kind: 'timestamp', unit: 'ns', timezone: 'Asia/Tokyo' }, [1n, null]],
    ['utc', { kind: 'timestamp', unit: 'ms', timezone: 'UTC' }, [-1n, null]],
  );
  const first = await lake.createTableFromArrow('ledger', input);
  const rows = await lake.read('ledger');
  assert.deepEqual(rows[0], {
    amount: '-12345678901234567890123456789.123456789', balance: '1200', day: -1, midnight: -1,
    clock: 123n, second: -1000000n, millis: -1000n, wall: -1n, instant: 1n, utc: -1000n,
  });
  assert.equal(rows[1].amount, '0.000000001');
  assert.equal(rows[1].wall, null);
  assert.deepEqual((await lake.getTable('ledger')).columns.map(c => c.type), [
    'decimal(38,9)', 'decimal(6,0)', 'date', 'date', 'time', 'timestamp_s', 'timestamp_ms',
    'timestamp_ns', 'timestamptz_ns', 'timestamptz',
  ]);
  await lake.appendArrow('ledger', input, { inline: true });
  assert.deepEqual(await lake.read('ledger', { snapshot: first.id }), rows);
  assert.deepEqual(await lake.read('ledger'), [...rows, ...rows]);
});

test('lossy Arrow conversions fail before publication', async t => {
  const lake = await fixture(t);
  const first = await lake.createTableFromArrow('items', batch(['id', 'int64', [1n]]));
  for (const [type, value, error] of [
    ['date64', -1n, /midnight/],
    ['date32', 2147483647, /infinity/],
    [{ kind: 'time', unit: 'ns' }, 1001n, /microsecond/],
    [{ kind: 'timestamp', unit: 's' }, 9223372036855n, /range/],
    [{ kind: 'timestamp', unit: 'ns' }, (1n << 63n) - 1n, /infinity/],
    [{ kind: 'decimal', precision: 39, scale: 0 }, 1n, /decimal/],
    [{ kind: 'decimal', precision: 3, scale: 2 }, -1000n, /precision/],
    [{ kind: 'decimal', precision: 3, scale: 2 }, 1.2, /bigint/],
  ]) {
    await assert.rejects(lake.appendArrow('items', batch(['id', type, [value]])), error);
  }
  assert.deepEqual(await lake.read('items'), [{ id: 1n }]);
  assert.equal((await lake.currentSnapshot()).id, first.id);
});

test('vector units must agree with the field even when both map to timestamptz', async t => {
  const lake = await fixture(t);
  const input = batch(['at', { kind: 'timestamp', unit: 'ms', timezone: 'UTC' }, [1n]]);
  input.schema.fields[0].type = { kind: 'timestamp', unit: 's', timezone: 'UTC' };
  await assert.rejects(lake.createTableFromArrow('times', input), /vector does not match/);
});

test('Apache Arrow JS dates, decimal words and sliced timestamp chunks preserve exact units', async t => {
  const lake = await fixture(t);
  const ts = { typeId: 10, unit: 3, timezone: 'UTC' };
  const n = 1700000000000000000n;
  const input = batch(
    ['at', ts, [1700000000000, null, 1700000000000]],
    ['date', { typeId: 8, unit: 0 }, [-86400000, null, 0]],
    ['time', { typeId: 9, unit: 1 }, [1, null, 1000]],
    ['amount', { typeId: 7, precision: 20, scale: 2, bitWidth: 128 },
      [Uint32Array.of(0xffffffff, 0xffffffff, 0xffffffff, 0xffffffff), null, Uint32Array.of(1, 1, 0, 0)]],
  );
  const read = input.getChildAt;
  const chunks = [
    { offset: 1, length: 1, values: BigInt64Array.of(0n, n + 1n).subarray(1) },
    { offset: 0, length: 0, values: BigInt64Array.of() },
    { offset: 0, length: 2, getValid: i => i === 1, values: BigInt64Array.of(0n, n + 2n) },
  ];
  input.getChildAt = i => i === 0 ? { ...read(i), data: chunks } : read(i);
  const first = await lake.createTableFromArrow('samples', input);
  assert.deepEqual(await lake.read('samples'), [
    { at: n + 1n, date: -1, time: 1000n, amount: '-0.01' },
    { at: null, date: null, time: null, amount: null },
    { at: n + 2n, date: 0, time: 1000000n, amount: '42949672.97' },
  ]);
  await assert.rejects(lake.appendArrow('samples', batch(['at', ts, [1700000000000]])), /timestamp buffer/);
  assert.equal((await lake.currentSnapshot()).id, first.id);
});

test('dictionary timestamps distinguish null indices and null values across slices', async t => {
  const lake = await fixture(t);
  const ts = { typeId: 10, unit: 3, timezone: 'UTC' };
  const type = { typeId: -1, dictionary: ts };
  const n = 1700000000000000000n;
  const dictionary = {
    type: ts, length: 4, get: () => assert.fail('lossy getter'),
    data: [
      { length: 1, values: BigInt64Array.of(n + 1n), getValid: () => true },
      { length: 0, values: BigInt64Array.of() },
      { length: 2, values: BigInt64Array.of(n + 2n, 0n), getValid: i => i === 0 },
      { length: 1, values: BigInt64Array.of(0n), getValid: () => assert.fail('unused dictionary value') },
    ],
  };
  const input = batch(['at', type, [0, 0, 0, 0, 0]]);
  const data = [
    { dictionary, length: 2, values: Int16Array.of(1, 0), getValid: () => true },
    { dictionary, length: 3, values: Int16Array.of(42, 2, 1), getValid: i => i !== 0 },
  ];
  input.getChildAt = () => ({ type, length: 5, get: () => assert.fail('lossy getter'), data });
  const first = await lake.createTableFromArrow('samples', input);
  assert.deepEqual((await lake.read('samples')).map(row => row.at), [n + 2n, n + 1n, null, null, n + 2n]);
  data[0].values[0] = 4;
  await assert.rejects(lake.appendArrow('samples', input), /dictionary index/);
  assert.equal((await lake.currentSnapshot()).id, first.id);
});
