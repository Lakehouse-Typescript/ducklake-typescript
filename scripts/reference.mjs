import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { writeParquet } from 'parquet-typescript';
import { DuckLake } from '../dist/index.js';

function reference(...args) {
  const script = fileURLToPath(new URL('./reference.py', import.meta.url));
  return JSON.parse(execFileSync(process.env.PYTHON || 'python3', [script, ...args], {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'inherit'],
  }));
}

const byId = (a, b) => a.id - b.id;

async function roundtrip(catalog) {
  const original = [{ id: 1, name: 'one' }, { id: 2, name: 'two' }, { id: 3, name: null }];
  const current = [{ id: 2, label: 'two', region: 'east' }, { id: 3, label: null, region: 'east' }];
  const lake = await DuckLake.open({ catalog, dataPath: catalog + '.files' });
  let snapshot;
  try {
    await lake.createTable('orders', [
      { name: 'id', type: 'int32', nullable: false },
      { name: 'name', type: 'varchar' },
    ]);
    snapshot = await lake.append('orders', original);
    await lake.renameColumn('orders', 'name', 'label');
    await lake.addColumn('orders', { name: 'region', type: 'varchar', default: 'east' });
    await lake.delete('orders', (row) => row.id === 1);
  } finally {
    await lake.close();
  }

  const result = reference('roundtrip', catalog, String(snapshot.id));
  assert.deepEqual(result.before, original);
  assert.deepEqual(result.current, current);
  assert.deepEqual(result.after, [...current, { id: 4, label: 'four', region: 'east' }]);
  const reopened = await DuckLake.open({ catalog });
  try {
    assert.deepEqual((await reopened.read('orders')).sort(byId), result.after);
    assert.deepEqual((await reopened.read('orders', { snapshot: snapshot.id })).sort(byId), original);
  } finally {
    await reopened.close();
  }
  console.log('DuckDB read both TypeScript snapshots and appended a row with the evolved default.');
}

async function readReference(catalog) {
  const history = reference('create', catalog);
  assert.equal(history.length, 8);
  const lake = await DuckLake.open({ catalog });
  try {
    for (const [index, expected] of history.entries()) {
      const snapshot = index + 1;
      const rows = await lake.read('orders', { snapshot });
      assert.deepEqual(rows.sort(byId), expected, `DuckDB snapshot ${snapshot}`);
    }
    assert.deepEqual((await lake.read('orders')).sort(byId), history.at(-1));
    // Row 9 already has a SQL tombstone. Row 8 lives in the same Parquet file.
    await lake.delete('orders', row => row.id === 8);
    await lake.append('orders', [{ id: 11, label: 'eleven' }], { inline: true });
    await lake.update('orders', row => row.id === 7, () => ({ region: 'north' }));
  } finally {
    await lake.close();
  }
  const after = reference('mixed', catalog);
  assert.deepEqual(after.slice(0, history.length), history);
  assert.deepEqual(after.at(-1), [
    ...history.at(-1).filter(row => row.id !== 8).map(row => row.id === 7 ? { ...row, region: 'north' } : row),
    { id: 11, label: 'eleven', region: 'east' },
  ]);
  console.log('TypeScript matched all eight DuckDB snapshots and DuckDB verified subsequent mutations.');
}

async function partitioned(catalog) {
  const table = 'sales.orders';
  const input = ['east', 'east', 'east', 'east', 'west', null].map((region, index) => ({
    id: 9007199254740993n + BigInt(index), region, note: 'order ' + index,
    amount: index === 0 ? '12345678901234567890.12' : `-${index}.75`,
  }));
  const change = { region: 'west', amount: '-98765432109876543210.99' };
  const lake = await DuckLake.open({ catalog });
  try {
    await lake.transaction(async tx => {
      await tx.createSchema('sales');
      await tx.createTable(table, [
        { name: 'id', type: 'int64', nullable: false },
        { name: 'region', type: 'varchar' },
        { name: 'amount', type: 'decimal(22,2)' },
        { name: 'note', type: 'varchar' },
      ], { partitionBy: ['region'] });
      await tx.createTable('sales.batches', [{ name: 'id', type: 'int32' }]);
      await tx.append(table, input);
      await tx.append('sales.batches', [{ id: 7 }]);
    }, { author: 'Ada', message: 'Load batch 7' });
    assert.equal((await lake.planFiles(table)).length, 3);
    await lake.delete(table, row => row.id === input[1].id);
    await lake.delete(table, row => row.id === input[3].id);
    await lake.update(table, row => row.id === input[2].id, () => change);
    await lake.renameColumn(table, 'note', 'memo');
    await lake.dropColumn(table, 'memo');
    await lake.addColumn(table, { name: 'note', type: 'varchar', default: 'fresh' });
  } finally {
    await lake.close();
  }

  const result = reference('partitioned', catalog);
  assert.deepEqual(result.batch, [{ id: 7 }]);
  assert.deepEqual(result.commit, ['Ada', 'Load batch 7']);
  const original = input.map((row, rowid) => ({ ...row, id: String(row.id), rowid }));
  const first = original.filter(row => row.rowid !== 1);
  const second = first.filter(row => row.rowid !== 3);
  const moved = second.map(row => row.rowid === 2 ? { ...row, ...change } : row);
  const renamed = moved.map(({ note, ...row }) => ({ ...row, memo: note }));
  const dropped = moved.map(({ note, ...row }) => row);
  const current = dropped.map(row => ({ ...row, note: 'fresh' }));
  const expected = [original, first, second, moved, renamed, dropped, current];
  assert.equal(result.history.length, expected.length);
  for (const [i, rows] of expected.entries()) {
    assert.deepEqual(result.history[i], rows, `Partitioned snapshot ${i + 1}`);
  }
  assert.deepEqual(result.regions, [['east', 1], ['west', 2], [null, 1]]);
  assert.deepEqual(result.west, current.filter(row => row.region === 'west'));
  console.log('DuckDB verified partition moves, stable row IDs, exact decimals and column history.');
}

async function mixedStorage(catalog) {
  const external = catalog + '.parquet';
  await writeFile(external, writeParquet(
    [{ name: 'NAME', type: 'string' }, { name: 'ID', type: 'int' }],
    [{ ID: 1, NAME: 'from file' }, { ID: 2, NAME: 'second' }],
  ));
  const lake = await DuckLake.open(catalog);
  try {
    await lake.transaction(async tx => {
      await tx.createTable('orders', [
        { name: 'id', type: 'int32', nullable: false },
        { name: 'name', type: 'varchar' },
      ]);
      await tx.addFiles('orders', [external]);
      await tx.append('orders', [{ id: 3, name: 'inline' }, { id: 4, name: null }], { inline: true });
    });
    await lake.renameColumn('orders', 'name', 'label');
    await lake.addColumn('orders', { name: 'source', type: 'varchar', default: 'old' });
    await lake.append('orders', [{ id: 5, label: 'new', source: 'SQL' }], { inline: true });
    await lake.delete('orders', row => row.id === 2 || row.id === 4);
    await lake.update('orders', row => row.id === 3, () => ({ label: 'updated' }));
  } finally {
    await lake.close();
  }
  const history = reference('mixed', catalog);
  assert.equal(history.length, 6);
  const reader = await DuckLake.open({ catalog, readOnly: true });
  try {
    for (const [index, expected] of history.entries()) {
      const rows = await reader.read('orders', { snapshot: index + 1 });
      assert.deepEqual(rows.sort(byId), expected, `Mixed storage snapshot ${index + 1}`);
    }
  } finally { await reader.close(); }
  assert.deepEqual(history.at(-1), [
    { id: 1, label: 'from file', source: 'old' },
    { id: 3, label: 'updated', source: 'old' },
    { id: 5, label: 'new', source: 'SQL' },
  ]);
  console.log('DuckDB matched all snapshots of the registered Parquet and SQL inline batches.');
}

async function widenFloat(catalog) {
  const value = reference('float', catalog);
  assert.equal(value, Math.fround(0.1));
  const lake = await DuckLake.open({ catalog });
  try {
    await lake.promoteColumn('samples', 'value', 'float64');
    assert.deepEqual(await lake.read('samples', { where: { value } }), [{ value }]);
    await lake.append('samples', [{ value: 0.1 }]);
    for (const n of [value, 0.1]) {
      assert.deepEqual(await lake.read('samples', { where: { value: n } }), [{ value: n }]);
    }
  } finally { await lake.close(); }
  assert.deepEqual(reference('verify_float', catalog, String(value), '0.1'), [[[value]], [[0.1]]]);
  console.log('DuckDB and TypeScript distinguished FLOAT and DOUBLE values after promotion.');
}

async function calendar(catalog) {
  const before = reference('calendar', catalog);
  const lake = await DuckLake.open({ catalog });
  try {
    const native = (await lake.planFiles('precise')).map(f => f.partitionValues).sort();
    assert.equal(native.length, 3);
    await lake.append('precise', [{ ts: -500n }, { ts: -499n }, { ts: 86_399_999_999_500n }]);
    const combined = (await lake.planFiles('precise')).map(f => f.partitionValues).sort();
    assert.deepEqual(combined, [...native, ...native].sort());
    assert.deepEqual((await lake.getTable('events')).transforms, ['year', 'month', 'day', 'hour']);
    await lake.append('events', [{ id: 3, ts: '2024-03-01 01:00:00' }]);
    await lake.update('events', row => row.id === 1, () => ({ ts: '2024-03-01 00:00:00' }));
    await lake.createTable('epochs', [{ name: 'id', type: 'int32' }, { name: 'ts', type: 'timestamp' }],
      { partitionBy: [{ column: 'ts', transform: 'epoch_month' }] });
    await lake.append('epochs', [{ id: 5, ts: '1969-12-31 23:59:59.999999' }]);
    const external = catalog + '.parquet';
    await writeFile(external, writeParquet([{ name: 'TS', type: 'timestamp' }, { name: 'ID', type: 'int' }],
      [{ ID: 7, TS: -86_400_000_000n }, { ID: 8, TS: -1n }]));
    await lake.addFiles('epochs', [external]);
  } finally { await lake.close(); }
  assert.deepEqual(reference('verify_calendar', catalog, String(before)), [
    [{ id: 1, ts: '2024-02-29 23:59:59.999999' }, { id: 2, ts: null }],
    [{ id: 1, ts: '2024-03-01 00:00:00' }, { id: 2, ts: null }, { id: 3, ts: '2024-03-01 01:00:00' }],
    [{ id: 5, ts: '1969-12-31 23:59:59.999999' }, { id: 6, ts: '1970-01-01 00:00:00' },
      { id: 7, ts: '1969-12-31 00:00:00' }, { id: 8, ts: '1969-12-31 23:59:59.999999' }],
  ]);
  const reopened = await DuckLake.open({ catalog });
  try {
    assert.deepEqual((await reopened.planFiles('epochs')).map(f => f.partitionValues), [['-1'], ['-1'], ['0']]);
  } finally { await reopened.close(); }
  console.log('DuckDB verified a month-boundary update and read both appended and imported epoch partitions.');
}

async function arrowLedger(catalog) {
  const columns = [
    ['amount', { kind: 'decimal', precision: 38, scale: 9 }, [-12345678901234567890123456789123456789n, 1n]],
    ['instant', { kind: 'timestamp', unit: 'ns', timezone: 'Asia/Tokyo' }, [1700000000000000001n, 1700000000000000002n]],
    ['wall', { kind: 'timestamp', unit: 'ms' }, [-1n, null]],
  ];
  const lake = await DuckLake.open({ catalog, dataPath: catalog + '.files' });
  try {
    await lake.createTableFromArrow('ledger', {
      numRows: 2, numCols: columns.length,
      schema: { fields: columns.map(([name, type]) => ({ name, type, nullable: true })) },
      getChildAt(index) {
        const [, type, values] = columns[index];
        return { type, length: values.length, get: row => values[row] };
      },
    });
  } finally {
    await lake.close();
  }
  assert.deepEqual(reference('arrow', catalog), [
    ['-12345678901234567890123456789.123456789', '1700000000000000001', -1000],
    ['0.000000001', '1700000000000000002', null],
  ]);
  console.log('DuckDB distinguished adjacent Arrow nanoseconds and read exact 38-digit decimals.');
}

const directory = await mkdtemp(join(tmpdir(), 'ducklake-reference-'));
try {
  await arrowLedger(join(directory, 'arrow.sqlite'));
  await widenFloat(join(directory, 'float.sqlite'));
  await calendar(join(directory, 'calendar.sqlite'));
  await roundtrip(join(directory, 'typescript.sqlite'));
  await partitioned(join(directory, 'partitioned.sqlite'));
  await readReference(join(directory, 'duckdb.sqlite'));
  await mixedStorage(join(directory, 'mixed.sqlite'));
} finally {
  await rm(directory, { recursive: true, force: true });
}
