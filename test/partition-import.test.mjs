import assert from 'node:assert/strict';
import test from 'node:test';
import { writeParquet } from 'parquet-typescript';
import { DuckLake } from 'ducklake-typescript';

test('registration checks each typed partition key against file contents and preserves prior imports', async t => {
  const files = new Map();
  const storage = { async read(path) { return files.get(path); }, write: assert.fail, remove: assert.fail };
  const lake = await DuckLake.open({ catalog: ':memory:', dataPath: 'memory://lake/', storage });
  t.after(() => lake.close());
  const schema = [
    { name: 'tenant', type: 'long' }, { name: 'price', type: 'decimal(22,2)' },
    { name: 'region', type: 'string' }, { name: 'created', type: 'timestamp' },
  ];
  await lake.createTable('orders', [
    { name: 'tenant', type: 'int64' }, { name: 'price', type: 'decimal(22,2)' },
    { name: 'region', type: 'varchar' }, { name: 'created', type: 'timestamp' },
  ], { partitionBy: ['tenant', 'price', 'region', { column: 'created', transform: 'epoch_month' }] });

  const first = { tenant: 9007199254740992n, price: '9007199254740992.00', region: '', created: -1n };
  const original = [first, { ...first, created: -2n }];
  const path = 'memory://exports/region=west/previous.parquet';
  files.set(path, writeParquet(schema, original));
  const snapshot = await lake.addFiles('orders', [path]);
  const plan = await lake.planFiles('orders');
  const stats = await lake.stats('orders');
  assert.deepEqual(plan[0].partitionValues, ['9007199254740992', '9007199254740992.00', '', '-1']);

  // Adjacent large IDs and decimal amounts coincide if converted to JS numbers.
  const changes = [{ tenant: first.tenant + 1n }, { price: '9007199254740992.01' }, { region: null }, { created: 0n }];
  for (const [i, change] of changes.entries()) {
    const mixed = 'memory://exports/mixed-' + i + '.parquet';
    files.set(mixed, writeParquet(schema, [first, { ...first, ...change }]));
    const column = Object.keys(change)[0];
    const transform = column === 'created' ? 'epoch_month' : 'identity';
    await assert.rejects(lake.addFiles('orders', [mixed]), {
      message: `Parquet file spans multiple partitions: ${mixed} (row 2, column "${column}", transform ${transform})`,
    });
  }
  const missing = 'memory://exports/region=east/missing.parquet';
  const { tenant, price, created } = first;
  files.set(missing, writeParquet(schema.filter(field => field.name !== 'region'), [{ tenant, price, created }]));
  await assert.rejects(lake.addFiles('orders', [missing]), /Missing Parquet columns/);
  assert.deepEqual(await lake.currentSnapshot(), snapshot);
  assert.deepEqual(await lake.stats('orders'), stats);
  assert.deepEqual(await lake.planFiles('orders'), plan);
  assert.deepEqual(await lake.read('orders'), original);
});
