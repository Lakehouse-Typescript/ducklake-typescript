import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import { DuckLake, SQLiteCatalog } from 'ducklake-typescript';

async function fixture(t, encoding) {
  const directory = await mkdtemp(join(tmpdir(), 'ducklake-text-'));
  const catalog = new SQLiteCatalog(':memory:');
  t.after(async () => {
    await catalog.close();
    await rm(directory, { recursive: true });
  });
  await catalog.transaction('write', sql => sql.run("PRAGMA encoding = '" + encoding + "'"));
  const lake = await DuckLake.open({ catalog, dataPath: directory });
  const [actual] = await catalog.transaction('read', sql => sql.all('PRAGMA encoding'));
  assert.equal(actual.encoding, encoding);
  return { catalog, lake };
}

for (const encoding of ['UTF-8', 'UTF-16le', 'UTF-16be']) {
  test(encoding + ' SQLite file pruning and table statistics retain complete text bounds', async t => {
    const { catalog, lake } = await fixture(t, encoding);
    await lake.createTable('items', [{ name: 'label', type: 'varchar' }]);
    const low = 'a\0b';
    const high = '\ufeffc\0"\\😀';
    const rows = [{ label: low }, { label: high }];
    const snapshot = await lake.append('items', rows);
    // The TypeScript writer leaves these bounds unknown. DuckDB records exact
    // file bounds, and a catalog can also supply them at the table level.
    assert.deepEqual(await lake.read('items', { where: rows[0] }), [rows[0]]);
    await catalog.transaction('write', async sql => {
      for (const scope of ['file', 'table']) {
        await sql.run('UPDATE ducklake_' + scope + '_column_stats SET min_value = ?, max_value = ?, ' +
          'min_is_exact = 1, max_is_exact = 1', low, high);
      }
    });
    for (const where of rows) {
      assert.equal((await lake.planFiles('items', { where })).length, 1);
      assert.deepEqual(await lake.read('items', { where }), [where]);
    }
    for (const label of ['a\0a', high + 'z', null]) {
      assert.deepEqual(await lake.planFiles('items', { where: { label } }), []);
    }
    await lake.append('items', [{ label: 'middle' }]);
    await lake.append('items', [{ label: null }], { inline: true });
    const [bounds] = await catalog.transaction('read', sql => sql.all(
      'SELECT min_value = ? AS lo, max_value = ? AS hi, min_is_exact, max_is_exact, contains_null ' +
      'FROM ducklake_table_column_stats', low, high));
    assert.deepEqual({ ...bounds }, { lo: 1, hi: 1, min_is_exact: 1, max_is_exact: 1, contains_null: 1 });
    assert.deepEqual(await lake.read('items', { where: rows[1], snapshot: snapshot.id }), [rows[1]]);
  });

  test(encoding + ' SQLite inline text and JSON preserve NULs, BOMs, quotes and nulls', async t => {
    const { lake } = await fixture(t, encoding);
    await lake.createTable('items', [{ name: 'label', type: 'varchar' }, { name: 'details', type: 'json' }]);
    const rows = [
      { label: '\ufeffa\0"\\😀', details: '{"name":"😀\\u0000"}' },
      { label: 'null', details: 'null' },
      { label: '', details: '"text"' },
      { label: null, details: null },
    ];
    await lake.append('items', rows, { inline: true });
    assert.deepEqual(await lake.read('items'), rows);
    for (const where of rows) assert.deepEqual(await lake.read('items', { where }), [where]);
  });
}
