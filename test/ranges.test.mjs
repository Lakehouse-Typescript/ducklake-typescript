import assert from 'node:assert/strict';
import test from 'node:test';
import { writeParquet, readParquetLayout } from 'parquet-typescript';
import { DuckLake, ObjectFileStore, SQLiteCatalog } from 'ducklake-typescript';

function remote() {
  const files = new Map(), reads = [], opened = [], closed = [];
  const operator = {
    async read(key) { return files.get(key); },
    async write(key, bytes, options) {
      assert.equal(options.ifNotExists, true);
      assert.ok(!files.has(key));
      files.set(key, bytes);
    },
    async delete(key) { files.delete(key); },
    async openRangeSource(key) {
      opened.push(key);
      const bytes = files.get(key);
      return {
        size: bytes.length,
        async readRange(offset, length, signal) {
          signal?.throwIfAborted();
          reads.push({ key, offset, length });
          return bytes.subarray(offset, offset + length);
        },
        async close() { closed.push(key); },
      };
    },
  };
  const storage = new ObjectFileStore('s3://test/', operator);
  return { files, reads, opened, closed, operator, storage };
}

const fields = [{ name: 'id', type: 'int32' }, { name: 'label', type: 'varchar' }];

async function fixture(t, storage = remote().storage) {
  const lake = await DuckLake.open({ catalog: ':memory:', dataPath: 's3://test/lake/', storage });
  t.after(() => lake.close());
  await lake.createTable('events', fields);
  return lake;
}

test('a range-backed projection and limit skip unselected data and later row groups', async t => {
  const { storage, reads, files, opened, closed, operator } = remote();
  const lake = await fixture(t, storage);
  const rows = Array.from({ length: 12000 }, (_, id) => ({ id, label: 'event ' + id + 'x'.repeat(100) }));
  const bytes = writeParquet([{ name: 'id', type: 'int' }, { name: 'label', type: 'string' }], rows,
    { compression: 'uncompressed', rowGroupSizeBytes: 65536 });
  files.set('import.parquet', bytes);
  const { metadata } = await readParquetLayout(bytes);
  assert.ok(metadata.row_groups.length > 3);
  operator.read = async () => assert.fail('whole object read');
  await lake.addFiles('events', ['s3://test/import.parquet']);
  assert.deepEqual(opened.splice(0), ['import.parquet']);
  assert.deepEqual(closed.splice(0), ['import.parquet']);
  assert.ok(reads.length > 1 && reads.every(part => part.length < bytes.length));
  reads.length = 0;
  await lake.renameColumn('events', 'id', 'key');
  const preview = await lake.read('events', { columns: ['key'], limit: 1, readLimits: { rowGroupBytes: 32000 } });
  assert.deepEqual(preview, [{ key: 0 }]);
  assert.deepEqual(opened, ['import.parquet']);
  assert.deepEqual(closed, opened);
  assert.ok(reads.reduce((sum, part) => sum + part.length, 0) < bytes.length / 10);
  const second = metadata.row_groups[1].columns[0].meta_data;
  const offset = Number(second.dictionary_page_offset ?? second.data_page_offset);
  assert.ok(!reads.some(r => r.offset <= offset && offset < r.offset + r.length));
  await assert.rejects(lake.read('events', { limit: 1, readLimits: { rowGroupBytes: 32 } }), /rowGroupBytes/);
  assert.deepEqual(closed, opened);
  assert.deepEqual(await lake.read('events', { columns: ['key'], where: { label: rows[2000].label }, limit: 1 }),
    [{ key: 2000 }]);
  assert.deepEqual(await lake.read('events', { columns: [], limit: 2 }), [{}, {}]);
  assert.deepEqual(closed, opened);
});

test('registration validates later row groups and rolls back every file on failure', async t => {
  const { storage, files, opened, closed, operator } = remote();
  operator.read = async () => assert.fail('whole object read');
  const lake = await fixture(t, storage);
  const before = await lake.createTable('items', [{ name: 'id', type: 'int32', nullable: false }]);
  const schema = [{ name: 'ID', type: 'int' }];
  const options = { rowGroupSizeBytes: 4096, columnEncodings: { ID: 'plain' }, compression: 'uncompressed' };
  const rows = Array.from({ length: 5000 }, (_, ID) => ({ ID }));
  files.set('first', writeParquet(schema, rows.slice(0, 2)));
  const bad = writeParquet(schema, [...rows, { ID: null }], options);
  assert.ok((await readParquetLayout(bad)).metadata.row_groups.length > 1);
  files.set('second', bad);
  const paths = ['s3://test/first', 's3://test/second'];
  await assert.rejects(lake.addFiles('items', paths), /Unexpected null for id/);
  assert.deepEqual(opened, ['first', 'second']);
  assert.deepEqual(closed, opened);
  assert.deepEqual(await lake.currentSnapshot(), before);
  assert.deepEqual(await lake.planFiles('items'), []);
  assert.deepEqual([...files.keys()], ['first', 'second']);
  files.set('second', writeParquet(schema, rows, options));
  await lake.transaction(tx => tx.addFiles('items', paths, { readLimits: { rowGroupBytes: 65536 } }));
  const registered = await lake.planFiles('items');
  assert.deepEqual(registered.map(file => file.recordCount), [2, rows.length]);
  assert.deepEqual(registered.map(file => file.sizeBytes), [...files.values()].map(bytes => bytes.length));
  assert.deepEqual(registered.map(file => file.mapping.ID), [1, 1]);
  assert.deepEqual((await lake.planFiles('items', { where: { id: 4999 } })).map(f => f.path), [paths[1]]);
  assert.deepEqual(await lake.read('items', { where: { id: 4999 } }), [{ id: 4999 }]);
  assert.deepEqual(closed, opened);
});

test('partition checks cover every row group in the same range scan and roll back the entire import', async t => {
  const { storage, files, opened, closed, reads, operator } = remote();
  operator.read = async () => assert.fail('whole object read');
  const lake = await fixture(t, storage);
  const before = await lake.setPartitioning('events', ['label']);
  const schema = [{ name: 'id', type: 'int' }, { name: 'label', type: 'string' }];
  const options = { rowGroupSizeBytes: 4096, columnEncodings: { id: 'plain' }, compression: 'uncompressed' };
  const rows = Array.from({ length: 5000 }, (_, id) => ({ id, label: 'north' }));
  const paths = ['s3://test/first', 's3://test/second'];
  const first = writeParquet(schema, [{ id: -1, label: null }]);
  const mixed = writeParquet(schema, [...rows, { id: 5000, label: null }], options);
  assert.ok((await readParquetLayout(mixed)).metadata.row_groups.length > 1);
  files.set('first', first);
  files.set('second', mixed);
  await assert.rejects(lake.addFiles('events', paths), {
    message: 'Parquet file spans multiple partitions: s3://test/second (row 5001, column "label", transform identity)',
  });
  assert.deepEqual(await lake.currentSnapshot(), before);
  assert.deepEqual(await lake.planFiles('events'), []);
  assert.deepEqual(await lake.stats('events'), { recordCount: 0, nextRowId: 0, fileSizeBytes: 0 });
  assert.deepEqual(opened, ['first', 'second']);
  assert.deepEqual(closed, opened);
  assert.deepEqual([...files], [['first', first], ['second', mixed]]);

  files.set('second', writeParquet(schema, rows, options));
  reads.length = 0;
  await lake.addFiles('events', paths);
  assert.deepEqual(opened, ['first', 'second', 'first', 'second']);
  assert.deepEqual(closed, opened);
  assert.deepEqual((await lake.planFiles('events')).map(f => f.partitionValues), [[null], ['north']]);
  const partitionedReads = reads.splice(0);
  await lake.createTable('flat', fields);
  await lake.addFiles('flat', paths);
  assert.deepEqual(reads, partitionedReads);
});

test('partition validation compares every transform and applies the same text rules as append', async t => {
  const { storage, files } = remote();
  const lake = await fixture(t, storage);
  const before = await lake.createTable('visits', [{ name: 'city', type: 'varchar' }, { name: 'day', type: 'date' }],
    { partitionBy: ['city', { column: 'day', transform: 'year' }, { column: 'day', transform: 'month' }] });
  const source = [{ name: 'city', type: 'string' }, { name: 'day', type: 'date' }];
  const add = rows => {
    files.set('visits', writeParquet(source, rows));
    return lake.addFiles('visits', ['s3://test/visits']);
  };
  await assert.rejects(add([{ city: 'Oslo', day: 30 }, { city: 'Oslo', day: 31 }]), /multiple partitions/);
  await assert.rejects(add([{ city: null, day: 0 }, { city: '', day: 0 }]), /multiple partitions/);
  const invalid = [{ city: 'Oslo\0', day: 0 }];
  await assert.rejects(add(invalid), /partition value cannot contain NUL/);
  await assert.rejects(lake.append('visits', invalid), /partition value cannot contain NUL/);
  assert.deepEqual(await lake.currentSnapshot(), before);
});

test('imports honor read budgets, cancellation and size validation while releasing each source', async t => {
  const { storage, files, opened, closed, operator } = remote();
  const lake = await fixture(t, storage);
  const path = 's3://test/file';
  files.set('file', writeParquet([{ name: 'id', type: 'int' }, { name: 'label', type: 'string' }],
    [{ id: 1, label: 'a' }, { id: 2, label: 'b' }]));
  const initial = await lake.currentSnapshot();
  await assert.rejects(lake.addFiles('events', [path], { readLimits: { rowGroupBytes: 1 } }), /rowGroupBytes/);
  const open = operator.openRangeSource;
  operator.openRangeSource = async key => ({ ...await open(key), size: -1 });
  await assert.rejects(lake.addFiles('events', [path]), /Invalid.*size/);
  const controller = new AbortController();
  operator.openRangeSource = async key => {
    const source = await open(key);
    return { ...source, async readRange(offset, length, signal) {
      const result = await source.readRange(offset, length, signal);
      controller.abort();
      return result;
    } };
  };
  await assert.rejects(lake.addFiles('events', [path], { signal: controller.signal }), { name: 'AbortError' });
  assert.deepEqual(opened, ['file', 'file', 'file']);
  assert.deepEqual(closed, opened);
  assert.deepEqual(await lake.currentSnapshot(), initial);
  assert.deepEqual(await lake.planFiles('events'), []);
  assert.ok(files.has('file'));
});

test('imports use one full read when a custom store can only report size through read()', async t => {
  const bytes = writeParquet([{ name: 'label', type: 'string' }, { name: 'id', type: 'int' }],
    [{ id: 7, label: null }, { id: 3, label: 'last' }]);
  let reads = 0;
  const lake = await fixture(t, {
    async read() { reads++; return bytes; },
    async readRange(path, offset, length) { return bytes.subarray(offset, offset + length); },
    write: assert.fail, remove: assert.fail,
  });
  await lake.addFiles('events', ['s3://test/file']);
  assert.deepEqual(await lake.read('events'), [{ id: 7, label: null }, { id: 3, label: 'last' }]);
  assert.deepEqual(await lake.planFiles('events', { where: { id: 2 } }), []);
  assert.equal(reads, 1);
});

test('streaming deletes, updates and snapshots preserve physical positions and close both readers', async t => {
  const { storage, opened, closed, operator } = remote();
  operator.read = async () => assert.fail('whole object read');
  const lake = await fixture(t, storage);
  const values = Array.from({ length: 12 }, (_, id) => ({ id, label: String(id) }));
  const first = await lake.append('events', values);
  await lake.delete('events', row => row.id % 2 === 0);
  const current = await lake.update('events', row => row.id === 1, () => ({ label: 'updated' }));
  await lake.delete('events', row => row.id === 5);
  const stream = lake.scan('events', { columns: ['id'] });
  assert.deepEqual((await stream.next()).value, { id: 3 });
  await stream.return();
  assert.deepEqual([...closed].sort(), [...opened].sort());
  assert.deepEqual(await lake.read('events', { columns: ['id'], limit: 2 }), [{ id: 3 }, { id: 7 }]);
  assert.deepEqual(await lake.read('events', { snapshot: first.id }), values);
  assert.deepEqual((await lake.read('events', { snapshot: current.id })).map(r => r.id), [3, 5, 7, 9, 11, 1]);
  assert.deepEqual(await lake.read('events', { where: { id: 1 } }), [{ id: 1, label: 'updated' }]);
  assert.deepEqual([...closed].sort(), [...opened].sort());
  const before = opened.length;
  assert.deepEqual(await lake.read('events', { limit: 0 }), []);
  assert.equal(opened.length, before);
});

test('cancellation and invalid object reads fail safely and release pinned objects', async t => {
  const { storage, opened, closed, operator } = remote();
  const lake = await fixture(t, storage);
  await lake.append('events', [{ id: 1 }, { id: 2 }]);
  const controller = new AbortController();
  const stream = lake.scan('events', { signal: controller.signal });
  assert.equal((await stream.next()).value.id, 1);
  controller.abort();
  await assert.rejects(stream.next(), { name: 'AbortError' });
  assert.deepEqual(closed, opened);
  const open = operator.openRangeSource;
  operator.openRangeSource = async key => ({ ...await open(key), size: 1 });
  await assert.rejects(lake.read('events'), /size differs/);
  assert.deepEqual(closed, opened);
  operator.openRangeSource = async key => ({ ...await open(key), async readRange() { return new Uint8Array(); } });
  await assert.rejects(lake.read('events'), /range length/);
  assert.deepEqual(closed, opened);
  await assert.rejects(storage.remove('s3://test2/f'), /Invalid object path/);
});

test('an immutable store can serve direct ranges without a separate stat operation', async t => {
  const data = new Map();
  const lake = await fixture(t, {
    async read() { assert.fail('full read'); },
    async write(path, bytes) { data.set(path, bytes); },
    async remove(path) { data.delete(path); },
    async readRange(path, offset, length) { return data.get(path).subarray(offset, offset + length); },
  });
  await lake.append('events', [{ id: 3, label: 'original' }]);
  assert.deepEqual(await lake.read('events', { columns: ['id'] }), [{ id: 3 }]);
});

test('inline pagination keeps a pinned snapshot while other writes complete', async t => {
  const lake = await fixture(t);
  const rows = Array.from({ length: 1050 }, (_, id) => ({ id, label: 'row ' + id }));
  await lake.append('events', rows, { inline: true });
  const stream = lake.scan('events');
  assert.deepEqual((await stream.next()).value, rows[0]);
  await lake.delete('events', row => row.id >= 512 && row.id < 1030);
  await lake.append('events', [{ id: 1200 }], { inline: true });
  assert.deepEqual(await Array.fromAsync(stream), rows.slice(1));
  assert.equal((await lake.read('events')).length, 533);
});

test('inline positions page on demand and merge with Parquet deletes by physical position', async t => {
  const pages = [];
  class ObservedCatalog extends SQLiteCatalog {
    transaction(mode, work) {
      return super.transaction(mode, sql => {
        const all = sql.all.bind(sql);
        sql.all = async (query, ...params) => {
          const result = await all(query, ...params);
          if (query.includes('SELECT row_id FROM "ducklake_inlined_delete_')) pages.push(result.length);
          return result;
        };
        return work(sql);
      });
    }
  }
  const catalog = new ObservedCatalog(':memory:');
  const lake = await DuckLake.open({ catalog, dataPath: 's3://test/lake/', storage: remote().storage });
  t.after(() => lake.close());
  await lake.createTable('events', fields);
  const original = await lake.append('events', Array.from({ length: 1200 }, (_, id) => ({ id })));
  const deleted = await lake.delete('events', row => row.id === 2 || row.id === 1199);
  const [file] = await lake.planFiles('events');
  const { id } = await lake.getTable('events');
  await catalog.transaction('write', async sql => {
    await sql.run(`CREATE TABLE ducklake_inlined_delete_${id} (file_id INTEGER, row_id INTEGER, begin_snapshot INTEGER)`);
    await sql.run(`WITH RECURSIVE positions(i) AS (VALUES(1100) UNION ALL SELECT i-1 FROM positions WHERE i>0)
      INSERT INTO ducklake_inlined_delete_${id} SELECT ?, i, ? FROM positions WHERE i<>1 AND i<>2`, file.id, deleted.id);
  });
  assert.equal((await lake.planFiles('events'))[0].inlineDeletes.length, 1099);
  assert.deepEqual(await lake.read('events', { columns: ['id'], limit: 1 }), [{ id: 1 }]);
  assert.deepEqual(pages.splice(0), [512]);
  const actual = await lake.read('events', { columns: ['id'] });
  assert.deepEqual(actual.map(row => row.id), [1, ...Array.from({ length: 98 }, (_, i) => i + 1101)]);
  assert.deepEqual(pages.splice(0), [512, 512, 75]);
  assert.equal((await lake.read('events', { snapshot: original.id })).length, 1200);
  assert.deepEqual(pages, []);
  await lake.update('events', row => row.id <= 1, () => ({ label: 'kept' }));
  assert.deepEqual(await lake.read('events', { where: { label: 'kept' } }), [{ id: 1, label: 'kept' }]);
});

test('pinned tables bind schema and snapshot once, deferring range I/O until each scan', async t => {
  const { storage, opened, closed } = remote();
  const lake = await fixture(t, storage);
  await lake.append('events', [{ id: 1, label: 'Oslo' }, { id: 2, label: 'Tokyo' }]);
  const commit = await lake.append('events', [{ id: 3, label: null }], { inline: true });
  const pinned = await lake.pinTable('events');
  assert.equal(pinned.snapshotId, commit.id);
  assert.deepEqual(pinned.columns.map(f => f.name), ['id', 'label']);
  assert.throws(() => { pinned.columns[0].name = 'renamed'; }, TypeError);
  assert.deepEqual(opened, []);
  const byId = (a, b) => a.id - b.id;
  const limited = await Array.fromAsync(pinned.scan({ columns: ['id'], limit: 1 }));
  assert.deepEqual(limited, [{ id: 1 }]);
  assert.deepEqual(closed, opened);
  assert.equal(opened.length, 1);
  await lake.delete('events', row => row.id === 2);
  await lake.renameColumn('events', 'label', 'city');
  await lake.renameTable('events', 'places');
  await lake.createTable('events', fields);
  const current = await lake.pinTable('events');
  assert.notEqual(current.tableId, pinned.tableId);
  assert.deepEqual(await current.read(), []);
  const all = await Array.fromAsync(pinned);
  assert.deepEqual(all.sort(byId), [{ id: 1, label: 'Oslo' }, { id: 2, label: 'Tokyo' }, { id: 3, label: null }]);
  // An accidental JavaScript override must keep the schema and the data together.
  assert.deepEqual(await pinned.read({ snapshot: current.snapshotId, columns: ['label'], where: { id: 2 } }),
    [{ label: 'Tokyo' }]);
  const old = await lake.pinTable('events', { snapshot: commit.id });
  assert.deepEqual((await old.read()).sort(byId), all);
  const renamed = await lake.pinTable('places');
  assert.deepEqual((await renamed.read()).sort(byId), [{ id: 1, city: 'Oslo' }, { id: 3, city: null }]);
  const controller = new AbortController();
  const cursor = pinned.scan({ signal: controller.signal });
  assert.equal((await cursor.next()).value.id, 1);
  controller.abort(new Error('cancel report'));
  await assert.rejects(cursor.next(), /cancel report/);
  assert.deepEqual(closed, opened);
  assert.deepEqual(await pinned.read({ columns: [], limit: 2 }), [{}, {}]);
  assert.deepEqual(closed, opened);
});
