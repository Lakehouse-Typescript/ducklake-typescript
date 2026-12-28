import assert from 'node:assert/strict';
import test from 'node:test';
import { readParquet, readParquetLayout } from 'parquet-typescript';
import { parquetWrite } from 'parquet-typescript/internal';
import { decodeData, decodeDeletes, encodeData, encodeDeletes } from '../dist/parquet.js';
import {
  compareValues, formatLiteral, formatStat, normalizeValue, parseLiteral, parseStat, validateType,
} from '../dist/values.js';

function column(id, name, type, initialDefault = null) {
  return { id, name, type, nullable: true, initialDefault, defaultValue: null };
}

test('scalar types round-trip with exact field IDs, physical statistics and SQL literals', async () => {
  const fixtures = [
    ['boolean', true], ['null', null], ['int8', -128], ['int16', -32768], ['int32', -2147483648],
    ['int64', -(2n ** 63n)], ['uint8', 255], ['uint16', 65535], ['uint32', 2 ** 32 - 1],
    ['uint64', 2n ** 64n - 1n], ['float32', 1.2], ['float64', Infinity], ['json', '{"a":1}'],
    ['uuid', '01a2b8e1-9132-718e-bbb1-54b2f1525996'], ['blob', Uint8Array.of(0, 255, 92, 65)],
    ['decimal(9,2)', '1.2'], ['decimal(12,4)', '-2.3456'], ['decimal(38,3)', '-1234567891234567890123456789123.066'],
    ['date', '1968-02-29'], ['time', '12:34:56.999999'], ['timestamp', '1969-12-31 23:59:59.999999'],
    ['timestamptz', '2026-12-27T21:32:00.531234+01:30'], ['timestamp_ns', '2026-12-27 10:00:00.000000001'],
    ['timestamptz_ns', '1970-01-01 00:00:00.000000001+00'], ['varchar', 'NULL'],
    ['timestamp_s', '2026-01-01 00:00:00'], ['timestamp_ms', '2026-01-01 00:00:00.123'],
  ];
  const columns = fixtures.map(([type], i) => column(2 * i + 1, 'c' + i, validateType(type)));
  const row = Object.fromEntries(columns.map(({ name, type }, i) => [name, normalizeValue(type, fixtures[i][1])]));
  const empty = Object.fromEntries(columns.map(({ name }) => [name, null]));
  const file = await encodeData(columns, [row, empty]);
  const { tree, metadata } = await readParquetLayout(file.bytes);
  assert.equal(file.rowGroupCount, metadata.row_groups.length);
  assert.equal(file.footerSize, metadata.metadata_length);
  assert.deepEqual(tree.children.map(node => node.element.field_id), columns.map(c => c.id));
  assert.deepEqual((await decodeData(file.bytes, columns, 1)).map(r => r.row), [row, empty]);
  for (const [i, { name, type }] of columns.entries()) {
    const stat = file.stats[i];
    assert.ok(stat.sizeBytes > 0);
    assert.equal(stat.columnId, columns[i].id);
    assert.equal(stat.nullCount, type === 'null' ? 2 : 1);
    assert.equal(stat.valueCount, type === 'null' ? 0 : 1);
    assert.equal(stat.min, stat.max);
    assert.deepEqual(parseStat(type, stat.min), row[name]);
    assert.deepEqual(parseLiteral(type, formatLiteral(type, row[name])), row[name]);
  }
  assert.equal(row.c20, -1n);
  assert.equal(formatLiteral('timestamptz', row.c21), '2026-12-27 20:02:00.531234+00');
  assert.equal(formatStat('boolean', true), '1');
  assert.equal(formatStat('blob', row.c14), '00FF5C41');
  assert.equal(formatLiteral('blob', row.c14), '\\x00\\xFF\\x5CA');
});

test('field IDs survive renames, drops, promotion, and name reuse', async () => {
  const file = await encodeData([column(3, 'a', 'int32'), column(4, 'b', 'varchar')], [{ a: 42, b: 'gone' }], [1024]);
  const columns = [column(3, 'b', 'int64'), column(5, 'a', 'varchar', 'added')];
  assert.deepEqual(await decodeData(file.bytes, columns, 10), [
    { row: { b: 42n, a: 'added' }, rowId: 1024, position: 0 },
  ]);
  assert.deepEqual(await decodeData(file.bytes, [column(9, 'a', 'int32', 7)], 10), [
    { row: { a: 7 }, rowId: 1024, position: 0 },
  ]);
  assert.equal(file.stats.length, 2);
});

test('statistics compare numeric decimals and UTF-8 bytes, and exclude NaN', async () => {
  const columns = [column(1, 'd', 'decimal(5,2)'), column(2, 's', 'varchar'), column(3, 'f', 'float32')];
  const { stats } = await encodeData(columns, [
    { d: '-11.23', s: '😀', f: NaN }, { d: '-2', s: '\ue000', f: 7 },
    { d: '-10.08', s: null, f: -Infinity },
  ]);
  assert.deepEqual(stats.map(s => [s.min, s.max]), [['-11.23', '-2.00'], ['\ue000', '😀'], ['-inf', '7']]);
  assert.equal(stats[2].containsNaN, true);
  assert.equal(stats[2].valueCount, 3);
  assert.equal(compareValues('float32', NaN, NaN), 0);
});

test('delete files carry required path and sorted distinct positions with reserved field IDs', async () => {
  const path = '/data/main/t/f.parquet';
  const file = await encodeDeletes(path, [5, 1, 5, 0]);
  const { tree } = await readParquetLayout(file.bytes);
  assert.deepEqual(tree.children.map(({ element }) => [element.name, element.field_id, element.repetition_type]), [
    ['file_path', 2147483546, 'REQUIRED'], ['pos', 2147483545, 'REQUIRED'],
  ]);
  assert.deepEqual(await readParquet(file.bytes), [0n, 1n, 5n].map(pos => ({ file_path: path, pos })));
  assert.deepEqual(await decodeDeletes(file.bytes, 10), [0, 1, 5]);
  await assert.rejects(encodeDeletes(path, [-1]), /position/);
});

test('partial data and delete files preserve original positions when filtered by snapshot', async () => {
  const fields = [
    { id: 12, name: 'a', type: 'int', required: true },
    { id: 2147483539, name: '_ducklake_internal_snapshot_id', type: 'long', required: true },
  ];
  const records = [2n, 6n, 3n].map((snapshot, index) => ({
    a: index, _ducklake_internal_snapshot_id: snapshot,
  }));
  const data = parquetWrite.encodeParquet({ type: 'struct', 'schema-id': 0, fields }, records);
  assert.deepEqual(await decodeData(data, [column(12, 'a', 'int32')], 3), [
    { row: { a: 0 }, position: 0 }, { row: { a: 2 }, position: 2 },
  ]);
  const deletes = parquetWrite.encodeParquet({ type: 'struct', 'schema-id': 0, fields: [
    { id: 2147483546, name: 'file_path', type: 'string', required: true },
    { id: 2147483545, name: 'pos', type: 'long', required: true }, fields[1],
  ] }, records.map(({ a, ...rest }) => ({ file_path: '/file', pos: BigInt(a), ...rest })));
  assert.deepEqual(await decodeDeletes(deletes, 3), [0, 2]);
  assert.deepEqual(await decodeDeletes(deletes, 6), [0, 1, 2]);
  await assert.rejects(decodeDeletes(data, 10), /delete file/);
});

test('invalid values fail before coercion can lose precision', () => {
  for (const [type, value] of [
    ['boolean', 1], ['int8', 128], ['uint16', -1], ['int32', 2.5], ['int64', 2 ** 53],
    ['int64', 2n ** 63n], ['uint64', -1n], ['decimal(4,2)', '123.45'], ['decimal(4,2)', '0.001'],
    ['null', 3], ['date', '2025-02-29'], ['timestamp', '2024-01-01 00:00:00.0000001'],
    ['timestamptz', '2026-01-01T00:00:00'], ['time', '24:00:00'], ['uuid', 'xyz'],
    ['timestamp_s', '2026-01-01 00:00:00.001'], ['timestamp_ms', 1700000000000001n],
    ['json', 'unquoted'], ['varchar', '\ud800'], ['blob', 'not bytes'],
  ]) assert.throws(() => normalizeValue(type, value), undefined, type);
  for (const type of ['integer', 'decimal(39,0)', 'decimal(1,2)', 'decimal(0,0)']) {
    assert.throws(() => validateType(type), /Unsupported/);
  }
  assert.equal(validateType('decimal(38, 10)'), 'decimal(38,10)');
});

test('registered names override physical IDs and ignore extra file fields', async () => {
  const schema = [
    { name: 'id', type: 'INT32', repetition_type: 'REQUIRED' },
    { name: 'extra', type: 'INT32', repetition_type: 'REQUIRED' },
  ];
  for (const withIds of [false, true]) {
    const { bytes } = parquetWrite.encodeParquetColumns({
      schema: [{ name: 'root', num_children: 2 }, ...schema.map((field, i) =>
        withIds ? { ...field, field_id: i + 1 } : field)],
      columns: [{ name: 'id', data: [11, 22] }, { name: 'extra', data: [33, 44] }],
    });
    const columns = [column(2, 'renamed', 'int32'), column(1, 'id', 'int32', 7)];
    if (!withIds) await assert.rejects(decodeData(bytes, columns, 1), /Missing DuckLake field ID/);
    assert.deepEqual(await decodeData(bytes, columns, 1, { id: 2 }), [
      { position: 0, row: { renamed: 11, id: 7 } }, { position: 1, row: { renamed: 22, id: 7 } },
    ]);
    await assert.rejects(decodeData(bytes, columns, 1, { id: 2, extra: 2 }), /Invalid DuckLake column mapping/);
  }
});

test('dropping every original field still preserves physical row count and positions', async () => {
  const { bytes } = await encodeData([column(1, 'old', 'int32')], [{ old: 11 }, { old: 22 }, { old: null }]);
  const introduced = column(3, 'old', 'varchar', 'initial');
  introduced.defaultValue = 'current';
  assert.deepEqual(await decodeData(bytes, [introduced], 2),
    [0, 1, 2].map(position => ({ position, row: { old: 'initial' } })));
});

test('millisecond timestamps preserve infinity and convert finite values across row groups', async () => {
  const infinity = 9223372036854775807n;
  const physical = [infinity, -infinity, null, -1n, 0n, 1700000000123n];
  const expected = [infinity, -infinity, null, -1000n, 0n, 1700000000123000n];
  const { bytes, metadata } = parquetWrite.encodeParquetColumns({
    schema: [
      { name: 'root', num_children: 3 },
      { name: 'ts', type: 'INT64', repetition_type: 'OPTIONAL', field_id: 1,
        logical_type: { type: 'TIMESTAMP', unit: 'MILLIS', isAdjustedToUTC: false } },
      { name: 'legacy', type: 'INT64', repetition_type: 'OPTIONAL', field_id: 2, converted_type: 'TIMESTAMP_MILLIS' },
      { name: 'id', type: 'INT32', repetition_type: 'REQUIRED', field_id: 3 },
    ],
    columns: [
      { name: 'ts', data: physical }, { name: 'legacy', data: physical },
      { name: 'id', data: physical.map((_, i) => i) },
    ],
    properties: { 'write.parquet.row-group-size-bytes': '32' },
  });
  assert.ok(metadata.row_groups.length > 1);
  const columns = [column(1, 'stamp', 'timestamp_ms'), column(2, 'utc', 'timestamptz'), column(3, 'id', 'int32')];
  assert.deepEqual(await decodeData(bytes, columns, 1), expected.map((stamp, position) => ({
    position, row: { stamp, utc: stamp, id: position },
  })));
  const mapped = await decodeData(bytes, [column(9, 'ns', 'timestamp_ns')], 1, { ts: 9 });
  assert.deepEqual(mapped.map(item => item.row.ns), [infinity, -infinity, null, -1000000n, 0n, 1700000000123000000n]);
  const file = await encodeData([columns[0]], expected.map(stamp => ({ stamp })));
  assert.equal((await readParquetLayout(file.bytes)).tree.children[0].element.logical_type.unit, 'MILLIS');
  assert.equal(file.stats[0].min, '-infinity');
  assert.equal(file.stats[0].max, 'infinity');
  assert.deepEqual((await decodeData(file.bytes, [columns[0]], 1)).map(item => item.row.stamp), expected);
});

test('finite millisecond timestamps exceeding the microsecond range still fail', async () => {
  const { bytes } = parquetWrite.encodeParquetColumns({
    schema: [
      { name: 'root', num_children: 1 },
      { name: 'ts', type: 'INT64', repetition_type: 'REQUIRED', field_id: 1, converted_type: 'TIMESTAMP_MILLIS' },
    ],
    columns: [{ name: 'ts', data: [9223372036854775806n] }],
  });
  await assert.rejects(decodeData(bytes, [column(1, 'ts', 'timestamp_ms')], 1), /out of range/);
});
