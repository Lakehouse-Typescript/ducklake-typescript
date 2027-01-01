# DuckLake catalogs, snapshots and storage

[Project overview](README.md) · [Quick start](README.md#quick-start) · [Features](FEATURES.md)

[Read and write](#read-and-write) · [Transactions](#transactions) · [Compatibility](#values-and-compatibility) · [Verification](#verification)

## Catalogs and files

`DuckLake.open('shop.sqlite')` creates or opens a SQLite catalog and places
new Parquet files under `shop.sqlite.files/`. The catalog stores the data path.
Use `{ catalog: 'shop.sqlite', readOnly: true }` for an existing catalog,
or `{ catalog: 'shop.sqlite', create: false }` for read/write access to an existing lake.
For a temporary catalog, supply `{ catalog: ':memory:', dataPath: '/tmp/my-lake' }`.
An in-memory catalog lasts for the lifetime of its connection. Its data files
use the specified storage.

For PostgreSQL, install `pg` and use a dedicated database schema. Each transaction
borrows a client from the pool and uses its current schema. Choose a data path
accessible to each process reading the lake.

```ts
import { Pool } from 'pg';
import { DuckLake, PostgreSQLCatalog } from 'ducklake-typescript';

const pool = new Pool();
try {
  const lake = await DuckLake.open({
    catalog: new PostgreSQLCatalog(pool),
    dataPath: '/shared/warehouse/',
  });
  try {
    console.log(await lake.listTables());
  } finally {
    await lake.close();
  }
} finally {
  await pool.end();
}
```

The default `LocalFileStore` reads file ranges through an open file handle.
Open catalogs from trusted sources because their metadata selects the file paths.

## Object storage

Use `ObjectFileStore` with a bucket or prefix and a matching storage operator.
For S3, install `opendal-typescript` and `@aws-sdk/client-s3`, then configure
your usual AWS credentials. This example opens an existing catalog whose
data path is under `s3://warehouse/`.

```ts
import { Operator } from 'opendal-typescript';
import { DuckLake, ObjectFileStore } from 'ducklake-typescript';

const bucket = Operator.fromUri('s3://warehouse/', { region: 'eu-west-1' });
try {
  const storage = new ObjectFileStore('s3://warehouse/', bucket);
  const lake = await DuckLake.open({ catalog: 'shop.sqlite', storage, readOnly: true });
  try {
    for await (const row of lake.scan('orders', { columns: ['id'], limit: 10 })) {
      console.log(row.id);
    }
  } finally {
    await lake.close();
  }
} finally {
  await bucket.close();
}
```

To create a lake, use `{ catalog: 'new.sqlite', dataPath: 's3://warehouse/shop/', storage }`.
The operator receives keys relative to the configured root. Writes use
`ifNotExists` to create immutable objects.

Custom `FileStore` methods receive full paths, including the URI scheme.
Provide `read(path)`, `write(path, bytes)` and `remove(path)`. A write creates
a new object and resolves once it is readable. For selective reads, implement
`openRangeSource(path, { signal })` returning a pinned object with `size`,
`readRange(offset, length, signal)` and optional `close()`. Immutable stores
can also implement `readRange(path, offset, length, signal)` directly for
files whose size is in the catalog. Each range returns the requested byte
count. For new imports, `openRangeSource` supplies the size and supports
streaming validation. Other stores load each new object once through `read`.

## Read and write

Table names use `main` by default. Use `sales.orders` or `sales.eu.orders`
to address a schema or nested schema. Match row object keys to the column names.

| Operation | Behavior |
| --- | --- |
| `listSchemas()`, `listTables(schema)`, `getTable(name)` | Inspect schemas, paths, column IDs, literal defaults and partition transforms. |
| `createSchema`, `dropSchema`, `createTable`, `renameTable`, `dropTable` | Version catalog objects. Drop an empty schema after its contents. |
| `addColumn`, `renameColumn`, `dropColumn`, `setDefault`, `promoteColumn` | Evolve the schema by field ID. Initial defaults fill older files. Current defaults apply to new rows. Promote a null column to a scalar, widen integers within the same sign or widen float32 to float64. |
| `setPartitioning(name, keys)` | Group future writes by column or calendar keys. Use an empty array for unpartitioned writes. |
| `append(name, rows)` | Write one Parquet file per partition in this batch. Pass `{ inline: true }` to store a small batch directly in SQL. |
| `createTableFromArrow(name, source)`, `appendArrow(name, source)` | [Write Arrow columns](#arrow-writes) from a table or record batch. |
| `appendStream(name, rows, options)` | [Stream a cursor](#streaming-appends) into Parquet files in one snapshot. |
| `addFiles(name, paths, options)` | [Register Parquet files](#register-parquet-files) in partitioned and unpartitioned tables. Pass `readLimits` and `signal` to control validation. |
| `delete(name, predicate)`, `update(name, predicate, patch)` | Use synchronous callbacks. Return a boolean from the predicate and a partial row from the patch. Updates preserve logical row IDs. |
| `read(name, options)`, `scan(name, options)` | Return an array or an async iterator. Both accept `snapshot`, `columns`, `limit` and `where`. Equality objects combine keys with AND and prune files using typed statistics. A predicate evaluates each row. |
| `pinTable(name, options)` | Resolve a table name, its columns and an exact snapshot together for repeated [pinned scans](#pinned-scans). |
| `planFiles(name, options)` | List candidate Parquet files with partition values, row group counts, position deletes and mappings. Use `read` or `scan` to include the rows stored in SQL. |
| `stats(name)` | Current physical record count, next row ID and data file bytes. Physical counts include rows marked by position deletes. |
| `snapshots()`, `currentSnapshot()` | Inspect snapshot IDs, times, counters, change summaries and commit details. |

Pass `{ snapshot: id }` or `{ snapshot: date }` for time travel on reads and
catalog listings. A date selects the last commit at or before that instant,
including when a writer records microseconds. `Snapshot.time` has JavaScript's
millisecond precision. Use the snapshot ID to select an exact version when
several commits share a millisecond.

Promoting `float32` to `float64` preserves the original binary values. For
example, filter for an earlier FLOAT reading with `{ where: { value: Math.fround(0.1) } }`
and a new DOUBLE reading with `{ where: { value: 0.1 } }`. File and table
statistics retain the precision of each reading.

## Pinned scans

When a report runs several queries, pin the table once so every query sees
the same rows and column names. Each scan chooses its own projection, filter
and limit. File reads start as the consumer requests rows.

```ts
const orders = await lake.pinTable('orders');
console.log(orders.snapshotId, orders.columns.map(column => column.name));
for await (const row of orders.scan({ columns: ['id'], limit: 10 })) {
  console.log(row.id);
}
const oslo = await orders.read({ where: { city: 'Oslo' } });
```

Pass `{ snapshot: id }` or `{ snapshot: date }` as the second argument for
a historical version. Keep the lake open and retain the snapshot while using
the handle. Call `pinTable` again to include later commits.

## Arrow writes

Install your choice of `arrow-typescript` or Apache Arrow JS alongside
`ducklake-typescript`. Both expose the table and record batch methods
that DuckLake reads. This example uses `arrow-typescript` and an open lake.

```ts
import { tableFromArrays } from 'arrow-typescript';

const orders = tableFromArrays({
  id: BigInt64Array.of(9007199254740993n, 9007199254740994n),
  city: ['Oslo', 'Paris'],
});
const first = await lake.createTableFromArrow('deliveries', orders.slice(0, 1), {
  partitionBy: ['city'],
});
await lake.appendArrow('deliveries', orders.slice(1), { expectedSnapshot: first.id });
console.log(await lake.read('deliveries', { snapshot: first.id }));
// [{ id: 9007199254740993n, city: 'Oslo' }]
```

For IPC files and streams, pass the result of `tableFromIPC(bytes)`.
Creation infers column names, types and nullability from the schema, even for
an empty table. Booleans, 8 to 64 bit signed and unsigned integers, float32,
float64 and null retain their types. UTF-8 maps to `varchar` and binary to
`blob`, including large offsets, views and fixed-size binary. Dictionary
and run-end encoded columns contribute their decoded values.

With either library, DuckLake preserves decimals exactly up to
38 digits, including negative scales expanded to whole numbers. Dates use
epoch days. Supply midnight UTC for `date64` and whole microseconds for time
of day. Local timestamps keep their declared precision. Zoned timestamps
preserve the instant as UTC, with nanosecond precision for `ns` input and
microseconds for the other units. For Apache Arrow JS timestamps, DuckLake
reads integer ticks directly from each chunk so adjacent nanoseconds stay
distinct across slices, record batches and dictionary lookups. Conversion checks finish before publication,
so a precision error leaves the current snapshot available for a retry.

Appends match exact column names and compatible types in any order. Each
field uses its declared type or the Arrow null type for an all-null column.
Omitted fields use the current DuckLake defaults. Required columns are checked
before writing. Both methods capture values when called, including binary
slices, and write directly from columns to Parquet. `appendArrow` also accepts
`{ inline: true }` for small SQL inserts. Use `tx.appendArrow` on successive
record batches inside a [transaction](#transactions) to publish them together.

## Streaming appends

Pass an async or synchronous iterable of row objects to `appendStream`. For
example, a `mysql-protocol` cursor can feed a table with a `uint64` order ID,
a `decimal(28,4)` price and a `blob` receipt.

```ts
const source = client.queryStream<{ id: bigint, price: string, receipt: Buffer }>(
  'SELECT id, price, receipt FROM orders ORDER BY id',
  { signal },
)
const snapshot = await lake.appendStream('orders', source, {
  batchSize: 4096, signal, expectedSnapshot: previous.id, message: 'Import orders',
})
```

DuckLake copies each row as it arrives, including the visible bytes of a
reused buffer. Each batch holds up to `batchSize` rows (default 8192) across
all partitions. The writer finishes one file per populated partition before
requesting the next batch. File paths stay available for rollback through commit.
Use a smaller batch for wide rows and a larger one for many small partitions.

The catalog write transaction stays open while the source runs. Use an
independent source connection. Pass the same signal to the source to interrupt
a pending read. DuckLake checks it between rows and file writes. A source error,
an invalid row or cancellation rolls back the import and cleans up staged files.
An empty stream leaves the snapshot unchanged. Use `tx.appendStream` inside
`lake.transaction` to publish the rows together with other changes.

## Register Parquet files

Use `addFiles` to register existing immutable files in one snapshot. The
importer matches scalar fields by name and type, validates every row and
computes column statistics as it reads. Local files and stores with
`openRangeSource` stream one row group at a time. Keep the files available
at their original paths so earlier snapshots can read them too.

Legacy Parquet `TIME_MILLIS` and `TIME_MICROS` fields map to `time`.
DuckLake reads converted-only `TIMESTAMP_MILLIS` and `TIMESTAMP_MICROS`
as local timestamps. Explicit logical annotations take precedence, including
the UTC flag. A `timestamp_s` column accepts values aligned to whole seconds.

For a partitioned table, include the partition columns in each file. The
importer applies the table's current transforms to the rows as it reads them.
Each file must belong to one partition, and a batch can span many partitions.
For example, a table partitioned by city and month can register a January
file for Oslo and a February file for Paris together. The importer uses the
values in the file, so you can keep your existing directory layout.

If a partition changes within a file, the error identifies the file, column,
transform and first conflicting row. Row numbers start at 1 and continue
across row groups. Split the file by partition and retry the batch.

```ts
await lake.addFiles('orders', ['january.parquet', 'february.parquet'], {
  readLimits: { rowGroupBytes: 64 * 1024 * 1024 },
  signal: AbortSignal.timeout(30_000),
});
```

The byte limit applies to each row group's declared uncompressed columns.
Choose a limit that also leaves memory for the footer, buffers and decoded
values. Cancellation or a file that spans multiple partitions rolls back
the entire registration and preserves the original files. Use `append` to
group rows from a mixed batch into new files by partition.

## Streaming scans

`scan` pins the snapshot on the first iteration. A range-backed scan reads
the Parquet footer, requested columns, equality filter keys and any internal
fields needed for snapshot visibility and row IDs. A callback predicate
receives the full row. Limits count visible matches after position deletes
and filtering. Ending the loop, reaching the limit or aborting the supplied
`signal` releases open readers. Row order follows the file plan and can
change with updates.

```ts
for await (const row of lake.scan('orders', {
  columns: ['id', 'amount'],
  where: { city: 'Oslo' },
  readLimits: { rowGroupBytes: 64 * 1024 * 1024 },
  signal: AbortSignal.timeout(30_000),
})) {
  console.log(row);
}
```

The scanner decodes one projected row group per active data or delete
reader and fetches SQL rows and inline delete positions in batches of 512.
It keeps the file plan and footer metadata in memory. The explicit
`planFiles` result includes every inline delete position. Set `rowGroupBytes`
to cap the declared uncompressed bytes of selected columns per group.
Decoded JavaScript values and reader buffers use additional memory.
`read` collects the returned rows in an array.

## Calendar partitions

Use a column name for an identity key. To group events by year and month, use
the same timestamp twice with different transforms. Both `createTable` and
`setPartitioning` accept these keys, and earlier snapshots retain their layout.

```ts
await lake.setPartitioning('events', [
  'region',
  { column: 'created', transform: 'year' },
  { column: 'created', transform: 'month' },
]);
```

The [DuckLake transforms](https://ducklake.select/docs/stable/specification/tables/ducklake_partition_column)
`year`, `month`, `day` and `hour` extract calendar components. Use
`epoch_year`, `epoch_month`, `epoch_day` or `epoch_hour` for a single continuous
key measured from January 1970. Dates support the calendar keys through day
and all four epoch keys. For `timestamptz_ns`, choose an epoch key.
Zoned timestamps use UTC. For `timestamp_ns`, year, month and day use DuckDB’s
microsecond rounding. Hour and epoch keys retain nanosecond precision.
Null and infinite dates share the null partition.

## Transactions

You can reuse option objects, file lists and partition keys as soon as you
submit a read or write. Each call keeps its own filters, projections, snapshot
date, read limits and commit details. A streaming `scan` captures these inputs
on its first iteration. Callbacks run as rows arrive, and an `AbortSignal`
stays connected for the duration of the operation.

Use plain objects with string column names for rows, equality filters and
update patches. All own string fields count, including non-enumerable fields.
Resolve asynchronous rows first with `await lake.append('orders', await Promise.all(pendingRows))`.
`append` captures the submitted rows and their binary values immediately.
You can reuse a batch or a byte buffer after the call. Predicates and update
callbacks each receive an independent copy of the original row, including
its byte arrays. Return a plain object with the fields you want to change.
For example, `row => ({ amount: row.amount + 1 })` preserves the original
receipt bytes. Return `{ data: row.data }` to save edits to those bytes.
Reads return independent byte arrays even for rows that inherit a column default.

Each write returns its committed snapshot. An empty append or a predicate
matching zero rows returns the current snapshot. Group writes to several
tables with `lake.transaction(async tx => { ... }, options)`. Use `tx` inside
the callback for reads and writes. Apply schema changes before inlining rows
in the new layout. The callback can read its own changes. A failed operation
aborts the transaction and removes newly staged files on a confirmed rollback.

Pass `{ expectedSnapshot: id }` to detect stale writes, and `author`, `message`
or `extraInfo` to record commit details. SQLite serializes writers with
`BEGIN IMMEDIATE`. PostgreSQL locks the catalog snapshot table for writes.
Keep callbacks short because the writer lock spans the callback and file I/O.
After a `CommitOutcomeUnknownError`, inspect the latest snapshot before retrying.
An interrupted process can leave unreferenced files. Historical snapshots retain
their referenced files.

## Values and compatibility

The implemented subset covers unencrypted DuckLake 1.1 catalogs, flat scalar
columns, literal defaults, identity and calendar partition writes, SQL inlining, Parquet
data, Parquet position deletes and inlined deletes. The package includes
the [29 catalog table definitions](https://ducklake.select/docs/stable/specification/tables/overview).
DuckDB serves as a development reference. Applications can use DuckDB’s DuckLake
extension to query the same catalog with SQL.

| DuckLake type | TypeScript representation |
| --- | --- |
| `boolean`, `null` | `boolean`, `null` |
| `int8`, `int16`, `int32`, `uint8`, `uint16`, `uint32`, `float32`, `float64` | `number` |
| `int64`, `uint64` | `bigint`, with safe integer inputs accepted |
| `decimal(p,s)` | Decimal string with up to 38 digits of precision |
| `varchar`, `json`, `uuid`, `blob` | String, JSON text, UUID string, `Uint8Array` |
| `date` | Epoch days as a number |
| `time`, `timestamp`, `timestamp_s`, `timestamp_ms`, `timestamptz` | Microseconds as a bigint, aligned to the declared precision |
| `timestamp_ns`, `timestamptz_ns` | Nanoseconds as a bigint |

Temporal columns also accept ISO strings. Include a UTC offset for zoned
timestamps. Columns allow nulls by default. Catalog counters and row identifiers
use JavaScript safe integers.

## Verification

```sh
npm test
npm run test:package
```

The package check installs the tarball in a temporary project, compiles the
example under strict TypeScript and runs it as ESM and CommonJS.

Optional reference checks use Python with DuckDB 2.0 and the official extensions.
The PostgreSQL commands below use `pg_virtualenv` for a disposable local cluster.

```sh
python3 -m pip install 'duckdb>=2'
python3 -c "import duckdb; duckdb.sql('INSTALL ducklake; INSTALL sqlite; INSTALL postgres')"
npm run test:reference
pg_virtualenv -t npm run test:postgres
pg_virtualenv -t npm run test:reference:postgres
```

Set `PYTHON` and `DUCKDB_EXTENSION_DIRECTORY` to select a specific interpreter
or extension directory. The reference checks exercise both directions of
catalog exchange, including historical queries and stable row IDs.
