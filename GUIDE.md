# DuckLake catalogs, snapshots and storage

[Quick start](README.md) · [Read and write](#read-and-write) · [Transactions](#transactions) · [Compatibility](#values-and-compatibility) · [Verification](#verification)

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

The default `LocalFileStore` reads and writes local files. Supply a `FileStore`
with asynchronous `read(path)`, `write(path, bytes)` and `remove(path)` methods to
use object storage. Methods receive full paths, including the URI scheme.
Writes create immutable objects and become readable before they resolve.
Open catalogs from trusted sources because their metadata selects the file paths.

## Read and write

Table names use `main` by default. Use `sales.orders` or `sales.eu.orders`
to address a schema or nested schema. Match row object keys to the column names.

| Operation | Behavior |
| --- | --- |
| `listSchemas()`, `listTables(schema)`, `getTable(name)` | Inspect schemas, paths, column IDs, literal defaults and identity partition keys. |
| `createSchema`, `dropSchema`, `createTable`, `renameTable`, `dropTable` | Version catalog objects. Drop an empty schema after its contents. |
| `addColumn`, `renameColumn`, `dropColumn`, `setDefault`, `promoteColumn` | Evolve the schema by field ID. Initial defaults fill older files. Current defaults apply to new rows. Promote a null column to a scalar, widen integers within the same sign or widen float32 to float64. |
| `setPartitioning(name, keys)` | Group future writes by identity keys. Use an empty array for unpartitioned writes. |
| `append(name, rows)` | Write one Parquet file per partition in this batch. Pass `{ inline: true }` to store a small batch directly in SQL. |
| `addFiles(name, paths)` | Register existing immutable Parquet files in an unpartitioned table. The importer validates all rows and matches the full set of scalar fields by name and type. Keep registered files available at the same paths. |
| `delete(name, predicate)`, `update(name, predicate, patch)` | Use synchronous callbacks. Return a boolean from the predicate and a partial row from the patch. Updates preserve logical row IDs. |
| `read(name, options)`, `scan(name, options)` | Return an array or an async iterator. Both accept `snapshot`, `columns`, `limit` and `where`. Equality objects combine keys with AND and prune files using typed statistics. A predicate evaluates each row. |
| `planFiles(name, options)` | List candidate Parquet files with partition values, row group counts, position deletes and mappings. Use `read` or `scan` to include the rows stored in SQL. |
| `stats(name)` | Current physical record count, next row ID and data file bytes. Physical counts include rows marked by position deletes. |
| `snapshots()`, `currentSnapshot()` | Inspect snapshot IDs, times, counters, change summaries and commit details. |

Pass `{ snapshot: id }` or `{ snapshot: date }` for time travel on reads and
catalog listings. A date selects the last commit at or before that instant.
A scan pins its metadata on the first iteration and loads one Parquet file at a
time. Inline batches are materialized during planning. Choose batch sizes that
fit in memory. Row order follows the file plan and can change with updates.

## Transactions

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
columns, literal defaults, identity partition writes, SQL inlining, Parquet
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
