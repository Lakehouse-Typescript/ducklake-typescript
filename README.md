# DuckLake TypeScript

Read and write [DuckLake 1.1](https://ducklake.select/docs/stable/specification/introduction) tables in Node.js. A SQLite or PostgreSQL catalog tracks snapshots and schema changes. [Parquet TypeScript](https://www.npmjs.com/package/parquet-typescript) writes the data files and records which row positions to delete.

Node.js 22.18+ · [Quick start](#quick-start) · [Install from source](#install-from-source) · [Check a snapshot across sessions](#check-a-snapshot-across-sessions) · [Features](https://github.com/Lakehouse-Typescript/ducklake-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/ducklake-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

## Quick start

The [orders example](examples/orders.ts) creates a temporary catalog and commits orders for Oslo and Paris. Run it from the repository root to compare the snapshots before and after it deletes the Oslo order.

```sh
npm ci
npm run build
node examples/orders.ts
```

You’ll see both cities under `original` and just Paris under `current`.

### Keep snapshots on disk

This time, update the Oslo order and keep both versions on disk. Save the code as `shop.mts` in the repository root and run `node shop.mts`. It creates `shop.sqlite`, so choose a fresh path each time you create the table.

```ts
import { DuckLake } from 'ducklake-typescript';

const lake = await DuckLake.open('shop.sqlite');
try {
  const first = await lake.transaction(async tx => {
    await tx.createTable('orders', [
      { name: 'id', type: 'int64', nullable: false },
      { name: 'city', type: 'varchar' },
      { name: 'amount', type: 'decimal(12,2)' },
    ], { partitionBy: ['city'] });
    await tx.append('orders', [
      { id: 1n, city: 'Oslo', amount: '12.50' },
      { id: 2n, city: 'Paris', amount: '20.00' },
    ]);
  }, { author: 'Ada', message: 'Load the first orders' });

  await lake.update('orders', row => row.id === 1n, () => ({ amount: '15.00' }));
  const oslo = { where: { city: 'Oslo' }, columns: ['amount'] };
  console.log(await lake.read('orders', { ...oslo, snapshot: first.id }));
  // [{ amount: '12.50' }]
  console.log(await lake.read('orders', oslo));
  // [{ amount: '15.00' }]
} finally {
  await lake.close();
}
```

Pass `snapshot: first.id` to read the original `12.50` amount. Leave it out to get the updated `15.00`. You can reopen the same SQLite file later to query either version.

## Write Arrow data

Pass a table or record batch from `arrow-typescript` or Apache Arrow JS to [`createTableFromArrow`](GUIDE.md#arrow-writes). The schema and first batch share one snapshot. Use `appendArrow` to add more data by column name.

## Work with Parquet files

Use [streaming scans](GUIDE.md#streaming-scans) to read selected columns from local files or [object storage](GUIDE.md#object-storage). A limit or an early exit releases the open data and delete readers.

Already have Parquet files? [Register them in place](GUIDE.md#register-parquet-files) with `addFiles`. For the table above, each file can contain orders from one city.

For a separate project, install the archive produced by `npm pack`. SQLite uses Node’s built-in driver. For PostgreSQL, provide a connection pool.

## Check a snapshot across sessions

Use the [on-disk catalog](#keep-snapshots-on-disk) to reopen the orders table. Compare the rows in each snapshot, then use [Parquet TypeScript](https://github.com/Lakehouse-Typescript/parquet-typescript) to inspect the columns of an individual file.

[Catalog guide](GUIDE.md) · [Transactions](GUIDE.md#transactions) · [Compatibility](GUIDE.md#values-and-compatibility) · [Verification](GUIDE.md#verification)

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/orders.ts). Compare the original snapshot with the current orders.

## Install from source

Run these commands from the repository root to test the package in a temporary project. The final command prints `DuckLake`, confirming that the installed package exports it.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { DuckLake } from 'ducklake-typescript'; console.log(DuckLake.name)")
```
