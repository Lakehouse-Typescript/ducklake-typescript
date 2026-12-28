# DuckLake TypeScript — Parquet tables and snapshot transactions

Read and write [DuckLake 1.1](https://ducklake.select/docs/stable/specification/introduction) tables from Node.js with SQLite or PostgreSQL catalogs. Use TypeScript to evolve schemas and query snapshots. [Parquet TypeScript](https://www.npmjs.com/package/parquet-typescript) encodes data files and position deletes.

Node.js 22.18+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/ducklake-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/ducklake-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

Use [streaming scans](GUIDE.md#streaming-scans) to read selected columns from local files or [object storage](GUIDE.md#object-storage). A limit or an early exit releases the open data and delete readers.

## Quick start

In this checkout, the [orders example](examples/orders.ts) creates a temporary catalog, commits two orders, deletes one and prints both versions.

```sh
npm ci
npm run build
node examples/orders.ts
```

To keep the snapshots on disk, save this as `shop.mts` in the built checkout and run `node shop.mts`. The example creates `shop.sqlite` on its first run. Use a fresh path each time you create the table.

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

The first snapshot keeps the Oslo amount at `12.50`. The latest snapshot shows `15.00`. Reopen the same SQLite file to query the saved versions.

Already have Parquet files? [Register them in place](GUIDE.md#register-parquet-files) with `addFiles`. For the table above, each file can contain orders from one city.

For a separate project, install the archive produced by `npm pack`. SQLite uses Node’s built-in driver. For PostgreSQL, provide a connection pool.

[Catalog guide](GUIDE.md) · [Transactions](GUIDE.md#transactions) · [Compatibility](GUIDE.md#values-and-compatibility) · [Verification](GUIDE.md#verification)
