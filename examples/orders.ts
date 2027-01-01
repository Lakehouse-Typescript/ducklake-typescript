// Run `npm run demo` from the repository root.

import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { DuckLake } from 'ducklake-typescript';

async function orders() {
  const directory = await mkdtemp(join(tmpdir(), 'ducklake-orders-'));
  try {
    const lake = await DuckLake.open({ catalog: join(directory, 'lake.sqlite') });
    try {
      const before = await lake.transaction(async tx => {
        await tx.createTable('orders', [
          { name: 'id', type: 'int32', nullable: false },
          { name: 'city', type: 'varchar' },
        ]);
        await tx.append('orders', [{ id: 1, city: 'Oslo' }, { id: 2, city: 'Paris' }]);
      }, { author: 'Ada', message: 'Import the first two orders' });

      await lake.delete('orders', row => row.id === 1);
      const original = await lake.read('orders', { snapshot: before.id });
      const current = await lake.read('orders');
      console.log(JSON.stringify({ original, current }, null, 2));
    } finally {
      await lake.close();
    }
  } finally {
    await rm(directory, { recursive: true, force: true });
  }
}

orders().catch(error => {
  console.error(error);
  process.exitCode = 1;
});
