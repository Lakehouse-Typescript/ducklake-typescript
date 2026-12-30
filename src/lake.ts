import { AsyncLocalStorage } from 'node:async_hooks';
import { access } from 'node:fs/promises';
import { captureArrow } from './arrow.js';
import { addFiles } from './files.js';
import * as catalog from './catalog.js';
import * as ddl from './ddl.js';
import { collect, plan, scanRows } from './scan.js';
import { initialize } from './schema.js';
import { Commit, history, snapshot, type Context } from './snapshots.js';
import { CommitOutcomeUnknownError, SQLiteCatalog, type SqlCatalog } from './sql.js';
import { LocalFileStore, rootPath, type FileStore } from './storage.js';
import type {
  AddFilesOptions, AppendOptions, AppendStreamOptions, ArrowInput, AtSnapshot, ColumnDefinition, CommitOptions, CreateTableOptions, OpenOptions,
  PartitionKey, PinnedTable, Predicate, ReadOptions, Snapshot, Table,
} from './types.js';
import { copyRow, copyValue, observePromises, type DataType, type Row, type Value } from './values.js';
import { append, appendArrow, appendStream, modify, type Update } from './write.js';

type Read = <T>(at: AtSnapshot, work: (ctx: Context) => Promise<T>) => Promise<T>;
type Write<T> = (options: CommitOptions, work: (tx: Commit) => Promise<void>) => Promise<T>;

// A source awaiting a query queued behind its own append would wait forever.
const streaming = new AsyncLocalStorage<Commit>();

function copyColumn({ name, type, nullable, default: value }: ColumnDefinition): ColumnDefinition {
  return { name, type, nullable, default: copyValue(value ?? null) };
}

function copyRead({ snapshot, where, columns, limit, readLimits, signal }: ReadOptions): ReadOptions {
  return {
    snapshot: snapshot instanceof Date ? new Date(snapshot) : snapshot,
    where: typeof where === 'function' || where === undefined ? where :
      copyRow(where, 'Expected a plain equality filter or a predicate'),
    columns: columns?.slice(), limit, readLimits: readLimits && { ...readLimits }, signal,
  };
}

class Operations<Result> {
  constructor(private readonly query: Read, private readonly mutate: Write<Result>) {}

  // Capture mutable inputs before the catalog queue runs. A throwing getter
  // must fail the queued operation even when the caller catches the error.
  protected inspect<T>(options: ReadOptions, read: (ctx: Context, input: ReadOptions) => Promise<T>) {
    let input: ReadOptions;
    try { input = copyRead(options); }
    catch (error) { return this.query({}, async () => { throw error; }); }
    return this.query(input, ctx => read(ctx, input));
  }

  private submit<T>(capture: () => [CommitOptions, T], write: (tx: Commit, input: T) => Promise<void>) {
    let options: CommitOptions;
    let input: T;
    try { [options, input] = capture(); }
    catch (error) { return this.mutate({}, async () => { throw error; }); }
    return this.mutate(options, tx => write(tx, input));
  }

  listSchemas(at: AtSnapshot = {}) {
    return this.inspect(at, catalog.schemas);
  }

  listTables(schema = 'main', at: AtSnapshot = {}) {
    return this.inspect(at, async ctx => catalog.tables(ctx, await catalog.schema(ctx, schema)));
  }

  getTable(name: string, at: AtSnapshot = {}): Promise<Table> {
    return this.inspect(at, ctx => catalog.table(ctx, name));
  }

  planFiles(name: string, options: Pick<ReadOptions, 'snapshot' | 'where'> = {}) {
    return this.inspect(options, async (ctx, input) => (await plan(ctx, name, input, false)).files);
  }

  read(name: string, options: ReadOptions = {}) {
    return this.inspect(options, async (ctx, input) => collect(await plan(ctx, name, input)));
  }

  createSchema(name: string, options: CommitOptions = {}) {
    return this.mutate(options, tx => ddl.createSchema(tx, name));
  }

  dropSchema(name: string, options: CommitOptions = {}) {
    return this.mutate(options, tx => ddl.dropSchema(tx, name));
  }

  createTable(name: string, columns: readonly ColumnDefinition[], options: CreateTableOptions = {}) {
    return this.submit(() => {
      const { partitionBy, ...commit } = options;
      return [commit, { columns: columns.map(copyColumn), partitionBy: structuredClone(partitionBy) }];
    }, (tx, input) => ddl.createTable(tx, name, input.columns, input.partitionBy));
  }

  /** Infer scalar columns and commit the table and its initial data in one snapshot. */
  createTableFromArrow(name: string, source: ArrowInput, options: CreateTableOptions = {}) {
    return this.submit(() => {
      const { partitionBy, ...commit } = options;
      return [commit, { partitionBy: structuredClone(partitionBy), batch: captureArrow(source) }];
    }, async (tx, { batch, partitionBy }) => {
      await ddl.createTable(tx, name, batch.columns, partitionBy);
      await appendArrow(tx, name, batch);
    });
  }

  dropTable(name: string, options: CommitOptions = {}) {
    return this.mutate(options, tx => ddl.dropTable(tx, name));
  }

  renameTable(name: string, to: string, options: CommitOptions = {}) {
    return this.mutate(options, tx => ddl.renameTable(tx, name, to));
  }

  addColumn(name: string, column: ColumnDefinition, options: CommitOptions = {}) {
    return this.submit(() => [options, copyColumn(column)], (tx, input) => ddl.addColumn(tx, name, input));
  }

  renameColumn(name: string, column: string, to: string, options: CommitOptions = {}) {
    return this.mutate(options, tx => ddl.alterColumn(tx, name, column, { rename: to }));
  }

  dropColumn(name: string, column: string, options: CommitOptions = {}) {
    return this.mutate(options, tx => ddl.alterColumn(tx, name, column, { drop: true }));
  }

  setDefault(name: string, column: string, value: Value, options: CommitOptions = {}) {
    return this.submit(() => [options, copyValue(value)], (tx, input) => ddl.alterColumn(tx, name, column, { default: input }));
  }

  promoteColumn(name: string, column: string, type: DataType, options: CommitOptions = {}) {
    return this.mutate(options, tx => ddl.alterColumn(tx, name, column, { type }));
  }

  setPartitioning(name: string, keys: readonly PartitionKey[], options: CommitOptions = {}) {
    return this.submit(() => [options, structuredClone(keys)], (tx, input) => ddl.setPartitioning(tx, name, input));
  }

  append(name: string, rows: readonly Row[], options: AppendOptions = {}) {
    return this.submit(() => {
      const { inline, ...commit } = options;
      try {
        if (!Array.isArray(rows)) throw new TypeError('Expected an array of rows');
        return [commit, { inline, batch: Array.from(rows, row => copyRow(row)) }];
      } catch (error) {
        observePromises(rows, 2);
        throw error;
      }
    }, (tx, input) => append(tx, name, input.batch, input.inline));
  }

  /** Append a scalar Arrow table or record batch by column name. */
  appendArrow(name: string, source: ArrowInput, options: AppendOptions = {}) {
    return this.submit(() => {
      const { inline, ...commit } = options;
      return [commit, { inline, batch: captureArrow(source) }];
    }, (tx, input) => appendArrow(tx, name, input.batch, input.inline));
  }

  /** Pull rows in bounded batches and publish the Parquet files together in a single snapshot. */
  appendStream<T extends object & { [K in keyof T]: Value }>(
    name: string, rows: AsyncIterable<T> | Iterable<T>, options: AppendStreamOptions = {},
  ) {
    return this.submit(() => {
      const { batchSize = 8192, signal, ...commit } = options;
      if (!Number.isSafeInteger(batchSize) || batchSize <= 0) throw new RangeError('Expected a positive integer batchSize');
      return [commit, { batchSize, signal }];
    }, (tx, input) => streaming.run(tx, appendStream, tx, name, rows, input.batchSize, input.signal));
  }

  addFiles(name: string, paths: readonly string[], options: AddFilesOptions = {}) {
    return this.submit(() => {
      const { signal, readLimits, ...commit } = options;
      if (!Array.isArray(paths)) throw new TypeError('Expected an array of Parquet paths');
      return [commit, { paths: paths.slice(), signal, readLimits: readLimits && { ...readLimits } }];
    }, (tx, input) => addFiles(tx, name, input.paths, input));
  }

  delete(name: string, where: Predicate, options: CommitOptions = {}) {
    return this.mutate(options, tx => modify(tx, name, where));
  }

  update(name: string, where: Predicate, update: Update, options: CommitOptions = {}) {
    return this.mutate(options, tx => {
      if (typeof update !== 'function') throw new Error('Expected an update function');
      return modify(tx, name, where, update);
    });
  }
}

export type Transaction = Operations<void>;

// A failed operation poisons the whole transaction, including if the caller catches it.
async function execute(tx: Commit, work: (session: Transaction) => Promise<void>) {
  let active = true;
  let pending = Promise.resolve();
  function enqueue<T>(operation: () => Promise<T>) {
    if (!active) return Promise.reject(new Error('DuckLake transaction has ended'));
    if (streaming.getStore() === tx) return Promise.reject(new Error('Use an independent source for appendStream'));
    const result = pending.then(operation);
    pending = result.then(() => {});
    pending.catch(() => {});
    return result;
  }
  const session = new Operations<void>(
    (at, read) => enqueue(async () => {
      if (at.snapshot === undefined) return read(tx);
      const { id } = await snapshot(tx.sql, at.snapshot);
      return read({ sql: tx.sql, storage: tx.storage, basePath: tx.basePath, id });
    }),
    (options, change) => {
      let hasOptions: boolean;
      try { hasOptions = Object.keys(options).length > 0; }
      catch (error) { return enqueue(async () => { throw error; }); }
      return enqueue(async () => {
        if (hasOptions) throw new Error('Supply commit options to transaction()');
        await change(tx);
      });
    },
  );
  try {
    await work(session);
  } catch (error) {
    active = false;
    await pending.catch(() => {});
    throw error;
  }
  active = false;
  await pending;
}

const running = new AsyncLocalStorage<SqlCatalog>();

export class DuckLake extends Operations<Snapshot> {
  private constructor(
    private readonly sql: SqlCatalog, readonly dataPath: string, private readonly storage: FileStore,
    private readonly readOnly: boolean,
  ) {
    super((at, read) => this.view(at, read), (options, write) => this.commit(options, write));
  }

  static async open(options: OpenOptions | string) {
    const { catalog, dataPath, storage = new LocalFileStore(), readOnly = false, create = !readOnly } =
      typeof options === 'string' ? { catalog: options } : options;
    if (readOnly && create) throw new Error('Choose either create or readOnly');
    if (typeof catalog === 'string' && !create) await access(catalog);
    const sql = typeof catalog === 'string' ? new SQLiteCatalog(catalog, { readOnly }) : catalog;
    try {
      const path = await sql.transaction(create ? 'write' : 'read', async session => {
        let path = dataPath;
        if (create && path === undefined && typeof catalog === 'string' && catalog !== ':memory:'
          && !await session.tableExists('ducklake_metadata')) path = catalog + '.files';
        return initialize(session, path === undefined ? undefined : rootPath(path), create);
      });
      return new DuckLake(sql, path, storage, readOnly);
    } catch (error) {
      await sql.close();
      throw error;
    }
  }

  private checkScope() {
    if (running.getStore() === this.sql) throw new Error('Use the transaction handle inside transaction()');
  }

  private async view<T>(at: AtSnapshot, read: (ctx: Context) => Promise<T>) {
    this.checkScope();
    return this.sql.transaction('read', async sql => {
      const { id } = await snapshot(sql, at.snapshot);
      return read({ id, sql, basePath: this.dataPath, storage: this.storage });
    });
  }

  private async commit(options: CommitOptions, change: (tx: Commit) => Promise<void>) {
    this.checkScope();
    if (this.readOnly) throw new Error('DuckLake catalog is read-only');
    const { expectedSnapshot, author, message, extraInfo } = options;
    const submitted = { expectedSnapshot, author, message, extraInfo };
    let tx: Commit | undefined;
    try {
      return await this.sql.transaction('write', async sql => {
        const current = new Commit(sql, this.storage, this.dataPath, await snapshot(sql), submitted);
        tx = current;
        await running.run(this.sql, change, current);
        return current.finish();
      });
    } catch (error) {
      if (tx && !(error instanceof CommitOutcomeUnknownError)) {
        const cleanup = await Promise.allSettled(tx.files.map(path => this.storage.remove(path)));
        const failures = cleanup.filter(item => item.status === 'rejected').map(item => item.reason);
        if (failures.length) throw new AggregateError([error, ...failures], 'Rollback left unreferenced files', { cause: error });
      }
      throw error;
    }
  }

  transaction(work: (tx: Transaction) => Promise<void>, options: CommitOptions = {}) {
    return this.commit(options, tx => execute(tx, work));
  }

  async snapshots() {
    this.checkScope();
    return this.sql.transaction('read', history);
  }

  async currentSnapshot() {
    this.checkScope();
    return this.sql.transaction('read', sql => snapshot(sql));
  }

  stats(name: string) {
    return this.view({}, async ctx => catalog.tableStats(ctx, (await catalog.table(ctx, name)).id));
  }

  /** Resolve the name and schema together. File selection stays lazy for each projection. */
  async pinTable(name: string, at: AtSnapshot = {}): Promise<PinnedTable> {
    const { entry, snapshotId } = await this.inspect(at, async ctx => ({
      entry: await catalog.table(ctx, name), snapshotId: ctx.id,
    }));
    const columns = entry.columns.map(({ id, name, type, nullable }) => Object.freeze({ id, name, type, nullable }));
    const prepare = (options: Omit<ReadOptions, 'snapshot'>) =>
      this.inspect({ ...options, snapshot: snapshotId }, (ctx, input) => plan(ctx, entry, input, true, this.sql));
    async function* scan(options: Omit<ReadOptions, 'snapshot'> = {}) {
      yield* scanRows(await prepare(options));
    }
    return Object.freeze({
      tableId: entry.id, snapshotId, columns: Object.freeze(columns), scan,
      async read(options = {}) { return collect(await prepare(options)); },
      [Symbol.asyncIterator]: scan,
    });
  }

  /** Pin the metadata plan before starting file I/O. */
  async *scan(name: string, options: ReadOptions = {}) {
    yield* scanRows(await this.inspect(options, (ctx, input) => plan(ctx, name, input, true, this.sql)));
  }

  override async read(name: string, options: ReadOptions = {}) {
    return collect(await this.inspect(options, (ctx, input) => plan(ctx, name, input, true, this.sql)));
  }

  async close() {
    this.checkScope();
    await this.sql.close();
  }

  async [Symbol.asyncDispose]() {
    await this.close();
  }
}
