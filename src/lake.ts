import { AsyncLocalStorage } from 'node:async_hooks';
import { access } from 'node:fs/promises';
import { addFiles } from './files.js';
import * as catalog from './catalog.js';
import * as ddl from './ddl.js';
import { collect, plan, scanRows } from './scan.js';
import { initialize } from './schema.js';
import { Commit, history, snapshot, type Context } from './snapshots.js';
import { CommitOutcomeUnknownError, SQLiteCatalog, type SqlCatalog } from './sql.js';
import { LocalFileStore, rootPath, type FileStore } from './storage.js';
import type {
  AddFilesOptions, AppendOptions, AtSnapshot, ColumnDefinition, CommitOptions, CreateTableOptions, OpenOptions,
  PartitionKey, Predicate, ReadOptions, Snapshot, Table,
} from './types.js';
import { copyRow, copyValue, type DataType, type Row, type Value } from './values.js';
import { append, modify, type Update } from './write.js';

type Read = <T>(at: AtSnapshot, work: (ctx: Context) => Promise<T>) => Promise<T>;
type Write<T> = (options: CommitOptions, work: (tx: Commit) => Promise<void>) => Promise<T>;

function copyColumn({ name, type, nullable, default: value }: ColumnDefinition): ColumnDefinition {
  return { name, type, nullable, default: copyValue(value ?? null) };
}

class Operations<Result> {
  constructor(private readonly inspect: Read, private readonly mutate: Write<Result>) {}

  // Capture mutable inputs before the catalog queue runs. A throwing getter
  // must fail the queued operation just like a validation error during a write.
  private submit<T>(options: CommitOptions, capture: () => T, write: (tx: Commit, input: T) => Promise<void>) {
    let input: T;
    try { input = capture(); }
    catch (error) { return this.mutate(options, async () => { throw error; }); }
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
    return this.inspect(options, async ctx => (await plan(ctx, name, options, false)).files);
  }

  read(name: string, options: ReadOptions = {}) {
    return this.inspect(options, async ctx => collect(await plan(ctx, name, options)));
  }

  createSchema(name: string, options: CommitOptions = {}) {
    return this.mutate(options, tx => ddl.createSchema(tx, name));
  }

  dropSchema(name: string, options: CommitOptions = {}) {
    return this.mutate(options, tx => ddl.dropSchema(tx, name));
  }

  createTable(name: string, columns: readonly ColumnDefinition[], options: CreateTableOptions = {}) {
    const { partitionBy, ...commit } = options;
    return this.submit(commit, () => ({ columns: columns.map(copyColumn), partitionBy: structuredClone(partitionBy) }),
      (tx, input) => ddl.createTable(tx, name, input.columns, input.partitionBy));
  }

  dropTable(name: string, options: CommitOptions = {}) {
    return this.mutate(options, tx => ddl.dropTable(tx, name));
  }

  renameTable(name: string, to: string, options: CommitOptions = {}) {
    return this.mutate(options, tx => ddl.renameTable(tx, name, to));
  }

  addColumn(name: string, column: ColumnDefinition, options: CommitOptions = {}) {
    return this.submit(options, () => copyColumn(column), (tx, input) => ddl.addColumn(tx, name, input));
  }

  renameColumn(name: string, column: string, to: string, options: CommitOptions = {}) {
    return this.mutate(options, tx => ddl.alterColumn(tx, name, column, { rename: to }));
  }

  dropColumn(name: string, column: string, options: CommitOptions = {}) {
    return this.mutate(options, tx => ddl.alterColumn(tx, name, column, { drop: true }));
  }

  setDefault(name: string, column: string, value: Value, options: CommitOptions = {}) {
    return this.submit(options, () => copyValue(value), (tx, input) => ddl.alterColumn(tx, name, column, { default: input }));
  }

  promoteColumn(name: string, column: string, type: DataType, options: CommitOptions = {}) {
    return this.mutate(options, tx => ddl.alterColumn(tx, name, column, { type }));
  }

  setPartitioning(name: string, keys: readonly PartitionKey[], options: CommitOptions = {}) {
    return this.mutate(options, tx => ddl.setPartitioning(tx, name, keys));
  }

  append(name: string, rows: readonly Row[], options: AppendOptions = {}) {
    const { inline, ...commit } = options;
    return this.submit(commit, () => {
      if (!Array.isArray(rows)) throw new TypeError('Expected an array of rows');
      return Array.from(rows, row => copyRow(row));
    }, (tx, batch) => append(tx, name, batch, inline));
  }

  addFiles(name: string, paths: readonly string[], options: AddFilesOptions = {}) {
    const { signal, readLimits, ...commit } = options;
    return this.mutate(commit, tx => addFiles(tx, name, paths, { signal, readLimits }));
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
    (options, change) => enqueue(async () => {
      if (Object.keys(options).length) {
        throw new Error('Supply commit options to transaction()');
      }
      await change(tx);
    }),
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
    let tx: Commit | undefined;
    try {
      return await this.sql.transaction('write', async sql => {
        const current = new Commit(sql, this.storage, this.dataPath, await snapshot(sql), options);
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

  /** Pin the metadata plan before starting file I/O. */
  async *scan(name: string, options: ReadOptions = {}) {
    yield* scanRows(await this.view(options, ctx => plan(ctx, name, options, true, this.sql)));
  }

  override async read(name: string, options: ReadOptions = {}) {
    return collect(await this.view(options, ctx => plan(ctx, name, options, true, this.sql)));
  }

  async close() {
    this.checkScope();
    await this.sql.close();
  }

  async [Symbol.asyncDispose]() {
    await this.close();
  }
}
