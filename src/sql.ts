import { DatabaseSync } from 'node:sqlite';
import { setTimeout as delay } from 'node:timers/promises';

export type SqlValue = string | number | bigint | boolean | Uint8Array | null;

/** One transaction. Use ? for values and double quotes for SQL identifiers. */
export interface SqlSession {
  readonly dialect?: 'sqlite' | 'postgres';
  all<T>(sql: string, ...params: SqlValue[]): Promise<T[]>;
  run(sql: string, ...params: SqlValue[]): Promise<void>;
  tableExists(name: string): Promise<boolean>;
}

export interface SqlCatalog {
  transaction<T>(mode: 'read' | 'write', work: (sql: SqlSession) => Promise<T>): Promise<T>;
  close(): Promise<void>;
}

// Some node:sqlite versions stop reading TEXT at the first NUL. JSON quoting
// escapes it and lets SQLite handle the catalog's UTF-8 or UTF-16 encoding.
const sqliteText = {
  select: (name: string) => `json_quote(${name})`,
  decode: (value: string | null): string | null => value === null ? null : JSON.parse(value),
};
const plainText = {
  select: (name: string) => name,
  decode: (value: string | null) => value,
};

export function textReader(sql: SqlSession, type: string) {
  return sql.dialect === 'sqlite' && (type === 'varchar' || type === 'json') ? sqliteText : plainText;
}

/** Retain staged files until the outcome can be checked against the catalog. */
export class CommitOutcomeUnknownError extends Error {
  constructor(cause: unknown) {
    super('The SQL connection failed while committing. Check the latest snapshot before retrying.', { cause });
    this.name = 'CommitOutcomeUnknownError';
  }
}

function sqliteValue(value: SqlValue) {
  return typeof value === 'boolean' ? Number(value) : value;
}

// A synchronous SQLite busy timeout can block the very callback that holds the
// lock. Yield between attempts and retry just the statement, never user work.
async function withBusyRetry<T>(execute: () => T): Promise<T> {
  const deadline = Date.now() + 30_000;
  let backoff = 2;
  while (true) {
    try {
      return execute();
    } catch (error) {
      const { errcode } = error as { errcode?: number };
      if (errcode !== 5 || Date.now() >= deadline) throw error;
      await delay(backoff);
      backoff = Math.min(50, backoff * 2);
    }
  }
}

class SQLiteSession implements SqlSession {
  readonly dialect = 'sqlite';
  active = true;

  constructor(private readonly db: DatabaseSync) {}

  private statement(sql: string) {
    if (!this.active) throw new Error('SQL transaction has ended');
    return this.db.prepare(sql);
  }

  all<T>(sql: string, ...params: SqlValue[]): Promise<T[]> {
    // node:sqlite rejects out-of-range integer reads in its default number mode.
    return withBusyRetry(() => this.statement(sql).all(...params.map(sqliteValue)) as T[]);
  }

  async run(sql: string, ...params: SqlValue[]): Promise<void> {
    await withBusyRetry(() => this.statement(sql).run(...params.map(sqliteValue)));
  }

  async tableExists(name: string): Promise<boolean> {
    return (await this.all("SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?", name)).length > 0;
  }
}

/** A local SQLite file or :memory:. Each handle owns one connection. */
export class SQLiteCatalog implements SqlCatalog {
  private readonly db: DatabaseSync;
  private tail: Promise<void> = Promise.resolve();
  private closing?: Promise<void>;
  private configured = false;

  constructor(path: string, options: { readOnly?: boolean } = {}) {
    this.db = new DatabaseSync(path, options);
  }

  transaction<T>(mode: 'read' | 'write', work: (sql: SqlSession) => Promise<T>): Promise<T> {
    if (this.closing) return Promise.reject(new Error('SQL catalog is closed'));
    const result = this.tail.then(() => this.execute(mode, work));
    this.tail = result.then(() => {}, () => {});
    return result;
  }

  private async execute<T>(mode: 'read' | 'write', work: (sql: SqlSession) => Promise<T>): Promise<T> {
    const write = mode === 'write';
    this.db.exec(write ? 'PRAGMA query_only = OFF' : 'PRAGMA query_only = ON');
    if (write && !this.configured) {
      await withBusyRetry(() => this.db.exec('PRAGMA journal_mode = WAL'));
      this.configured = true;
    }
    await withBusyRetry(() => this.db.exec(write ? 'BEGIN IMMEDIATE' : 'BEGIN'));
    const session = new SQLiteSession(this.db);
    try {
      const result = await work(session);
      session.active = false;
      await withBusyRetry(() => this.db.exec('COMMIT'));
      return result;
    } catch (error) {
      session.active = false;
      // Node 23 omits isTransaction. Only an explicit false confirms that
      // SQLite has already rolled back the transaction.
      if (this.db.isTransaction !== false) {
        try {
          this.db.exec('ROLLBACK');
        } catch (rollback) {
          if (!(rollback instanceof Error && rollback.message === 'cannot rollback - no transaction is active')) {
            throw new AggregateError([error, rollback], 'SQLite transaction and rollback both failed', { cause: error });
          }
        }
      }
      throw error;
    }
  }

  close(): Promise<void> {
    return this.closing ??= this.tail.then(() => this.db.close());
  }
}
