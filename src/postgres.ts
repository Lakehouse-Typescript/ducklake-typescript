import { CommitOutcomeUnknownError, type SqlCatalog, type SqlSession, type SqlValue } from './sql.js';

export interface PostgreSQLResult {
  command: string;
  fields: { name: string; dataTypeID: number }[];
  rows: Record<string, unknown>[];
}

export interface PostgreSQLClient {
  query(sql: string, params?: SqlValue[]): Promise<PostgreSQLResult>;
  release(destroy?: boolean): void;
}

/** A pg.Pool or a compatible pool that lends one connection per transaction. */
export interface PostgreSQLPool {
  connect(): Promise<PostgreSQLClient>;
}

function bind(sql: string) {
  let index = 0;
  // The catalog uses ANSI quoted identifiers and literals. Their contents can
  // include question marks, in particular names from inlined tables.
  return sql.replace(/"(?:""|[^"])*"|'(?:''|[^'])*'|--[^\n]*|\/\*[\s\S]*?\*\/|\?/g,
    part => part === '?' ? '$' + ++index : part);
}

class PostgreSQLSession implements SqlSession {
  readonly dialect = 'postgres';
  active = true;

  constructor(private readonly client: PostgreSQLClient) {}

  private query(sql: string, params: SqlValue[]) {
    if (!this.active) throw new Error('SQL transaction has ended');
    return this.client.query(bind(sql), params);
  }

  async all<T>(sql: string, ...params: SqlValue[]): Promise<T[]> {
    const { fields, rows } = await this.query(sql, params);
    for (const { name, dataTypeID } of fields) {
      if (dataTypeID !== 20) continue; // PostgreSQL int8
      for (const row of rows) {
        if (row[name] === null) continue;
        const value = Number(row[name]);
        if (!Number.isSafeInteger(value)) throw new RangeError(`Unsafe BIGINT in catalog field ${name}`);
        row[name] = value;
      }
    }
    return rows as T[];
  }

  async run(sql: string, ...params: SqlValue[]): Promise<void> {
    await this.query(sql, params);
  }

  async tableExists(name: string): Promise<boolean> {
    const rows = await this.all(`SELECT 1 FROM information_schema.tables
      WHERE table_schema = current_schema() AND table_name = ? AND table_type = 'BASE TABLE'`, name);
    return rows.length > 0;
  }
}

/** Uses the pool's current schema. The caller owns and closes the pool. */
export class PostgreSQLCatalog implements SqlCatalog {
  private closed = false;

  constructor(private readonly pool: PostgreSQLPool) {}

  async transaction<T>(mode: 'read' | 'write', work: (sql: SqlSession) => Promise<T>): Promise<T> {
    if (this.closed) throw new Error('SQL catalog is closed');
    const client = await this.pool.connect();
    const session = new PostgreSQLSession(client);
    let destroy = false;
    try {
      if (mode === 'write') {
        await client.query('BEGIN ISOLATION LEVEL READ COMMITTED');
        // Serialize bootstrap even before there is a snapshot table to lock.
        await client.query("SELECT pg_advisory_xact_lock(hashtext('ducklake'), hashtext(current_schema()))");
        if (await session.tableExists('ducklake_snapshot')) {
          await client.query('LOCK TABLE ducklake_snapshot IN SHARE ROW EXCLUSIVE MODE');
        }
      } else {
        await client.query('BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY');
      }
      const result = await work(session);
      session.active = false;
      const completion = await client.query('COMMIT').catch(error => {
        destroy = true;
        throw new CommitOutcomeUnknownError(error);
      });
      if (completion.command !== 'COMMIT') throw new Error('PostgreSQL rolled back the transaction');
      return result;
    } catch (error) {
      if (!destroy) await client.query('ROLLBACK').catch(() => { destroy = true; });
      throw error;
    } finally {
      session.active = false;
      client.release(destroy);
    }
  }

  async close(): Promise<void> {
    this.closed = true;
  }
}
