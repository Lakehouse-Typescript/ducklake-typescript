import type { SqlSession } from './sql.js';
import type { FileStore } from './storage.js';
import type { CommitOptions, Snapshot } from './types.js';

interface SnapshotRow {
  snapshot_id: number;
  snapshot_time: string | Date;
  schema_version: number;
  next_catalog_id: number;
  next_file_id: number;
  changes_made: string | null;
  author: string | null;
  commit_message: string | null;
  commit_extra_info: string | null;
}

function fromRow(row: SnapshotRow): Snapshot {
  // DuckDB's SQLite timestamps may have a bare hour offset, e.g. +01.
  const raw = row.snapshot_time;
  const time = new Date(typeof raw === 'string' ? raw.replace(/([+-]\d\d)$/, '$1:00') : raw);
  if (!Number.isFinite(time.getTime())) throw new Error('Invalid snapshot timestamp');
  return {
    id: row.snapshot_id, time, schemaVersion: row.schema_version,
    nextCatalogId: row.next_catalog_id, nextFileId: row.next_file_id,
    changes: row.changes_made ?? '', author: row.author,
    message: row.commit_message, extraInfo: row.commit_extra_info,
  };
}

const select = `SELECT s.*, c.changes_made, c.author, c.commit_message, c.commit_extra_info
  FROM ducklake_snapshot s LEFT JOIN ducklake_snapshot_changes c ON s.snapshot_id = c.snapshot_id`;

export async function history(sql: SqlSession) {
  return (await sql.all<SnapshotRow>(select + ' ORDER BY s.snapshot_id')).map(fromRow);
}

export async function snapshot(sql: SqlSession, at?: number | Date): Promise<Snapshot> {
  if (at instanceof Date) {
    if (!Number.isFinite(at.getTime())) throw new Error('Invalid snapshot date');
    if (sql.dialect === 'postgres') {
      // Compare TIMESTAMPTZ before the driver converts it to a millisecond Date.
      const [row] = await sql.all<SnapshotRow>(select +
        ' WHERE s.snapshot_time <= ? ORDER BY s.snapshot_id DESC LIMIT 1', at.toISOString());
      if (row) return fromRow(row);
    } else {
      // SQLite catalogs mix UTC offsets and timestamp layouts. Date handles
      // those offsets, but a nonzero fraction after the third digit breaks a tie.
      const rows = await sql.all<SnapshotRow>(select + ' ORDER BY s.snapshot_id DESC');
      for (const row of rows) {
        const found = fromRow(row);
        if (found.time > at) continue;
        if (found.time.getTime() === at.getTime() && typeof row.snapshot_time === 'string'
          && /\.\d{3}\d*[1-9]/.test(row.snapshot_time)) continue;
        return found;
      }
    }
  } else {
    if (at !== undefined && (!Number.isSafeInteger(at) || at < 0)) throw new Error('Invalid snapshot id');
    const [row] = at === undefined
      ? await sql.all<SnapshotRow>(select + ' ORDER BY s.snapshot_id DESC LIMIT 1')
      : await sql.all<SnapshotRow>(select + ' WHERE s.snapshot_id = ?', at);
    if (row) return fromRow(row);
  }
  throw new Error(`Snapshot not found: ${at}`);
}

export interface Context {
  sql: SqlSession;
  storage: FileStore;
  basePath: string;
  id: number;
}

export class Commit implements Context {
  readonly changes = new Set<string>();
  readonly files: string[] = [];
  readonly id: number;
  private readonly versioned = new Set<number>();
  private readonly materialized = new Set<number>();
  private schemaChanged = false;
  private nextCatalogId: number;
  private nextFileId: number;

  constructor(
    readonly sql: SqlSession, readonly storage: FileStore, readonly basePath: string,
    readonly parent: Snapshot, readonly options: CommitOptions,
  ) {
    if (options.expectedSnapshot !== undefined && options.expectedSnapshot !== parent.id) {
      throw new Error(`Snapshot conflict: expected ${options.expectedSnapshot}, found ${parent.id}`);
    }
    this.id = parent.id + 1;
    this.nextCatalogId = parent.nextCatalogId;
    this.nextFileId = parent.nextFileId;
  }

  catalogId() { return this.nextCatalogId++; }
  fileId() { return this.nextFileId++; }

  changeSchema(change: string, tableId?: number) {
    if (tableId !== undefined && this.materialized.has(tableId)) {
      throw new Error('Apply schema changes before inlining rows in the same transaction');
    }
    this.schemaChanged = true;
    this.changes.add(change);
    if (tableId !== undefined) this.versioned.add(tableId);
  }

  async schemaVersion(tableId: number) {
    if (!this.versioned.has(tableId)) {
      const [row] = await this.sql.all<{schema_version: number}>(`SELECT schema_version FROM ducklake_schema_versions
        WHERE table_id = ? ORDER BY begin_snapshot DESC LIMIT 1`, tableId);
      if (!row) throw new Error('Missing table schema version');
      return row.schema_version;
    }
    const version = this.parent.schemaVersion + 1;
    if (!this.materialized.has(tableId)) {
      await this.sql.run(`INSERT INTO ducklake_schema_versions
        (begin_snapshot, schema_version, table_id) VALUES (?, ?, ?)`, this.id, version, tableId);
      this.materialized.add(tableId);
    }
    return version;
  }

  async write(path: string, bytes: Uint8Array) {
    await this.storage.write(path, bytes);
    this.files.push(path);
  }

  async finish(): Promise<Snapshot> {
    if (!this.changes.size) return this.parent;
    const { author = null, message = null, extraInfo = null } = this.options;
    for (const text of [author, message, extraInfo]) {
      if (text !== null && (typeof text !== 'string' || text.includes('\0'))) {
        throw new Error('Commit metadata must be text without NUL');
      }
    }
    if (!message) {
      const [setting] = await this.sql.all<{value:string}>(
        "SELECT value FROM ducklake_metadata WHERE key = 'require_commit_message' AND scope IS NULL");
      if (setting?.value === 'true') throw new Error('This catalog requires a commit message');
    }
    const schemaVersion = this.parent.schemaVersion + Number(this.schemaChanged);
    const time = new Date(Math.max(Date.now(), this.parent.time.getTime() + 1));
    const changes = [...this.changes].join(',');
    const { id, nextCatalogId, nextFileId } = this;
    if (![id, schemaVersion, nextCatalogId, nextFileId].every(Number.isSafeInteger)) {
      throw new RangeError('Catalog counter exceeds safe integer range');
    }
    await this.sql.run(`INSERT INTO ducklake_snapshot
      (snapshot_id, snapshot_time, schema_version, next_catalog_id, next_file_id) VALUES (?, ?, ?, ?, ?)`,
      id, time.toISOString(), schemaVersion, nextCatalogId, nextFileId);
    await this.sql.run(`INSERT INTO ducklake_snapshot_changes
      (snapshot_id, changes_made, author, commit_message, commit_extra_info) VALUES (?, ?, ?, ?, ?)`,
      id, changes, author, message, extraInfo);
    for (const tableId of this.versioned) await this.schemaVersion(tableId);
    return { id, time, schemaVersion, nextCatalogId, nextFileId, changes, author, message, extraInfo };
  }
}
