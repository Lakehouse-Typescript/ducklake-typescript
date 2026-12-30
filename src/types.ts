import type { ParquetReadLimits } from 'parquet-typescript';
import type { SqlCatalog } from './sql.js';
import type { FileStore } from './storage.js';
import type { Column, DataType, Row, Value } from './values.js';

export interface OpenOptions {
  /** A SQLite filename or a catalog adapter. The lake owns the adapter until close(). */
  catalog: string | SqlCatalog;
  /** Defaults to <catalog>.files/ for a new SQLite catalog. */
  dataPath?: string;
  storage?: FileStore;
  /** Set to false to require an initialized catalog. */
  create?: boolean;
  readOnly?: boolean;
}

export interface Snapshot {
  id: number;
  time: Date;
  schemaVersion: number;
  nextCatalogId: number;
  nextFileId: number;
  changes: string;
  author: string | null;
  message: string | null;
  extraInfo: string | null;
}

export interface CommitOptions {
  expectedSnapshot?: number;
  author?: string;
  message?: string;
  extraInfo?: string;
}

export interface ColumnDefinition {
  name: string;
  type: DataType;
  nullable?: boolean;
  default?: Value;
}

export interface Schema {
  id: number;
  name: string;
  path: string;
}

export interface Table {
  id: number;
  schema: string;
  name: string;
  path: string;
  columns: Column[];
  partitionBy: string[];
  partitionId: number | null;
  transforms: string[];
}

/** Scalar table or record batch from arrow-typescript or Apache Arrow JS. */
export interface ArrowInput {
  readonly numRows: number;
  readonly numCols: number;
  readonly schema: { readonly fields: readonly {
    readonly name: string;
    readonly type: unknown;
    readonly nullable: boolean;
  }[] };
  getChildAt(index: number): {
    readonly type: unknown;
    readonly length: number;
    get(index: number): unknown;
  } | null;
}

export interface AppendOptions extends CommitOptions {
  /** Store this batch in the SQL catalog, useful for small inserts. */
  inline?: boolean;
}

export interface AppendStreamOptions extends CommitOptions {
  /** Maximum number of rows grouped into Parquet files at once. Default 8192. */
  batchSize?: number;
  /** Checked between rows and file writes. Pass this signal to the source as well. */
  signal?: AbortSignal;
}

export type PartitionTransform = 'identity' | 'year' | 'month' | 'day' | 'hour'
  | 'epoch_year' | 'epoch_month' | 'epoch_day' | 'epoch_hour';
export type PartitionKey = string | { column: string; transform: PartitionTransform };

export interface CreateTableOptions extends CommitOptions {
  partitionBy?: readonly PartitionKey[];
}

export interface AtSnapshot {
  /** An exact snapshot id or the last commit at or before a time. */
  snapshot?: number | Date;
}

/** A reusable table scan. The catalog and storage stay owned by the open DuckLake. */
export interface PinnedTable extends AsyncIterable<Row> {
  readonly snapshotId: number;
  readonly tableId: number;
  readonly columns: readonly Readonly<Pick<Column, 'id' | 'name' | 'type' | 'nullable'>>[];
  scan(options?: Omit<ReadOptions, 'snapshot'>): AsyncGenerator<Row>;
  read(options?: Omit<ReadOptions, 'snapshot'>): Promise<Row[]>;
}

export type Predicate = (row: Readonly<Row>) => boolean;

export interface ScanReadLimits extends ParquetReadLimits { rowGroupBytes?: number }

export interface AddFilesOptions extends CommitOptions {
  signal?: AbortSignal;
  /** Apply the scan limits while validating all columns of each file. */
  readLimits?: ScanReadLimits;
}

export interface ReadOptions extends AtSnapshot {
  signal?: AbortSignal;
  /** Limits for one Parquet reader and its projected row groups. */
  readLimits?: ScanReadLimits;
  columns?: readonly string[];
  /** Equality filters are combined with AND and support file-level pruning. */
  where?: Readonly<Row> | Predicate;
  limit?: number;
}

export interface ParquetFile {
  id: number;
  path: string;
  sizeBytes: number;
  footerSize: number | null;
  rowGroupCount: number | null;
  partialMax: number | null;
}

export interface DataFile extends ParquetFile {
  recordCount: number;
  partitionId: number | null;
  partitionValues: (string | null)[];
  rowIdStart: number | null;
  beginSnapshot: number;
  deleteFile: (ParquetFile & { deleteCount: number }) | null;
  inlineDeletes: number[];
  mapping?: Record<string, number>;
}

export interface TableStats {
  recordCount: number;
  nextRowId: number;
  fileSizeBytes: number;
}
