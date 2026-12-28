import { mkdir, open, readFile, unlink } from 'node:fs/promises';
import { dirname, isAbsolute, resolve, sep } from 'node:path';
import type { RangeFile } from 'parquet-typescript';

export interface RangeSource {
  readonly size: number;
  readRange(offset: number, length: number, signal?: AbortSignal): Promise<Uint8Array>;
  close?(): Promise<void>;
}

/** A write must create a new object and resolve only after it is readable. */
export interface FileStore {
  read(path: string): Promise<Uint8Array>;
  /** Pin one object version for the scan. The reader closes the source on early exit too. */
  openRangeSource?(path: string, options?: { signal?: AbortSignal }): Promise<RangeSource>;
  /** For immutable objects with a known size in the catalog. */
  readRange?(path: string, offset: number, length: number, signal?: AbortSignal): Promise<Uint8Array>;
  write(path: string, bytes: Uint8Array): Promise<void>;
  remove(path: string): Promise<void>;
}

export class LocalFileStore implements FileStore {
  async read(path: string) {
    return readFile(local(path));
  }

  async openRangeSource(path: string, options?: { signal?: AbortSignal }): Promise<RangeSource> {
    options?.signal?.throwIfAborted();
    const handle = await open(local(path), 'r');
    try {
      const { size } = await handle.stat();
      return {
        size, close: () => handle.close(),
        async readRange(offset, length, signal) {
          const buffer = Buffer.allocUnsafe(length);
          for (let n = 0; n < length;) {
            signal?.throwIfAborted();
            const { bytesRead } = await handle.read(buffer, n, length - n, offset + n);
            if (!bytesRead) throw new Error('Unexpected end of file: ' + path);
            n += bytesRead;
          }
          return buffer;
        },
      };
    } catch (error) { await handle.close(); throw error; }
  }

  async write(path: string, bytes: Uint8Array) {
    await mkdir(dirname(local(path)), { recursive: true });
    const file = await open(path, 'wx');
    try {
      await file.writeFile(bytes);
      await file.sync();
    } catch (error) {
      await unlink(path).catch(() => {});
      throw error;
    } finally {
      await file.close();
    }
  }

  async remove(path: string) {
    await unlink(local(path));
  }
}

const remote = /^[a-z][a-z\d+.-]*:\/\//i;

function local(path: string) {
  if (remote.test(path)) throw new Error('Provide a FileStore for remote paths');
  return path;
}

export function rootPath(path: string) {
  if (!path || path.includes('\0')) throw new Error('Expected a data path');
  const full = remote.test(path) ? path : resolve(path).split(sep).join('/');
  return full.endsWith('/') ? full : full + '/';
}

export function childPath(base: string, path: string, relative: boolean) {
  if (!relative) return path;
  if (isAbsolute(path) || remote.test(path) || path.includes('\\') || path.split('/').includes('..')) {
    throw new Error('Invalid relative DuckLake path');
  }
  return rootPath(base) + path;
}

export function directoryName(name: string) {
  return encodeURIComponent(name).replaceAll('.', '%2E') + '/';
}

/** A bucket-scoped storage operator, such as OpenDAL's S3, GCS or Azure Blob operator. */
export interface ObjectOperator {
  read(key: string): Promise<Uint8Array>;
  openRangeSource(key: string, options?: { signal?: AbortSignal }): Promise<RangeSource>;
  write(key: string, bytes: Uint8Array, options: { ifNotExists: true }): Promise<unknown>;
  delete(key: string): Promise<unknown>;
}

export class ObjectFileStore implements FileStore {
  private readonly prefix: string;
  private readonly operator: ObjectOperator;

  constructor(root: string, operator: ObjectOperator) {
    if (!remote.test(root)) throw new Error('Expected an object storage URI');
    this.prefix = rootPath(root);
    this.operator = operator;
  }

  private key(path: string) {
    const key = path.slice(this.prefix.length);
    if (!path.startsWith(this.prefix) || !key || key.includes('\\') || key.includes('\0') ||
        key.split('/').some(part => part === '.' || part === '..' || part === '')) {
      throw new Error('Invalid object path for ' + this.prefix);
    }
    return key;
  }

  read(path: string) { return this.operator.read(this.key(path)); }
  openRangeSource(path: string, options?: { signal?: AbortSignal }) {
    return this.operator.openRangeSource(this.key(path), options);
  }
  async write(path: string, bytes: Uint8Array) {
    await this.operator.write(this.key(path), bytes, { ifNotExists: true });
  }
  async remove(path: string) { await this.operator.delete(this.key(path)); }
}

export function memoryFile(bytes: Uint8Array): RangeFile {
  return { size: bytes.length, async read(offset, length) { return bytes.subarray(offset, offset + length); } };
}

export async function openFile(storage: FileStore, path: string, expectedSize?: number, signal?: AbortSignal) {
  signal?.throwIfAborted();
  if (expectedSize !== undefined && (!Number.isSafeInteger(expectedSize) || expectedSize < 0)) {
    throw new Error('Invalid catalog file size: ' + path);
  }
  const source = await storage.openRangeSource?.(path, { signal });
  try {
    // Registration discovers the size from the pinned object. Direct ranges need a catalog size.
    const bytes = !source && (!storage.readRange || expectedSize === undefined) ? await storage.read(path) : undefined;
    const size = source ? source.size : bytes?.length ?? expectedSize;
    if (size === undefined || !Number.isSafeInteger(size) || size < 0) throw new Error('Invalid file size: ' + path);
    if (expectedSize !== undefined && size !== expectedSize) throw new Error('File size differs from catalog: ' + path);
    signal?.throwIfAborted();
    const file: RangeFile = {
      size,
      async read(offset, length, request) {
        const active = request && signal ? AbortSignal.any([request, signal]) : signal ?? request;
        active?.throwIfAborted();
        if (!Number.isSafeInteger(offset) || !Number.isSafeInteger(length) ||
            offset < 0 || length < 0 || length > size - offset) throw new Error('Invalid file range: ' + path);
        const data = bytes ? bytes.subarray(offset, offset + length)
          : source ? await source.readRange(offset, length, active)
          : await storage.readRange!(path, offset, length, active);
        active?.throwIfAborted();
        if (data.length !== length) throw new Error('Unexpected range length: ' + path);
        return data;
      },
    };
    return { file, async [Symbol.asyncDispose]() { await source?.close?.(); } };
  } catch (error) { await source?.close?.(); throw error; }
}
