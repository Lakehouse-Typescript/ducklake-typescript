import { mkdir, open, readFile, unlink } from 'node:fs/promises';
import { dirname, isAbsolute, resolve, sep } from 'node:path';

/** A write must create a new object and resolve only after it is readable. */
export interface FileStore {
  read(path: string): Promise<Uint8Array>;
  write(path: string, bytes: Uint8Array): Promise<void>;
  remove(path: string): Promise<void>;
}

export class LocalFileStore implements FileStore {
  async read(path: string) {
    return readFile(local(path));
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
