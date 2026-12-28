// Read Gold without ever locking the pipeline out: queries run on a private copy of the
// DuckDB file, refreshed whenever the original changes.
import { DuckDBInstance, type DuckDBConnection } from "@duckdb/node-api";
import { copyFile, mkdtemp, rm, stat } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

export type Row = Record<string, unknown>;
export type Query = <T = Row>(sql: string, params?: Record<string, string>) => Promise<T[]>;

interface Snapshot { stamp: string; path: string; instance: DuckDBInstance; connection: DuckDBConnection }

/** DuckDB hands back bigints; the page wants numbers. */
const plain = (value: unknown): unknown => (typeof value === "bigint" ? Number(value) : value);

export function openGold(source: string) {
  let snapshot: Snapshot | null = null;
  let loading: Promise<void> | null = null;
  let folder: string | null = null;

  async function refresh() {
    const info = await stat(source);
    const stamp = `${info.mtimeMs}-${info.size}`;
    if (snapshot?.stamp === stamp) return;
    folder ??= await mkdtemp(join(tmpdir(), "soccer-gold-"));
    const path = join(folder, `${stamp}.duckdb`);
    await copyFile(source, path);
    const instance = await DuckDBInstance.create(path, { access_mode: "READ_ONLY" });
    const connection = await instance.connect();
    await connection.run("SELECT 1 FROM gold.soccer_load LIMIT 1"); // a torn or empty copy fails here
    const old = snapshot;
    snapshot = { stamp, path, instance, connection };
    if (old) {
      // Give requests already running on the old copy time to finish.
      setTimeout(async () => {
        old.connection.closeSync();
        old.instance.closeSync();
        await rm(old.path, { force: true });
      }, 5000).unref();
    }
  }

  const query: Query = async <T = Row>(sql: string, params?: Record<string, string>) => {
    loading ??= refresh().finally(() => (loading = null));
    try {
      await loading;
    } catch (error) {
      if (!snapshot) throw error; // nothing older to fall back on
      console.warn("keeping the previous snapshot:", String(error));
    }
    const reader = await snapshot!.connection.runAndReadAll(sql, params);
    return reader
      .getRowObjectsJS()
      .map((row) => Object.fromEntries(Object.entries(row).map(([k, v]) => [k, plain(v)])) as T);
  };

  async function close() {
    snapshot?.connection.closeSync();
    snapshot?.instance.closeSync();
    snapshot = null;
    if (folder) await rm(folder, { recursive: true, force: true });
    folder = null;
  }

  return { query, close };
}
