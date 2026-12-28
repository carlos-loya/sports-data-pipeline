import { afterAll, beforeAll, expect, test } from "bun:test";
import { DuckDBInstance } from "@duckdb/node-api";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openGold } from "./db.ts";
import { meta } from "./queries.ts";

let folder: string;
let file: string;

async function write(sql: string) {
  const instance = await DuckDBInstance.create(file);
  const connection = await instance.connect();
  await connection.run(sql);
  connection.closeSync();
  instance.closeSync();
}

beforeAll(async () => {
  folder = await mkdtemp(join(tmpdir(), "gold-test-"));
  file = join(folder, "analytics.duckdb");
  await write(`CREATE SCHEMA gold;
    CREATE TABLE gold.soccer_load AS SELECT TIMESTAMP '2026-01-01 06:00:00' AS loaded_at;
    CREATE TABLE gold.soccer_coverage AS SELECT 'La Liga' AS league, '2025-2026' AS season, '' AS tournament, 1 AS played;`);
});
afterAll(() => rm(folder, { recursive: true, force: true }));

test("reads a copy, so the pipeline can write while the dashboard is open", async () => {
  const gold = openGold(file);
  expect((await meta(gold.query)).loadedAt).toBe("2026-01-01T06:00:00Z");

  // would fail with a lock error if the dashboard held the original
  await write("INSERT INTO gold.soccer_coverage VALUES ('Liga MX', '2025-2026', 'Apertura', 5)");

  expect((await meta(gold.query)).seasons.map((s) => s.league)).toEqual(["La Liga", "Liga MX"]);
  await gold.close();
});
