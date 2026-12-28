// Serves the built page and a small read-only JSON API over Gold.
import { join, resolve } from "node:path";
import { openGold } from "./db.ts";
import { health, leagueView, meta } from "./queries.ts";

const root = resolve(import.meta.dir, "../..");
const database = process.env.DUCKDB_PATH ?? resolve(root, "../data/gold/sports_analytics.duckdb");
const gold = openGold(database);

const api: Record<string, (url: URL) => Promise<unknown>> = {
  "/api/meta": () => meta(gold.query),
  "/api/health": () => health(gold.query),
  "/api/league": (url) =>
    leagueView(gold.query, {
      league: url.searchParams.get("league") ?? "",
      season: url.searchParams.get("season") ?? "",
      tournament: url.searchParams.get("tournament") ?? "",
    }),
};

const server = Bun.serve({
  // Only this PC unless told otherwise (the container sets HOST=0.0.0.0).
  hostname: process.env.HOST ?? "127.0.0.1",
  port: Number(process.env.PORT ?? 8460),
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === "/healthz") return new Response("ok");
    const handler = api[url.pathname];
    if (handler) {
      try {
        return Response.json(await handler(url));
      } catch (error) {
        console.error(error);
        return Response.json({ error: "No data yet. Run the pipeline, then reload." }, { status: 503 });
      }
    }
    // Only files the build produced; names with slashes never reach the disk.
    const name = url.pathname === "/" ? "index.html" : url.pathname.slice(1);
    const file = Bun.file(join(root, "dist", name));
    if (/^[\w.-]+$/.test(name) && (await file.exists())) return new Response(file);
    return new Response("not found", { status: 404 });
  },
});

console.log(`Soccer dashboard: ${server.url} (data: ${database})`);
