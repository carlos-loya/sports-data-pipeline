import { afterAll, beforeAll, expect, test } from "bun:test";
import { DuckDBInstance } from "@duckdb/node-api";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openGold } from "./db.ts";
import { gameView, meta } from "./queries.ts";

let folder: string;
let file: string;

async function write(sql: string) {
  const instance = await DuckDBInstance.create(file);
  const connection = await instance.connect();
  await connection.run(sql);
  connection.closeSync();
  instance.closeSync();
}

const game = (id: string, date: string, status: string) =>
  `('soccer','La Liga','2025-2026','${id}',DATE '${date}',NULL,'regular','${status}','A','B',false,
    NULL,NULL,0.5,0.3,0.2,0.05,2.0,3.3,4.8,'closing',NULL,NULL,NULL)`;

beforeAll(async () => {
  folder = await mkdtemp(join(tmpdir(), "gold-test-"));
  file = join(folder, "analytics.duckdb");
  await write(`CREATE SCHEMA app;
    CREATE TABLE app.meta AS SELECT TIMESTAMP '2026-01-01 06:00:00' AS built_at, DATE '2026-01-01' AS today;
    CREATE TABLE app.issues (sport VARCHAR, severity VARCHAR, count INT, message VARCHAR);
    CREATE TABLE app.games (sport VARCHAR, league VARCHAR, season VARCHAR, game_id VARCHAR, game_date DATE,
      kickoff_utc TIMESTAMP, stage VARCHAR, status VARCHAR, home VARCHAR, away VARCHAR, neutral BOOLEAN,
      home_score DOUBLE, away_score DOUBLE, p_home DOUBLE, p_draw DOUBLE, p_away DOUBLE, margin DOUBLE,
      odds_home DOUBLE, odds_draw DOUBLE, odds_away DOUBLE, odds_kind VARCHAR, spread DOUBLE, total_line DOUBLE,
      p_model_home DOUBLE);
    INSERT INTO app.games VALUES ${game("past", "2025-09-01", "played")}, ${game("this", "2025-10-01", "played")},
      ${game("later", "2025-11-01", "played")};
    CREATE TABLE app.teams (sport VARCHAR, league VARCHAR, season VARCHAR, team VARCHAR, played INT, points DOUBLE,
      pf DOUBLE, pa DOUBLE, rating DOUBLE);
    INSERT INTO app.teams VALUES ('soccer','La Liga','2025-2026','A',3,9,2,0,1.0), ('soccer','La Liga','2025-2026','B',3,0,0,2,-1.0);
    CREATE TABLE app.team_games (game_id VARCHAR, league VARCHAR, season VARCHAR, game_date DATE, stage VARCHAR,
      status VARCHAR, team VARCHAR, opponent VARCHAR, is_home BOOLEAN, neutral BOOLEAN, pf DOUBLE, pa DOUBLE, result VARCHAR,
      points DOUBLE, exp_points DOUBLE, exp_var DOUBLE, rest_days INT);
    INSERT INTO app.team_games SELECT game_id, league, season, game_date, stage, status, 'A', 'B', true, false, 1, 0, 'W', 3, 1.8, 1.5, 7
      FROM app.games;
    INSERT INTO app.team_games VALUES ('unplayed','La Liga','2025-2026',DATE '2025-09-20','regular','scheduled',
      'A','B',true,false,NULL,NULL,'',NULL,1.8,1.5,7);
    CREATE TABLE app.flags (game_id VARCHAR, weight DOUBLE);`);
});
afterAll(() => rm(folder, { recursive: true, force: true }));

test("a game page uses only games played before that game", async () => {
  const gold = openGold(file);
  const view = await gameView(gold.query, "this");
  expect(view!.form.home.map((g) => g.game_id)).toEqual(["past"]);
  expect(view!.meetings.map((g) => g.game_id)).toEqual(["past"]);
  expect(view!.rest.home).toBe(30);
  await gold.close();
});

test("reads a copy, so the pipeline can write while the dashboard is open", async () => {
  const gold = openGold(file);
  expect((await meta(gold.query)).builtAt).toBe("2026-01-01T06:00:00Z");

  // would fail with a lock error if the dashboard held the original
  await write("INSERT INTO app.teams VALUES ('soccer','Liga MX','2025-2026','C',1,3,1,0,0.1)");

  expect((await meta(gold.query)).leagues.map((l) => l.league)).toEqual(["La Liga", "Liga MX"]);
  await gold.close();
});
