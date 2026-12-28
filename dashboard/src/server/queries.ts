// Every question the page asks, as SQL over the Gold tables.
import type { Health, LeagueSeason, LeagueView, Match, Meta, TableRow } from "../types.ts";
import type { Query, Row } from "./db.ts";

const loadedAt = async (q: Query) =>
  (await q<{ t: string }>(`SELECT strftime(MAX(loaded_at), '%Y-%m-%dT%H:%M:%SZ') AS t FROM gold.soccer_load`))[0]!.t;

export async function meta(q: Query): Promise<Meta> {
  const seasons = await q<LeagueSeason>(
    `SELECT league, season, tournament FROM gold.soccer_coverage WHERE played > 0 ORDER BY league, season, tournament`,
  );
  return { loadedAt: await loadedAt(q), seasons };
}

const STATS = ["ht_goals", "xg", "shots", "shots_on_target", "corners", "fouls", "yellows", "reds"];
const MATCH_SQL = (table: "soccer_matches" | "soccer_fixtures") => `
  WITH odds AS (
    SELECT match_id, book, home_odds, draw_odds, away_odds FROM gold.soccer_match_odds
    WHERE timing = 'closing' AND book IN ('average', 'pinnacle')
    QUALIFY ROW_NUMBER() OVER (PARTITION BY match_id ORDER BY book) = 1
  )
  SELECT m.match_id AS id, strftime(m.match_date, '%Y-%m-%d') AS date, m.stage, m.round,
    m.home_team AS home, m.away_team AS away, m.home_goals AS "homeGoals", m.away_goals AS "awayGoals", m.status,
    s.match_id AS has_stats, ${STATS.flatMap((n) => [`s.home_${n}`, `s.away_${n}`]).join(", ")},
    o.book, o.home_odds, o.draw_odds, o.away_odds
  FROM gold.${table} m
  LEFT JOIN gold.soccer_match_stats s USING (match_id)
  LEFT JOIN odds o USING (match_id)
  WHERE m.league = $league AND m.season = $season AND m.tournament = $tournament`;

function toMatch(row: Row): Match {
  const { id, date, stage, round, home, away, homeGoals, awayGoals, status, has_stats, book, home_odds, draw_odds, away_odds, ...stats } = row;
  return {
    id, date, stage, round, home, away, homeGoals, awayGoals, status,
    stats: has_stats ? stats : null,
    odds: book ? { book, home: home_odds, draw: draw_odds, away: away_odds } : null,
  } as Match;
}

/** One row per team per regular-phase match, oldest first. */
const SIDES = `
  sides AS (
    SELECT match_date, home_team AS team, away_team AS opponent, home_goals AS gf, away_goals AS ga, 'H' AS venue
    FROM gold.soccer_matches WHERE league = $league AND season = $season AND tournament = $tournament AND stage = 'regular'
    UNION ALL
    SELECT match_date, away_team, home_team, away_goals, home_goals, 'A'
    FROM gold.soccer_matches WHERE league = $league AND season = $season AND tournament = $tournament AND stage = 'regular'
  )`;

export async function leagueView(q: Query, pick: LeagueSeason): Promise<LeagueView> {
  const params = { league: pick.league, season: pick.season, tournament: pick.tournament };
  const standings = await q<Omit<TableRow, "form">>(
    `SELECT rank, team, matches_played::INT AS played, wins::INT AS wins, draws::INT AS draws, losses::INT AS losses,
       goals_for::INT AS "goalsFor", goals_against::INT AS "goalsAgainst", goal_difference::INT AS "goalDifference",
       points::INT AS points, xg_for AS "xgFor", xg_against AS "xgAgainst"
     FROM gold.v_soccer_league_standings
     WHERE league = $league AND season = $season AND tournament = $tournament ORDER BY rank`,
    params,
  );
  const sides = await q<{ team: string; date: string; opponent: string; gf: number; ga: number; venue: string }>(
    `WITH ${SIDES} SELECT team, strftime(match_date, '%Y-%m-%d') AS date, opponent, gf, ga, venue FROM sides ORDER BY match_date, team`,
    params,
  );
  const form = new Map<string, TableRow["form"]>();
  const points = new Map<string, number>();
  const race: LeagueView["race"] = [];
  const played = new Map<string, number>();
  for (const s of sides) {
    const outcome = s.gf > s.ga ? "W" : s.gf < s.ga ? "L" : "D";
    const list = form.get(s.team) ?? [];
    list.push({ outcome, date: s.date, label: `${s.gf}-${s.ga} ${s.venue === "H" ? "v" : "at"} ${s.opponent}` });
    form.set(s.team, list);
    const total = (points.get(s.team) ?? 0) + (outcome === "W" ? 3 : outcome === "D" ? 1 : 0);
    points.set(s.team, total);
    played.set(s.team, (played.get(s.team) ?? 0) + 1);
    race.push({ team: s.team, match: played.get(s.team)!, points: total, date: s.date });
  }

  const matches = (await q(`${MATCH_SQL("soccer_matches")} ORDER BY m.match_date DESC, home`, params)).map(toMatch);
  const fixtures = async (status: "scheduled" | "awaiting_result") =>
    (await q(`${MATCH_SQL("soccer_fixtures")} AND m.status = '${status}' ORDER BY m.match_date, home LIMIT 12`, params)).map(toMatch);

  const trends = await q<LeagueView["trends"][number]>(
    `SELECT season, COUNT(*)::INT AS matches, AVG(home_goals + away_goals)::DOUBLE AS "goalsPerMatch",
       AVG((result = 'H')::INT)::DOUBLE AS "homeWin", AVG((result = 'D')::INT)::DOUBLE AS draw,
       AVG((result = 'A')::INT)::DOUBLE AS "awayWin",
       season < (SELECT MAX(season) FROM gold.soccer_coverage WHERE league = $league) AS complete
     FROM gold.soccer_matches WHERE league = $league GROUP BY season ORDER BY season`,
    { league: pick.league },
  );

  return {
    table: standings.map((row) => ({ ...row, form: (form.get(row.team) ?? []).slice(-5) })),
    results: matches.filter((m) => m.stage === "regular"),
    playoffs: matches.filter((m) => m.stage === "playoff"),
    awaiting: await fixtures("awaiting_result"),
    upcoming: await fixtures("scheduled"),
    race, trends,
  };
}

export async function health(q: Query): Promise<Health> {
  return {
    loadedAt: await loadedAt(q),
    coverage: await q(
      `SELECT league, season, tournament, played::INT AS played, playoff::INT AS playoff, upcoming::INT AS upcoming,
         missing::INT AS missing, with_stats::INT AS "withStats", with_xg::INT AS "withXg",
         with_closing_odds::INT AS "withOdds", crosschecked::INT AS checked
       FROM gold.soccer_coverage ORDER BY league, season, tournament`,
    ),
    findings: await q(`SELECT "check", severity, league, season, detail FROM gold.soccer_quality ORDER BY "check", league, detail`),
    sources: await q(
      `SELECT league, source, strftime(MAX(fetched_at), '%Y-%m-%dT%H:%M:%SZ') AS "fetchedAt",
         COUNT(*)::INT AS files, SUM(rows)::INT AS rows
       FROM gold.soccer_sources GROUP BY league, source ORDER BY league, source`,
    ),
  };
}
