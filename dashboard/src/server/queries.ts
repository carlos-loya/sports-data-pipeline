// Read-only queries over the `app` tables the pipeline builds (sports_pipeline.insights).
import type { Bin, Coverage, DataView, Flag, Game, GameView, Home, Lineage, Market, Meta, Score, TeamGame, TeamSeason, TeamView } from "../types.ts";
import type { Query } from "./db.ts";

const day = (column: string) => `strftime(${column}, '%Y-%m-%d')`;
const stamp = (column: string) => `strftime(${column}, '%Y-%m-%dT%H:%M:%SZ')`;
const GAME = `sport, league, season, game_id, ${day("game_date")} AS date, ${stamp("kickoff_utc")} AS kickoff, stage, status,
  home, away, neutral, home_score, away_score, p_home, p_draw, p_away, margin, odds_home, odds_draw, odds_away, odds_kind,
  spread, total_line, p_model_home`;
const TEAM_GAME = `t.game_id, t.season, ${day("t.game_date")} AS date, t.stage, t.team, t.opponent, t.is_home, t.neutral,
  t.pf, t.pa, t.result, t.points, t.exp_points, t.exp_var, t.rest_days, o.rating AS opponent_rating`;
const WITH_OPPONENT = `app.team_games t LEFT JOIN app.teams o
  ON o.league = t.league AND o.season = t.season AND o.team = t.opponent`;

export async function meta(q: Query): Promise<Meta> {
  const [info] = await q<{ builtAt: string; today: string }>(
    `SELECT ${stamp("built_at")} AS "builtAt", ${day("today")} AS today FROM app.meta`);
  const seasons = await q<{ sport: Meta["leagues"][0]["sport"]; league: string; season: string }>(
    `SELECT DISTINCT sport, league, season FROM app.teams ORDER BY sport DESC, league, season DESC`);
  const leagues: Meta["leagues"] = [];
  for (const s of seasons) {
    const found = leagues.find((l) => l.league === s.league);
    if (found) found.seasons.push(s.season);
    else leagues.push({ sport: s.sport, league: s.league, seasons: [s.season] });
  }
  const teams = await q<Meta["teams"][0]>(
    `SELECT sport, league, max(season) AS season, team FROM app.teams GROUP BY sport, league, team ORDER BY team`);
  const issues = await q<Meta["issues"][0]>(`SELECT * FROM app.issues`);
  return { builtAt: info!.builtAt, today: info!.today, leagues, teams, issues };
}

export async function home(q: Query): Promise<Home> {
  const games = await q<Game>(`SELECT ${GAME} FROM app.games, app.meta
    WHERE status = 'scheduled' AND game_date >= today AND game_date <= today + 8 ORDER BY game_date, kickoff_utc, home`);
  const flags = await q<Flag>(`SELECT * FROM app.flags ORDER BY weight DESC`);
  const latest = await q<Game>(`SELECT ${GAME} FROM app.games WHERE status = 'played'
    QUALIFY row_number() OVER (PARTITION BY league ORDER BY game_date DESC, kickoff_utc DESC) <= 3 ORDER BY date DESC`);
  return { games, flags, latest };
}

const standings = (q: Query, league: string, season: string) =>
  q<TeamSeason>(`SELECT * FROM app.teams WHERE league = $league AND season = $season
    ORDER BY points / played DESC, pf - pa DESC, team`, { league, season });

export async function gameView(q: Query, id: string): Promise<GameView | null> {
  const [game] = await q<Game>(`SELECT ${GAME} FROM app.games WHERE game_id = $id`, { id });
  if (!game) return null;
  const league = await standings(q, game.league, game.season);
  const sides = [game.home, game.away];
  const form: TeamGame[][] = [];
  const split: GameView["split"] = [];
  const rest: (number | null)[] = [];
  for (const team of sides) {
    // Only games before this one, so a past game reads as it did beforehand.
    const before = { team, league: game.league, date: game.date };
    form.push((await q<TeamGame>(`SELECT ${TEAM_GAME} FROM ${WITH_OPPONENT}
      WHERE t.team = $team AND t.league = $league AND t.status = 'played' AND t.game_date < CAST($date AS DATE)
      ORDER BY t.game_date DESC LIMIT 10`, before)).reverse());
    split.push(...await q<GameView["split"][0]>(`SELECT team, CASE WHEN is_home THEN 'home' ELSE 'away' END AS venue,
        count(*) AS played, count(*) FILTER (result = 'W') AS w, count(*) FILTER (result = 'D') AS d,
        count(*) FILTER (result = 'L') AS l, avg(pf) AS pf, avg(pa) AS pa
      FROM app.team_games WHERE team = $team AND league = $league AND season = $season AND NOT neutral AND status = 'played'
        AND game_date < CAST($date AS DATE) GROUP BY team, is_home`, { ...before, season: game.season }));
    const [last] = await q<{ days: number | null }>(`SELECT date_diff('day', max(game_date), CAST($date AS DATE)) AS days
      FROM app.games WHERE league = $league AND (home = $team OR away = $team) AND season = $season
        AND game_date < CAST($date AS DATE)`, { ...before, season: game.season });
    rest.push(last?.days ?? null);
  }
  const meetings = await q<Game>(`SELECT ${GAME} FROM app.games WHERE league = $league AND status = 'played'
      AND game_date < CAST($date AS DATE) AND ((home = $home AND away = $away) OR (home = $away AND away = $home))
    ORDER BY game_date DESC LIMIT 10`, { league: game.league, date: game.date, home: game.home, away: game.away });
  return {
    game,
    flags: await q<Flag>(`SELECT * FROM app.flags WHERE game_id = $id ORDER BY weight DESC`, { id }),
    teams: sides.map((t) => league.find((r) => r.team === t)).filter((r): r is TeamSeason => !!r),
    league,
    form: { home: form[0]!, away: form[1]! },
    split,
    rest: { home: rest[0] ?? null, away: rest[1] ?? null },
    meetings,
  };
}

export async function teamView(q: Query, p: { league: string; season: string; team: string }): Promise<TeamView> {
  const league = await standings(q, p.league, p.season);
  const games = await q<TeamGame>(`SELECT ${TEAM_GAME} FROM ${WITH_OPPONENT}
    WHERE t.league = $league AND t.season = $season AND t.team = $team AND t.status = 'played' ORDER BY t.game_date`, p);
  const upcoming = await q<Game>(`SELECT ${GAME} FROM app.games, app.meta WHERE league = $league AND status = 'scheduled'
      AND game_date >= today AND (home = $team OR away = $team) ORDER BY game_date LIMIT 6`,
    { league: p.league, team: p.team });
  const seasons = await q<{ season: string }>(`SELECT season FROM app.teams WHERE league = $league AND team = $team
    ORDER BY season DESC`, { league: p.league, team: p.team });
  return { team: league.find((r) => r.team === p.team) ?? null, league, games, upcoming, seasons: seasons.map((s) => s.season) };
}

export const leagueView = async (q: Query, p: { league: string; season: string }) => ({
  teams: await standings(q, p.league, p.season),
});

export async function market(q: Query): Promise<Market> {
  return {
    bins: await q<Bin>(`SELECT * FROM app.calibration ORDER BY league, outcome, bin`),
    scores: await q<Score>(`SELECT * FROM app.calibration_summary ORDER BY league`),
  };
}

export async function dataView(q: Query): Promise<DataView> {
  const [lineage] = await q<{ json: string }>(`SELECT json FROM app.lineage`);
  return {
    lineage: lineage ? (JSON.parse(lineage.json) as Lineage | null) : null,
    coverage: await q<Coverage>(`SELECT sport, league, season, played, regular, upcoming, with_odds, with_stats, with_xg,
      ${day("first")} AS first, ${day("last")} AS last FROM app.coverage ORDER BY sport DESC, league, season DESC`),
    issues: await q<Meta["issues"][0]>(`SELECT * FROM app.issues`),
    freshness: await q<DataView["freshness"][0]>(`SELECT sport, ${stamp("fetched_at")} AS fetched_at FROM app.freshness`),
  };
}
