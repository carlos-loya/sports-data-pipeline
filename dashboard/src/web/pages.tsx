// One component per question. See ../../DESIGN.md.
import { useState } from "preact/hooks";
import type { DataView, Flag, Game, GameView, Home, Market, Meta, Sport, TeamSeason, TeamView } from "../types.ts";
import { Calibration, Form, Luck, Ratings, Tale, VsMarket } from "./charts.tsx";
import { tip } from "./tip.ts";
import {
  Badge, Card, Chip, fix, gameLink, href, kickoffTime, Loading, MEASURES, OddsBar, pct, prettyDay, rank, reason, shortSeason,
  signed, SPORTS, Table, teamLink, Term, unit, useData,
} from "./ui.tsx";

const when = (g: Game, today: string) => `${prettyDay(g.date, today)}${g.kickoff ? ` · ${kickoffTime(g.kickoff)}` : ""}`;

function Matchup({ game, today, flags }: { game: Game; today: string; flags: Flag[] }) {
  return (
    <a class="matchup" href={gameLink(game)}>
      <span class="meta">{game.league} · {when(game, today)}</span>
      <span class="sides">
        <span><Badge team={game.home} side="home" />{game.home}</span>
        <span><Badge team={game.away} side="away" />{game.away}</span>
      </span>
      {game.p_home == null ? <span class="meta">{game.sport === "nba" ? "no free NBA odds" : "odds not published yet"}</span> : <OddsBar game={game} />}
      {flags.length > 0 && (
        <span class="why">
          {flags.map((f) => (
            <span class={f.noise} tabIndex={0} {...tip(`${f.detail}${f.noise === "fact" ? "" : ` Evidence: ${f.noise}.`}`)}>
              <b>{reason(f).who}</b> {reason(f).what} <em>{f.stat}</em>
            </span>
          ))}
        </span>
      )}
    </a>
  );
}

export function HomePage({ meta }: { meta: Meta }) {
  const { data, error } = useData<Home>("/api/home");
  const [sport, setSport] = useState<Sport | "all">("all");
  const [all, setAll] = useState(false);
  if (!data) return <Loading error={error} />;
  const games = data.games.filter((g) => sport === "all" || g.sport === sport);
  const byGame = (id: string) => data.flags.filter((f) => f.game_id === id && f.kind !== "thin");
  const score = (g: Game) => byGame(g.game_id).reduce((s, f) => s + f.weight, 0);
  const flagged = games.filter((g) => score(g) > 0).sort((a, b) => score(b) - score(a) || a.date.localeCompare(b.date));
  // One team's streak must not fill the whole top row.
  const seen = new Map<string, number>();
  const top: Game[] = [];
  // Across all sports, two each at most on the first pass, so each gets a look.
  for (const g of flagged) {
    const teams = byGame(g.game_id).map((f) => f.team ?? "");
    const crowded = sport === "all" && top.filter((x) => x.sport === g.sport).length >= 2;
    if (top.length < 6 && !crowded && !teams.some((t) => seen.has(t))) {
      top.push(g);
      for (const t of new Set(teams)) seen.set(t, (seen.get(t) ?? 0) + 1);
    }
  }
  const rest = games.filter((g) => !top.includes(g));
  const days = [...new Set(rest.map((g) => g.date))];
  return (
    <>
      <div class="filters" role="group" aria-label="Sport">
        {(["all", "soccer", "nba", "nfl"] as const).map((s) => (
          <button class={s === sport ? "on" : ""} aria-pressed={s === sport} onClick={() => setSport(s)}>
            {s === "all" ? "All" : SPORTS[s]} <small>{data.games.filter((g) => s === "all" || g.sport === s).length}</small>
          </button>
        ))}
      </div>
      {meta.issues.map((i) => <a class="trouble" href={href("data")}>⚠ {i.message}</a>)}
      <h1>Worth a look <small>next 8 days, three sports · a green bar marks a gap unlikely to be chance, grey a possible one</small></h1>
      {top.length ? <div class="grid">{top.map((g) => <Matchup game={g} today={meta.today} flags={byGame(g.game_id).slice(0, 3)} />)}</div>
        : <p class="note">Nothing stands out. That is a finding too.</p>}
      {rest.length > 0 && <h1>Everything else <small>{rest.length} games · bar = market odds, where published · ◆ = reasons to look</small></h1>}
      {(all ? days : days.slice(0, 2)).map((d) => (
        <Card title={prettyDay(d, meta.today)}>
          <ul class="fixtures">
            {rest.filter((g) => g.date === d).map((g) => (
              <li>
                <a href={gameLink(g)}>
                  <span class="meta">{g.league}<br />{kickoffTime(g.kickoff)}</span>
                  <span class="names"><span>{g.home}</span><span>{g.away}</span></span>
                  <OddsBar game={g} />
                  <span class="count" {...(byGame(g.game_id).length ? tip(byGame(g.game_id).map((f) => f.detail).join(" ")) : {})}>
                    {byGame(g.game_id).length > 0 && `◆${byGame(g.game_id).length}`}
                  </span>
                </a>
              </li>
            ))}
          </ul>
        </Card>
      ))}
      {!all && days.length > 2 && <button class="more" onClick={() => setAll(true)}>Show {days.length - 2} more days</button>}
    </>
  );
}

function Verdict({ view }: { view: GameView }) {
  const { game } = view;
  const [home, away] = [game.home, game.away].map((t) => view.teams.find((r) => r.team === t));
  if (!home || !away || Math.min(home.played, away.played) < 5)
    return <p class="verdict">Too few games this season to compare strength.</p>;
  const gap = home.rating - away.rating;
  const error = Math.hypot(home.rating_se, away.rating_se);
  const stronger = gap > 0 ? game.home : game.away;
  const sure = Math.abs(gap) / error >= 2;
  return (
    <p class="verdict">
      <Term k="rating">On ratings</Term>: {sure ? <><b>{stronger}</b> clearly stronger</> : <>no clear difference; <b>{stronger}</b> slightly ahead</>}
      <span class="note"> ({signed(Math.abs(gap), 1)} ± {(1.96 * error).toFixed(1)} per game, {Math.min(home.played, away.played)}+ games)</span>
    </p>
  );
}

export function GamePage({ id, meta }: { id: string; meta: Meta }) {
  const { data, error } = useData<GameView>(`/api/game?id=${encodeURIComponent(id)}`);
  if (!data) return <Loading error={error ?? null} />;
  const { game, rest } = data;
  const played = game.status === "played";
  const [home, away] = [game.home, game.away].map((t) => data.teams.find((r) => r.team === t));
  const name = (team: string) => <a href={teamLink(game.league, game.season, team)}>{team}</a>;
  const split = (team: string, venue: "home" | "away") => {
    const s = data.split.find((x) => x.team === team && x.venue === venue);
    return s ? `${s.w}${game.sport === "soccer" ? `-${s.d}` : ""}-${s.l} · ${fix(s.pf)} : ${fix(s.pa)}` : "–";
  };
  return (
    <>
      <section class="hero">
        <p class="meta"><a href={href("league", game.league, game.season)}>{game.league} {shortSeason(game.season)}</a> · {when(game, meta.today)}{game.neutral ? " · neutral site" : ""}</p>
        <div class="versus">
          <div class="home"><Badge team={game.home} side="home" /><h1>{name(game.home)}</h1><small>home{rest.home != null && <> · <Term k="rest">{rest.home} {rest.home === 1 ? "day" : "days"} rest</Term></>}</small></div>
          <div class="score">{played ? `${game.home_score} – ${game.away_score}` : "v"}</div>
          <div class="away"><Badge team={game.away} side="away" /><h1>{name(game.away)}</h1><small>away{rest.away != null && <> · <Term k="rest">{rest.away} {rest.away === 1 ? "day" : "days"} rest</Term></>}</small></div>
        </div>
        <div class="probability">
          <span class="label"><Term k="market">Market says</Term></span>
          <OddsBar game={game} big />
          <span class="small">
            {game.margin != null && <><Term k="margin">margin {(game.margin * 100).toFixed(1)}%</Term> removed · odds {fix(game.odds_home, 2)}{game.odds_draw != null && ` / ${fix(game.odds_draw, 2)}`} / {fix(game.odds_away, 2)} · {game.odds_kind === "closing" ? "closing" : "not yet closing"}</>}
            {game.spread != null && ` · spread ${signed(-game.spread)} home · total ${fix(game.total_line)}`}
          </span>
        </div>
        <div class="slot" tabIndex={0} {...tip("Reserved for your own model. Fill app.games.p_model_home and it will appear here beside the market. Nothing is invented.")}>
          <span class="label">Your model</span>
          <span>{game.p_model_home == null ? "not built yet" : pct(game.p_model_home)}</span>
        </div>
      </section>

      <Card title={played ? "Going in" : "Why look"}>
        <Verdict view={data} />
        {data.flags.length > 0 && (
          <ul class="reasons">{data.flags.map((f) => <li><Chip flag={f} /> <span>{f.detail}</span></li>)}</ul>
        )}
        {played && <p class="note">Flags are only made for upcoming games. Season measures below include this one.</p>}
      </Card>

      <Card title="Side by side" aside={`${shortSeason(game.season)} · ${Math.min(home?.played ?? 0, away?.played ?? 0)}+ games`}>
        <div class="heads"><span><Badge team={game.home} side="home" />{game.home}</span><span>{game.away}<Badge team={game.away} side="away" /></span></div>
        <Tale teams={[home, away]} league={data.league} />
      </Card>

      <div class="two">
        {([["home", game.home, data.form.home], ["away", game.away, data.form.away]] as const).map(([side, team, games]) => (
          <Card title={<>Form · {team}</>} aside="oldest → newest">
            <Form games={games} side={side} />
          </Card>
        ))}
      </div>
      <p class="note center">Dot height: opponent strength that game (middle = league average). Square: the result.</p>

      <div class="two">
        <Card title="Home and away" aside={`${game.sport === "soccer" ? "W-D-L" : "W-L"} · scored : allowed`}>
          <Table open head={["", "At home", "Away"]} rows={[game.home, game.away].map((t) => [t, split(t, "home"), split(t, "away")])} />
        </Card>
        <Card title="Head to head" aside={data.meetings.length ? `${data.meetings.length} most recent` : ""}>
          {data.meetings.length ? (
            <ul class="meetings">
              {data.meetings.map((m) => (
                <li><a href={gameLink(m)}><span class="meta">{m.date}</span><span class={m.home === game.home ? "h" : "a"}>{m.home}</span><b>{m.home_score}–{m.away_score}</b><span class={m.away === game.home ? "h" : "a"}>{m.away}</span></a></li>
              ))}
            </ul>
          ) : <p class="note">No earlier meetings in the data.</p>}
        </Card>
      </div>
    </>
  );
}

function SeasonPicker({ meta, league, season, to }: { meta: Meta; league: string; season: string; to: (league: string, season: string) => string }) {
  const seasons = meta.leagues.find((l) => l.league === league)?.seasons ?? [season];
  return (
    <div class="filters">
      {meta.leagues.map((l) => <a class={l.league === league ? "on" : ""} href={to(l.league, l.seasons[0]!)}>{l.league}</a>)}
      <label>Season{" "}
        <select value={season} onChange={(e) => (location.hash = to(league, e.currentTarget.value))}>
          {seasons.map((s) => <option value={s}>{s}</option>)}
        </select>
      </label>
    </div>
  );
}

export function LeaguePage({ league, season, meta }: { league: string; season: string; meta: Meta }) {
  const { data, error } = useData<{ teams: TeamSeason[] }>(`/api/league?league=${encodeURIComponent(league)}&season=${season}`);
  const picker = <SeasonPicker meta={meta} league={league} season={season} to={(l, s) => href("league", l, s)} />;
  if (!data?.teams.length) return <>{picker}<Loading error={error ?? (data ? "No games for this season." : null)} /></>;
  const { teams } = data;
  const sport = teams[0]!.sport;
  const measure = MEASURES[sport][0]!;
  const soccer = sport === "soccer";
  const priced = teams.some((t) => t.priced > 0);
  const measured = teams.some((t) => typeof t.performance === "number");
  return (
    <>
      {picker}
      <h1>{league} <small>{shortSeason(season)} · regular season · {Math.max(...teams.map((t) => t.played))} games</small></h1>
      <Card title={<><Term k="luck">Is it luck?</Term></>} aside="play → vs results ↑">
        <Luck teams={teams} league={league} season={season} />
      </Card>
      <div class="two wide-left">
        <Card title="Table" class="standings">
          <Table open extra={measured ? [5, 6, 7] : [5, 6]} head={["", "Team", "P", soccer ? "W-D-L" : "W-L", soccer ? "Pts" : "Win %", "For", "Against", ...(measured ? [measure.label] : []), ...(priced ? ["v odds"] : [])]}
            rows={teams.map((t, i) => [
              i + 1,
              <a class="teamcell" href={teamLink(league, season, t.team)}><Badge team={t.team} />{t.team}</a>,
              t.played,
              soccer ? `${t.wins}-${t.draws}-${t.losses}` : `${t.wins}-${t.losses}${t.draws ? `-${t.draws}` : ""}`,
              <b>{soccer ? t.points : pct(t.points / t.played)}</b>,
              fix(t.pf), fix(t.pa),
              ...(measured ? [typeof t.performance === "number" ? measure.format(t.performance) : "–"] : []),
              ...(priced ? [t.priced ? <span class={(t.market_z ?? 0) >= 1 ? "up" : (t.market_z ?? 0) <= -1 ? "down" : ""}>{signed(t.actual_on_priced! - t.market_points!)}</span> : "–"] : []),
            ])} />
          <p class="note">Tables ignore points deductions and official tie-breakers.{priced && <> <Term k="vsMarket">v odds</Term> is coloured only past one standard error.</>}</p>
        </Card>
        <Card title={<Term k="rating">Strength</Term>} aside={<Term k="se">bar = 95% band</Term>}>
          <Ratings teams={teams} league={league} season={season} />
        </Card>
      </div>
    </>
  );
}

export function TeamPage({ league, season, team, meta }: { league: string; season: string; team: string; meta: Meta }) {
  const { data, error } = useData<TeamView>(`/api/team?league=${encodeURIComponent(league)}&season=${season}&team=${encodeURIComponent(team)}`);
  if (!data) return <Loading error={error} />;
  const t = data.team;
  const picker = (
    <div class="filters">
      <a href={href("league", league, season)}>← {league}</a>
      <label>Season{" "}
        <select value={season} onChange={(e) => (location.hash = teamLink(league, e.currentTarget.value, team))}>
          {data.seasons.map((s) => <option value={s}>{s}</option>)}
        </select>
      </label>
    </div>
  );
  if (!t) return <>{picker}<p class="note">No games for {team} in {season}.</p></>;
  const measure = MEASURES[t.sport][0]!;
  const place = data.league.findIndex((r) => r.team === team) + 1;
  const stat = (label: preact.ComponentChildren, value: string, sub: string) => <div class="stat"><span>{label}</span><b>{value}</b><small>{sub}</small></div>;
  const rated = rank(data.league, t.rating, { key: "rating", label: "", higher: true, format: String });
  return (
    <>
      {picker}
      <h1 class="teamname"><Badge team={team} />{team} <small>{t.wins}-{t.sport === "soccer" ? `${t.draws}-` : ""}{t.losses} · {place} of {data.league.length}</small></h1>
      <div class="stats">
        {stat(<Term k="rating">Rating</Term>, signed(t.rating, 2), `± ${(1.96 * t.rating_se).toFixed(1)} · ${rated.rank} of ${rated.of}`)}
        {stat(<Term k={measure.help!}>{measure.label}</Term>, typeof t.performance === "number" ? measure.format(t.performance) : "–", `${t.performance_n} games with stats`)}
        {stat(<Term k="vsMarket">Against the odds</Term>, t.priced ? signed(t.actual_on_priced! - t.market_points!) : "–", t.priced ? `${unit(t.sport)} over ${t.priced} games · ${Math.abs(t.market_z ?? 0) >= 2 ? "solid" : Math.abs(t.market_z ?? 0) >= 1 ? "maybe" : "noise"}` : "no free odds")}
        {stat(<Term k="luck">Results v play</Term>, signed(t.results_minus_play), t.results_minus_play == null ? "no stats" : Math.abs(t.results_minus_play) >= 1 ? (t.results_minus_play > 0 ? "results flatter" : "better than results") : "in line")}
      </div>
      {t.priced > 0 && (
        <Card title="Beating the market?" aside="running total, regular season">
          <VsMarket games={data.games} team={t} />
        </Card>
      )}
      <div class="two">
        <Card title="Against the league" aside="rank · longer is better">
          <ol class="ranks">
            {MEASURES[t.sport].map((m) => {
              const value = t[m.key];
              if (typeof value !== "number") return null;
              const r = rank(data.league, value, m);
              return (
                <li tabIndex={0} {...tip(`${m.label}: ${m.format(value)}, ${r.rank} of ${r.of}`)}>
                  <span>{m.help ? <Term k={m.help}>{m.label}</Term> : m.label}</span>
                  <span class="track"><span class="fill" style={{ width: `${Math.max(4, (1 - (r.rank - 1) / Math.max(1, r.of - 1)) * 100)}%` }} /></span>
                  <b>{m.format(value)}</b><small>{r.rank}</small>
                </li>
              );
            })}
          </ol>
        </Card>
        <Card title="Next">
          {data.upcoming.length ? (
            <ul class="next">
              {data.upcoming.map((g) => (
                <li><a href={gameLink(g)}><span class="meta">{prettyDay(g.date, meta.today)}</span><span>{g.home === team ? "v " : "at "}<b>{g.home === team ? g.away : g.home}</b></span><OddsBar game={g} /></a></li>
              ))}
            </ul>
          ) : <p class="note">No games scheduled.</p>}
        </Card>
      </div>
      <Card title="Last ten" aside="oldest → newest">
        <Form games={data.games.slice(-10)} side="home" />
        <Table head={["Date", "", "Opponent", "Score", "Rest"]}
          rows={[...data.games].reverse().map((g) => [<a href={gameLink(g)}>{prettyDay(g.date)}</a>, g.is_home ? "home" : "away", <a href={teamLink(league, season, g.opponent)}>{g.opponent}</a>, `${g.result} ${g.pf}-${g.pa}`, g.rest_days ?? "–"])} />
      </Card>
    </>
  );
}

export function MarketPage() {
  const { data, error } = useData<Market>("/api/market");
  if (!data) return <Loading error={error} />;
  return (
    <>
      <h1>How good is the market? <small>the bar any model has to clear</small></h1>
      <p class="lede">Dots on the dashed line mean the odds were honest: what they called 30% happened 30% of the time.</p>
      <div class="two">
        {data.scores.map((s) => (
          <Card title={s.league} aside={`${s.games.toLocaleString("en-US")} games · ${s.seasons} seasons`}>
            <Calibration bins={data.bins} league={s.league} />
            <div class="versusbase">
              {([["Market", s.brier, "brier"], ["Base rate", s.base_brier, "baseRate"]] as const).map(([label, value, help]) => (
                <div><Term k={help}>{label}</Term><span class="track"><span class={`fill ${help}`} style={{ width: `${(value / s.base_brier) * 100}%` }} /></span><b>{value.toFixed(3)}</b></div>
              ))}
              <p class="note"><Term k="brier">Brier</Term>: market {pct(1 - s.brier / s.base_brier)} better · <Term k="margin">margin {(s.margin * 100).toFixed(1)}%</Term></p>
            </div>
          </Card>
        ))}
      </div>
      <p class="note">Soccer pools home, draw and away; NFL counts the home side (the away side is its mirror). NBA has no free odds source, so it is not scored.</p>
    </>
  );
}

const show = (v: unknown, key = "") => {
  if (/^p_|margin$/.test(key) && typeof v === "number") return `${(v * 100).toFixed(1)}%`;
  if (typeof v === "string" && /^\d{4}-\d\d-\d\dT/.test(v)) return v.includes("T00:00:00") ? v.slice(0, 10) : `${v.slice(0, 10)} ${v.slice(11, 16)}`;
  return typeof v === "number" && !Number.isInteger(v) ? v.toFixed(2) : String(v);
};
const KEY_VALUES: Record<string, string[]> = {
  Bronze: ["Date", "Time", "HomeTeam", "AwayTeam", "FTHG", "FTAG", "HST", "AST", "AvgCH", "AvgCD", "AvgCA"],
  match: ["match_id", "match_date", "kickoff_utc", "home_team", "away_team", "home_goals", "away_goals"],
  stats: ["home_shots_on_target", "away_shots_on_target"],
  game: ["p_home", "p_draw", "p_away", "margin", "odds_kind"],
};
const CHANGED = [
  "Kickoff moved from UK time to UTC, club names made standard, an id added, column names spelled out.",
  "Odds became probabilities with the margin removed; one row per team added with rest days and market expectation.",
];

function Coverage({ rows }: { rows: DataView["coverage"] }) {
  const [what, setWhat] = useState<"with_stats" | "with_odds" | "with_xg">("with_odds");
  const names = { with_stats: "Match stats", with_odds: "Market odds", with_xg: "Expected goals" };
  const leagues = [...new Set(rows.map((r) => r.league))];
  return (
    <Card title="What is there" aside="one square per season · darker = more complete">
      <div class="filters tight">
        {(Object.keys(names) as (keyof typeof names)[]).map((k) => <button class={k === what ? "on" : ""} aria-pressed={k === what} onClick={() => setWhat(k)}>{names[k]}</button>)}
      </div>
      {leagues.map((league) => (
        <div class="seasons">
          <span>{league}</span>
          <ol>
            {rows.filter((r) => r.league === league).reverse().map((c) => {
              const share = c.played ? c[what] / c.played : 0;
              return <li tabIndex={0} style={{ "--fill": share }} {...tip(`${league} ${c.season}: ${c.played} games played, ${names[what].toLowerCase()} for ${pct(share)}${c.upcoming ? `, ${c.upcoming} to come` : ""}`)}>{c.season.slice(2, 4)}</li>;
            })}
          </ol>
        </div>
      ))}
      <Table head={["League", "Season", "Regular", "Playoff", "To come", "Stats", "Odds", "xG"]}
        rows={rows.map((c) => [c.league, c.season, c.regular, c.played - c.regular, c.upcoming, ...[c.with_stats, c.with_odds, c.with_xg].map((n) => (c.played ? pct(n / c.played) : "–"))])} />
    </Card>
  );
}

export function DataPage({ meta }: { meta: Meta }) {
  const { data, error } = useData<DataView>("/api/data");
  if (!data) return <Loading error={error} />;
  const { lineage } = data;
  const ran = (iso: string) => new Date(iso).toLocaleString("en-GB", { day: "numeric", month: "short", hour: "2-digit", minute: "2-digit" });
  return (
    <>
      <h1>Where the numbers come from</h1>
      <p class="lede">Every screen reads <b>Gold</b>. Bronze is the raw download; Silver is the cleaned copy.</p>
      {data.issues.length ? data.issues.map((i) => <p class="trouble">⚠ {i.message}</p>) : <p class="ok">✓ Nothing broken</p>}
      {lineage && (
        <>
          <h2 class="follow">Follow one game: <a href={href("game", lineage.game_id)}>{lineage.home} v {lineage.away}</a></h2>
          <div class="flow">
            {lineage.layers.map((l, i) => {
              const picked = l.rows.flatMap((r) => {
                const keys = l.layer === "Bronze" ? KEY_VALUES.Bronze! : KEY_VALUES[r.table];
                if (keys) return keys.filter((k) => r.values[k] != null).map((k) => [k, r.values[k]] as const);
                return ["result", "points", "exp_points", "rest_days"].filter((k) => r.values[k] != null).map((k) => [`${r.table.replace("team: ", "")} · ${k}`, r.values[k]] as const);
              });
              return (
                <>
                  {i > 0 && <div class="arrow"><span aria-hidden="true">→</span><small>{CHANGED[i - 1]}</small></div>}
                  <section class={`layer ${l.layer}`}>
                    <h3>{l.layer}</h3>
                    <p>{l.what}</p>
                    <dl>{picked.map(([k, v]) => <><dt>{k}</dt><dd>{show(v, k)}</dd></>)}</dl>
                    <details><summary>all values</summary>
                      {l.rows.map((r) => <><h4>{r.table}</h4><dl>{Object.entries(r.values).map(([k, v]) => <><dt>{k}</dt><dd>{v == null ? "–" : show(v, k)}</dd></>)}</dl></>)}
                    </details>
                    <footer>{l.where}<br />last run {ran(l.ran_at)}</footer>
                  </section>
                </>
              );
            })}
          </div>
        </>
      )}
      <Coverage rows={data.coverage} />
      <Card title="Sources and terms">
        <ul class="sources">
          <li><b>football-data.co.uk</b> · soccer results, match stats, odds. Their terms limit automated collection to private individuals, non-commercial use. This is a personal learning and portfolio project; files are fetched slowly, finished seasons once, and never published.</li>
          <li><b>openfootball</b> · fixtures and results, public domain.</li>
          <li><b>TheSportsDB</b> · free API: fixtures and Liga MX match stats.</li>
          <li><b>NBA.com stats</b> via nba_api · games, box scores, schedule.</li>
          <li><b>nflverse</b> · games, betting lines, weekly team stats (open data).</li>
        </ul>
        <p class="note">Built {ran(meta.builtAt)} · newest downloads: {data.freshness.map((f) => `${f.sport} ${ran(f.fetched_at)}`).join(" · ")}</p>
      </Card>
    </>
  );
}
