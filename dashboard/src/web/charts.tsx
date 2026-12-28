// Charts. Plot for the ones with real axes, plain HTML for rows and strips.
import * as Plot from "@observablehq/plot";
import { useEffect, useRef, useState } from "preact/hooks";
import type { Bin, TeamGame, TeamSeason } from "../types.ts";
import { tip } from "./tip.ts";
import { Badge, fix, prettyDay, rank, signed, teamLink, unit, type Measure, Term, Table, MEASURES, pct, href } from "./ui.tsx";

const css = (name: string) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();

export function Chart({ draw, deps, label }: { draw: (width: number) => Element; deps: unknown[]; label: string }) {
  const host = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  const [scheme, setScheme] = useState(0);
  useEffect(() => {
    const observer = new ResizeObserver(([entry]) => setWidth(Math.floor(entry!.contentRect.width)));
    observer.observe(host.current!);
    const media = matchMedia("(prefers-color-scheme: dark)");
    const change = () => setScheme((n) => n + 1);
    media.addEventListener("change", change);
    return () => { observer.disconnect(); media.removeEventListener("change", change); };
  }, []);
  useEffect(() => {
    if (width) host.current!.replaceChildren(draw(width));
  }, [width, scheme, ...deps]);
  return <div class="plot" role="img" aria-label={label} ref={host} />;
}

/** Two teams measure by measure: bars grow from the middle by league percentile. */
export function Tale({ teams, league }: { teams: [TeamSeason | undefined, TeamSeason | undefined]; league: TeamSeason[] }) {
  const sport = (teams[0] ?? teams[1])?.sport;
  if (!sport) return <p class="note">No games played yet this season.</p>;
  const rows: Measure[] = [
    { key: "rating", label: "Rating", higher: true, format: (v) => signed(v, 2), help: "rating" },
    ...MEASURES[sport],
  ];
  const side = (team: TeamSeason | undefined, m: Measure, which: "home" | "away") => {
    const value = team?.[m.key];
    if (typeof value !== "number") return <div class={`bar ${which}`}><span class="value">–</span></div>;
    const place = rank(league, value, m);
    const share = place.of > 1 ? 1 - (place.rank - 1) / (place.of - 1) : 1;
    const band = m.key === "rating" ? ` ± ${(1.96 * team!.rating_se).toFixed(1)}` : "";
    return (
      <div class={`bar ${which}`} tabIndex={0} {...tip(`${team!.team} · ${m.label} ${m.format(value)}${band} · ${place.rank} of ${place.of} · ${team!.played} games`)}>
        <span class="value">{m.format(value)}</span>
        <span class="track"><span class="fill" style={{ width: `${Math.max(4, share * 100)}%` }} /></span>
        <span class="place">{place.rank}</span>
      </div>
    );
  };
  return (
    <div class="tale">
      {rows.filter((m) => teams.some((t) => typeof t?.[m.key] === "number")).map((m) => (
        <div class="row">
          {side(teams[0], m, "home")}
          <span class="name">{m.help ? <Term k={m.help}>{m.label}</Term> : m.label}</span>
          {side(teams[1], m, "away")}
        </div>
      ))}
      <p class="note">Bar length and small number: league rank. Longer is better, on every row.</p>
    </div>
  );
}

/** Last games in order. Height of the dot: how strong the opponent was. */
export function Form({ games, side }: { games: TeamGame[]; side: "home" | "away" }) {
  if (!games.length) return <p class="note">No earlier games.</p>;
  const scale = Math.max(1, ...games.map((g) => Math.abs(g.opponent_rating ?? 0)));
  return (
    <ol class={`form ${side}`}>
      {games.map((g) => (
        <li>
          <a href={href("game", g.game_id)} {...tip(`${prettyDay(g.date)} · ${g.is_home ? "home" : "away"} v ${g.opponent}: ${g.pf}-${g.pa} · opponent rating ${signed(g.opponent_rating, 1)}${g.exp_points == null ? "" : ` · market expected ${fix(g.exp_points, 1)}, got ${fix(g.points, g.points % 1 ? 1 : 0)}`}`)}>
            <span class="strength"><i style={{ bottom: `${50 + ((g.opponent_rating ?? 0) / scale) * 42}%` }} /></span>
            <span class={`res ${g.result}`}>{g.result}</span>
            <small>{g.is_home ? "H" : "A"}</small>
          </a>
        </li>
      ))}
    </ol>
  );
}

/** Running total of (actual - expected by odds), with the band chance alone would cover. */
export function VsMarket({ games, team }: { games: TeamGame[]; team: TeamSeason }) {
  const priced = games.filter((g) => g.exp_points != null && g.stage === "regular");
  let gap = 0, variance = 0;
  const steps = priced.map((g, i) => {
    gap += g.points - g.exp_points!;
    variance += g.exp_var ?? 0;
    return { n: i + 1, gap, band: 2 * Math.sqrt(variance), game: g };
  });
  const path = [{ n: 0, gap: 0, band: 0 }, ...steps];
  const u = unit(team.sport);
  return (
    <>
      <Chart
        label={`${team.team}: ${signed(gap)} ${u} against the market over ${steps.length} games`}
        deps={[games]}
        draw={(width) =>
          Plot.plot({
            width, height: 230, marginRight: 40, marginLeft: 34,
            x: { label: "games →", ticks: Math.min(10, steps.length), tickFormat: "d" },
            y: { label: `↑ ${u} above the odds`, grid: true },
            marks: [
              Plot.areaY(path, { x: "n", y1: (d) => -d.band, y2: "band", fill: css("--band") }),
              Plot.ruleY([0], { stroke: css("--axis") }),
              Plot.line(path, { x: "n", y: "gap", stroke: css("--accent"), strokeWidth: 2 }),
              Plot.dot(steps.slice(-1), { x: "n", y: "gap", fill: css("--accent"), r: 4, stroke: css("--card"), strokeWidth: 2 }),
              Plot.text(steps.slice(-1), { x: "n", y: "gap", text: (d) => signed(d.gap), dx: 8, textAnchor: "start", fill: css("--ink") }),
              Plot.tip(steps, Plot.pointerX({ x: "n", y: "gap", title: (d) => `${prettyDay(d.game.date)} v ${d.game.opponent}\n${d.game.pf}-${d.game.pa} · running ${signed(d.gap)} ${u}`, fill: css("--card"), stroke: css("--axis") })),
            ],
          })
        }
      />
      <p class="note"><span class="swatch band" /> where luck alone would leave a team 19 times in 20</p>
      <Table head={["Date", "Opponent", "Score", "Expected", "Got", "Running"]}
        rows={steps.map((s) => [prettyDay(s.game.date), s.game.opponent, `${s.game.pf}-${s.game.pa}`, fix(s.game.exp_points, 2), fix(s.game.points, 1), signed(s.gap)])} />
    </>
  );
}

/** Performance (x) against results (y). Above the line of the two: results run ahead of play. */
export function Luck({ teams, league, season }: { teams: TeamSeason[]; league: string; season: string }) {
  const sport = teams[0]!.sport;
  const measure = MEASURES[sport][0]!;
  const points = teams
    .filter((t) => typeof t.performance === "number")
    .map((t) => ({ team: t.team, x: t.performance as number, y: t.points / t.played, gap: t.results_minus_play, played: t.played }));
  if (points.length < 3) return <p class="note">This league has no match statistics for this season, so results cannot be compared with play.</p>;
  const notable = [...points].filter((p) => Math.abs(p.gap ?? 0) >= 1).sort((a, b) => Math.abs(b.gap ?? 0) - Math.abs(a.gap ?? 0)).slice(0, 6);
  return (
    <>
      <Chart
        label={`${measure.label} against results for ${points.length} teams`}
        deps={[teams]}
        draw={(width) => {
          const short = (name: string) => (width < 520 ? name.split(" ").at(-1)!.slice(0, 9) : name);
          return Plot.plot({
            width, height: Math.min(460, Math.max(320, width * 0.6)), marginLeft: 40, marginBottom: 40, marginRight: 20, inset: width < 520 ? 14 : 36,
            x: { label: `${measure.label} →`, grid: true, tickFormat: (v: number) => measure.format(v), ticks: width < 520 ? 4 : 8 },
            y: { label: `↑ ${unit(sport)} per game`, grid: true },
            marks: [
              Plot.linearRegressionY(points, { x: "x", y: "y", stroke: css("--axis"), fill: "none", strokeDasharray: "4 4" }),
              Plot.dot(points, { x: "x", y: "y", r: 5, fill: (d) => ((d.gap ?? 0) >= 1 ? css("--up") : (d.gap ?? 0) <= -1 ? css("--down") : css("--mid")), stroke: css("--card"), strokeWidth: 2, href: (d) => teamLink(league, season, d.team), target: "_self" }),
              ...(width < 700 ? [] : [Plot.text(points.filter((p) => !notable.includes(p)), { x: "x", y: "y", text: (d) => d.team, dy: 13, fill: css("--ink2"), fontSize: 10.5 })]),
              Plot.text(width < 520 ? notable.slice(0, 3) : notable, { x: "x", y: "y", text: (d) => short(d.team), dy: -11, fill: css("--ink") }),
              Plot.tip(points, Plot.pointer({ x: "x", y: "y", title: (d) => `${d.team}\n${measure.label} ${measure.format(d.x)}\n${d.y.toFixed(2)} ${unit(sport)} a game · ${d.played} games`, fill: css("--card"), stroke: css("--axis") })),
            ],
          });
        }}
      />
      <p class="legend">
        <span><i class="up" /> results ahead of play</span><span><i class="down" /> results behind play</span><span><i class="mid" /> about as expected</span>
      </p>
    </>
  );
}

/** Ratings with their uncertainty, best first. */
export function Ratings({ teams, league, season, highlight }: { teams: TeamSeason[]; league: string; season: string; highlight?: string }) {
  const sorted = [...teams].sort((a, b) => b.rating - a.rating);
  const extent = Math.max(...sorted.map((t) => Math.abs(t.rating) + 1.96 * t.rating_se), 0.1);
  const at = (v: number) => `${50 + (v / extent) * 50}%`;
  return (
    <ol class="ratings">
      {sorted.map((t) => (
        <li class={t.team === highlight ? "me" : ""}>
          <a href={teamLink(league, season, t.team)}><Badge team={t.team} /><span>{t.team}</span></a>
          <span class="axis" tabIndex={0} {...tip(`${t.team}: rating ${signed(t.rating, 2)}, likely between ${signed(t.rating - 1.96 * t.rating_se, 1)} and ${signed(t.rating + 1.96 * t.rating_se, 1)} · ${t.played} games`)}>
            <i class="range" style={{ left: at(t.rating - 1.96 * t.rating_se), right: `calc(100% - ${at(t.rating + 1.96 * t.rating_se)})` }} />
            <i class="point" style={{ left: at(t.rating) }} />
          </span>
          <b>{signed(t.rating, 1)}</b>
        </li>
      ))}
    </ol>
  );
}

export function Calibration({ bins, league }: { bins: Bin[]; league: string }) {
  const own = bins.filter((b) => b.league === league);
  const shown = own.filter((b) => b.n >= 20); // a handful of games says nothing; the table keeps them
  return (
    <>
      <Chart
        label={`Calibration of ${league} odds`}
        deps={[bins, league]}
        draw={(width) =>
          Plot.plot({
            width, height: Math.min(width, 300), marginLeft: 40, marginBottom: 38,
            x: { domain: [0, 1], label: "market said →", tickFormat: (v: number) => pct(v), ticks: 5 },
            y: { domain: [0, 1], label: "↑ it happened", tickFormat: (v: number) => pct(v), ticks: 5, grid: true },
            marks: [
              Plot.line([[0, 0], [1, 1]], { stroke: css("--axis"), strokeDasharray: "4 4" }),
              Plot.ruleX(shown, { x: "predicted", y1: "low", y2: "high", stroke: css("--mid"), strokeWidth: 2 }),
              Plot.dot(shown, { x: "predicted", y: "actual", r: (d: Bin) => 3 + Math.min(5, Math.sqrt(d.n) / 8), fill: css("--accent"), stroke: css("--card"), strokeWidth: 2 }),
              Plot.tip(shown, Plot.pointer({ x: "predicted", y: "actual", title: (d: Bin) => `${d.outcome}: market ${pct(d.predicted)}\nhappened ${pct(d.actual)} of ${d.n}\nplausible ${pct(d.low)}-${pct(d.high)}`, fill: css("--card"), stroke: css("--axis") })),
            ],
          })
        }
      />
      <Table head={["Outcome", "Market said", "Happened", "Cases"]} rows={own.map((b) => [b.outcome, pct(b.predicted), pct(b.actual), b.n])} />
    </>
  );
}
