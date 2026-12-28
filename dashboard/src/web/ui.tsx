// Small shared pieces: routing, loading, formatting, explanations.
import type { ComponentChildren } from "preact";
import { useEffect, useState } from "preact/hooks";
import type { Flag, Game, Sport } from "../types.ts";
import { tip } from "./tip.ts";

export function useData<T>(url: string): { data: T | null; error: string | null } {
  const [state, set] = useState<{ data: T | null; error: string | null }>({ data: null, error: null });
  useEffect(() => {
    let live = true;
    set({ data: null, error: null });
    fetch(url)
      .then(async (r) => (r.ok ? r.json() : Promise.reject((await r.json()).error ?? r.statusText)))
      .then((data) => live && set({ data, error: null }), (e) => live && set({ data: null, error: String(e) }));
    return () => void (live = false);
  }, [url]);
  return state;
}

export const href = (...parts: string[]) => "#/" + parts.map(encodeURIComponent).join("/");
export const gameLink = (g: { game_id: string }) => href("game", g.game_id);
export const teamLink = (league: string, season: string, team: string) => href("team", league, season, team);

export const pct = (v: number | null | undefined) => (v == null ? "–" : `${Math.round(v * 100)}%`);
export const fix = (v: number | null | undefined, digits = 1) => (v == null || Number.isNaN(v) ? "–" : v.toFixed(digits));
export const signed = (v: number | null | undefined, digits = 1) => (v == null ? "–" : `${v > 0 ? "+" : ""}${v.toFixed(digits)}`);
export const shortSeason = (s: string) => (s.length === 9 ? `${s.slice(2, 4)}/${s.slice(7)}` : s);
export const prettyDay = (date: string, today?: string) => {
  if (today) {
    const gap = Math.round((Date.parse(date) - Date.parse(today)) / 86_400_000);
    if (gap === 0) return "Today";
    if (gap === 1) return "Tomorrow";
  }
  return new Date(date + "T12:00:00Z").toLocaleDateString("en-GB", { weekday: "short", day: "numeric", month: "short", timeZone: "UTC" });
};
export const kickoffTime = (iso: string | null) =>
  iso ? new Date(iso).toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit" }) : "";

export const GLOSSARY = {
  market: "Market probability: what the bookmakers' average odds imply, with their margin taken out so the outcomes add to 100%.",
  margin: "Bookmaker margin (overround): how far the raw implied probabilities exceed 100%. It is the price of betting.",
  rating: "Rating: average scoring margin per game, adjusted for home advantage and for how strong the opponents were. 0 is league average. It describes games played; it is not a forecast.",
  se: "The band around a rating: about 95% of the time the true level is inside it, given so few games.",
  vsMarket: "Results against the odds: points (soccer) or wins the team actually took, minus what the market probabilities added up to.",
  shotShare: "Shot share: the team's shots on target as a share of all shots on target in its games. Above 50% means it creates more than it concedes.",
  netRating: "Net rating: points scored minus points allowed per 100 possessions.",
  netEpa: "Net EPA per play: expected points added per offensive play, minus the same for opponents. Positive is good.",
  luck: "Results against play: how far results rank above (+) or below (-) performance, in league standard deviations. Big gaps tend to shrink.",
  rest: "Days since the team's previous game in this competition. Cup games are not in the data.",
  noise: "Solid: unlikely to be chance (2+ standard errors). Maybe: 1 to 2. Noise: under 1.",
  brier: "Brier score: average squared gap between probability and outcome. Lower is better.",
  baseRate: "Always guessing the league's usual rates, ignoring who is playing. A model that cannot beat this knows nothing.",
} as const;

export function Term({ k, children }: { k: keyof typeof GLOSSARY; children: ComponentChildren }) {
  return <span class="term" tabIndex={0} {...tip(GLOSSARY[k])}>{children}</span>;
}

export function Badge({ team, side }: { team: string; side?: "home" | "away" }) {
  const words = team.split(" ").filter((w) => !["FC", "CF", "AFC", "de", "&"].includes(w) && !/^\d/.test(w));
  const letters = words.length > 1 ? words.slice(0, 3).map((w) => w[0]).join("") : (words[0] ?? team).slice(0, 3);
  return <span class={`badge ${side ?? ""}`} aria-hidden="true">{letters.toUpperCase()}</span>;
}

const NOISE = { solid: "●●●", maybe: "●●○", noise: "●○○", fact: "" } as const;

export function Chip({ flag }: { flag: Flag }) {
  return (
    <span class="chip" tabIndex={0}
      {...tip(`${flag.detail}${flag.noise === "fact" ? "" : ` Evidence: ${flag.noise}.`}`)}>
      <i aria-hidden="true">{{ market: "◆", luck: "≈", rest: "◔", strength: "▲", thin: "?" }[flag.kind]}</i>
      {flag.short}
      {NOISE[flag.noise] && <small aria-hidden="true">{NOISE[flag.noise]}</small>}
    </span>
  );
}

/** Home / draw / away as one bar. The words carry identity, not only the colour. */
export function OddsBar({ game, big }: { game: Game; big?: boolean }) {
  if (game.p_home == null) {
    if (!big) return <span />;
    const why = game.sport === "nba" ? "No free odds source covers the NBA." : "Odds for this game are not published yet.";
    return <div class="nomarket">{why}</div>;
  }
  const parts = [
    { key: "home", label: game.home, p: game.p_home },
    ...(game.p_draw == null ? [] : [{ key: "draw", label: "Draw", p: game.p_draw }]),
    { key: "away", label: game.away, p: game.p_away! },
  ];
  return (
    <div class={`odds ${big ? "big" : ""}`} role="img" aria-label={parts.map((x) => `${x.label} ${pct(x.p)}`).join(", ")}>
      {parts.map((x) => (
        <span class={x.key} style={{ flexGrow: x.p, flexBasis: 0 }} tabIndex={big ? 0 : -1}
          {...tip(`${x.label}: ${pct(x.p)} (margin removed)`)}>
          {x.p >= 0.09 && <b>{pct(x.p)}</b>}
        </span>
      ))}
    </div>
  );
}

export function Card({ title, aside, children, class: extra }: { title?: ComponentChildren; aside?: ComponentChildren; children: ComponentChildren; class?: string }) {
  return (
    <section class={`card ${extra ?? ""}`}>
      {title && <header><h2>{title}</h2>{aside && <span class="aside">{aside}</span>}</header>}
      {children}
    </section>
  );
}

/** `extra` marks column indexes that narrow screens drop. */
export function Table({ head, rows, open, extra = [] }: { head: string[]; rows: ComponentChildren[][]; open?: boolean; extra?: number[] }) {
  const cls = (i: number) => (extra.includes(i) ? "extra" : undefined);
  const table = (
    <div class="scroll">
      <table>
        <thead><tr>{head.map((h, i) => <th class={cls(i)}>{h}</th>)}</tr></thead>
        <tbody>{rows.map((r) => <tr>{r.map((c, i) => <td class={cls(i)}>{c}</td>)}</tr>)}</tbody>
      </table>
    </div>
  );
  return open ? table : <details class="tables"><summary>table</summary>{table}</details>;
}

export function Loading({ error }: { error: string | null }) {
  return <p class={error ? "problem" : "wait"}>{error ?? "…"}</p>;
}

export const SPORTS: Record<Sport, string> = { soccer: "Soccer", nba: "NBA", nfl: "NFL" };
/** A flag as one line that names the team. */
export function reason(f: Flag): { who: string; what: string } {
  const what = { market: f.short.toLowerCase(), luck: f.short === "Results flatter them" ? "results flatter them" : "better than results",
    rest: "less rest", strength: "clearly stronger", thin: "thin sample" }[f.kind];
  return { who: f.team ?? "", what };
}

export const unit = (sport: Sport) => (sport === "soccer" ? "points" : "wins");

export type Measure = { key: string; label: string; higher: boolean; format: (v: number) => string; help?: keyof typeof GLOSSARY };
const one = (v: number) => v.toFixed(1);
const two = (v: number) => v.toFixed(2);
const share = (v: number) => `${(v * 100).toFixed(1)}%`;

// Each sport is compared on its own terms.
export const MEASURES: Record<Sport, Measure[]> = {
  soccer: [
    { key: "performance", label: "Shot share", higher: true, format: share, help: "shotShare" },
    { key: "pf", label: "Goals for", higher: true, format: two },
    { key: "pa", label: "Goals against", higher: false, format: two },
    { key: "sot", label: "Shots on target", higher: true, format: one },
    { key: "sot_against", label: "On target allowed", higher: false, format: one },
    { key: "xg", label: "Expected goals", higher: true, format: two },
    { key: "xg_against", label: "xG allowed", higher: false, format: two },
    { key: "corners", label: "Corners", higher: true, format: one },
  ],
  nba: [
    { key: "performance", label: "Net rating", higher: true, format: (v) => signed(v), help: "netRating" },
    { key: "off_rtg", label: "Offence per 100", higher: true, format: one },
    { key: "def_rtg", label: "Defence per 100", higher: false, format: one },
    { key: "efg", label: "Effective FG%", higher: true, format: share },
    { key: "efg_against", label: "eFG% allowed", higher: false, format: share },
    { key: "tov_pct", label: "Turnover rate", higher: false, format: share },
    { key: "orb_pct", label: "Offensive rebounds", higher: true, format: share },
    { key: "pace", label: "Pace", higher: true, format: one },
  ],
  nfl: [
    { key: "performance", label: "Net EPA / play", higher: true, format: (v) => signed(v, 3), help: "netEpa" },
    { key: "pass_epa", label: "Pass EPA", higher: true, format: (v) => signed(v, 3) },
    { key: "rush_epa", label: "Rush EPA", higher: true, format: (v) => signed(v, 3) },
    { key: "epa_play_against", label: "EPA allowed", higher: false, format: (v) => signed(v, 3) },
    { key: "yards_play", label: "Yards / play", higher: true, format: one },
    { key: "yards_play_against", label: "Yards allowed", higher: false, format: one },
    { key: "turnovers", label: "Giveaways", higher: false, format: one },
    { key: "takeaways", label: "Takeaways", higher: true, format: one },
  ],
};

/** 1 = best in the league on this measure. */
export function rank(all: Record<string, unknown>[], value: number, m: Measure): { rank: number; of: number } {
  const values = all.map((r) => r[m.key]).filter((v): v is number => typeof v === "number");
  return { rank: 1 + values.filter((v) => (m.higher ? v > value : v < value)).length, of: values.length };
}
