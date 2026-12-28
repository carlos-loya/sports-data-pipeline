// Charts, each with a table twin so no value depends on hovering or colour.
import * as Plot from "@observablehq/plot";
import { useEffect, useRef, useState } from "preact/hooks";
import type { PointsStep, Trend } from "../types.ts";

const css = (name: string) => getComputedStyle(document.documentElement).getPropertyValue(name).trim();
const short = (season: string) => `${season.slice(2, 4)}/${season.slice(7)}`;
const pct = (v: number) => `${Math.round(v * 100)}%`;

function Chart({ draw, deps }: { draw: (width: number) => Element; deps: unknown[] }) {
  const host = useRef<HTMLDivElement>(null);
  const [width, setWidth] = useState(0);
  useEffect(() => {
    const observer = new ResizeObserver(([entry]) => setWidth(Math.floor(entry!.contentRect.width)));
    observer.observe(host.current!);
    return () => observer.disconnect();
  }, []);
  useEffect(() => {
    if (width) host.current!.replaceChildren(draw(width));
  }, [width, ...deps]);
  return <div class="plot" ref={host} />;
}

function DataTable({ head, rows }: { head: string[]; rows: (string | number)[][] }) {
  return (
    <details class="tables">
      <summary>table</summary>
      <div class="scroll">
        <table>
          <thead><tr>{head.map((h) => <th>{h}</th>)}</tr></thead>
          <tbody>{rows.map((r) => <tr>{r.map((c) => <td>{c}</td>)}</tr>)}</tbody>
        </table>
      </div>
    </details>
  );
}

/** Cumulative points: one club in colour, the rest as grey context. */
export function PointsRace({ race, team }: { race: PointsStep[]; team: string }) {
  const chosen = race.filter((s) => s.team === team);
  return (
    <section class="card">
      <h2>Points · {team}</h2>
      <Chart
        deps={[race, team]}
        draw={(width) =>
          Plot.plot({
            width, height: 240, marginRight: 30,
            x: { label: null, ticks: 8, tickFormat: "d" },
            y: { label: null, grid: true },
            marks: [
              Plot.line(race, { x: "match", y: "points", z: "team", stroke: css("--mid"), strokeWidth: 1 }),
              Plot.line(chosen, { x: "match", y: "points", stroke: css("--blue"), strokeWidth: 2 }),
              Plot.dot(chosen.slice(-1), { x: "match", y: "points", fill: css("--blue"), r: 4 }),
              Plot.text(chosen.slice(-1), { x: "match", y: "points", text: (d: PointsStep) => String(d.points), dx: 8, textAnchor: "start" }),
              Plot.tip(race, Plot.pointer({ x: "match", y: "points", title: (d: PointsStep) => `${d.team}\n${d.points} pts · match ${d.match}\n${d.date}` })),
            ],
          })
        }
      />
      <DataTable head={["match", "date", "points"]} rows={chosen.map((s) => [s.match, s.date, s.points])} />
    </section>
  );
}

export function GoalTrend({ trends }: { trends: Trend[] }) {
  const data = trends.map((t) => ({ ...t, label: short(t.season) }));
  const last = data.slice(-1);
  return (
    <section class="card">
      <h2>Goals per match</h2>
      <Chart
        deps={[trends]}
        draw={(width) =>
          Plot.plot({
            width, height: 190,
            x: { type: "point", label: null },
            y: { label: null, grid: true, zero: true },
            marks: [
              Plot.ruleY([0], { stroke: css("--axis") }),
              Plot.lineY(data, { x: "label", y: "goalsPerMatch", stroke: css("--blue"), strokeWidth: 2 }),
              Plot.dot(data, { x: "label", y: "goalsPerMatch", r: 4, stroke: css("--blue"), strokeWidth: 2, fill: (d: Trend) => (d.complete ? css("--blue") : css("--surface")) }),
              Plot.text(last, { x: "label", y: "goalsPerMatch", text: (d: Trend) => d.goalsPerMatch.toFixed(2), dy: -12 }),
              Plot.tip(data, Plot.pointerX({ x: "label", y: "goalsPerMatch", title: (d: Trend) => `${d.season}${d.complete ? "" : " (so far)"}\n${d.goalsPerMatch.toFixed(2)} goals per match\n${d.matches} matches` })),
            ],
          })
        }
      />
      <DataTable head={["season", "matches", "goals"]} rows={trends.map((t) => [t.season, t.matches, t.goalsPerMatch.toFixed(2)])} />
    </section>
  );
}

const SIDES = [["homeWin", "Home", "--blue"], ["draw", "Draw", "--mid"], ["awayWin", "Away", "--red"]] as const;

export function ResultMix({ trends }: { trends: Trend[] }) {
  const data = trends.flatMap((t) => SIDES.map(([key, side]) => ({ season: t.season, label: short(t.season), side, share: t[key] })));
  return (
    <section class="card">
      <h2>Who wins</h2>
      <div class="legend">{SIDES.map(([, name, color]) => <span><i style={{ background: `var(${color})` }} />{name}</span>)}</div>
      <Chart
        deps={[trends]}
        draw={(width) =>
          Plot.plot({
            width, height: 180,
            x: { label: null, padding: 0.35 },
            y: { label: null, tickFormat: pct, ticks: 4 },
            color: { domain: SIDES.map((s) => s[1]), range: SIDES.map((s) => css(s[2])) },
            marks: [
              // the surface-coloured stroke is the 2px gap between segments
              Plot.barY(data, { x: "label", y: "share", fill: "side", order: null, stroke: css("--surface"), strokeWidth: 2 }),
              Plot.tip(data, Plot.pointer(Plot.stackY({ x: "label", y: "share", order: null, title: (d: (typeof data)[number]) => `${d.season}\n${d.side} ${pct(d.share)}` }))),
            ],
          })
        }
      />
      <DataTable head={["season", "home", "draw", "away"]} rows={trends.map((t) => [t.season, pct(t.homeWin), pct(t.draw), pct(t.awayWin)])} />
    </section>
  );
}
