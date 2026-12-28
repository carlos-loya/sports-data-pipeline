import { useState } from "preact/hooks";
import type { LeagueView, Match, TableRow } from "../types.ts";
import { GoalTrend, PointsRace, ResultMix } from "./charts.tsx";
import { tip } from "./tip.ts";

const day = (iso: string) => new Date(`${iso}T12:00:00`).toLocaleDateString(undefined, { day: "numeric", month: "short" });

const STAT_NAMES: [string, string][] = [["xg", "xG"], ["shots", "Shots"], ["shots_on_target", "On target"], ["corners", "Corners"], ["yellows", "Yellows"], ["reds", "Reds"]];

function details(m: Match): string {
  const lines = [`${m.home} v ${m.away}`, `${m.date}${m.round ? ` · ${m.round}` : ""}`];
  if (m.stats) {
    const half = m.stats.home_ht_goals;
    if (half != null) lines.push(`Half time ${half}-${m.stats.away_ht_goals}`);
    for (const [key, name] of STAT_NAMES) {
      const home = m.stats[`home_${key}`];
      if (home != null) lines.push(`${name} ${home}-${m.stats[`away_${key}`]}`);
    }
  }
  if (m.odds) lines.push(`Closing odds ${m.odds.home} / ${m.odds.draw} / ${m.odds.away}`);
  if (m.status === "awaiting_result") lines.push("Result not published yet");
  return lines.join("\n");
}

function Matches({ title, list, first }: { title: string; list: Match[]; first: number }) {
  const [all, setAll] = useState(false);
  if (!list.length) return null;
  return (
    <section class="card">
      <h2>{title}</h2>
      <div class="matches">
        {(all ? list : list.slice(0, first)).map((m) => (
          <div class="match" tabIndex={0} key={m.id} {...tip(details(m))}>
            <span class={m.homeGoals! > m.awayGoals! ? "win" : ""}>{m.home}</span>
            <b>{m.homeGoals == null ? "v" : `${m.homeGoals}-${m.awayGoals}`}</b>
            <span class={m.awayGoals! > m.homeGoals! ? "win" : ""}>{m.away}</span>
            <small class="when">{day(m.date)}</small>
          </div>
        ))}
      </div>
      {list.length > first && <button class="more" onClick={() => setAll(!all)}>{all ? "less" : `all ${list.length}`}</button>}
    </section>
  );
}

function Standings({ rows, team, pick }: { rows: TableRow[]; team: string; pick: (t: string) => void }) {
  const top = Math.max(1, ...rows.map((r) => r.points));
  const hasXg = rows.some((r) => r.xgFor != null);
  return (
    <section class="card">
      <h2 {...tip("Regular phase only. Ranked by points, goal difference, goals.\nPoints deductions and head-to-head tiebreaks are not applied.")} tabIndex={0}>Table</h2>
      <div class="scroll">
        <table>
          <thead>
            <tr><th>#</th><th class="l">Club</th><th>P</th><th>GD</th><th class="l">Pts</th><th class="l">Form</th></tr>
          </thead>
          <tbody>
            {rows.map((r) => (
              <tr class="pick" aria-selected={r.team === team} onClick={() => pick(r.team)} key={r.team}>
                <td>{r.rank}</td>
                <td class="l">
                  <button class="team" {...tip(`${r.team}\nW ${r.wins}  D ${r.draws}  L ${r.losses}\nGoals ${r.goalsFor}-${r.goalsAgainst}${hasXg && r.xgFor != null ? `\nxG ${r.xgFor.toFixed(1)}-${r.xgAgainst!.toFixed(1)}` : ""}`)}>{r.team}</button>
                </td>
                <td>{r.played}</td>
                <td>{r.goalDifference > 0 ? `+${r.goalDifference}` : r.goalDifference}</td>
                <td class="l pts"><i style={{ width: `${(r.points / top) * 100}%` }} /><b>&nbsp;{r.points}</b></td>
                <td class="l">
                  <span class="form">
                    {r.form.map((f) => <span class={`o ${f.outcome}`} tabIndex={0} {...tip(`${f.outcome}  ${f.label}\n${f.date}`)}>{f.outcome}</span>)}
                  </span>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}

export function League({ view }: { view: LeagueView }) {
  const [chosen, setTeam] = useState("");
  const team = view.table.some((r) => r.team === chosen) ? chosen : (view.table[0]?.team ?? "");
  return (
    <div class="grid">
      <div class="col">
        <Standings rows={view.table} team={team} pick={setTeam} />
        <Matches title="Playoffs" list={view.playoffs} first={8} />
        <Matches title="Results" list={view.results} first={20} />
      </div>
      <div class="col">
        <PointsRace race={view.race} team={team} />
        <Matches title="No result yet" list={view.awaiting} first={6} />
        <Matches title="Next" list={view.upcoming} first={6} />
        <GoalTrend trends={view.trends} />
        <ResultMix trends={view.trends} />
      </div>
    </div>
  );
}
