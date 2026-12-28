import type { Coverage, Health } from "../types.ts";
import { tip } from "./tip.ts";

export const ago = (iso: string) => {
  const hours = (Date.now() - Date.parse(iso)) / 3_600_000;
  return hours < 1 ? `${Math.max(0, Math.round(hours * 60))} min` : hours < 48 ? `${Math.round(hours)} h` : `${Math.round(hours / 24)} d`;
};
const stale = (iso: string) => Date.now() - Date.parse(iso) > 36 * 3_600_000;

const MEASURES = [
  ["Results", null], ["Match stats", "withStats"], ["xG", "withXg"], ["Closing odds", "withOdds"], ["Second source", "checked"],
] as const;

/** A season's cell: the share of what should be there. Liga MX sums Apertura and Clausura. */
function cell(rows: Coverage[], key: (typeof MEASURES)[number][1]) {
  const sum = (k: "played" | "missing" | "upcoming" | NonNullable<typeof key>) => rows.reduce((t, r) => t + r[k], 0);
  const played = sum("played");
  const whole = key ? played : played + sum("missing");
  const have = key ? sum(key) : played;
  return { have, whole, share: whole ? have / whole : 0, upcoming: sum("upcoming"), missing: sum("missing") };
}

function Heat({ coverage, measure }: { coverage: Coverage[]; measure: (typeof MEASURES)[number] }) {
  const [name, key] = measure;
  const leagues = [...new Set(coverage.map((c) => c.league))];
  const seasons = [...new Set(coverage.map((c) => c.season))].sort();
  return (
    <section class="card">
      <h2>{name}</h2>
      <div class="scroll">
        <table class="heat">
          <thead><tr><th />{seasons.map((s) => <th>{`${s.slice(2, 4)}/${s.slice(7)}`}</th>)}</tr></thead>
          <tbody>
            {leagues.map((league) => (
              <tr>
                <th class="l">{league}</th>
                {seasons.map((season) => {
                  const rows = coverage.filter((c) => c.league === league && c.season === season);
                  const c = cell(rows, key);
                  const text = `${league} ${season}\n${name}: ${c.have} of ${c.whole}${!key && c.upcoming ? `\n${c.upcoming} still to play` : ""}${!key && c.missing ? `\n${c.missing} results not published` : ""}`;
                  // one hue, stronger = more complete; a gap also gets an outline, not colour alone
                  return (
                    <td>
                      <div tabIndex={0} {...tip(text)} class={`cell${c.have === 0 ? " none" : c.share < 1 ? " gap" : ""}`}
                        style={c.have ? { background: `color-mix(in srgb, var(--blue) ${Math.round(25 + 75 * c.share)}%, var(--surface))` } : undefined}>
                        {c.have === 0 ? "–" : c.share < 1 ? `${Math.floor(c.share * 100)}%` : ""}
                      </div>
                    </td>
                  );
                })}
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </section>
  );
}

export function DataHealth({ health }: { health: Health }) {
  const played = health.coverage.reduce((t, c) => t + c.played, 0);
  const errors = health.findings.filter((f) => f.severity === "error").length;
  return (
    <>
      <div class="tiles">
        <div class="card tile"><small>Matches</small><b>{played.toLocaleString()}</b></div>
        <div class="card tile"><small>Loaded</small><b>{stale(health.loadedAt) ? "⚠ " : ""}{ago(health.loadedAt)}</b><small>ago</small></div>
        <div class="card tile"><small>Problems</small><b>{health.findings.length ? "⚠ " : "✓ "}{health.findings.length}</b><small>{errors} errors</small></div>
        <div class="card">
          <h2>Sources</h2>
          <table>
            <tbody>
              {health.sources.map((s) => (
                <tr tabIndex={0} {...tip(`${s.files} files · ${s.rows.toLocaleString()} rows\nnewest download ${s.fetchedAt}`)}>
                  <td class="l">{s.league}</td>
                  <td class="l">{s.source.replace("_", "-")}</td>
                  <td>{stale(s.fetchedAt) ? "⚠ " : "✓ "}{ago(s.fetchedAt)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>
      <div class="stack">
        {MEASURES.map((m) => <Heat coverage={health.coverage} measure={m} />)}
        <section class="card tables">
          <h2>Problems</h2>
          <div class="scroll">
            <table>
              <tbody>
                {health.findings.map((f) => (
                  <tr>
                    <td class="l">{f.severity === "error" ? "✕" : "⚠"} {f.check.replaceAll("_", " ")}</td>
                    <td class="l">{f.league} {f.season.slice(0, 4)}</td>
                    <td class="l">{f.detail}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      </div>
    </>
  );
}
