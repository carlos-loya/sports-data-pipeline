import { render } from "preact";
import { useEffect, useState } from "preact/hooks";
import type { Health, LeagueView, Meta } from "../types.ts";
import { ago, DataHealth } from "./health.tsx";
import { League } from "./league.tsx";

/** Keeps the previous answer on screen while the next one loads. */
function useApi<T>(path: string | null) {
  const [state, setState] = useState<{ data?: T; error?: string; loading: boolean }>({ loading: true });
  useEffect(() => {
    if (!path) return;
    const abort = new AbortController();
    setState((s) => ({ data: s.data, loading: true }));
    fetch(path, { signal: abort.signal })
      .then(async (r) => {
        const body = await r.json();
        if (!r.ok) throw new Error(body.error);
        setState({ data: body, loading: false });
      })
      .catch((e) => !abort.signal.aborted && setState({ error: String(e.message ?? e), loading: false }));
    return () => abort.abort();
  }, [path]);
  return state;
}

function Seg({ options, value, pick }: { options: string[]; value: string; pick: (v: string) => void }) {
  return <div class="seg">{options.map((o) => <button aria-pressed={o === value} onClick={() => pick(o)}>{o}</button>)}</div>;
}

const DATA = "Data";

function App() {
  const meta = useApi<Meta>("/api/meta");
  const [want, setWant] = useState(() => Object.fromEntries(new URLSearchParams(location.hash.slice(1))));
  const set = (patch: Record<string, string>) => setWant((w) => ({ ...w, ...patch }));

  const rows = meta.data?.seasons ?? [];
  const leagues = ["Premier League", "La Liga", "Liga MX"].filter((l) => rows.some((r) => r.league === l));
  const onData = want.league === DATA;
  const league = leagues.includes(want.league!) ? want.league! : (leagues[0] ?? "");
  const seasons = [...new Set(rows.filter((r) => r.league === league).map((r) => r.season))].sort().reverse();
  const season = seasons.includes(want.season!) ? want.season! : (seasons[0] ?? "");
  const stages = rows.filter((r) => r.league === league && r.season === season).map((r) => r.tournament).filter(Boolean).sort();
  const tournament = stages.includes(want.tournament!) ? want.tournament! : (stages.at(-1) ?? "");
  // Sorted, Apertura comes before Clausura, so the last one is the latest.

  useEffect(() => {
    if (season) history.replaceState(null, "", `#${new URLSearchParams(onData ? { league: DATA } : { league, season, tournament })}`);
  }, [onData, league, season, tournament]);

  const view = useApi<LeagueView>(!onData && season ? `/api/league?${new URLSearchParams({ league, season, tournament })}` : null);
  const health = useApi<Health>(onData ? "/api/health" : null);
  const error = meta.error ?? (onData ? health.error : view.error);
  const loading = onData ? health.loading : view.loading;

  return (
    <main>
      <header>
        <Seg options={[...leagues, DATA]} value={onData ? DATA : league} pick={(v) => set({ league: v })} />
        {!onData && (
          <select aria-label="Season" value={season} onChange={(e) => set({ season: e.currentTarget.value })}>
            {seasons.map((s) => <option value={s}>{s}</option>)}
          </select>
        )}
        {!onData && stages.length > 1 && <Seg options={stages} value={tournament} pick={(v) => set({ tournament: v })} />}
        {meta.data && <span class="fresh">updated {ago(meta.data.loadedAt)} ago</span>}
      </header>
      {error && <p class="card" role="alert">{error}</p>}
      <div style={{ opacity: loading ? 0.55 : 1 }}>
        {onData ? health.data && <DataHealth health={health.data} /> : view.data && <League view={view.data} />}
      </div>
    </main>
  );
}

render(<App />, document.getElementById("app")!);
