import { render } from "preact";
import { useEffect, useState } from "preact/hooks";
import type { Meta } from "../types.ts";
import { DataPage, GamePage, HomePage, LeaguePage, MarketPage, TeamPage } from "./pages.tsx";
import { href, Loading, teamLink, useData } from "./ui.tsx";

const path = () => location.hash.replace(/^#\/?/, "").split("/").filter(Boolean).map(decodeURIComponent);

function Search({ meta }: { meta: Meta }) {
  const [text, setText] = useState("");
  const [at, setAt] = useState(0);
  const plain = (s: string) => s.normalize("NFD").replace(/\p{M}/gu, "").toLowerCase();
  const hits = text.length < 2 ? [] : meta.teams.filter((t) => plain(t.team).includes(plain(text))).slice(0, 8);
  const open = (i: number) => {
    const t = hits[i];
    if (!t) return;
    setText("");
    location.hash = teamLink(t.league, t.season, t.team);
  };
  return (
    <div class="search">
      <input type="search" placeholder="Find a team" aria-label="Find a team" value={text}
        onInput={(e) => { setText(e.currentTarget.value); setAt(0); }}
        onKeyDown={(e) => {
          if (e.key === "ArrowDown") { e.preventDefault(); setAt(Math.min(at + 1, hits.length - 1)); }
          if (e.key === "ArrowUp") { e.preventDefault(); setAt(Math.max(at - 1, 0)); }
          if (e.key === "Enter") open(at);
          if (e.key === "Escape") setText("");
        }} />
      {hits.length > 0 && (
        <ul>{hits.map((t, i) => <li class={i === at ? "on" : ""}><button onClick={() => open(i)}>{t.team}<small>{t.league}</small></button></li>)}</ul>
      )}
    </div>
  );
}

function App() {
  const [route, setRoute] = useState(path);
  useEffect(() => {
    const change = () => { setRoute(path()); scrollTo(0, 0); };
    addEventListener("hashchange", change);
    return () => removeEventListener("hashchange", change);
  }, []);
  const { data: meta, error } = useData<Meta>("/api/meta");
  if (!meta) return <Loading error={error} />;

  const [page = "", a = "", b = "", c = ""] = route;
  const league = a || "Premier League";
  const latest = meta.leagues.find((l) => l.league === league)?.seasons[0] ?? "";
  const nav = [["", "Games"], ["league", "Leagues"], ["market", "Market"], ["data", "Data"]] as const;
  return (
    <>
      <header class="top">
        <a class="brand" href={href("")}><span class="mark" aria-hidden="true" />Form Book</a>
        <nav>{nav.map(([key, label]) => <a class={page === key || (key === "" && page === "game") || (key === "league" && page === "team") ? "on" : ""} href={href(key)}>{label}</a>)}</nav>
        <Search meta={meta} />
        <a class="layerpill" href={href("data")}><i />Gold · {new Date(meta.builtAt).toLocaleDateString("en-GB", { day: "numeric", month: "short" })}</a>
      </header>
      <main key={route.join("/")}>
        {page === "game" ? <GamePage id={a} meta={meta} />
          : page === "league" ? <LeaguePage league={league} season={b || latest} meta={meta} />
          : page === "team" ? <TeamPage league={a} season={b} team={c} meta={meta} />
          : page === "market" ? <MarketPage />
          : page === "data" ? <DataPage meta={meta} />
          : <HomePage meta={meta} />}
      </main>
    </>
  );
}

render(<App />, document.getElementById("app")!);
