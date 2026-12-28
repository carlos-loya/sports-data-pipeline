"""Team strength, rest, market record, market calibration and the "worth a look" flags."""

from __future__ import annotations

import math
from datetime import date, timedelta

import numpy as np
import pandas as pd

from sports_pipeline.insights.market import noise_label, wilson

# The measure of how well a team played, as opposed to whether it won.
PERFORMANCE = {"soccer": "shot share", "nba": "net rating", "nfl": "net EPA per play"}
REST_GAP = {"soccer": 3, "nba": 1, "nfl": 3}
LOOKAHEAD_DAYS = 8
MIN_GAMES = 5


def _days(n: int) -> str:
    return f"{n} day" if n == 1 else f"{n} days"


def enrich(games: pd.DataFrame, box: pd.DataFrame) -> pd.DataFrame:
    """One row per team per played game: score, result, market expectation, rest."""
    sides = []
    for side, other in (("home", "away"), ("away", "home")):
        part = games.rename(columns={side: "team", other: "opponent"}).copy()
        part["is_home"] = side == "home"
        part["pf"] = part[f"{side}_score"]
        part["pa"] = part[f"{other}_score"]
        part["p_win"] = part[f"p_{side}"]
        part["p_loss"] = part[f"p_{other}"]
        sides.append(part)
    every = pd.concat(sides, ignore_index=True)
    every = every.sort_values(["team", "league", "game_date", "game_id"])
    previous = every.groupby(["league", "season", "team"])["game_date"].shift()
    every["rest_days"] = (
        pd.to_datetime(every["game_date"]) - pd.to_datetime(previous)
    ).dt.days

    soccer = every["sport"] == "soccer"
    margin = every["pf"] - every["pa"]
    every["result"] = np.select([margin > 0, margin < 0, margin == 0], ["W", "L", "D"], "")
    win = np.where(soccer, 3.0, 1.0)
    draw = np.where(soccer, 1.0, 0.5)
    every["points"] = np.select([margin > 0, margin == 0, margin < 0], [win, draw, 0.0], np.nan)
    p_draw = every["p_draw"].astype(float).fillna(0.0)
    p_win = every["p_win"].astype(float)
    every["exp_points"] = np.where(soccer, 3 * p_win + p_draw, p_win)
    every["exp_var"] = np.where(
        soccer, 9 * p_win + p_draw - (3 * p_win + p_draw) ** 2, p_win * (1 - p_win)
    )
    keep = [
        "sport", "league", "season", "game_id", "game_date", "stage", "status", "team",
        "opponent", "is_home", "neutral", "pf", "pa", "result", "points", "p_win", "exp_points",
        "exp_var", "rest_days", "spread",
    ]  # fmt: skip
    out = every[keep]
    if not box.empty:
        out = out.merge(box.drop(columns="is_home"), on=["game_id", "team"], how="left")
    return out


def ratings(played: pd.DataFrame, iterations: int = 100) -> dict[str, tuple[float, float]]:
    """Opponent-adjusted scoring margin per team, with its standard error.

    A rating is the average margin after removing home advantage, plus the average rating of
    the opponents faced. It describes games already played; it is not a forecast.
    """
    if played.empty:
        return {}
    margin = (played["pf"] - played["pa"]).to_numpy(float)
    home = played["is_home"].to_numpy(bool)
    neutral = played["neutral"].to_numpy(bool)
    at_home = home & ~neutral
    advantage = margin[at_home].mean() if at_home.any() else 0.0
    adjusted = margin - np.where(neutral, 0.0, np.where(home, advantage, -advantage))
    teams = played["team"].to_numpy()
    opponents = played["opponent"].to_numpy()
    names = sorted(set(teams) | set(opponents))
    index = {name: i for i, name in enumerate(names)}
    own = np.array([index[t] for t in teams])
    opp = np.array([index[t] for t in opponents])
    count = np.maximum(1, np.bincount(own, minlength=len(names)))
    rating = np.zeros(len(names))
    for _ in range(iterations):
        new = np.bincount(own, weights=adjusted + rating[opp], minlength=len(names)) / count
        new -= new.mean()
        rating = (rating + new) / 2  # damped so early-season schedules cannot oscillate
    residual = adjusted - (rating[own] - rating[opp])
    spread = residual.std(ddof=1) if len(residual) > 1 else 0.0
    return {
        name: (float(rating[i]), float(spread / math.sqrt(count[i]))) for name, i in index.items()
    }


def _performance(group: pd.DataFrame, sport: str) -> float:
    def mean(column: str) -> float:
        return group[column].mean() if column in group else np.nan

    if sport == "soccer":
        both = group.dropna(subset=["sot", "sot_against"]) if "sot" in group else group.iloc[:0]
        total = both["sot"].sum() + both["sot_against"].sum() if len(both) else 0
        return both["sot"].sum() / total if total else np.nan
    if sport == "nba":
        return mean("off_rtg") - mean("def_rtg")
    return mean("epa_play") - mean("epa_play_against")


def team_seasons(team_games: pd.DataFrame) -> pd.DataFrame:
    """One row per team per season, regular phase only."""
    played = team_games[(team_games["status"] == "played") & (team_games["stage"] == "regular")]
    metrics = [
        c for c in ["shots", "shots_against", "sot", "sot_against", "corners", "xg",
                    "xg_against", "off_rtg", "def_rtg", "pace", "efg", "efg_against",
                    "tov_pct", "orb_pct", "ft_rate", "epa_play", "epa_play_against",
                    "pass_epa", "rush_epa", "yards_play", "yards_play_against", "turnovers",
                    "takeaways"]
        if c in played
    ]  # fmt: skip
    rows = []
    for (sport, league, season), block in played.groupby(["sport", "league", "season"]):
        strength = ratings(block)
        for team, group in block.groupby("team"):
            priced = group.dropna(subset=["exp_points"])
            gap = (priced["points"] - priced["exp_points"]).sum()
            variance = priced["exp_var"].sum()
            rows.append({
                "sport": sport, "league": league, "season": season, "team": team,
                "played": len(group),
                "wins": int((group["result"] == "W").sum()),
                "draws": int((group["result"] == "D").sum()),
                "losses": int((group["result"] == "L").sum()),
                "points": group["points"].sum(),
                "pf": group["pf"].mean(), "pa": group["pa"].mean(),
                "rating": strength[team][0], "rating_se": strength[team][1],
                "performance": _performance(group, sport),
                "performance_n": int(
                    group[{"soccer": "sot", "nba": "off_rtg", "nfl": "epa_play"}[sport]].count()
                    if {"soccer": "sot", "nba": "off_rtg", "nfl": "epa_play"}[sport] in group
                    else 0
                ),
                "priced": len(priced),
                "market_points": priced["exp_points"].sum() if len(priced) else np.nan,
                "actual_on_priced": priced["points"].sum() if len(priced) else np.nan,
                "market_z": gap / math.sqrt(variance) if variance > 0 else np.nan,
                # An average over a few of the games would pose as a season figure.
                **{
                    m: group[m].mean() if group[m].count() * 2 >= len(group) else np.nan
                    for m in metrics
                },
            })  # fmt: skip
    out = pd.DataFrame(rows)
    # Where results and performance disagree, measured in league standard deviations.
    keys = [out["league"], out["season"]]

    def standard(column: pd.Series) -> pd.Series:
        grouped = column.groupby(keys)
        return (column - grouped.transform("mean")) / grouped.transform("std").replace(0, np.nan)

    out["results_minus_play"] = standard(out["points"] / out["played"]) - standard(
        out["performance"]
    )
    return out


def calibration(games: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    """When the market said X%, how often did it happen? Plus one score line per league."""
    bins, summary = [], []
    priced = games[(games["status"] == "played") & games["p_home"].notna()]
    for league, block in priced.groupby("league"):
        three = block["p_draw"].notna().all()
        names = ["home", "draw", "away"] if three else ["home", "away"]
        margin_of = block["home_score"].to_numpy(float) - block["away_score"].to_numpy(float)
        happened = {"home": margin_of > 0, "draw": margin_of == 0, "away": margin_of < 0}
        p = np.column_stack([block[f"p_{n}"].to_numpy(float) for n in names])
        y = np.column_stack([happened[n] for n in names]).astype(float)
        base = y.mean(axis=0)
        clip = np.clip(p, 1e-6, 1)
        summary.append({
            "league": league, "games": len(block), "outcomes": len(names),
            "seasons": block["season"].nunique(),
            "brier": float(((p - y) ** 2).sum(axis=1).mean()),
            "base_brier": float(((base - y) ** 2).sum(axis=1).mean()),
            "log_loss": float(-(y * np.log(clip)).sum(axis=1).mean()),
            "base_log_loss": float(-(y * np.log(np.clip(base, 1e-6, 1))).sum(axis=1).mean()),
            "margin": float(block["margin"].mean()),
            "closing_share": float((block["odds_kind"] == "closing").mean()),
            "home_rate": float(base[0]),
            "draw_rate": float(base[1]) if three else None,
        })  # fmt: skip
        for i, name in enumerate(names):
            # Two-way markets mirror each other, so only the home side is plotted.
            if not three and name != "home":
                continue
            edges = np.minimum((p[:, i] * 10).astype(int), 9)
            for b in range(10):
                mask = edges == b
                n = int(mask.sum())
                if not n:
                    continue
                hits = float(y[mask, i].sum())
                low, high = wilson(hits, n)
                bins.append({
                    "league": league, "outcome": name, "bin": b, "n": n,
                    "predicted": float(p[mask, i].mean()), "actual": hits / n,
                    "low": low, "high": high,
                })  # fmt: skip
    return pd.DataFrame(bins), pd.DataFrame(summary)


def flags(
    games: pd.DataFrame, team_games: pd.DataFrame, teams: pd.DataFrame, today: date
) -> pd.DataFrame:
    """Reasons an upcoming game is worth a look. Each says how much could be chance."""
    horizon = today + timedelta(days=LOOKAHEAD_DAYS)
    soon = games[
        (games["status"] == "scheduled")
        & (games["game_date"] >= today)
        & (games["game_date"] <= horizon)
    ]
    season_row = {
        (r.league, r.season, r.team): r for r in teams.itertuples()
    }
    # Every dated game per team, so rest counts games still to be played before this one.
    dates: dict[tuple[str, str], list[date]] = {}
    for r in games.itertuples():
        for team in (r.home, r.away):
            dates.setdefault((r.league, team), []).append(r.game_date)

    rows: list[dict] = []
    for g in soon.itertuples():
        def add(kind: str, team: str | None, weight: float, n: int, z: float | None,
                short: str, detail: str, stat: str = "", game=g) -> None:  # fmt: skip
            rows.append({
                "game_id": game.game_id, "kind": kind, "team": team, "weight": weight, "n": n,
                "z": z, "noise": noise_label(z) if z is not None else "fact",
                "short": short, "detail": detail, "stat": stat,
            })  # fmt: skip

        rest = {}
        for team in (g.home, g.away):
            before = [d for d in dates[(g.league, team)] if d < g.game_date]
            if before:
                rest[team] = (g.game_date - max(before)).days
            s = season_row.get((g.league, g.season, team))
            if s is None or s.played < MIN_GAMES:
                played = 0 if s is None else s.played
                add("thin", team, 0.1, played, None, "Thin sample",
                    f"{team} have only {played} games this season.")  # fmt: skip
                continue
            if s.priced >= MIN_GAMES and abs(s.market_z) >= 1:
                word = "beating" if s.market_z > 0 else "trailing"
                unit = "points" if g.sport == "soccer" else "wins"
                add("market", team, min(abs(s.market_z), 3), s.priced, float(s.market_z),
                    f"{word.title()} the market",
                    f"{team} have {s.actual_on_priced:.0f} {unit} where the odds expected "
                    f"{s.market_points:.1f}, over {s.priced} games.",
                    f"{s.actual_on_priced:.0f} {unit}, odds said {s.market_points:.1f}",
                )  # fmt: skip
            gap = s.results_minus_play
            if not math.isnan(gap) and abs(gap) >= 1:
                short = "Results flatter them" if gap > 0 else "Better than results"
                add("luck", team, min(abs(gap), 3), s.played, None, short,
                    f"{team}: results rank {'well above' if gap > 0 else 'well below'} their "
                    f"{PERFORMANCE[g.sport]} over {s.played} games.",
                    f"{s.played} games")  # fmt: skip
        if len(rest) == 2:
            difference = rest[g.home] - rest[g.away]
            if abs(difference) >= REST_GAP[g.sport] and min(rest.values()) <= 14:
                tired = g.away if difference > 0 else g.home
                add("rest", tired, 1.2, 2, None, "Less rest",
                    f"Rest before this game: {g.home} {_days(rest[g.home])}, "
                    f"{g.away} {_days(rest[g.away])}.",
                    f"{_days(rest[tired])} v {max(rest.values())}")  # fmt: skip
        home = season_row.get((g.league, g.season, g.home))
        away = season_row.get((g.league, g.season, g.away))
        if home is not None and away is not None and min(home.played, away.played) >= MIN_GAMES:
            error = math.hypot(home.rating_se, away.rating_se)
            gap = home.rating - away.rating
            if error and abs(gap) / error >= 2:
                stronger = g.home if gap > 0 else g.away
                add("strength", stronger, 0.8, min(home.played, away.played), float(gap / error),
                    "Clear strength gap",
                    f"{stronger} rate {abs(gap):.1f} per game higher after adjusting for "
                    f"opponents (plus or minus {1.96 * error:.1f}).",
                    f"{abs(gap):.1f} a game, ±{1.96 * error:.1f}")  # fmt: skip
    columns = ["game_id", "kind", "team", "weight", "n", "z", "noise", "short", "detail", "stat"]
    return pd.DataFrame(rows, columns=columns)
