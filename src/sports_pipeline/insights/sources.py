"""One row per game, in the same shape for every sport, plus one row per team per game."""

from __future__ import annotations

from datetime import date
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd

from sports_pipeline.insights.market import american_to_decimal, devig
from sports_pipeline.quality.unique import require_unique

GAME_COLUMNS = [
    "sport", "league", "season", "game_id", "game_date", "kickoff_utc", "stage", "status",
    "home", "away", "home_score", "away_score", "neutral",
    "odds_home", "odds_draw", "odds_away", "odds_kind", "p_home", "p_draw", "p_away",
    "margin", "spread", "total_line",
]  # fmt: skip
ET = ZoneInfo("America/New_York")

NFL_TEAMS = {
    "ARI": "Arizona Cardinals", "ATL": "Atlanta Falcons", "BAL": "Baltimore Ravens",
    "BUF": "Buffalo Bills", "CAR": "Carolina Panthers", "CHI": "Chicago Bears",
    "CIN": "Cincinnati Bengals", "CLE": "Cleveland Browns", "DAL": "Dallas Cowboys",
    "DEN": "Denver Broncos", "DET": "Detroit Lions", "GB": "Green Bay Packers",
    "HOU": "Houston Texans", "IND": "Indianapolis Colts", "JAX": "Jacksonville Jaguars",
    "KC": "Kansas City Chiefs", "LA": "Los Angeles Rams", "LAC": "Los Angeles Chargers",
    "LV": "Las Vegas Raiders", "MIA": "Miami Dolphins", "MIN": "Minnesota Vikings",
    "NE": "New England Patriots", "NO": "New Orleans Saints", "NYG": "New York Giants",
    "NYJ": "New York Jets", "OAK": "Las Vegas Raiders", "PHI": "Philadelphia Eagles",
    "PIT": "Pittsburgh Steelers", "SD": "Los Angeles Chargers", "SEA": "Seattle Seahawks",
    "SF": "San Francisco 49ers", "STL": "Los Angeles Rams", "TB": "Tampa Bay Buccaneers",
    "TEN": "Tennessee Titans", "WAS": "Washington Commanders",
}  # fmt: skip


def _probabilities(row: dict, three_way: bool) -> None:
    names = ["home", "draw", "away"] if three_way else ["home", "away"]
    result = devig([row.get(f"odds_{n}") for n in names])
    if result:
        probabilities, row["margin"] = result
        for name, p in zip(names, probabilities):
            row[f"p_{name}"] = p


def _frames(games: list[dict], team_games: list[dict]) -> tuple[pd.DataFrame, pd.DataFrame]:
    frame = pd.DataFrame(games).reindex(columns=GAME_COLUMNS)
    require_unique(frame, ["game_id"], "app.games")
    teams = pd.DataFrame(team_games)
    if not teams.empty:
        require_unique(teams, ["game_id", "team"], "app.team_games")
    return frame, teams


# ---------------------------------------------------------------- soccer


def soccer(silver_dir: Path) -> tuple[pd.DataFrame, pd.DataFrame]:
    matches = pd.read_parquet(silver_dir / "soccer" / "matches.parquet")
    stats = pd.read_parquet(silver_dir / "soccer" / "match_stats.parquet").set_index("match_id")
    odds = pd.read_parquet(silver_dir / "soccer" / "match_odds.parquet")
    # Closing average odds where the source has them, else the earlier average.
    odds = odds[odds["book"] == "average"].assign(rank=lambda d: (d["timing"] != "closing"))
    odds = odds.sort_values("rank").drop_duplicates("match_id").set_index("match_id")

    games, team_games = [], []
    for m in matches.itertuples():
        if m.status == "cancelled":
            continue
        row = {
            "sport": "soccer", "league": m.league, "season": m.season, "game_id": m.match_id,
            "game_date": m.match_date, "kickoff_utc": m.kickoff_utc, "stage": m.stage,
            "status": "played" if m.status == "played" else "scheduled",
            "home": m.home_team, "away": m.away_team, "neutral": False,
            "home_score": None if pd.isna(m.home_goals) else float(m.home_goals),
            "away_score": None if pd.isna(m.away_goals) else float(m.away_goals),
        }  # fmt: skip
        if m.status == "awaiting_result":
            row["status"] = "awaiting"
        if m.match_id in odds.index:
            o = odds.loc[m.match_id]
            row.update(odds_home=o.home_odds, odds_draw=o.draw_odds, odds_away=o.away_odds,
                       odds_kind=o.timing)  # fmt: skip
        _probabilities(row, three_way=True)
        games.append(row)
        if row["status"] != "played":
            continue
        s = stats.loc[m.match_id].to_dict() if m.match_id in stats.index else {}
        for side, other in (("home", "away"), ("away", "home")):
            entry = {"game_id": m.match_id, "team": row[side], "is_home": side == "home"}
            for metric, column in (("shots", "shots"), ("sot", "shots_on_target"),
                                   ("corners", "corners"), ("xg", "xg")):  # fmt: skip
                entry[metric] = s.get(f"{side}_{column}", np.nan)
                entry[f"{metric}_against"] = s.get(f"{other}_{column}", np.nan)
            team_games.append(entry)
    return _frames(games, team_games)


# ---------------------------------------------------------------- NBA


def _nba_box(team: pd.Series, opp: pd.Series) -> dict:
    def possessions(t: pd.Series) -> float:
        return t.FGA + 0.44 * t.FTA - t.OREB + t.TOV

    poss = (possessions(team) + possessions(opp)) / 2
    return {
        "off_rtg": 100 * team.PTS / poss,
        "def_rtg": 100 * opp.PTS / poss,
        "pace": poss * 240 / team.MIN,
        "efg": (team.FGM + 0.5 * team.FG3M) / team.FGA,
        "efg_against": (opp.FGM + 0.5 * opp.FG3M) / opp.FGA,
        "tov_pct": team.TOV / (team.FGA + 0.44 * team.FTA + team.TOV),
        "orb_pct": team.OREB / (team.OREB + opp.DREB),
        "ft_rate": team.FTM / team.FGA,
    }


def nba(bronze_dir: Path, today: date) -> tuple[pd.DataFrame, pd.DataFrame]:
    games, team_games = [], []
    for season_dir in sorted((bronze_dir / "basketball" / "nba_api").glob("*")):
        season = season_dir.name
        for kind, stage in (("team_games", "regular"), ("playoff_team_games", "playoff")):
            path = season_dir / f"{kind}.parquet"
            if not path.exists():
                continue
            raw = pd.read_parquet(path)
            if raw.empty:
                continue
            for game_id, pair in raw.groupby("GAME_ID", sort=False):
                if len(pair) != 2:
                    continue
                at_home = pair["MATCHUP"].str.contains("vs.", regex=False)
                # Neutral-site games can read "us @ them" on both rows, naming no home side.
                # They are kept, marked neutral, with a fixed but arbitrary "home".
                neutral = at_home.sum() != 1
                if neutral:
                    at_home = pair["TEAM_ID"] == pair["TEAM_ID"].min()
                home, away = pair[at_home].iloc[0], pair[~at_home].iloc[0]
                games.append({
                    "sport": "nba", "league": "NBA", "season": season, "game_id": str(game_id),
                    "game_date": date.fromisoformat(str(home.GAME_DATE)[:10]), "stage": stage,
                    "status": "played", "home": home.TEAM_NAME, "away": away.TEAM_NAME,
                    "home_score": float(home.PTS), "away_score": float(away.PTS),
                    "neutral": neutral,
                })  # fmt: skip
                for team, opp, is_home in ((home, away, True), (away, home, False)):
                    team_games.append({"game_id": str(game_id), "team": team.TEAM_NAME,
                                       "is_home": is_home, **_nba_box(team, opp)})  # fmt: skip
        schedule = season_dir / "schedule.parquet"
        if schedule.exists():
            done = {g["game_id"] for g in games}
            raw = pd.read_parquet(schedule)
            raw = raw[raw["gameId"].astype(str).str.startswith("002")]
            for g in raw.itertuples():
                day = date.fromisoformat(str(g.gameDateEst)[:10])
                if g.gameStatus == 3 or day < today or str(g.gameId) in done:
                    continue
                if not g.homeTeam_teamName or not g.awayTeam_teamName:
                    continue
                games.append({
                    "sport": "nba", "league": "NBA", "season": season, "game_id": str(g.gameId),
                    "game_date": day, "stage": "regular", "status": "scheduled",
                    "kickoff_utc": pd.to_datetime(g.gameDateTimeUTC, utc=True).tz_localize(None),
                    "home": f"{g.homeTeam_teamCity} {g.homeTeam_teamName}",
                    "away": f"{g.awayTeam_teamCity} {g.awayTeam_teamName}",
                    "neutral": bool(g.isNeutral),
                })  # fmt: skip
    return _frames(games, team_games)


# ---------------------------------------------------------------- NFL


def nfl(bronze_dir: Path, today: date) -> tuple[pd.DataFrame, pd.DataFrame]:
    base = bronze_dir / "football" / "nflverse"
    schedule = pd.read_parquet(base / "schedule.parquet")
    weekly = pd.concat(
        [pd.read_parquet(p) for p in sorted(base.glob("team_weeks_*.parquet"))],
        ignore_index=True,
    )
    require_unique(weekly, ["season", "week", "team"], "nfl team weeks")
    weekly = weekly.set_index(["season", "week", "team"])

    def number(value: object) -> float | None:
        return None if value is None or pd.isna(value) else float(value)

    def box(season: int, week: int, team: str) -> dict:
        if (season, week, team) not in weekly.index:
            return {}
        w = weekly.loc[(season, week, team)].fillna(0)
        plays = w.attempts + w.sacks_suffered + w.carries
        if not plays:
            return {}
        yards = w.passing_yards + w.rushing_yards - abs(w.sack_yards_lost)
        lost = (w.passing_interceptions + w.sack_fumbles_lost
                + w.rushing_fumbles_lost + w.receiving_fumbles_lost)  # fmt: skip
        return {
            "epa_play": (w.passing_epa + w.rushing_epa) / plays,
            "pass_epa": w.passing_epa / max(1, w.attempts + w.sacks_suffered),
            "rush_epa": w.rushing_epa / max(1, w.carries),
            "yards_play": yards / plays,
            "turnovers": float(lost),
        }

    games, team_games = [], []
    for g in schedule.itertuples():
        day = date.fromisoformat(str(g.gameday)[:10])
        played = number(g.home_score) is not None
        kickoff = None
        if isinstance(g.gametime, str) and g.gametime:
            local = pd.Timestamp(f"{g.gameday} {g.gametime}").tz_localize(ET)
            kickoff = local.tz_convert("UTC").tz_localize(None)
        row = {
            "sport": "nfl", "league": "NFL", "season": str(g.season), "game_id": g.game_id,
            "game_date": day, "kickoff_utc": kickoff,
            "stage": "regular" if g.game_type == "REG" else "playoff",
            "status": "played" if played else "scheduled" if day >= today else "awaiting",
            "home": NFL_TEAMS.get(g.home_team, g.home_team),
            "away": NFL_TEAMS.get(g.away_team, g.away_team),
            "home_score": number(g.home_score), "away_score": number(g.away_score),
            "neutral": g.location == "Neutral",
            "odds_home": american_to_decimal(number(g.home_moneyline)),
            "odds_away": american_to_decimal(number(g.away_moneyline)),
            "odds_kind": "closing" if played else "current",
            "spread": number(g.spread_line), "total_line": number(g.total_line),
        }  # fmt: skip
        _probabilities(row, three_way=False)
        games.append(row)
        if not played:
            continue
        mine = box(g.season, g.week, g.home_team)
        theirs = box(g.season, g.week, g.away_team)
        for team, own, opp, is_home in (
            (row["home"], mine, theirs, True), (row["away"], theirs, mine, False),
        ):  # fmt: skip
            team_games.append({
                "game_id": g.game_id, "team": team, "is_home": is_home, **own,
                "epa_play_against": opp.get("epa_play"),
                "yards_play_against": opp.get("yards_play"),
                "takeaways": opp.get("turnovers"),
            })  # fmt: skip
    return _frames(games, team_games)
