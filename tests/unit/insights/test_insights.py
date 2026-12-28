"""Duplicate guards, market arithmetic, neutral games, ratings and the new sources."""

from __future__ import annotations

import json
from datetime import date

import numpy as np
import pandas as pd
import pytest

from sports_pipeline.extractors.nba.raw import extract_nba
from sports_pipeline.extractors.nfl import raw as nfl_raw
from sports_pipeline.extractors.soccer import thesportsdb
from sports_pipeline.extractors.soccer.client import SourceBlockedError
from sports_pipeline.insights import analysis, sources
from sports_pipeline.insights.market import american_to_decimal, devig, wilson
from sports_pipeline.quality.unique import DuplicateRowsError, require_unique
from sports_pipeline.soccer.thesportsdb_parse import read_stats
from sports_pipeline.transformers.nba.player_transformer import NbaPlayerTransformer


def test_require_unique_names_the_repeated_key():
    with pytest.raises(DuplicateRowsError, match="players"):
        frame = pd.DataFrame({"game": [1, 1], "player": [2, 2]})
        require_unique(frame, ["game", "player"], "players")


def test_stacked_daily_snapshots_give_one_row_per_player_game():
    day = pd.DataFrame({
        "game_id": ["1", "1"], "player_id": [10, 11], "player_name": ["A", "B"],
        "team_name": ["Boston Celtics"] * 2, "game_date": [date(2025, 1, 1)] * 2,
        "minutes": [30.0, 20.0], "points": [20, 5], "rebounds": [1, 2], "assists": [3, 4],
        "steals": [0, 0], "blocks": [0, 0], "turnovers": [1, 1], "fg_pct": [0.5, 0.4],
        "fg3_pct": [0.3, 0.2], "ft_pct": [1.0, 0.0], "plus_minus": [5.0, -5.0],
        "season": ["2024-25"] * 2, "team_id": [1610612738] * 2, "is_home": [True] * 2,
        **{f"{shot}_{kind}": [4, 2] for shot in ("field_goals", "three_pointers", "free_throws")
           for kind in ("made", "attempted")},
    })  # fmt: skip
    newer = day.assign(points=[22, 5])
    stacked = pd.concat(
        [day.assign(extract_timestamp="2025-01-02"), newer.assign(extract_timestamp="2025-01-03")]
        + [day.assign(extract_timestamp="2025-01-01")] * 5,
        ignore_index=True,
    )
    silver = NbaPlayerTransformer().transform(stacked)
    assert len(silver) == 2
    assert sorted(silver["points"]) == [5, 22]  # the newest snapshot wins


def test_margin_is_removed_in_proportion():
    probabilities, margin = devig([2.0, 3.5, 4.0])
    assert sum(probabilities) == pytest.approx(1)
    assert margin == pytest.approx(1 / 2 + 1 / 3.5 + 1 / 4 - 1)
    assert devig([2.0, None, 4.0]) is None
    assert american_to_decimal(-200) == 1.5
    assert american_to_decimal(150) == 2.5
    low, high = wilson(1, 1)
    assert low < 0.5 and high == pytest.approx(1)


def _log_row(team_id: int, abbr: str, matchup: str, points: int) -> dict:
    return {
        "GAME_ID": "0022400001", "GAME_DATE": "2025-01-01", "TEAM_ID": team_id,
        "TEAM_ABBREVIATION": abbr, "TEAM_NAME": abbr, "MATCHUP": matchup, "PTS": points,
        "MIN": 240, "FGM": 40, "FGA": 80, "FG3M": 10, "FTM": 15, "FTA": 20, "OREB": 10,
        "DREB": 30, "TOV": 12,
    }  # fmt: skip


def test_a_neutral_site_game_is_kept_once(tmp_path):
    folder = tmp_path / "basketball" / "nba_api" / "2024-25"
    folder.mkdir(parents=True)
    pd.DataFrame(
        [_log_row(2, "BBB", "BBB @ AAA", 90), _log_row(1, "AAA", "AAA @ BBB", 100)]
    ).to_parquet(folder / "team_games.parquet")
    games, box = sources.nba(tmp_path, date(2025, 2, 1))
    assert len(games) == 1 and bool(games["neutral"][0])
    assert (games["home"][0], games["home_score"][0]) == ("AAA", 100.0)
    assert len(box) == 2


def test_ratings_reward_strength_of_schedule():
    rows = []
    for team, opponent, margin in [("A", "B", 10), ("B", "C", 10), ("C", "D", 10)]:
        rows.append((team, opponent, margin, 0, True))
        rows.append((opponent, team, 0, margin, False))
    frame = pd.DataFrame(rows, columns=["team", "opponent", "pf", "pa", "is_home"])
    frame["neutral"] = True
    rating = analysis.ratings(frame)
    assert rating["A"][0] > rating["B"][0] > rating["C"][0] > rating["D"][0]
    assert sum(value for value, _ in rating.values()) == pytest.approx(0, abs=1e-6)


def test_unplayed_games_do_not_enter_team_records():
    games = pd.DataFrame([
        {"game_id": "1", "game_date": date(2025, 1, 1), "status": "played", "home_score": 2.0,
         "away_score": 0.0},
        {"game_id": "2", "game_date": date(2025, 1, 8), "status": "scheduled",
         "home_score": np.nan, "away_score": np.nan},
    ]).assign(sport="soccer", league="L", season="S", stage="regular", home="A", away="B",
              neutral=False, p_home=0.5, p_draw=0.3, p_away=0.2, spread=None)  # fmt: skip
    teams = analysis.team_seasons(analysis.enrich(games, pd.DataFrame()))
    a = teams.set_index("team").loc["A"]
    assert (a.played, a.points, a.priced) == (1, 3, 1)
    assert a.market_points == pytest.approx(3 * 0.5 + 0.3)


def test_finished_nba_seasons_are_downloaded_once(tmp_path):
    calls = []

    def log(season, kind, players):
        calls.append(season)
        return pd.DataFrame({"x": [1]})

    for _ in range(2):
        extract_nba(tmp_path, 2024, date(2025, 11, 1), log, lambda s: pd.DataFrame(), pause=0)
    assert calls.count("2024-25") == 3  # teams, players, playoffs: first run only
    assert calls.count("2025-26") == 4  # the current season, both runs


def test_shots_are_rebuilt_from_their_halves(tmp_path):
    folder = tmp_path / "soccer" / "thesportsdb" / "stats"
    folder.mkdir(parents=True)
    rows = [
        {"strStat": "Shots insidebox", "intHome": "6", "intAway": "12"},
        {"strStat": "Shots outsidebox", "intHome": "5", "intAway": "3"},
        {"strStat": "expected_goals", "intHome": "1.26", "intAway": "1.91"},
    ]
    (folder / "7.json").write_text(json.dumps({"eventstats": rows}), encoding="utf-8")
    stats = read_stats(tmp_path, "7")
    assert (stats["home_shots"], stats["away_shots"], stats["away_xg"]) == (11, 15, 1.91)


class _Fake:
    """Stands in for the spider: answers 429 a set number of times."""

    limits = 0
    runs = 0

    def __init__(self, jobs):
        self.jobs, self.saved, self.problems, self.rate_limited = jobs, 0, [], False

    def start(self):
        type(self).runs += 1
        if type(self).runs <= type(self).limits:
            self.rate_limited = True
        else:
            for _, path in self.jobs:
                path.write_text("{}", encoding="utf-8")
                self.saved += 1
        stats = type("S", (), {"robots_disallowed_count": 0})
        return type("R", (), {"stats": stats})


@pytest.mark.parametrize(("limits", "saved", "runs"), [(1, 1, 2), (5, 0, 2)])
def test_a_rate_limit_gets_one_wait_then_stops(tmp_path, limits, saved, runs):
    _Fake.limits, _Fake.runs = limits, 0
    assert thesportsdb.crawl([("u", tmp_path / "a.json")], _Fake, cool_off=0) == saved
    assert _Fake.runs == runs


def test_a_refusal_raises(tmp_path):
    class Refused(_Fake):
        def start(self):
            self.problems.append("403")
            return super().start()

    Refused.limits, Refused.runs = 0, 0
    with pytest.raises(SourceBlockedError):
        thesportsdb.crawl([("u", tmp_path / "a.json")], Refused, cool_off=0)


def test_the_spider_obeys_robots_and_does_not_imitate_a_browser():
    assert thesportsdb.ApiSpider.robots_txt_obey is True
    added = {}
    manager = type("M", (), {"add": lambda self, name, session: added.update({name: session})})()
    thesportsdb.ApiSpider([]).configure_sessions(manager)
    session = added["api"]
    assert session._default_impersonate is None and session._stealth is False


def test_new_raw_files_do_not_collide_with_the_older_transforms(tmp_path, monkeypatch):
    """The older transforms glob these two names across their whole sport folder."""
    frame = type("F", (), {"write_parquet": lambda self, path: path.write_bytes(b"x")})
    for name in ("load_schedules", "load_team_stats", "load_player_stats"):
        monkeypatch.setattr(nfl_raw.nflreadpy, name, lambda **kw: frame())
    nfl_raw.extract_nfl(tmp_path, 2025, date(2025, 11, 1))
    extract_nba(tmp_path, 2025, date(2025, 11, 1), lambda *a: pd.DataFrame({"x": [1]}),
                lambda s: pd.DataFrame(), pause=0)  # fmt: skip
    assert list(tmp_path.rglob("*.parquet"))
    assert not list(tmp_path.rglob("games.parquet"))
    assert not list(tmp_path.rglob("player_stats.parquet"))
