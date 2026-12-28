"""Soccer pipeline: parsing, merging, quality gates and leakage."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from sports_pipeline.config import LeagueConfig
from sports_pipeline.extractors.soccer.client import (
    PoliteClient,
    SourceBlockedError,
    SourceNotFoundError,
)
from sports_pipeline.extractors.soccer.extract import extract_soccer
from sports_pipeline.loaders.duckdb_loader import DuckDBLoader
from sports_pipeline.soccer.gold import load_gold
from sports_pipeline.soccer.parse import parse_football_data, parse_openfootball
from sports_pipeline.soccer.silver import build_silver

TODAY = date(2024, 9, 20)

ENGLAND = LeagueConfig(
    name="Premier League",
    football_data_code="E0",
    openfootball_path="unused/{season}",
    first_season=2024,
    timezone="Europe/London",
)

HEADER = "Div,Date,Time,HomeTeam,AwayTeam,FTHG,FTAG,FTR,HS,AS,B365CH,B365CD,B365CA\n"

OPENFOOTBALL = """= English Premier League 2024/25

# Date       Fri Aug 16 2024 - Sun May 25 2025 (282d)

▪ Matchday 1
  Sat Aug 17 2024
    15:00  Arsenal FC   v Wolverhampton Wanderers FC   2-0 (1-0)
▪ Matchday 2
  Sat Aug 24
    15:00  Aston Villa FC v Arsenal FC                 0-2 (0-1)
▪ Matchday 3
  Sat Aug 31
    12:30  Arsenal FC   v Brighton & Hove Albion FC    1-1 (1-0)
▪ Matchday 4
  Sun Sep 15
    14:00  Tottenham Hotspur FC v Arsenal FC
  Sat Sep 28
    15:00  Arsenal FC   v Leicester City FC
"""


def _bronze(tmp_path: Path, rows: str) -> Path:
    fd = tmp_path / "soccer" / "football_data" / "E0"
    of = tmp_path / "soccer" / "openfootball" / "E0"
    fd.mkdir(parents=True)
    of.mkdir(parents=True)
    (fd / "2024-2025.csv").write_text(HEADER + rows, encoding="utf-8")
    (of / "2024-2025.txt").write_text(OPENFOOTBALL, encoding="utf-8")
    return tmp_path


ROWS = (
    "E0,17/08/2024,15:00,Arsenal,Wolves,2,0,H,18,9,1.2,7,13\n"
    "E0,24/08/2024,17:30,Aston Villa,Arsenal,0,2,A,9,15,4,3.8,1.9\n"
    "E0,31/08/2024,12:30,Arsenal,Brighton,1,1,D,22,7,1.5,4.5,6\n"
)


def test_sources_merge_under_one_team_name(tmp_path):
    silver = build_silver([ENGLAND], _bronze(tmp_path, ROWS), TODAY)

    assert silver.unmapped_teams == []
    assert len(silver.matches) == 5  # no duplicates across the two sources
    status = silver.matches.set_index(["home_team", "away_team"]).status
    assert status["Tottenham Hotspur", "Arsenal"] == "awaiting_result"
    assert status["Arsenal", "Leicester City"] == "scheduled"
    played = silver.matches[silver.matches.status == "played"]
    assert played.crosschecked.all()
    # 15:00 in London in August is 14:00 UTC
    assert played.iloc[0].kickoff_utc == datetime(2024, 8, 17, 14, 0)
    assert len(silver.stats) == 3
    assert set(silver.odds.timing) == {"closing"}


def test_pre_match_features_never_include_the_match_itself(tmp_path):
    db = tmp_path / "t.duckdb"
    load_gold(build_silver([ENGLAND], _bronze(tmp_path, ROWS), TODAY), db)

    rows = DuckDBLoader(db).query("""
        SELECT match_date, home_team, home_prior_matches, home_last5_points, away_prior_matches,
               away_last5_points, home_rest_days
        FROM gold.v_soccer_pre_match ORDER BY match_date
    """)
    first, second, third = rows.itertuples()
    assert first.home_prior_matches == 0  # nothing known before the first match
    assert second.away_last5_points == 3  # Arsenal: only the Wolves win, not this one
    assert third.home_last5_points == 6  # two wins; today's draw is not counted
    assert third.home_rest_days == 7


def test_standings_from_gold(tmp_path):
    db = tmp_path / "t.duckdb"
    load_gold(build_silver([ENGLAND], _bronze(tmp_path, ROWS), TODAY), db)

    top = DuckDBLoader(db).query(
        "SELECT * FROM gold.v_soccer_league_standings ORDER BY rank LIMIT 1"
    )
    assert (top.team[0], top.points[0], top.matches_played[0]) == ("Arsenal", 7, 3)


def test_unknown_team_blocks_the_load(tmp_path):
    bronze = _bronze(tmp_path, ROWS + "E0,01/09/2024,15:00,Gunners FC,Wolves,1,0,H,1,1,2,3,4\n")

    with pytest.raises(ValueError, match="Gunners FC"):
        load_gold(build_silver([ENGLAND], bronze, TODAY), tmp_path / "t.duckdb")


def test_playoff_days_after_a_league_meeting_is_kept(tmp_path):
    league = LeagueConfig(
        name="Liga MX",
        football_data_code="MEX",
        openfootball_path="unused/{season}",
        first_season=2024,
        timezone="America/Mexico_City",
        split_season=True,
    )
    path = tmp_path / "soccer" / "football_data" / "MEX.csv"
    path.parent.mkdir(parents=True)
    path.write_text(
        "Country,League,Season,Date,Time,Home,Away,HG,AG,Res\n"
        "Mexico,Liga MX,2024/2025,07/05/2025,02:00,Santos Laguna,Toluca,2,2,D\n"
        "Mexico,Liga MX,2024/2025,10/05/2025,02:00,Santos Laguna,Toluca,1,4,A\n",
        encoding="utf-8",
    )

    silver = build_silver([league], tmp_path, TODAY)

    assert list(silver.matches.stage) == ["regular", "playoff"]  # 2 clubs: one round each
    assert set(silver.matches.tournament) == {"Clausura"}
    # 02:00 UK time is still the previous evening in Mexico
    assert silver.matches.match_date.iloc[0] == date(2025, 5, 6)


def test_openfootball_old_layout_extra_time_and_leap_day():
    text = """= Liga MX 2019/20
# Date       Fri Jul 19 2019 - Mon May 11 2020 (297d)
▪ Apertura Playoffs, Final
Sat Feb 29
  20:00  CF América               2-4 pen. 2-1 a.e.t. (2-1, 2-0)  CF Monterrey
  21:00  Club León                [cancelled]  Puebla FC
"""
    rows = parse_openfootball(text.encode())

    assert rows.match_date[0] == date(2020, 2, 29)
    assert (rows.home_goals[0], rows.away_goals[0]) == (2, 1)  # 90 minutes, not penalties
    assert bool(rows.cancelled[1])


def test_football_data_tolerates_ragged_rows():
    df = parse_football_data(b"Div,Date,HomeTeam,AwayTeam\nE0,01/01/24,A,B,,,\n")

    assert list(df.columns) == ["Div", "Date", "HomeTeam", "AwayTeam"]
    assert len(df) == 1


@pytest.mark.parametrize(
    ("status", "body"), [(403, b"no"), (200, b"<html>Just a moment...</html>")]
)
def test_blocked_source_raises(status, body):
    session = MagicMock()
    session.get.return_value = MagicMock(status_code=status, content=body)

    with pytest.raises(SourceBlockedError):
        PoliteClient(min_interval=0, session=session).get("https://example.test/x.csv")


def test_a_new_season_with_no_file_yet_does_not_fail_the_run(tmp_path):
    def get(url):
        if "2425" in url or "openfootball" in url:
            raise SourceNotFoundError(url)
        return b""

    counts = extract_soccer([ENGLAND], tmp_path, MagicMock(get=get), today=date(2024, 7, 2))

    assert counts == {"downloaded": 2, "kept": 0, "missing": 2}
    assert build_silver([ENGLAND], _bronze(tmp_path / "other", ROWS), TODAY).matches.size
