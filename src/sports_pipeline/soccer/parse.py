"""Parse the raw Bronze files into tidy frames. No cleaning or merging here."""

from __future__ import annotations

import io
import re
from calendar import isleap
from datetime import date, datetime

import pandas as pd

MONTHS = {m: i for i, m in enumerate(
    "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split(), start=1
)}  # fmt: skip

# football-data.co.uk column -> our name. Post-match facts only.
STAT_COLUMNS = {
    "HTHG": "home_ht_goals", "HTAG": "away_ht_goals",
    "HxG": "home_xg", "AxG": "away_xg",
    "HS": "home_shots", "AS": "away_shots",
    "HST": "home_shots_on_target", "AST": "away_shots_on_target",
    "HC": "home_corners", "AC": "away_corners",
    "HF": "home_fouls", "AF": "away_fouls",
    "HY": "home_yellows", "AY": "away_yellows",
    "HR": "home_reds", "AR": "away_reds",
}  # fmt: skip

# bookmaker name -> column prefix. "C" after the prefix means closing price.
BOOKS = {
    "average": "Avg",
    "maximum": "Max",
    "bet365": "B365",
    "pinnacle": "PS",
    "betfair_ex": "BFE",
}


def parse_football_data(content: bytes) -> pd.DataFrame:
    """Read one football-data.co.uk CSV (either layout) with common column names."""
    try:
        text = content.decode("utf-8-sig")
    except UnicodeDecodeError:
        text = content.decode("cp1252")
    # Some season files have rows with more trailing commas than the header.
    width = max((line.count(",") for line in text.splitlines()), default=0) + 1
    if not text.strip():
        return pd.DataFrame(columns=["Div", "Date", "Time", "HomeTeam", "AwayTeam"])
    raw = pd.read_csv(io.StringIO(text), header=None, names=range(width), dtype=str)
    header = raw.iloc[0]
    df = raw.iloc[1:].loc[:, header.notna()]
    df.columns = header[header.notna()].str.strip()
    df = df.rename(columns={
        "Home": "HomeTeam", "Away": "AwayTeam", "HG": "FTHG", "AG": "FTAG", "Res": "FTR",
    })  # fmt: skip
    return df.dropna(subset=["HomeTeam", "AwayTeam", "Date"]).reset_index(drop=True)


def parse_uk_datetime(day: str, time: str | None) -> tuple[date, datetime | None]:
    """football-data gives dd/mm/yy[yy] and UK time."""
    fmt = "%d/%m/%Y" if len(day.strip()) == 10 else "%d/%m/%y"
    parsed = datetime.strptime(day.strip(), fmt).date()
    if not isinstance(time, str) or not time.strip():
        return parsed, None
    hour, minute = map(int, time.split(":")[:2])
    return parsed, datetime(parsed.year, parsed.month, parsed.day, hour, minute)


_DATE_LINE = re.compile(
    r"^\s*(?:Mon|Tue|Wed|Thu|Fri|Sat|Sun)[a-z]*\s+([A-Z][a-z]{2})[ /](\d{1,2})(?:\s+(\d{4}))?\s*$"
)
_RANGE = re.compile(r"^#\s*Dates?\s+(.+?)\s+-\s+(.+?)\s*(?:\(|$)")
_HEADING = re.compile(r"^\s*[▪»]\s*(.+?)\s*$")
_SCORE = re.compile(r"(\d+)-(\d+)(\s*pen\.)?")
_SCORE_V = re.compile(r"^(?:(\d{1,2}:\d{2})\s+)?(.+?)\s+v\s+(.+?)(?:\s+(\d+-\d+.*|\[.*\]))?$")
_SCORE_MID = re.compile(
    r"^(?:(\d{1,2}:\d{2})\s+)?(.+?)\s+(\[[^\]]*\]|\d+-\d+(?:\s*(?:pen\.|a\.e\.t\.|\([^)]*\)|\d+-\d+))*)\s+(.+)$"
)


def _header_date(text: str) -> date | None:
    parts = text.split()
    if len(parts) < 4 or parts[1] not in MONTHS:
        return None
    return date(int(parts[3]), MONTHS[parts[1]], int(parts[2]))


def _in_range(month: int, day: int, start: date | None, end: date | None, last: date | None) -> int:
    """Pick the year for a date line that has none, using the file's stated date range."""
    if start and end:
        for year in range(start.year, end.year + 1):
            if (month, day) == (2, 29) and not isleap(year):
                continue
            if start <= date(year, month, day) <= end:
                return year
    if last:
        return last.year + (1 if month < last.month - 6 else 0)
    return start.year if start else date.today().year


def _score(text: str | None) -> tuple[int | None, int | None]:
    """Score after 90 minutes where the file says, else the listed score."""
    if not text or text.startswith("["):
        return None, None
    extra = "a.e.t." in text or "pen." in text
    if extra:
        inside = re.search(r"\((\d+)-(\d+)", text)
        if inside:
            return int(inside[1]), int(inside[2])
    for match in _SCORE.finditer(text):
        if not match[3]:  # skip the penalty shoot-out score
            return int(match[1]), int(match[2])
    return None, None


def parse_openfootball(content: bytes) -> pd.DataFrame:
    """Read an openfootball ``.txt`` season file.

    Columns: match_date, time (local), home, away, home_goals, away_goals,
    heading (e.g. "Apertura Playoffs, Final"), cancelled.
    """
    start = end = last = None
    heading = ""
    rows = []
    for line in content.decode("utf-8-sig").splitlines():
        if found := _RANGE.match(line):
            start, end = _header_date(found[1]), _header_date(found[2])
            continue
        if found := _HEADING.match(line):
            heading = found[1]
            continue
        if found := _DATE_LINE.match(line.strip().strip("[]")):
            month, day = MONTHS.get(found[1]), int(found[2])
            if month:
                year = int(found[3]) if found[3] else _in_range(month, day, start, end, last)
                last = date(year, month, day)
            continue
        body = line.strip()
        if not body or body.startswith(("#", "=", "(")) or last is None:
            continue
        if " v " in body:
            found = _SCORE_V.match(body)
            if not found:
                continue
            time, home, away, score = found.groups()
        else:
            found = _SCORE_MID.match(body)
            if not found:
                continue
            time, home, score, away = found.groups()
        home_goals, away_goals = _score(score)
        rows.append({
            "match_date": last, "time": time, "home": home.strip(), "away": away.strip(),
            "home_goals": home_goals, "away_goals": away_goals, "heading": heading,
            "cancelled": bool(score and "cancel" in score.lower()),
        })  # fmt: skip
    columns = ["match_date", "time", "home", "away", "home_goals", "away_goals", "heading",
               "cancelled"]  # fmt: skip
    return pd.DataFrame(rows, columns=columns)
