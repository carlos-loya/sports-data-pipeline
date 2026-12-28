"""Team names differ between sources. config/soccer_teams.yaml maps them to one name."""

from __future__ import annotations

from functools import lru_cache

import yaml

from sports_pipeline.config import PROJECT_ROOT


@lru_cache
def _lookup() -> dict[str, dict[str, str]]:
    """{league: {lower-case alias: canonical name}}"""
    with open(PROJECT_ROOT / "config" / "soccer_teams.yaml", encoding="utf-8") as f:
        config = yaml.safe_load(f)
    lookup: dict[str, dict[str, str]] = {}
    for league, teams in config.items():
        lookup[league] = {}
        for canonical, aliases in teams.items():
            for name in [canonical, *aliases]:
                lookup[league][name.lower()] = canonical
    return lookup


class TeamNames:
    """Resolve names and remember the ones we could not map."""

    def __init__(self) -> None:
        self.unmapped: set[tuple[str, str]] = set()

    def resolve(self, league: str, name: str) -> str:
        name = name.strip()
        canonical = _lookup().get(league, {}).get(name.lower())
        if canonical is None:
            self.unmapped.add((league, name))
            return name
        return canonical
