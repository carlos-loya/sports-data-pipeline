"""Tests for data transformers."""

from __future__ import annotations

import pandas as pd

from sports_pipeline.transformers.nba.game_transformer import NbaGameTransformer


class TestNbaGameTransformer:
    def test_transform_basic(self, sample_bronze_nba_games):
        transformer = NbaGameTransformer()
        result = transformer.transform(sample_bronze_nba_games)

        assert not result.empty
        assert "home_win" in result.columns
        assert "total_points" in result.columns
        assert result.iloc[0]["home_win"]
        assert result.iloc[0]["total_points"] == 215

    def test_transform_empty(self):
        transformer = NbaGameTransformer()
        result = transformer.transform(pd.DataFrame())
        assert result.empty
