"""Airflow DAG for daily sports data ingestion (soccer files + nba_api + nflreadpy)."""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup

default_args = {
    "owner": "sports-pipeline",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def extract_nba_games(**context):
    from datetime import date

    from sports_pipeline.extractors.nba.game_extractor import NbaGameExtractor
    from sports_pipeline.storage.parquet_store import write_parquet
    from sports_pipeline.storage.paths import bronze_path

    season = context["params"].get("season", "2024-25")
    extractor = NbaGameExtractor()
    df = extractor.extract(season=season)
    if not df.empty:
        path = bronze_path("basketball", "games", season, date.today())
        write_parquet(df, path)
    return len(df)


def extract_nba_player_stats(**context):
    from datetime import date

    from sports_pipeline.extractors.nba.player_extractor import NbaPlayerExtractor
    from sports_pipeline.storage.parquet_store import write_parquet
    from sports_pipeline.storage.paths import bronze_path

    season = context["params"].get("season", "2024-25")
    extractor = NbaPlayerExtractor()
    df = extractor.extract(season=season)
    if not df.empty:
        path = bronze_path("basketball", "player_stats", season, date.today())
        write_parquet(df, path)
    return len(df)


def extract_nba_team_stats(**context):
    from datetime import date

    from sports_pipeline.extractors.nba.team_extractor import NbaTeamExtractor
    from sports_pipeline.storage.parquet_store import write_parquet
    from sports_pipeline.storage.paths import bronze_path

    season = context["params"].get("season", "2024-25")
    extractor = NbaTeamExtractor()
    df = extractor.extract(season=season)
    if not df.empty:
        path = bronze_path("basketball", "team_stats", season, date.today())
        write_parquet(df, path)
    return len(df)


def extract_app_nba_nfl(**context):
    from sports_pipeline.config import PROJECT_ROOT, get_settings
    from sports_pipeline.extractors.nba.raw import extract_nba
    from sports_pipeline.extractors.nfl.raw import extract_nfl

    bronze = PROJECT_ROOT / get_settings().storage.bronze_path
    return {"nba": extract_nba(bronze), "nfl": extract_nfl(bronze)}


def build_app_tables(**context):
    from sports_pipeline.insights.build import build_from_settings

    return build_from_settings()


def extract_soccer(**context):
    from sports_pipeline.soccer import run

    return run.extract()


def load_soccer(**context):
    # Errors are not caught: a blocked source or bad data must turn the run red.
    from sports_pipeline.soccer import run

    return run.transform_and_load()


def extract_nfl_games(**context):
    from datetime import date

    from sports_pipeline.extractors.nfl.game_extractor import NflGameExtractor
    from sports_pipeline.storage.parquet_store import write_parquet
    from sports_pipeline.storage.paths import bronze_path

    season = context["params"].get("nfl_season", 2024)
    extractor = NflGameExtractor()
    df = extractor.extract(season=season)
    if not df.empty:
        path = bronze_path("football", "games", str(season), date.today())
        write_parquet(df, path)
    return len(df)


def extract_nfl_player_stats(**context):
    from datetime import date

    from sports_pipeline.extractors.nfl.player_extractor import NflPlayerExtractor
    from sports_pipeline.storage.parquet_store import write_parquet
    from sports_pipeline.storage.paths import bronze_path

    season = context["params"].get("nfl_season", 2024)
    extractor = NflPlayerExtractor()
    df = extractor.extract(season=season)
    if not df.empty:
        path = bronze_path("football", "player_stats", str(season), date.today())
        write_parquet(df, path)
    return len(df)


def extract_nfl_team_stats(**context):
    from datetime import date

    from sports_pipeline.extractors.nfl.team_extractor import NflTeamExtractor
    from sports_pipeline.storage.parquet_store import write_parquet
    from sports_pipeline.storage.paths import bronze_path

    season = context["params"].get("nfl_season", 2024)
    extractor = NflTeamExtractor()
    df = extractor.extract(season=season)
    if not df.empty:
        path = bronze_path("football", "team_stats", str(season), date.today())
        write_parquet(df, path)
    return len(df)


def transform_and_load(**context):
    from sports_pipeline.config import PROJECT_ROOT, get_settings
    from sports_pipeline.loaders.duckdb_loader import DuckDBLoader
    from sports_pipeline.storage.parquet_store import read_parquet_dir, write_parquet
    from sports_pipeline.storage.paths import silver_path
    from sports_pipeline.transformers.nba.game_transformer import NbaGameTransformer

    loader = DuckDBLoader()

    # Transform and load NBA games
    try:
        nba_bronze_dir = PROJECT_ROOT / get_settings().storage.bronze_path / "basketball"
        if nba_bronze_dir.exists():
            nba_df = read_parquet_dir(nba_bronze_dir, pattern="games.parquet")
            nba_transformer = NbaGameTransformer()
            nba_silver = nba_transformer.transform(nba_df)
            if not nba_silver.empty:
                write_parquet(nba_silver, silver_path("basketball", "games"))
                loader.load_dataframe(nba_silver, "nba_games", mode="replace")
    except Exception as e:
        print(f"NBA game transform/load error: {e}")

    # Transform and load NBA players
    try:
        from sports_pipeline.transformers.nba.player_transformer import NbaPlayerTransformer

        nba_bronze_dir = PROJECT_ROOT / get_settings().storage.bronze_path / "basketball"
        if nba_bronze_dir.exists():
            nba_player_df = read_parquet_dir(nba_bronze_dir, pattern="player_stats.parquet")
            nba_player_silver = NbaPlayerTransformer().transform(nba_player_df)
            if not nba_player_silver.empty:
                write_parquet(nba_player_silver, silver_path("basketball", "player_stats"))
                loader.load_dataframe(nba_player_silver, "nba_player_games", mode="replace")
    except Exception as e:
        print(f"NBA player transform/load error: {e}")

    # Transform and load NFL
    try:
        from sports_pipeline.transformers.nfl.game_transformer import NflGameTransformer
        from sports_pipeline.transformers.nfl.player_transformer import NflPlayerTransformer

        football_bronze_dir = PROJECT_ROOT / get_settings().storage.bronze_path / "football"
        if football_bronze_dir.exists():
            games_df = read_parquet_dir(football_bronze_dir, pattern="games.parquet")
            if not games_df.empty:
                nfl_game_transformer = NflGameTransformer()
                nfl_game_silver = nfl_game_transformer.transform(games_df)
                if not nfl_game_silver.empty:
                    write_parquet(nfl_game_silver, silver_path("football", "games"))
                    loader.load_dataframe(nfl_game_silver, "nfl_games", mode="replace")

            players_df = read_parquet_dir(football_bronze_dir, pattern="player_stats.parquet")
            if not players_df.empty:
                nfl_player_transformer = NflPlayerTransformer()
                nfl_player_silver = nfl_player_transformer.transform(players_df)
                if not nfl_player_silver.empty:
                    write_parquet(nfl_player_silver, silver_path("football", "player_stats"))
                    loader.load_dataframe(nfl_player_silver, "nfl_players", mode="replace")
    except Exception as e:
        print(f"NFL transform/load error: {e}")


def build_gold_features(**context):
    from sports_pipeline.loaders.gold_builder import GoldBuilder
    from sports_pipeline.loaders.views import refresh_views

    builder = GoldBuilder()
    builder.build_nba_team_form()
    refresh_views()


with DAG(
    dag_id="sports_data_pipeline",
    default_args=default_args,
    description="Daily soccer, NBA and NFL ingestion and processing",
    schedule="0 6 * * *",  # 06:00 UTC daily
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["sports", "ingestion"],
    params={"season": "2024-25", "nfl_season": 2024},
) as dag:
    with TaskGroup("nba_extraction") as nba_group:
        nba_games = PythonOperator(task_id="extract_nba_games", python_callable=extract_nba_games)
        nba_players = PythonOperator(
            task_id="extract_nba_player_stats", python_callable=extract_nba_player_stats
        )
        nba_teams = PythonOperator(
            task_id="extract_nba_team_stats", python_callable=extract_nba_team_stats
        )
        [nba_games, nba_players, nba_teams]

    soccer_extract = PythonOperator(task_id="extract_soccer", python_callable=extract_soccer)
    soccer_load = PythonOperator(task_id="load_soccer", python_callable=load_soccer)

    with TaskGroup("nfl_extraction") as nfl_group:
        nfl_games = PythonOperator(task_id="extract_nfl_games", python_callable=extract_nfl_games)
        nfl_players = PythonOperator(
            task_id="extract_nfl_player_stats", python_callable=extract_nfl_player_stats
        )
        nfl_teams = PythonOperator(
            task_id="extract_nfl_team_stats", python_callable=extract_nfl_team_stats
        )
        [nfl_games, nfl_players, nfl_teams]

    transform = PythonOperator(task_id="transform_and_load", python_callable=transform_and_load)
    gold = PythonOperator(task_id="build_gold_features", python_callable=build_gold_features)

    [nba_group, nfl_group] >> transform >> gold
    # Soccer is its own chain, ending last so only one task writes DuckDB at a time.
    [soccer_extract, gold] >> soccer_load

    # The dashboard's tables are built last, from all three sports.
    app_extract = PythonOperator(
        task_id="extract_app_nba_nfl", python_callable=extract_app_nba_nfl
    )
    app = PythonOperator(task_id="build_app_tables", python_callable=build_app_tables)
    [soccer_load, app_extract] >> app
