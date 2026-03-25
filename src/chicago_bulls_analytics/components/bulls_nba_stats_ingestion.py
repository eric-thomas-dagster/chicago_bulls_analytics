"""
BullsNBAStatsIngestion — Dagster-native ingestion component.

Pulls per-player, per-game box score stats directly from the NBA Stats API.
No Fivetran connector required — demonstrates that Dagster can own the
ingestion layer natively for lighter-weight or cost-sensitive data sources.

YAML schema (``defs.yaml`` attributes):

  type: chicago_bulls_analytics.components.bulls_nba_stats_ingestion.BullsNBAStatsIngestion

  attributes:
    asset_key:         ["raw", "nba_player_stats"]
    season:            "2024-25"
    team_id:           "1610612741"       # Chicago Bulls NBA team ID
    warehouse_table:   nba_player_stats
    warehouse_schema:  raw
    description:       "Optional asset description"
    demo_mode:         true
"""
from __future__ import annotations

import datetime
from typing import Optional

import dagster as dg
from dagster import AssetExecutionContext

from chicago_bulls_analytics import mock_data as md
from chicago_bulls_analytics.resources import BullsWarehouseResource

# Chicago Bulls NBA team ID (official NBA Stats API value)
_BULLS_TEAM_ID = "1610612741"

_NBA_STATS_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    ),
    "Referer": "https://www.nba.com/",
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "en-US,en;q=0.9",
    "Origin": "https://www.nba.com",
    "x-nba-stats-origin": "stats",
    "x-nba-stats-token": "true",
}


def _fetch_nba_player_stats(season: str, team_id: str) -> "pd.DataFrame":
    """Call the NBA Stats API and return a normalised DataFrame."""
    import pandas as pd  # noqa: PLC0415
    import requests  # noqa: PLC0415

    url = "https://stats.nba.com/stats/leaguegamelog"
    params = {
        "Counter": 0,
        "Direction": "DESC",
        "LeagueID": "00",
        "PlayerOrTeam": "P",
        "Season": season,
        "SeasonType": "Regular Season",
        "Sorter": "DATE",
        "TeamID": team_id,
    }
    resp = requests.get(url, params=params, headers=_NBA_STATS_HEADERS, timeout=30)
    resp.raise_for_status()

    result = resp.json()["resultSets"][0]
    headers = result["headers"]
    rows = result["rowSet"]
    df = pd.DataFrame(rows, columns=headers)

    # Normalise column names to snake_case
    col_map = {
        "PLAYER_ID": "player_id",
        "PLAYER_NAME": "player_name",
        "GAME_ID": "game_id",
        "GAME_DATE": "game_date",
        "MATCHUP": "matchup",
        "WL": "win_loss",
        "MIN": "minutes_played",
        "PTS": "points",
        "REB": "rebounds",
        "AST": "assists",
        "STL": "steals",
        "BLK": "blocks",
        "TOV": "turnovers",
        "FGM": "fg_made",
        "FGA": "fg_attempted",
        "FG_PCT": "fg_pct",
        "FG3M": "three_pt_made",
        "FG3A": "three_pt_attempted",
        "FG3_PCT": "three_pt_pct",
        "FTM": "ft_made",
        "FTA": "ft_attempted",
        "FT_PCT": "ft_pct",
        "PLUS_MINUS": "plus_minus",
    }
    df = df[[c for c in col_map if c in df.columns]].rename(columns=col_map)
    df["stat_id"] = df["game_id"].astype(str) + "_" + df["player_id"].astype(str)
    df["season"] = season
    df["ingested_at"] = datetime.datetime.utcnow().isoformat()
    return df


def _build_nba_stats_asset(
    asset_key: list[str],
    season: str,
    team_id: str,
    warehouse_table: str,
    warehouse_schema: str,
    description: str,
    demo_mode: bool,
    tags: dict,
    owners: list[str],
) -> dg.AssetsDefinition:
    op_name = "__".join(str(k) for k in asset_key)

    def _fn(
        context,
        warehouse: BullsWarehouseResource,
    ) -> dg.MaterializeResult:
        if demo_mode:
            context.log.info("[DEMO] Generating mock NBA player stats for season %s", season)
            df = md.nba_player_stats(season=season)
        else:
            context.log.info("Fetching NBA player stats from stats.nba.com (season=%s)", season)
            df = _fetch_nba_player_stats(season=season, team_id=team_id)

        rows = warehouse.write_table(df, warehouse_table, schema=warehouse_schema)
        schema = dg.TableSchema(columns=[
            dg.TableColumn(name=col, type={
                "int64": "int", "float64": "float", "object": "string",
                "bool": "boolean", "datetime64[ns]": "timestamp",
            }.get(str(df[col].dtype), str(df[col].dtype)))
            for col in df.columns
        ])
        return dg.MaterializeResult(
            metadata={
                "row_count": dg.MetadataValue.int(rows),
                "dagster/column_schema": dg.MetadataValue.table_schema(schema),
                "season": dg.MetadataValue.text(season),
                "source": dg.MetadataValue.text(
                    "mock_data" if demo_mode else "stats.nba.com"
                ),
                "demo_mode": dg.MetadataValue.bool(demo_mode),
            }
        )

    _fn.__name__ = op_name
    _fn.__qualname__ = op_name

    return dg.asset(
        key=asset_key,
        group_name="ingestion",
        kinds={"python", "snowflake"},
        description=description or f"NBA box score stats for season {season} via direct API ingestion.",
        tags=tags,
        owners=owners,
    )(_fn)


class BullsNBAStatsIngestion(dg.Component, dg.Model, dg.Resolvable):
    """Ingest NBA player box score stats directly from the NBA Stats API.

    Demonstrates Dagster-native ingestion as a lighter-weight alternative
    to a Fivetran connector for data sources with accessible public APIs.
    """

    asset_key: list[str]
    season: str = "2024-25"
    team_id: str = _BULLS_TEAM_ID
    warehouse_table: str
    warehouse_schema: str = "raw"
    description: str = ""
    demo_mode: bool = True
    tags: dict = {}
    owners: list[str] = []

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        asset = _build_nba_stats_asset(
            asset_key=self.asset_key,
            season=self.season,
            team_id=self.team_id,
            warehouse_table=self.warehouse_table,
            warehouse_schema=self.warehouse_schema,
            description=self.description,
            demo_mode=self.demo_mode,
            tags=self.tags,
            owners=self.owners,
        )
        return dg.Definitions(assets=[asset])
