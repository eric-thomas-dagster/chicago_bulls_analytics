"""
BullsSFTPIngestion — custom Dagster component.

Encapsulates an SFTP → S3 → Snowflake/DuckDB ingestion pattern that is
reused for every SFTP-delivered feed (Second Spectrum tracking, injury
reports, game schedule).

YAML schema (``defs.yaml`` attributes):

  type: chicago_bulls_analytics.components.BullsSFTPIngestion

  attributes:
    asset_key:         ["raw", "player_tracking"]   # Dagster asset key
    feed_name:         second_spectrum_player_tracking
    sftp_remote_path:  second_spectrum/
    warehouse_table:   player_tracking
    warehouse_schema:  raw                          # default: raw
    s3_prefix:         raw/second_spectrum/player_tracking/
    description:       "Optional asset description"
    demo_mode:         true                         # false = live credentials

Resources required (all modes)
-------------------------------
  sftp      — always called; demo resource returns None → falls back to mock data.
  s3        — always called; demo resource is a no-op returning a fake S3 URI.
  warehouse — always called; writes generated or real data to DuckDB/Snowflake.
"""
from dagster import AssetExecutionContext, MaterializeResult

import datetime
from typing import Optional

import dagster as dg

from chicago_bulls_analytics import mock_data as md
from chicago_bulls_analytics.resources import (
    BullsSFTPResource,
    BullsS3Resource,
    BullsWarehouseResource,
)

# Map feed_name → mock data generator function
_MOCK_GENERATORS = {
    "second_spectrum_player_tracking": lambda: md.player_tracking(),
    "injury_reports": lambda: md.injury_reports(),
    "game_schedule": lambda: md.game_schedule(),
}


def _df_to_table_schema(df) -> dg.TableSchema:
    _type_map = {
        "int64": "int", "int32": "int", "float64": "float", "float32": "float",
        "object": "string", "bool": "boolean", "datetime64[ns]": "timestamp",
    }
    return dg.TableSchema(columns=[
        dg.TableColumn(name=col, type=_type_map.get(str(df[col].dtype), str(df[col].dtype)))
        for col in df.columns
    ])


def _build_sftp_asset(
    asset_key: list[str],
    feed_name: str,
    sftp_remote_path: str,
    warehouse_table: str,
    warehouse_schema: str,
    s3_prefix: str,
    description: str,
    demo_mode: bool,
    tags: dict,
    owners: list[str],
) -> dg.AssetsDefinition:
    """Factory that returns a uniquely-named Dagster asset for one SFTP feed."""
    op_name = "__".join(str(k) for k in asset_key)
    mock_gen = _MOCK_GENERATORS.get(feed_name)

    def _fn(
        context: AssetExecutionContext,
        sftp: BullsSFTPResource,
        s3: BullsS3Resource,
        warehouse: BullsWarehouseResource,
    ) -> MaterializeResult:
        today = datetime.date.today()

        df = sftp.download_to_dataframe(f"{sftp_remote_path}/{today.isoformat()}.csv")
        if df is None:
            if mock_gen is None:
                raise ValueError(f"No mock generator registered for feed_name='{feed_name}'")
            context.log.info("Demo mode: generating mock data for feed '%s'", feed_name)
            df = mock_gen()

        s3_key = f"{s3_prefix}{today.isoformat()}/data.parquet"
        s3_uri = s3.upload_dataframe(df, s3_key)
        rows = warehouse.write_table(df, warehouse_table, schema=warehouse_schema)

        return MaterializeResult(
            metadata={
                "row_count": dg.MetadataValue.int(rows),
                "dagster/column_schema": dg.MetadataValue.table_schema(_df_to_table_schema(df)),
                "s3_uri": dg.MetadataValue.text(s3_uri),
                "source_date": dg.MetadataValue.text(today.isoformat()),
                "demo_mode": dg.MetadataValue.bool(demo_mode),
            }
        )

    _fn.__name__ = op_name
    _fn.__qualname__ = op_name

    return dg.asset(
        key=asset_key,
        group_name="ingestion",
        kinds={"sftp", "s3", "snowflake"},
        description=description or f"SFTP ingestion: {feed_name}",
        tags=tags,
        owners=owners,
    )(_fn)


class BullsSFTPIngestion(dg.Component, dg.Model, dg.Resolvable):
    """Ingest a single SFTP data feed into S3 and the analytics warehouse.

    Supports ``demo_mode`` — no SFTP server or cloud credentials required.
    """

    asset_key: list[str]
    feed_name: str
    sftp_remote_path: str
    warehouse_table: str
    warehouse_schema: str = "raw"
    s3_prefix: str = ""
    description: str = ""
    demo_mode: bool = True
    tags: dict = {}
    owners: list[str] = []

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        asset = _build_sftp_asset(
            asset_key=self.asset_key,
            feed_name=self.feed_name,
            sftp_remote_path=self.sftp_remote_path,
            warehouse_table=self.warehouse_table,
            warehouse_schema=self.warehouse_schema,
            s3_prefix=self.s3_prefix or f"raw/{self.feed_name}/",
            description=self.description,
            demo_mode=self.demo_mode,
            tags=self.tags,
            owners=self.owners,
        )
        return dg.Definitions(assets=[asset])
