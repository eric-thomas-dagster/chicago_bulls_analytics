"""
Shared resources for the Chicago Bulls analytics pipeline.

Loaded automatically by ``load_from_defs_folder``.
Set ``DEMO_MODE=false`` and supply credential env vars to switch to production.

Why are these resources registered even in demo mode?
------------------------------------------------------
Dagster injects resources into asset functions by matching parameter names.
Even when a component generates fake data, the asset function signature still
declares the resource parameters — so Dagster requires them to be registered
here or the job will fail to load.

  warehouse  — BullsWarehouseResource wraps DuckDB (demo) or Snowflake (prod).
               Required in ALL modes: every custom ingestion component calls
               ``warehouse.write_table()`` and every asset check calls
               ``warehouse.read_table()`` against the local DuckDB file.

  sftp       — BullsSFTPResource wraps the SFTP connection.
               Required in ALL modes: BullsSFTPIngestion always calls
               ``sftp.download_to_dataframe()``; the demo resource returns
               ``None`` as the signal to fall back to mock data instead of
               raising a connection error.

  s3         — BullsS3Resource wraps the S3 upload.
               Required in ALL modes: BullsSFTPIngestion always calls
               ``s3.upload_dataframe()``; the demo resource is a no-op that
               returns a fake S3 URI so the asset metadata is still populated.

  hightouch  — ConfigurableHightouchResource wraps the Hightouch REST API.
               Only required in REAL mode (demo_mode: false). In demo mode
               BullsHightouchSync.build_defs() returns an asset with no
               ``hightouch`` parameter, so Dagster never injects this resource.
               Registered here so the key is available when switching to prod
               without touching any component YAML.
"""
import os
from pathlib import Path

import dagster as dg
from dagster_hightouch import ConfigurableHightouchResource

from chicago_bulls_analytics.resources import (
    BullsS3Resource,
    BullsSFTPResource,
    BullsWarehouseResource,
)

_DEMO_MODE = os.getenv("DEMO_MODE", "true").lower() != "false"
# resources.py is at src/chicago_bulls_analytics/defs/resources.py
# parents[3] = project root (contains pyproject.toml and dbt/)
_REPO_ROOT = Path(__file__).parents[3]

# DbtProjectComponent copies profiles.yml into a deep state directory, so the
# relative path "../demo_warehouse.duckdb" in profiles.yml would resolve to
# the wrong location.  Pinning DUCKDB_PATH to the absolute repo-root path
# here ensures dbt always finds the right file regardless of CWD.
os.environ.setdefault("DUCKDB_PATH", str(_REPO_ROOT / "demo_warehouse.duckdb"))


@dg.definitions
def all_resources():
    return dg.Definitions(
        resources={
            "warehouse": BullsWarehouseResource(
                demo_mode=_DEMO_MODE,
                snowflake_account=os.getenv("SNOWFLAKE_ACCOUNT", ""),
                snowflake_user=os.getenv("SNOWFLAKE_USER", ""),
                snowflake_password=os.getenv("SNOWFLAKE_PASSWORD", ""),
            ),
            "s3": BullsS3Resource(
                demo_mode=_DEMO_MODE,
                aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", ""),
                aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", ""),
            ),
            "sftp": BullsSFTPResource(
                demo_mode=_DEMO_MODE,
                host=os.getenv("SFTP_HOST", "sftp.bulls.com"),
                username=os.getenv("SFTP_USERNAME", ""),
                password=os.getenv("SFTP_PASSWORD", ""),
            ),
            # Used by BullsHightouchSync in real mode (demo_mode: false).
            # In demo mode the component creates assets that require no resource.
            "hightouch": ConfigurableHightouchResource(
                api_key=os.getenv("HIGHTOUCH_API_KEY", ""),
            ),
        }
    )
