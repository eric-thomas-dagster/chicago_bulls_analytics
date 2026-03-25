"""
Shared ConfigurableResource definitions for the Chicago Bulls analytics pipeline.

Every resource honours ``demo_mode: bool = True``.  Flip it to ``false``
(or set ``DEMO_MODE=false``) and supply real credentials to point at the
production stack.
"""
from __future__ import annotations

import logging
import os
import random
import time
from pathlib import Path

import dagster as dg

logger = logging.getLogger(__name__)

_REPO_ROOT = Path(__file__).parents[2]  # chicago_bulls_analytics/
_DEMO_DB = str(_REPO_ROOT / "demo_warehouse.duckdb")


# ---------------------------------------------------------------------------
# Warehouse (DuckDB ↔ Snowflake)
# ---------------------------------------------------------------------------

class BullsWarehouseResource(dg.ConfigurableResource):
    """Write / read DataFrames to/from the analytics warehouse.

    demo_mode=True  →  DuckDB (zero credentials).
    demo_mode=False →  Snowflake.
    """

    demo_mode: bool = True
    duckdb_path: str = _DEMO_DB
    snowflake_account: str = ""
    snowflake_user: str = ""
    snowflake_password: str = ""
    snowflake_database: str = "BULLS_ANALYTICS"
    snowflake_warehouse: str = "INGEST_WH"

    def write_table(self, df, table_name: str, schema: str = "raw") -> int:
        import duckdb  # noqa: PLC0415

        if self.demo_mode:
            last_exc = None
            for attempt in range(8):
                try:
                    con = duckdb.connect(self.duckdb_path)
                    con.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
                    con.execute(f"CREATE OR REPLACE TABLE {schema}.{table_name} AS SELECT * FROM df")
                    rows = con.execute(f"SELECT count(*) FROM {schema}.{table_name}").fetchone()[0]
                    con.close()
                    logger.info("[DEMO] Wrote %d rows → DuckDB %s.%s", rows, schema, table_name)
                    return rows
                except Exception as exc:
                    last_exc = exc
                    wait = 0.5 * (2 ** attempt)
                    logger.warning("[DEMO] DuckDB write attempt %d failed (%s), retrying in %.1fs", attempt + 1, exc, wait)
                    time.sleep(wait)
            raise RuntimeError(f"DuckDB write failed after 8 attempts: {last_exc}") from last_exc

        import snowflake.connector as sf  # noqa: PLC0415
        from snowflake.connector.pandas_tools import write_pandas  # noqa: PLC0415

        conn = sf.connect(
            account=self.snowflake_account,
            user=self.snowflake_user,
            password=self.snowflake_password,
            database=self.snowflake_database,
            warehouse=self.snowflake_warehouse,
            schema=schema.upper(),
        )
        success, _, nrows, _ = write_pandas(conn, df, table_name.upper(), auto_create_table=True)
        conn.close()
        if not success:
            raise RuntimeError(f"Snowflake write failed for {schema}.{table_name}")
        return nrows

    def read_table(self, table_name: str, schema: str = "raw"):
        import duckdb, pandas as pd  # noqa: PLC0415, E401

        if self.demo_mode:
            con = duckdb.connect(self.duckdb_path, read_only=True)
            df = con.execute(f"SELECT * FROM {schema}.{table_name}").df()
            con.close()
            return df

        import snowflake.connector as sf  # noqa: PLC0415

        conn = sf.connect(
            account=self.snowflake_account,
            user=self.snowflake_user,
            password=self.snowflake_password,
            database=self.snowflake_database,
            warehouse=self.snowflake_warehouse,
            schema=schema.upper(),
        )
        df = pd.read_sql(f"SELECT * FROM {schema.upper()}.{table_name.upper()}", conn)
        conn.close()
        return df


# ---------------------------------------------------------------------------
# S3 (local filesystem ↔ real S3)
# ---------------------------------------------------------------------------

class BullsS3Resource(dg.ConfigurableResource):
    demo_mode: bool = True
    bucket_name: str = "bulls-data-lake"
    region: str = "us-east-1"
    aws_access_key_id: str = ""
    aws_secret_access_key: str = ""

    @property
    def _local_root(self) -> Path:
        root = _REPO_ROOT / ".demo_s3" / self.bucket_name
        root.mkdir(parents=True, exist_ok=True)
        return root

    def upload_dataframe(self, df, s3_key: str) -> str:
        if self.demo_mode:
            dest = self._local_root / s3_key
            dest.parent.mkdir(parents=True, exist_ok=True)
            df.to_parquet(dest, index=False)
            uri = f"local://{dest}"
            logger.info("[DEMO] S3 upload → %s (%d rows)", uri, len(df))
            return uri

        import boto3  # noqa: PLC0415
        import io  # noqa: PLC0415

        buf = io.BytesIO()
        df.to_parquet(buf, index=False)
        boto3.client(
            "s3",
            aws_access_key_id=self.aws_access_key_id,
            aws_secret_access_key=self.aws_secret_access_key,
            region_name=self.region,
        ).put_object(Bucket=self.bucket_name, Key=s3_key, Body=buf.getvalue())
        return f"s3://{self.bucket_name}/{s3_key}"


# ---------------------------------------------------------------------------
# SFTP
# ---------------------------------------------------------------------------

class BullsSFTPResource(dg.ConfigurableResource):
    demo_mode: bool = True
    host: str = "sftp.bulls.com"
    port: int = 22
    username: str = ""
    password: str = ""
    remote_base_path: str = "/data/outbound"

    def download_to_dataframe(self, remote_path: str):
        """Return a DataFrame or None (callers generate mock data when None)."""
        if self.demo_mode:
            return None

        import io, paramiko, pandas as pd  # noqa: PLC0415, E401

        buf = io.BytesIO()
        with paramiko.Transport((self.host, self.port)) as transport:
            transport.connect(username=self.username, password=self.password)
            sftp = paramiko.SFTPClient.from_transport(transport)
            sftp.getfo(f"{self.remote_base_path}/{remote_path}", buf)
        buf.seek(0)
        return pd.read_csv(buf)


# ---------------------------------------------------------------------------
# Fivetran
# ---------------------------------------------------------------------------

class BullsFivetranResource(dg.ConfigurableResource):
    demo_mode: bool = True
    api_key: str = ""
    api_secret: str = ""

    def trigger_sync(self, connector_id: str) -> dict:
        if self.demo_mode:
            rows = random.randint(500, 5_000)
            logger.info("[DEMO] Fivetran sync connector=%s → %d rows", connector_id, rows)
            time.sleep(0.2)
            return {"connector_id": connector_id, "status": "succeeded", "rows_synced": rows}
        from dagster_fivetran import FivetranResource  # noqa: PLC0415

        return FivetranResource(
            api_key=self.api_key, api_secret=self.api_secret
        ).trigger_sync(connector_id)


# ---------------------------------------------------------------------------
# Tableau
# ---------------------------------------------------------------------------

class BullsTableauResource(dg.ConfigurableResource):
    demo_mode: bool = True
    server_url: str = "https://tableau.bulls.com"
    username: str = ""
    password: str = ""
    site_id: str = "chicagobulls"

    def refresh_datasource(self, datasource_name: str, datasource_id: str = "") -> dict:
        if self.demo_mode:
            duration_s = round(random.uniform(2.0, 8.0), 1)
            logger.info("[DEMO] Tableau refresh '%s' → %.1fs", datasource_name, duration_s)
            time.sleep(0.2)
            return {
                "datasource": datasource_name,
                "status": "RefreshSucceeded",
                "duration_s": duration_s,
            }

        import tableauserverclient as tsc  # noqa: PLC0415

        auth = tsc.TableauAuth(self.username, self.password, site_id=self.site_id)
        server = tsc.Server(self.server_url, use_server_version=True)
        with server.auth.sign_in(auth):
            ds = server.datasources.get_by_id(datasource_id)
            job = server.datasources.refresh(ds)
        return {"job_id": job.id, "status": "submitted"}


# ---------------------------------------------------------------------------
# Hightouch
# ---------------------------------------------------------------------------

class BullsHightouchResource(dg.ConfigurableResource):
    demo_mode: bool = True
    api_key: str = ""
    workspace_slug: str = "chicagobulls"

    def trigger_sync(self, sync_id: str, sync_name: str = "") -> dict:
        if self.demo_mode:
            rows = random.randint(100, 2_000)
            logger.info("[DEMO] Hightouch sync '%s' → %d records", sync_name or sync_id, rows)
            time.sleep(0.2)
            return {"sync_id": sync_id, "status": "success", "rows_written": rows}

        import requests  # noqa: PLC0415

        resp = requests.post(
            f"https://api.hightouch.com/api/v1/syncs/{sync_id}/trigger",
            headers={"Authorization": f"Bearer {self.api_key}"},
            timeout=30,
        )
        resp.raise_for_status()
        return resp.json()
