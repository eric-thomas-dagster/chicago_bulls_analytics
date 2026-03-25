"""
Asset checks for the Chicago Bulls analytics pipeline.

Dagster asset checks provide a first-class layer of data quality validation
that runs at materialisation time and surfaces pass/fail directly in the UI —
complementing the dbt tests that run inside the transform layer.
"""
import dagster as dg

from chicago_bulls_analytics.resources import BullsWarehouseResource


# ---------------------------------------------------------------------------
# Raw-layer checks — guard the ingestion boundary
# ---------------------------------------------------------------------------

@dg.asset_check(asset=dg.AssetKey(["raw", "injury_reports"]), blocking=True)
def injury_reports_row_count(warehouse: BullsWarehouseResource) -> dg.AssetCheckResult:
    """Fail fast if no injury report rows landed — dbt downstream will be empty."""
    df = warehouse.read_table("injury_reports", schema="raw")
    count = len(df)
    return dg.AssetCheckResult(
        passed=count > 0,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={"row_count": dg.MetadataValue.int(count)},
    )


@dg.asset_check(asset=dg.AssetKey(["raw", "injury_reports"]))
def injury_reports_no_null_player_id(warehouse: BullsWarehouseResource) -> dg.AssetCheckResult:
    """Every injury report must reference a known player."""
    df = warehouse.read_table("injury_reports", schema="raw")
    null_count = int(df["player_id"].isna().sum())
    return dg.AssetCheckResult(
        passed=null_count == 0,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"null_player_id_count": dg.MetadataValue.int(null_count)},
    )


@dg.asset_check(asset=dg.AssetKey(["raw", "salesforce_contacts"]), blocking=True)
def salesforce_contacts_row_count(warehouse: BullsWarehouseResource) -> dg.AssetCheckResult:
    """CRM contacts table must not be empty before fan segmentation runs."""
    df = warehouse.read_table("salesforce_contacts", schema="raw")
    count = len(df)
    return dg.AssetCheckResult(
        passed=count > 0,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={"row_count": dg.MetadataValue.int(count)},
    )


@dg.asset_check(asset=dg.AssetKey(["raw", "salesforce_contacts"]))
def salesforce_contacts_no_null_email(warehouse: BullsWarehouseResource) -> dg.AssetCheckResult:
    """Fan records without an email cannot be synced back via Hightouch."""
    df = warehouse.read_table("salesforce_contacts", schema="raw")
    null_count = int(df["email"].isna().sum())
    pct = round(null_count / max(len(df), 1) * 100, 1)
    return dg.AssetCheckResult(
        passed=null_count == 0,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={
            "null_email_count": dg.MetadataValue.int(null_count),
            "null_email_pct": dg.MetadataValue.float(pct),
        },
    )


@dg.asset_check(asset=dg.AssetKey(["raw", "nba_player_stats"]), blocking=True)
def nba_player_stats_row_count(warehouse: BullsWarehouseResource) -> dg.AssetCheckResult:
    """NBA Stats API ingestion must return at least one game's worth of rows."""
    df = warehouse.read_table("nba_player_stats", schema="raw")
    count = len(df)
    # 10-player roster × at least 1 game = minimum expected rows
    return dg.AssetCheckResult(
        passed=count >= 10,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={"row_count": dg.MetadataValue.int(count)},
    )


# ---------------------------------------------------------------------------
# Mart-layer checks — validate the transform output before activation
# ---------------------------------------------------------------------------

@dg.asset_check(asset=dg.AssetKey(["marts", "fct_fan_segments"]), blocking=True)
def fan_segments_valid_values(warehouse: BullsWarehouseResource) -> dg.AssetCheckResult:
    """Fan segments must only contain the five defined tier values.

    Hightouch will push whatever is in this column to Salesforce — an unexpected
    value would corrupt CRM contact records.
    """
    valid = {"PLATINUM", "GOLD", "SILVER", "BRONZE", "PROSPECT"}
    # dbt writes marts to main_marts schema (default dbt schema naming: {target}_{custom})
    df = warehouse.read_table("fct_fan_segments", schema="main_marts")
    bad = df[~df["fan_segment"].isin(valid)]
    bad_count = len(bad)
    return dg.AssetCheckResult(
        passed=bad_count == 0,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={
            "invalid_segment_count": dg.MetadataValue.int(bad_count),
            "valid_values": dg.MetadataValue.text(", ".join(sorted(valid))),
        },
    )


@dg.asset_check(asset=dg.AssetKey(["marts", "dim_players"]))
def dim_players_availability_status_valid(warehouse: BullsWarehouseResource) -> dg.AssetCheckResult:
    """All player availability statuses must be one of the recognised NBA values."""
    valid = {"ACTIVE", "QUESTIONABLE", "DOUBTFUL", "OUT", "G-LEAGUE"}
    # dbt writes marts to main_marts schema (default dbt schema naming: {target}_{custom})
    df = warehouse.read_table("dim_players", schema="main_marts")
    bad = df[~df["current_availability_status"].isin(valid)]
    bad_count = len(bad)
    return dg.AssetCheckResult(
        passed=bad_count == 0,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"invalid_status_count": dg.MetadataValue.int(bad_count)},
    )


