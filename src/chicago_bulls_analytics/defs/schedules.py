"""
Jobs and schedules for the Chicago Bulls analytics pipeline.

Job summary
-----------
daily_pipeline_job          Full ingest → transform → activate (runs every night).
pregame_availability_job    Injury reports → dim_players → Hightouch (runs pre-tip-off).
fan_segments_job            Fan segmentation → Tableau/Hightouch fan assets (weekly re-score).
game_schedule_job           Refresh the NBA game schedule (monthly — known ahead of season).
"""
import dagster as dg


# ---------------------------------------------------------------------------
# Jobs
# ---------------------------------------------------------------------------

# Game schedule is published by the NBA before the season starts and rarely
# changes mid-season.  Exclude it from the daily run and refresh it monthly.
_daily_ingestion = (
    dg.AssetSelection.groups("ingestion")
    - dg.AssetSelection.assets(dg.AssetKey(["raw", "game_schedule"]))
)

_retry_policy = dg.RetryPolicy(max_retries=2, delay=30)

daily_pipeline_job = dg.define_asset_job(
    name="daily_pipeline_job",
    selection=(
        _daily_ingestion
        | dg.AssetSelection.groups("transform")
        | dg.AssetSelection.groups("activation")
    ),
    description=(
        "Full nightly pipeline: ingest all feeds (excl. game schedule) → "
        "dbt transform → activate via Tableau and Hightouch."
    ),
    op_retry_policy=_retry_policy,
)

pregame_availability_job = dg.define_asset_job(
    name="pregame_availability_job",
    selection=dg.AssetSelection.assets(
        dg.AssetKey(["raw", "injury_reports"]),
    ).downstream(depth=5),
    description=(
        "Refresh player availability data before tip-off: injury reports → "
        "dim_players → Hightouch player-availability sync."
    ),
    op_retry_policy=_retry_policy,
)

fan_segments_job = dg.define_asset_job(
    name="fan_segments_job",
    selection=(
        dg.AssetSelection.assets(dg.AssetKey(["raw", "ticketmaster_transactions"]))
        | dg.AssetSelection.assets(dg.AssetKey(["raw", "salesforce_contacts"]))
        | dg.AssetSelection.groups("transform")
        | dg.AssetSelection.assets(dg.AssetKey(["marts", "fct_fan_segments"]))
        | dg.AssetSelection.assets(dg.AssetKey(["hightouch_fan_segments_to_crm"]))
        | dg.AssetSelection.assets(dg.AssetKey(["tableau_fan_360"]))
    ),
    description=(
        "Re-score fan RFM segments and push to Salesforce and Tableau Fan 360. "
        "Run weekly to keep segment tags current between daily runs."
    ),
)

game_schedule_job = dg.define_asset_job(
    name="game_schedule_job",
    selection=dg.AssetSelection.assets(dg.AssetKey(["raw", "game_schedule"])),
    description=(
        "Refresh the NBA game schedule from SFTP. "
        "The full season schedule is released in August and changes infrequently — "
        "monthly is sufficient outside the pre-season window."
    ),
)


# ---------------------------------------------------------------------------
# Schedules
# ---------------------------------------------------------------------------

daily_pipeline_schedule = dg.ScheduleDefinition(
    name="daily_pipeline_schedule",
    job=daily_pipeline_job,
    cron_schedule="0 8 * * *",          # 2 AM CT = 8 AM UTC
    execution_timezone="UTC",
    description="Full daily pipeline at 2 AM Central Time.",
)

pregame_availability_schedule = dg.ScheduleDefinition(
    name="pregame_availability_schedule",
    job=pregame_availability_job,
    cron_schedule="0 22 * * 2,4,6,0",   # 4 PM CT on Tue/Thu/Sat/Sun
    execution_timezone="UTC",
    description=(
        "Pre-game player availability refresh at 4 PM CT on typical Bulls game days "
        "(Tue/Thu/Sat/Sun). Postgame sensor also triggers this on-demand."
    ),
)

weekly_fan_segments_schedule = dg.ScheduleDefinition(
    name="weekly_fan_segments_schedule",
    job=fan_segments_job,
    cron_schedule="0 10 * * 1",          # Mon 4 AM CT = 10 AM UTC
    execution_timezone="UTC",
    description="Re-score fan RFM segments every Monday morning.",
)

game_schedule_refresh_schedule = dg.ScheduleDefinition(
    name="game_schedule_refresh_schedule",
    job=game_schedule_job,
    cron_schedule="0 6 1 * *",           # 1st of each month at 6 AM UTC
    execution_timezone="UTC",
    description=(
        "Monthly game schedule sync — NBA publishes the full season schedule "
        "before October; this catches any mid-season amendments."
    ),
)
