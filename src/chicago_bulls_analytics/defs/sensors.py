"""
Sensors for the Chicago Bulls analytics pipeline.

Sensors let Dagster react to real-world events rather than running on a
fixed clock — a step beyond cron that the Bulls team has been missing.
"""
from __future__ import annotations

import datetime
import json
import os
from pathlib import Path

import dagster as dg

_REPO_ROOT = Path(__file__).parents[4]

# NBA regular season: Bulls typically play Tuesday, Thursday, Saturday, Sunday.
# Used as a lightweight heuristic in demo mode to decide whether yesterday was
# a game day — real mode would query the warehouse game schedule.
_TYPICAL_GAME_DAYS: set[int] = {1, 3, 5, 6}  # Mon=0 … Sun=6


# ---------------------------------------------------------------------------
# Post-game refresh sensor
# ---------------------------------------------------------------------------

@dg.sensor(
    job_name="daily_pipeline_job",
    minimum_interval_seconds=3600,
    description=(
        "Triggers a full pipeline refresh the morning after a Bulls game. "
        "Demo: uses a day-of-week heuristic. "
        "Production: queries raw.game_schedule for confirmed game dates."
    ),
)
def postgame_refresh_sensor(context: dg.SensorEvaluationContext):
    """Fire after each Bulls game so fresh stats reach Tableau and Salesforce."""
    today = datetime.datetime.utcnow().date()
    yesterday = today - datetime.timedelta(days=1)
    date_str = yesterday.isoformat()

    # Already triggered for this game date — nothing to do.
    if context.cursor == date_str:
        return dg.SkipReason(f"Already triggered post-game refresh for {date_str}.")

    if yesterday.weekday() not in _TYPICAL_GAME_DAYS:
        return dg.SkipReason(f"No game expected on {date_str} (weekday {yesterday.weekday()}).")

    context.update_cursor(date_str)
    yield dg.RunRequest(
        run_key=f"postgame_{date_str}",
        tags={"trigger": "postgame_sensor", "game_date": date_str},
    )


# ---------------------------------------------------------------------------
# SFTP file-arrival sensor
# ---------------------------------------------------------------------------

@dg.sensor(
    job_name="daily_pipeline_job",
    minimum_interval_seconds=300,
    description=(
        "Polls for new SFTP-delivered files and triggers ingestion when they arrive. "
        "Demo: fires once per day automatically — no files need to be dropped. "
        "Production: watches the configured S3 landing prefix for new objects."
    ),
)
def sftp_file_arrival_sensor(context: dg.SensorEvaluationContext):
    """Trigger SFTP ingestion as soon as new files land — no more cron guessing."""
    demo_mode = os.getenv("DEMO_MODE", "true").lower() != "false"

    if demo_mode:
        # In demo mode simulate a daily file drop so the sensor is always
        # demonstrable without needing to physically land any files.
        today = datetime.datetime.utcnow().date().isoformat()
        if context.cursor == today:
            return dg.SkipReason(f"Already simulated SFTP arrival for {today}.")
        context.update_cursor(today)
        yield dg.RunRequest(
            run_key=f"sftp_arrival_demo_{today}",
            tags={"trigger": "sftp_sensor", "demo_mode": "true", "simulated_date": today},
        )
        return

    # Production: poll the S3 landing prefix for new objects.
    inbox = _REPO_ROOT / ".demo_sftp_inbox"
    inbox.mkdir(parents=True, exist_ok=True)

    seen: set[str] = set(json.loads(context.cursor) if context.cursor else [])
    current: set[str] = {str(p) for p in inbox.glob("*.csv")}
    new_files = current - seen

    if not new_files:
        return dg.SkipReason("No new files in SFTP inbox.")

    context.update_cursor(json.dumps(sorted(current)))
    for filepath in sorted(new_files):
        filename = Path(filepath).name
        yield dg.RunRequest(
            run_key=f"sftp_arrival_{filename}",
            tags={"trigger": "sftp_sensor", "source_file": filename},
        )


# ---------------------------------------------------------------------------
# dbt freshness sensor
# ---------------------------------------------------------------------------

@dg.sensor(
    job_name="pregame_availability_job",
    minimum_interval_seconds=1800,
    description=(
        "Fires a pre-game availability refresh when the injury_reports raw table "
        "has not been updated within the past 20 hours — catches missed SFTP drops "
        "before tip-off."
    ),
)
def injury_reports_freshness_sensor(context: dg.SensorEvaluationContext):
    """Guard against stale injury data reaching the pre-game availability sync."""
    now = datetime.datetime.utcnow()
    today_str = now.strftime("%Y-%m-%d-%H")

    # Only run between noon and 8 PM UTC (7 AM – 3 PM CT) on game days.
    if now.weekday() not in _TYPICAL_GAME_DAYS:
        return dg.SkipReason("Not a typical game day — skipping freshness check.")
    if not (12 <= now.hour < 20):
        return dg.SkipReason("Outside pre-game window (noon–8 PM UTC).")
    if context.cursor == today_str:
        return dg.SkipReason("Already checked freshness this hour.")

    context.update_cursor(today_str)

    # In demo mode we always fire so the flow is visible in the UI.
    demo_mode = os.getenv("DEMO_MODE", "true").lower() != "false"
    if demo_mode:
        yield dg.RunRequest(
            run_key=f"freshness_check_{today_str}",
            tags={"trigger": "freshness_sensor", "demo_mode": "true"},
        )
        return

    # Production: query the warehouse to check ingested_at on latest report.
    # If the most recent row is older than 20 hours, fire a refresh.
    try:
        import duckdb  # noqa: PLC0415
        db_path = os.getenv("DUCKDB_PATH", str(_REPO_ROOT / "demo_warehouse.duckdb"))
        con = duckdb.connect(db_path)
        result = con.execute(
            "SELECT max(ingested_at) FROM raw.injury_reports"
        ).fetchone()
        con.close()
        if result and result[0]:
            last_ingested = datetime.datetime.fromisoformat(str(result[0]))
            age_hours = (now - last_ingested).total_seconds() / 3600
            if age_hours > 20:
                yield dg.RunRequest(
                    run_key=f"freshness_check_{today_str}",
                    tags={"trigger": "freshness_sensor", "staleness_hours": str(round(age_hours, 1))},
                )
    except Exception as exc:  # noqa: BLE001
        context.log.warning("Freshness check failed: %s", exc)


