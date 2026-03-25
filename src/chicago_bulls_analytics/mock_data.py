"""
Synthetic data generators for Chicago Bulls demo mode.

All generators produce realistic NBA-flavoured data using Faker + random.
They are called by component implementations when ``demo_mode = true``.
"""
from __future__ import annotations

import datetime
import random
from typing import Optional

import pandas as pd
from faker import Faker

fake = Faker()
Faker.seed(42)

# ---------------------------------------------------------------------------
# Roster
# ---------------------------------------------------------------------------

BULLS_PLAYERS: dict[str, str] = {
    "P001": "Zach LaVine",
    "P002": "DeMar DeRozan",
    "P003": "Nikola Vucevic",
    "P004": "Coby White",
    "P005": "Patrick Williams",
    "P006": "Alex Caruso",
    "P007": "Ayo Dosunmu",
    "P008": "Andre Drummond",
    "P009": "Torrey Craig",
    "P010": "Javonte Green",
}

_EVENT_TYPES = [
    "DRIVE", "CATCH_SHOOT", "OFF_SCREEN", "POST_UP",
    "TRANSITION", "SPOT_UP", "ISO", "HAND_OFF",
]

_INJURY_STATUSES = ["ACTIVE", "ACTIVE", "ACTIVE", "QUESTIONABLE", "DOUBTFUL", "OUT"]
_INJURY_TYPES = [
    "None", "None", "None",
    "Left Hamstring Strain", "Right Ankle Sprain", "Left Knee Soreness",
    "Right Wrist Contusion", "Back Tightness", "Right Quad Soreness",
]

_ARENAS: dict[str, str] = {
    "CHI": "United Center",
    "MIL": "Fiserv Forum",
    "CLE": "Rocket Mortgage FieldHouse",
    "IND": "Gainbridge Fieldhouse",
    "DET": "Little Caesars Arena",
    "NYK": "Madison Square Garden",
    "BKN": "Barclays Center",
    "PHI": "Wells Fargo Center",
    "BOS": "TD Garden",
    "MIA": "Kaseya Center",
    "LAL": "Crypto.com Arena",
    "GSW": "Chase Center",
    "TOR": "Scotiabank Arena",
    "ATL": "State Farm Arena",
}

_OPPONENTS = [t for t in _ARENAS if t != "CHI"]

_ACCOUNT_TYPES = [
    "season_ticket_holder", "season_ticket_holder", "season_ticket_holder",
    "group_sales", "group_sales",
    "suite_holder",
    "sponsor",
]

_CHANNELS = ["app", "app", "web", "web", "box_office", "resale"]
_SECTIONS = [f"{lvl}{num}" for lvl in ["100", "200", "300"] for num in range(1, 10)]


# ---------------------------------------------------------------------------
# Generators
# ---------------------------------------------------------------------------

def player_tracking(game_ids: Optional[list[str]] = None) -> pd.DataFrame:
    """Second Spectrum optical tracking — per-possession events."""
    if game_ids is None:
        game_ids = [f"CHI-202425-{g:03d}" for g in range(1, random.randint(4, 10))]
    now = datetime.datetime.utcnow().isoformat()
    rows = []
    for game_id in game_ids:
        for player_id in BULLS_PLAYERS:
            for seq in range(random.randint(30, 80)):
                rows.append(
                    {
                        "tracking_id": f"{game_id}_{player_id}_{seq:04d}",
                        "game_id": game_id,
                        "player_id": player_id,
                        "period": random.randint(1, 4),
                        "game_clock": round(random.uniform(0, 720), 1),
                        "x_position": round(random.uniform(0, 94), 2),
                        "y_position": round(random.uniform(0, 50), 2),
                        "speed_mph": round(random.uniform(0, 18), 1),
                        "distance_ft": round(random.uniform(5, 60), 1),
                        "event_type": random.choice(_EVENT_TYPES),
                        "ingested_at": now,
                    }
                )
    return pd.DataFrame(rows)


def injury_reports(report_date: Optional[datetime.date] = None) -> pd.DataFrame:
    """NBA injury/availability reports."""
    if report_date is None:
        report_date = datetime.date.today()
    now = datetime.datetime.utcnow().isoformat()
    rows = []
    for player_id in BULLS_PLAYERS:
        status = random.choice(_INJURY_STATUSES)
        injury = "None" if status == "ACTIVE" else random.choice(_INJURY_TYPES[3:])
        rows.append(
            {
                "report_id": f"{report_date.isoformat()}_{player_id}",
                "player_id": player_id,
                "report_date": report_date.isoformat(),
                "status": status,
                "injury_type": injury,
                "notes": "" if status == "ACTIVE" else fake.sentence(nb_words=8),
                "ingested_at": now,
            }
        )
    return pd.DataFrame(rows)


def game_schedule(season: str = "2024-25") -> pd.DataFrame:
    """NBA official game schedule."""
    now = datetime.datetime.utcnow().isoformat()
    rows = []
    base = datetime.date(2024, 10, 22)
    game_num = 1
    for week in range(36):
        for day_offset in [0, 2, 4]:
            if game_num > 82:
                break
            game_date = base + datetime.timedelta(weeks=week, days=day_offset)
            is_home = game_num % 2 == 1
            opponent = _OPPONENTS[(game_num - 1) % len(_OPPONENTS)]
            home_team = "CHI" if is_home else opponent
            away_team = opponent if is_home else "CHI"
            rows.append(
                {
                    "game_id": f"CHI-{season.replace('-', '')}-{game_num:03d}",
                    "game_date": game_date.isoformat(),
                    "home_team": home_team,
                    "away_team": away_team,
                    "arena": _ARENAS.get(home_team, "Arena"),
                    "tip_off_time": random.choice(["19:00", "19:30", "20:00", "20:30"]),
                    "season": season,
                    "ingested_at": now,
                }
            )
            game_num += 1
    return pd.DataFrame(rows)


def salesforce_contacts(n: int = 500) -> pd.DataFrame:
    """Salesforce CRM fan / partner contacts."""
    now = datetime.datetime.utcnow().isoformat()
    rows = []
    fake.unique.clear()
    for i in range(n):
        acct_type = random.choice(_ACCOUNT_TYPES)
        ltv = round(
            random.uniform(5_000, 50_000)
            if acct_type in ("suite_holder", "sponsor")
            else random.uniform(500, 15_000),
            2,
        )
        rows.append(
            {
                "contact_id": f"SF{i + 1:05d}",
                "account_id": f"ACC{random.randint(1, 200):04d}",
                "first_name": fake.first_name(),
                "last_name": fake.last_name(),
                "email": fake.unique.email(),
                "phone": fake.phone_number(),
                "account_type": acct_type,
                "lifetime_value": ltv,
                "acquisition_date": fake.date_between(
                    start_date="-5y", end_date="today"
                ).isoformat(),
                "city": random.choice(
                    ["Chicago", "Chicago", "Evanston", "Naperville", "Oak Park", "Schaumburg"]
                ),
                "state": "IL",
                "synced_at": now,
            }
        )
    return pd.DataFrame(rows)


def nba_player_stats(
    season: str = "2024-25",
    game_ids: Optional[list[str]] = None,
) -> pd.DataFrame:
    """NBA box score stats per player per game (mirrors NBA Stats API response)."""
    if game_ids is None:
        game_ids = [f"CHI-202425-{g:03d}" for g in range(1, random.randint(4, 10))]
    now = datetime.datetime.utcnow().isoformat()
    rows = []
    base_date = datetime.date(2024, 10, 22)
    for game_id in game_ids:
        game_num = int(game_id.split("-")[-1])
        game_date = (base_date + datetime.timedelta(days=(game_num - 1) * 4)).isoformat()
        for player_id, player_name in BULLS_PLAYERS.items():
            fg_made = random.randint(2, 13)
            fg_att = fg_made + random.randint(2, 8)
            tp_made = random.randint(0, 5)
            tp_att = tp_made + random.randint(0, 6)
            ft_made = random.randint(0, 8)
            ft_att = ft_made + random.randint(0, 3)
            rows.append(
                {
                    "stat_id": f"{game_id}_{player_id}",
                    "game_id": game_id,
                    "player_id": player_id,
                    "player_name": player_name,
                    "season": season,
                    "game_date": game_date,
                    "minutes_played": round(random.uniform(14, 38), 1),
                    "points": fg_made * 2 + tp_made + ft_made,
                    "rebounds": random.randint(0, 14),
                    "assists": random.randint(0, 12),
                    "steals": random.randint(0, 4),
                    "blocks": random.randint(0, 5),
                    "turnovers": random.randint(0, 5),
                    "fg_made": fg_made,
                    "fg_attempted": fg_att,
                    "fg_pct": round(fg_made / fg_att, 3),
                    "three_pt_made": tp_made,
                    "three_pt_attempted": tp_att,
                    "three_pt_pct": round(tp_made / tp_att, 3) if tp_att else 0.0,
                    "ft_made": ft_made,
                    "ft_attempted": ft_att,
                    "ft_pct": round(ft_made / ft_att, 3) if ft_att else 0.0,
                    "plus_minus": random.randint(-20, 20),
                    "ingested_at": now,
                }
            )
    return pd.DataFrame(rows)


def ticketmaster_transactions(
    contact_ids: Optional[list[str]] = None,
    game_ids: Optional[list[str]] = None,
    n: int = 1_200,
) -> pd.DataFrame:
    """Ticketmaster ticket purchase / resale transactions."""
    if contact_ids is None:
        contact_ids = [f"SF{i + 1:05d}" for i in range(500)]
    if game_ids is None:
        game_ids = [f"CHI-202425-{g:03d}" for g in range(1, 41)]
    now = datetime.datetime.utcnow().isoformat()
    rows = []
    for i in range(n):
        section = random.choice(_SECTIONS)
        face_value = round(
            random.uniform(200, 800)
            if section.startswith("100")
            else random.uniform(60, 250)
            if section.startswith("200")
            else random.uniform(25, 90),
            2,
        )
        channel = random.choice(_CHANNELS)
        premium_mult = (
            random.uniform(1.0, 2.5)
            if channel == "resale"
            else random.uniform(0.95, 1.1)
        )
        rows.append(
            {
                "transaction_id": f"TM{i + 1:07d}",
                "game_id": random.choice(game_ids),
                "contact_id": random.choice(contact_ids) if random.random() > 0.2 else None,
                "section": section,
                "row_num": str(random.randint(1, 20)),
                "seat_num": str(random.randint(1, 20)),
                "face_value": face_value,
                "sale_price": round(face_value * premium_mult, 2),
                "channel": channel,
                "purchased_at": fake.date_time_between(
                    start_date="-6m", end_date="now"
                ).isoformat(),
                "synced_at": now,
            }
        )
    return pd.DataFrame(rows)
