-- Dimension table: one row per Bulls roster player.
-- Player details are sourced from the injury report feed which carries
-- the authoritative roster, enriched with tracking-derived averages.
with players as (
    select distinct
        player_id
    from {{ ref('stg_player_tracking') }}
),

latest_status as (
    select
        player_id,
        status,
        injury_type,
        is_available,
        report_date,
        row_number() over (
            partition by player_id
            order by report_date desc
        ) as rn
    from {{ ref('stg_injury_reports') }}
),

tracking_averages as (
    select
        player_id,
        round(avg(speed_mph), 1)   as avg_speed_mph,
        round(avg(distance_ft), 0) as avg_distance_per_possession_ft,
        count(distinct game_id)    as games_tracked
    from {{ ref('stg_player_tracking') }}
    group by player_id
),

final as (
    select
        p.player_id,
        coalesce(s.status, 'ACTIVE')        as current_availability_status,
        coalesce(s.injury_type, 'None')     as current_injury_type,
        coalesce(s.is_available, true)      as is_available,
        s.report_date                       as status_as_of_date,
        t.avg_speed_mph,
        t.avg_distance_per_possession_ft,
        t.games_tracked

    from players p
    left join latest_status s
        on p.player_id = s.player_id and s.rn = 1
    left join tracking_averages t
        on p.player_id = t.player_id
)

select * from final
