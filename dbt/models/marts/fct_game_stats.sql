-- Fact table: team-level tracking stats per game.
with tracking as (
    select * from {{ ref('stg_player_tracking') }}
),

schedule as (
    select * from {{ ref('stg_game_schedule') }}
),

team_game as (
    select
        game_id,
        round(sum(distance_ft) / 5280, 2)  as team_total_miles,
        round(avg(speed_mph), 1)            as team_avg_speed_mph,
        count(distinct player_id)           as players_tracked,
        count(*)                            as total_possessions,
        count(case when event_type = 'DRIVE' then 1 end) as total_drives,
        count(case when event_type = 'CATCH_SHOOT' then 1 end) as total_catch_shoot

    from tracking
    group by game_id
),

final as (
    select
        s.game_id,
        s.game_date,
        s.opponent,
        s.is_home_game,
        s.season,
        coalesce(t.team_total_miles, 0)    as team_total_miles,
        coalesce(t.team_avg_speed_mph, 0)  as team_avg_speed_mph,
        coalesce(t.players_tracked, 0)     as players_tracked,
        coalesce(t.total_possessions, 0)   as total_possessions,
        coalesce(t.total_drives, 0)        as total_drives,
        coalesce(t.total_catch_shoot, 0)   as total_catch_shoot

    from schedule s
    left join team_game t on s.game_id = t.game_id
)

select * from final
