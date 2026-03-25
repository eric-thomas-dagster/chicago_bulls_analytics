-- Fact table: per-player, per-game tracking-based performance metrics.
-- Aggregates Second Spectrum possession-level events into game-level stats.
with tracking as (
    select * from {{ ref('stg_player_tracking') }}
),

game_schedule as (
    select game_id, game_date, opponent, is_home_game
    from {{ ref('stg_game_schedule') }}
),

player_game_stats as (
    select
        player_id,
        game_id,
        count(*)                            as total_possessions,
        round(sum(distance_ft) / 5280, 2)  as total_miles,
        round(avg(speed_mph), 1)            as avg_speed_mph,
        round(max(speed_mph), 1)            as max_speed_mph,
        count(case when event_type = 'DRIVE'   then 1 end) as drives,
        count(case when event_type = 'CATCH_SHOOT' then 1 end) as catch_and_shoot_attempts,
        count(case when event_type = 'OFF_SCREEN' then 1 end) as off_screen_cuts,
        count(case when event_type = 'POST_UP'  then 1 end) as post_ups

    from tracking
    group by player_id, game_id
),

final as (
    select
        pgs.player_id,
        pgs.game_id,
        gs.game_date,
        gs.opponent,
        gs.is_home_game,
        pgs.total_possessions,
        pgs.total_miles,
        pgs.avg_speed_mph,
        pgs.max_speed_mph,
        pgs.drives,
        pgs.catch_and_shoot_attempts,
        pgs.off_screen_cuts,
        pgs.post_ups

    from player_game_stats pgs
    left join game_schedule gs on pgs.game_id = gs.game_id
)

select * from final
