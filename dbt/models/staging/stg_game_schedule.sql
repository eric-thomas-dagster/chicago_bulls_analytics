with source as (
    select * from {{ source('raw', 'game_schedule') }}
),

renamed as (
    select
        game_id,
        cast(game_date as date)         as game_date,
        home_team,
        away_team,
        arena,
        tip_off_time,
        season,
        home_team = 'CHI'               as is_home_game,
        case
            when home_team = 'CHI' then away_team
            else home_team
        end                             as opponent,
        ingested_at

    from source
    where game_id is not null
)

select * from renamed
