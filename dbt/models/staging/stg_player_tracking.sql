with source as (
    select * from {{ source('raw', 'player_tracking') }}
),

renamed as (
    select
        tracking_id,
        game_id,
        player_id,
        period,
        game_clock,
        round(x_position, 2) as x_position,
        round(y_position, 2) as y_position,
        round(speed_mph, 1)  as speed_mph,
        round(distance_ft, 1) as distance_ft,
        event_type,
        ingested_at

    from source
    where tracking_id is not null
)

select * from renamed
