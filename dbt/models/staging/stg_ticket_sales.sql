with source as (
    select * from {{ source('raw', 'ticketmaster_transactions') }}
),

renamed as (
    select
        transaction_id,
        game_id,
        contact_id,
        section,
        row_num,
        seat_num,
        round(face_value, 2)                            as face_value,
        round(sale_price, 2)                            as sale_price,
        round(sale_price - face_value, 2)               as premium,
        round((sale_price - face_value) / nullif(face_value, 0) * 100, 1)
                                                        as premium_pct,
        lower(channel)                                  as channel,
        cast(purchased_at as timestamp)                 as purchased_at,
        cast(purchased_at as date)                      as purchase_date,
        synced_at

    from source
    where transaction_id is not null
)

select * from renamed
