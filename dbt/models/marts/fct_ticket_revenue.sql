-- Fact table: ticket revenue by game, section, and channel.
with tickets as (
    select * from {{ ref('stg_ticket_sales') }}
),

games as (
    select game_id, game_date, opponent, is_home_game
    from {{ ref('stg_game_schedule') }}
),

final as (
    select
        t.game_id,
        g.game_date,
        g.opponent,
        g.is_home_game,
        t.section,
        t.channel,
        count(*)                                 as tickets_sold,
        round(sum(t.face_value), 2)              as total_face_value,
        round(sum(t.sale_price), 2)              as total_revenue,
        round(avg(t.sale_price), 2)              as avg_sale_price,
        round(sum(t.premium), 2)                 as total_premium_collected,
        round(avg(t.premium_pct), 1)             as avg_premium_pct

    from tickets t
    left join games g on t.game_id = g.game_id
    group by
        t.game_id, g.game_date, g.opponent, g.is_home_game,
        t.section, t.channel
)

select * from final
