-- Dimension table: one row per game on the Bulls schedule.
with schedule as (
    select * from {{ ref('stg_game_schedule') }}
),

ticket_summary as (
    select
        game_id,
        count(*)                     as tickets_sold,
        round(sum(sale_price), 2)    as total_ticket_revenue,
        round(avg(sale_price), 2)    as avg_ticket_price,
        round(max(sale_price), 2)    as max_ticket_price
    from {{ ref('stg_ticket_sales') }}
    group by game_id
),

final as (
    select
        s.game_id,
        s.game_date,
        s.tip_off_time,
        s.is_home_game,
        s.opponent,
        s.home_team,
        s.away_team,
        s.arena,
        s.season,
        coalesce(t.tickets_sold, 0)          as tickets_sold,
        coalesce(t.total_ticket_revenue, 0)  as total_ticket_revenue,
        coalesce(t.avg_ticket_price, 0)      as avg_ticket_price,
        coalesce(t.max_ticket_price, 0)      as max_ticket_price

    from schedule s
    left join ticket_summary t on s.game_id = t.game_id
)

select * from final
