-- Fan segmentation model — source-of-truth for Hightouch reverse ETL to Salesforce.
-- Scores each contact on spend, recency, and engagement.
with contacts as (
    select * from {{ ref('stg_crm_contacts') }}
),

ticket_history as (
    select
        contact_id,
        count(distinct game_id)         as games_attended,
        round(sum(sale_price), 2)       as total_spend,
        round(avg(sale_price), 2)       as avg_ticket_price,
        max(purchase_date)              as last_purchase_date,
        min(purchase_date)              as first_purchase_date,
        count(case when channel = 'app' then 1 end) as app_purchases

    from {{ ref('stg_ticket_sales') }}
    group by contact_id
),

final as (
    select
        c.contact_id,
        c.full_name,
        c.email,
        c.account_type,
        c.city,
        c.state,
        c.lifetime_value,
        coalesce(th.games_attended, 0)      as games_attended_this_season,
        coalesce(th.total_spend, 0)         as total_ticket_spend,
        coalesce(th.avg_ticket_price, 0)    as avg_ticket_price,
        th.last_purchase_date,
        th.first_purchase_date,
        coalesce(th.app_purchases, 0)       as app_purchases,

        -- RFM-style segment
        case
            when c.account_type in ('suite_holder', 'sponsor')     then 'PLATINUM'
            when coalesce(th.total_spend, 0) > 5000
              or c.account_type = 'season_ticket_holder'           then 'GOLD'
            when coalesce(th.games_attended, 0) >= 5               then 'SILVER'
            when coalesce(th.games_attended, 0) >= 1               then 'BRONZE'
            else 'PROSPECT'
        end                                 as fan_segment,

        -- Push to Salesforce via Hightouch when segment is GOLD or better
        case
            when c.account_type in ('suite_holder', 'sponsor', 'season_ticket_holder')
              or coalesce(th.total_spend, 0) > 5000                then true
            else false
        end                                 as sync_to_crm

    from contacts c
    left join ticket_history th on c.contact_id = th.contact_id
)

select * from final
