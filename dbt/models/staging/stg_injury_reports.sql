{{ config(materialized='table') }}

with source as (
    select * from {{ source('raw', 'injury_reports') }}
),

renamed as (
    select
        report_id,
        player_id,
        cast(report_date as date) as report_date,
        upper(status)             as status,
        injury_type,
        notes,
        ingested_at,
        upper(status) not in ('OUT', 'DOUBTFUL') as is_available

    from source
)

select * from renamed
