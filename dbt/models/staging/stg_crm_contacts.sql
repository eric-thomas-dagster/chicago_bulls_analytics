with source as (
    select * from {{ source('raw', 'salesforce_contacts') }}
),

renamed as (
    select
        contact_id,
        account_id,
        first_name,
        last_name,
        first_name || ' ' || last_name  as full_name,
        lower(email)                    as email,
        phone,
        lower(account_type)             as account_type,
        coalesce(lifetime_value, 0)     as lifetime_value,
        cast(acquisition_date as date)  as acquisition_date,
        city,
        state,
        synced_at

    from source
    where contact_id is not null
      and email is not null
)

select * from renamed
