with source as (
    select * from {{ source('raw_data', 'transactions') }}
),

renamed as (
    select
        transaction_id::string as transaction_id,
        user_id::string as user_id,
        amount::double as transaction_amount_usd,
        timestamp::timestamp_ntz as event_timestamp,
        location::string as transaction_country,
        device_id::string as device_fingerprint,
        merchant_category::string as merchant_category,
        card_present::boolean as is_card_present,
        is_anomaly_ground_truth::boolean as is_anomaly_ground_truth,
        {{ generate_audit_columns() }}
    from source
)

select * from renamed
