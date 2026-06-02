{{
    config(
        materialized='incremental',
        unique_key='transaction_id',
        incremental_strategy='merge',
        cluster_by=['event_timestamp::date', 'transaction_country'],
        post_hook=[
            "alter table {{ this }} add search optimization on equality(user_id, transaction_id)"
        ]
    )
}}

with enriched_transactions as (
    select * from {{ ref('int_transactions_enriched') }}
),

final as (
    select
        transaction_id,
        user_id,
        transaction_amount_usd,
        event_timestamp,
        transaction_country,
        device_fingerprint,
        merchant_category,
        is_card_present,
        cumulative_amount_24h,
        tx_count_24h,
        historic_avg_amount,
        amount_deviation_from_avg,
        is_potential_amount_spike,
        is_anomaly_ground_truth,
        current_timestamp() as sys_loaded_at
    from enriched_transactions

    {% if is_incremental() %}
        -- Query pruning to reduce billing during incremental runs in production
        where event_timestamp >= (select max(event_timestamp) - interval '3 hours' from {{ this }})
    {% endif %}
)

select * from final
