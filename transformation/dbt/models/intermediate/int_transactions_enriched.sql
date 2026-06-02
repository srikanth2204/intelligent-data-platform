with transactions as (
    select * from {{ ref('stg_transactions') }}
),

rolling_aggregates as (
    select
        transaction_id,
        user_id,
        transaction_amount_usd,
        event_timestamp,
        transaction_country,
        device_fingerprint,
        merchant_category,
        is_card_present,
        is_anomaly_ground_truth,
        -- Rolling 24-hour total spend per user
        sum(transaction_amount_usd) over (
            partition by user_id
            order by event_timestamp
            range between interval '24 hours' preceding and current row
        ) as cumulative_amount_24h,
        -- Rolling 24-hour transaction frequency
        count(transaction_id) over (
            partition by user_id
            order by event_timestamp
            range between interval '24 hours' preceding and current row
        ) as tx_count_24h,
        -- Average transaction size historical for user
        avg(transaction_amount_usd) over (
            partition by user_id
            order by event_timestamp
            rows between 50 preceding and 1 preceding
        ) as historic_avg_amount
    from transactions
),

enrichments as (
    select
        *,
        -- Difference from user's historic average spend
        coalesce(
            transaction_amount_usd - historic_avg_amount,
            0.0
        ) as amount_deviation_from_avg,
        -- Flags transaction if amount is 3x their typical average
        case
            when historic_avg_amount > 0 and transaction_amount_usd > (3 * historic_avg_amount) then true
            else false
        end as is_potential_amount_spike
    from rolling_aggregates
)

select * from enrichments
