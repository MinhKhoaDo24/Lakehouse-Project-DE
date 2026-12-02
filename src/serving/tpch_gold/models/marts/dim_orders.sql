
{{ config(
    unique_key='order_key',
    incremental_strategy='merge'
) }}

select
    lower(to_hex(sha256(to_utf8(cast(order_key as varchar)))))
        as order_fact_key,
    order_key,
    order_status,
    order_priority,
    ship_priority

from {{ ref('stg_orders') }}
