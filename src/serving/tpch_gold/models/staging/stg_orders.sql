with source_batch as (
    select
        o_orderkey as order_key,
        o_custkey as cust_key,
        o_orderstatus as order_status,
        o_totalprice as order_totalprice,
        o_orderdate as source_order_date,
        o_orderpriority as order_priority,
        o_clerk as clerk,
        o_shippriority as ship_priority,
        order_date
    from {{ source('silver', 'orders') }}
    where order_date = date '{{ var("batch_date") }}'
)
select * from source_batch
