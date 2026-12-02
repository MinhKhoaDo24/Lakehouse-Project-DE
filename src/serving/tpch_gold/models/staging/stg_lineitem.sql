with source_batch as (
    select
        l_orderkey as order_key,
        l_partkey as part_key,
        l_suppkey as supp_key,
        l_linenumber as line_number,
        l_quantity as quantity,
        l_extendedprice as gross_revenue_amt,
        l_discount as discount_rate,
        l_tax as tax_rate,
        l_returnflag as return_flag,
        l_linestatus as line_status,
        l_shipdate as ship_date,
        l_commitdate as commit_date,
        l_receiptdate as receipt_date,
        order_date
    from {{ source('silver', 'lineitem') }}
    where order_date = date '{{ var("batch_date") }}'
)
select * from source_batch
