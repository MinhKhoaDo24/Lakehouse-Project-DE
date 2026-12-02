with source_batch as (
    select
        c_custkey as cust_key,
        c_name as cust_name,
        c_address as address,
        c_nationkey as nation_key,
        c_phone as phone,
        c_acctbal as act_balance,
        c_mktsegment as mkt_segment,
        ingest_date
    from {{ source('silver', 'customer') }}
    where ingest_date = date '{{ var("batch_date") }}'
)
select * from source_batch
