with source_batch as (
    select
        s_suppkey as supp_key,
        s_name as supp_name,
        s_nationkey as nation_key,
        s_phone as phone,
        s_acctbal as act_balance,
        ingest_date
    from {{ source('silver', 'supplier') }}
    where ingest_date = date '{{ var("batch_date") }}'
)
select * from source_batch
