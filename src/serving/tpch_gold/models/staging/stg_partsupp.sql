with source_batch as (
    select
        ps_partkey as part_key,
        ps_suppkey as supp_key,
        ps_availqty as available_quantity,
        ps_supplycost as unit_supply_cost,
        ingest_date
    from {{ source('silver', 'partsupp') }}
    where ingest_date = date '{{ var("batch_date") }}'
)
select * from source_batch
