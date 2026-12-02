with source_batch as (
    select
        p_partkey as part_key,
        p_name as part_name,
        p_mfgr as manufacturer,
        p_brand as brand,
        p_type as type,
        p_size as size,
        p_container as container,
        p_retailprice as retail_price,
        ingest_date
    from {{ source('silver', 'part') }}
    where ingest_date = date '{{ var("batch_date") }}'
)
select * from source_batch
