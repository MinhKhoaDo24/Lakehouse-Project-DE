with source_batch as (
    select
        r_regionkey as region_key,
        r_name as region_name
    from {{ source('silver', 'region') }}
)
select * from source_batch
