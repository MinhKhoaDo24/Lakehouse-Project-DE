with source_batch as (
    select
        n_nationkey as nation_key,
        n_name as nation_name,
        n_regionkey as region_key
    from {{ source('silver', 'nation') }}
)
select * from source_batch
