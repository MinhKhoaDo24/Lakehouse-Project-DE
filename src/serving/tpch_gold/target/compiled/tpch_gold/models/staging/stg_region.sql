with source_batch as (
    select
        r_regionkey as region_key,
        r_name as region_name
    from "iceberg"."silver"."region"
)
select * from source_batch