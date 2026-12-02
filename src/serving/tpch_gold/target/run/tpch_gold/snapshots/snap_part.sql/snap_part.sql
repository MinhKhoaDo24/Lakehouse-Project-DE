
      
  
    

    create table "iceberg"."gold_history"."snap_part"
      
      WITH (format = 'PARQUET',
  format_version = 2,
  compression_codec = 'ZSTD')
    as (
      
    

    select *,
        lower(to_hex(md5(to_utf8(concat(coalesce(cast(part_key as varchar), ''), '|',coalesce(cast(batch_updated_at as varchar), '')))))) as dbt_scd_id,
        batch_updated_at as dbt_updated_at,
        batch_updated_at as dbt_valid_from,
        
  
  coalesce(nullif(batch_updated_at, batch_updated_at), null)
  as dbt_valid_to
from (
        

with __dbt__cte__stg_part as (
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
    from "iceberg"."silver"."part"
    where ingest_date = date '1995-01-01'
)
select * from source_batch
) select
    e.part_key,
    e.part_name, e.manufacturer, e.brand, e.type, e.size, e.container, e.retail_price,
    cast(e.ingest_date as timestamp(6)) as batch_updated_at
from __dbt__cte__stg_part e
    ) sbq



    );

  
  