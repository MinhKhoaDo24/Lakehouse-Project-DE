
  
    

    create table "iceberg"."gold"."dim_part"
      
      WITH (format = 'PARQUET',
  format_version = 2,
  compression_codec = 'ZSTD')
    as (
      

select
    cast(dbt_scd_id as varchar) as part_fact_key,
    part_key,
    part_name,
    manufacturer,
    brand,
    type,
    size,
    container,
    retail_price,
    cast(dbt_valid_from as date) as valid_from,
    cast(dbt_valid_to as date) as valid_to,
    dbt_valid_to is null as is_current
from "iceberg"."gold_history"."snap_part"

    );

  