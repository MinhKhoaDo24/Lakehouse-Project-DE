
      
  
    

    create table "iceberg"."gold_history"."snap_supplier"
      
      WITH (format = 'PARQUET',
  format_version = 2,
  compression_codec = 'ZSTD')
    as (
      
    

    select *,
        lower(to_hex(md5(to_utf8(concat(coalesce(cast(supp_key as varchar), ''), '|',coalesce(cast(batch_updated_at as varchar), '')))))) as dbt_scd_id,
        batch_updated_at as dbt_updated_at,
        batch_updated_at as dbt_valid_from,
        
  
  coalesce(nullif(batch_updated_at, batch_updated_at), null)
  as dbt_valid_to
from (
        

with __dbt__cte__stg_supplier as (
with source_batch as (
    select
        s_suppkey as supp_key,
        s_name as supp_name,
        s_nationkey as nation_key,
        s_phone as phone,
        s_acctbal as act_balance,
        ingest_date
    from "iceberg"."silver"."supplier"
    where ingest_date = date '1995-01-01'
)
select * from source_batch
),  __dbt__cte__stg_nation as (
with source_batch as (
    select
        n_nationkey as nation_key,
        n_name as nation_name,
        n_regionkey as region_key
    from "iceberg"."silver"."nation"
)
select * from source_batch
),  __dbt__cte__stg_region as (
with source_batch as (
    select
        r_regionkey as region_key,
        r_name as region_name
    from "iceberg"."silver"."region"
)
select * from source_batch
) select
    e.supp_key,
    e.supp_name, e.phone, e.act_balance, n.nation_name, r.region_name,
    cast(e.ingest_date as timestamp(6)) as batch_updated_at
from __dbt__cte__stg_supplier e
left join __dbt__cte__stg_nation n on e.nation_key = n.nation_key
left join __dbt__cte__stg_region r on n.region_key = r.region_key
    ) sbq



    );

  
  