
      
  
    

    create table "iceberg"."gold_history"."snap_customer"
      
      WITH (format = 'PARQUET',
  format_version = 2,
  compression_codec = 'ZSTD')
    as (
      
    

    select *,
        lower(to_hex(md5(to_utf8(concat(coalesce(cast(cust_key as varchar), ''), '|',coalesce(cast(batch_updated_at as varchar), '')))))) as dbt_scd_id,
        batch_updated_at as dbt_updated_at,
        batch_updated_at as dbt_valid_from,
        
  
  coalesce(nullif(batch_updated_at, batch_updated_at), null)
  as dbt_valid_to
from (
        

with __dbt__cte__stg_customer as (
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
    from "iceberg"."silver"."customer"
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
    e.cust_key,
    e.cust_name, e.address, e.phone, e.act_balance, e.mkt_segment, n.nation_name, r.region_name,
    cast(e.ingest_date as timestamp(6)) as batch_updated_at
from __dbt__cte__stg_customer e
left join __dbt__cte__stg_nation n on e.nation_key = n.nation_key
left join __dbt__cte__stg_region r on n.region_key = r.region_key
    ) sbq



    );

  
  