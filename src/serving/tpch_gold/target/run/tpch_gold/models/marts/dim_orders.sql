
  
    

    create table "iceberg"."gold"."dim_orders"
      
      WITH (format = 'PARQUET',
  format_version = 2,
  compression_codec = 'ZSTD')
    as (
      

with __dbt__cte__stg_orders as (
with source_batch as (
    select
        o_orderkey as order_key,
        o_custkey as cust_key,
        o_orderstatus as order_status,
        o_totalprice as order_totalprice,
        o_orderdate as source_order_date,
        o_orderpriority as order_priority,
        o_clerk as clerk,
        o_shippriority as ship_priority,
        order_date
    from "iceberg"."silver"."orders"
    where order_date = date '1995-01-01'
)
select * from source_batch
) select
    lower(to_hex(sha256(to_utf8(cast(order_key as varchar)))))
        as order_fact_key,
    order_key,
    order_status,
    order_priority,
    ship_priority

from __dbt__cte__stg_orders
    );

  