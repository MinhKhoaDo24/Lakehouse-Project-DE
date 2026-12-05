
  
    

    create table "iceberg"."gold_work"."int_lineitem_enriched"
      
      WITH (format = 'PARQUET',
  format_version = 2,
  compression_codec = 'ZSTD')
    as (
      with  __dbt__cte__stg_lineitem as (
with source_batch as (
    select
        l_orderkey as order_key,
        l_partkey as part_key,
        l_suppkey as supp_key,
        l_linenumber as line_number,
        l_quantity as quantity,
        l_extendedprice as gross_revenue_amt,
        l_discount as discount_rate,
        l_tax as tax_rate,
        l_returnflag as return_flag,
        l_linestatus as line_status,
        l_shipdate as ship_date,
        l_commitdate as commit_date,
        l_receiptdate as receipt_date,
        order_date
    from "iceberg"."silver"."lineitem"
    where order_date = date '1995-01-01'
)
select * from source_batch
),  __dbt__cte__stg_orders as (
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
),  __dbt__cte__stg_partsupp as (
with source_batch as (
    select
        ps_partkey as part_key,
        ps_suppkey as supp_key,
        ps_availqty as available_quantity,
        ps_supplycost as unit_supply_cost,
        ingest_date
    from "iceberg"."silver"."partsupp"
    where ingest_date = date '1995-01-01'
)
select * from source_batch
), joined as (
    select
        cast(lower(to_hex(sha256(to_utf8(concat_ws('|', cast(l.order_key as varchar), cast(l.line_number as varchar)))))) as varchar) as line_item_key,
        od.order_fact_key,
        l.line_number,
        c.cust_fact_key,
        s.supp_fact_key,
        p.part_fact_key,
        d_order.date_key as order_date_key,
        d_ship.date_key as ship_date_key,
        d_commit.date_key as commit_date_key,
        d_receipt.date_key as receipt_date_key,
        l.quantity,
        l.discount_rate,
        l.tax_rate,
        ps.unit_supply_cost,
        l.gross_revenue_amt,
        cast(l.gross_revenue_amt * l.discount_rate as decimal(32,4)) as discount_amt,
        cast(l.gross_revenue_amt * (decimal '1.00' - l.discount_rate) as decimal(32,4)) as net_revenue_amt,
        cast(ps.unit_supply_cost * l.quantity as decimal(32,4)) as cogs_amt,
        l.order_date
    from __dbt__cte__stg_lineitem l
    left join __dbt__cte__stg_orders o
        on l.order_key = o.order_key 
        and l.order_date = o.order_date 
    left join __dbt__cte__stg_partsupp ps
        on l.part_key = ps.part_key 
        and l.supp_key = ps.supp_key
        and ps.ingest_date = l.order_date  
    left join "iceberg"."gold"."dim_orders" od 
        on l.order_key = od.order_key
    left join "iceberg"."gold"."dim_customer" c
        on o.cust_key = c.cust_key 
        and l.order_date >= c.valid_from 
        and (c.valid_to is null or l.order_date < c.valid_to)
    left join "iceberg"."gold"."dim_supplier" s
        on l.supp_key = s.supp_key 
        and l.order_date >= s.valid_from 
        and (s.valid_to is null or l.order_date < s.valid_to)
    left join "iceberg"."gold"."dim_part" p
        on l.part_key = p.part_key 
        and l.order_date >= p.valid_from 
        and (p.valid_to is null or l.order_date < p.valid_to)
    left join "iceberg"."gold"."dim_date" d_order 
        on l.order_date = d_order.full_date
    left join "iceberg"."gold"."dim_date" d_ship 
        on l.ship_date = d_ship.full_date
    left join "iceberg"."gold"."dim_date" d_commit 
        on l.commit_date = d_commit.full_date
    left join "iceberg"."gold"."dim_date" d_receipt 
        on l.receipt_date = d_receipt.full_date
)
select
    line_item_key, order_fact_key, line_number, cust_fact_key, supp_fact_key, part_fact_key,
    order_date_key, ship_date_key, commit_date_key, receipt_date_key,
    quantity, discount_rate, tax_rate, unit_supply_cost, gross_revenue_amt,
    discount_amt, net_revenue_amt, cogs_amt,
    cast(net_revenue_amt - cogs_amt as decimal(32,4)) as gross_profit_amt,
    order_date
from joined
    );

  