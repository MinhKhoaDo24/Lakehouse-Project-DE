

select
    cast(dbt_scd_id as varchar) as supp_fact_key,
    supp_key,
    supp_name,
    phone,
    act_balance,
    nation_name,
    region_name,
    cast(dbt_valid_from as date) as valid_from,
    cast(dbt_valid_to as date) as valid_to,
    dbt_valid_to is null as is_current
from "iceberg"."gold_history"."snap_supplier"

where cast(dbt_valid_from as date) = date '1995-01-01'
   or cast(dbt_valid_to as date) = date '1995-01-01'
