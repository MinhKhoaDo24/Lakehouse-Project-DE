
    
    

with all_values as (

    select
        order_priority as value_field,
        count(*) as n_records

    from "iceberg"."gold"."dim_orders"
    group by order_priority

)

select *
from all_values
where value_field not in (
    '1-URGENT','2-HIGH','3-MEDIUM','4-NOT SPECIFIED','5-LOW'
)


