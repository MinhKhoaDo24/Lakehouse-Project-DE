
    
    

select
    order_fact_key as unique_field,
    count(*) as n_records

from "iceberg"."gold"."dim_orders"
where order_fact_key is not null
group by order_fact_key
having count(*) > 1


