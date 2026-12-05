
    
    

select
    supp_fact_key as unique_field,
    count(*) as n_records

from "iceberg"."gold"."dim_supplier"
where supp_fact_key is not null
group by supp_fact_key
having count(*) > 1


