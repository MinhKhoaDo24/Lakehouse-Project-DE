
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    

select
    part_fact_key as unique_field,
    count(*) as n_records

from "iceberg"."gold"."dim_part"
where part_fact_key is not null
group by part_fact_key
having count(*) > 1



  
  
      
    ) dbt_internal_test