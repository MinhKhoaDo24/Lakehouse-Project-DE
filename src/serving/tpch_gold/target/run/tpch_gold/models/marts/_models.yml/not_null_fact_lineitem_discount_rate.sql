
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select discount_rate
from "iceberg"."gold"."fact_lineitem"
where discount_rate is null



  
  
      
    ) dbt_internal_test