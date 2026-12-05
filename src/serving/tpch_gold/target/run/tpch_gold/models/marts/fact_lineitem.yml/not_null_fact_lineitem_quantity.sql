
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select quantity
from "iceberg"."gold"."fact_lineitem"
where quantity is null



  
  
      
    ) dbt_internal_test