
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select retail_price
from "iceberg"."gold"."dim_part"
where retail_price is null



  
  
      
    ) dbt_internal_test