
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select ship_priority
from "iceberg"."gold"."dim_orders"
where ship_priority is null



  
  
      
    ) dbt_internal_test