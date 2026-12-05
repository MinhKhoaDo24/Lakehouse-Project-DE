
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select day_name
from "iceberg"."gold"."dim_date"
where day_name is null



  
  
      
    ) dbt_internal_test