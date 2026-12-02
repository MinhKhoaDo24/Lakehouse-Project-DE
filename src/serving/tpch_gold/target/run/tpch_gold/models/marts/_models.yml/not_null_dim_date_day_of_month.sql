
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select day_of_month
from "iceberg"."gold"."dim_date"
where day_of_month is null



  
  
      
    ) dbt_internal_test