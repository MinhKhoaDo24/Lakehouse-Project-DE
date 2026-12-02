
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select year_of_week
from "iceberg"."gold"."dim_date"
where year_of_week is null



  
  
      
    ) dbt_internal_test