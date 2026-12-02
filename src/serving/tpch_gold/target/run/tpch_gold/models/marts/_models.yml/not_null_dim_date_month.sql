
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select month
from "iceberg"."gold"."dim_date"
where month is null



  
  
      
    ) dbt_internal_test