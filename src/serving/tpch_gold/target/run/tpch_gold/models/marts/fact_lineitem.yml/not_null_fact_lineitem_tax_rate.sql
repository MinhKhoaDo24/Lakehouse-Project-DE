
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select tax_rate
from "iceberg"."gold"."fact_lineitem"
where tax_rate is null



  
  
      
    ) dbt_internal_test