
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select act_balance
from "iceberg"."gold"."dim_supplier"
where act_balance is null



  
  
      
    ) dbt_internal_test