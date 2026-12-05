
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select supp_key
from "iceberg"."gold"."dim_supplier"
where supp_key is null



  
  
      
    ) dbt_internal_test