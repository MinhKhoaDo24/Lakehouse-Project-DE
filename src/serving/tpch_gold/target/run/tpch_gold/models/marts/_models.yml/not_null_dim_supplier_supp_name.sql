
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select supp_name
from "iceberg"."gold"."dim_supplier"
where supp_name is null



  
  
      
    ) dbt_internal_test