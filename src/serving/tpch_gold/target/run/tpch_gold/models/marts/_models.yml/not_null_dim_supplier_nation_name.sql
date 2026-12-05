
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select nation_name
from "iceberg"."gold"."dim_supplier"
where nation_name is null



  
  
      
    ) dbt_internal_test