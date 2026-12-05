
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select unit_supply_cost
from "iceberg"."gold"."fact_lineitem"
where unit_supply_cost is null



  
  
      
    ) dbt_internal_test