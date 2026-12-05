
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select net_revenue_amt
from "iceberg"."gold"."fact_lineitem"
where net_revenue_amt is null



  
  
      
    ) dbt_internal_test