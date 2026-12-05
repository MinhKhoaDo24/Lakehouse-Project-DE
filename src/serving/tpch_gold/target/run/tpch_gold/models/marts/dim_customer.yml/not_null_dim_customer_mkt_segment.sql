
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select mkt_segment
from "iceberg"."gold"."dim_customer"
where mkt_segment is null



  
  
      
    ) dbt_internal_test