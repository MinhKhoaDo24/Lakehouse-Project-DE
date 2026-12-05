
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select cust_key
from "iceberg"."gold"."dim_customer"
where cust_key is null



  
  
      
    ) dbt_internal_test