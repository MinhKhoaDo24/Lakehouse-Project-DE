
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select commit_date_key
from "iceberg"."gold"."fact_lineitem"
where commit_date_key is null



  
  
      
    ) dbt_internal_test