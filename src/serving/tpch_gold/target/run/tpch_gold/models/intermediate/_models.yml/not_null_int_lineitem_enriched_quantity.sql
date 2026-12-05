
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select quantity
from "iceberg"."gold_work"."int_lineitem_enriched"
where quantity is null



  
  
      
    ) dbt_internal_test