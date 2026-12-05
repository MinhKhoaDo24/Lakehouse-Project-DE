
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select line_number
from "iceberg"."gold_work"."int_lineitem_enriched"
where line_number is null



  
  
      
    ) dbt_internal_test