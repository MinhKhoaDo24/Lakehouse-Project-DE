
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select order_date
from "iceberg"."gold_work"."int_lineitem_enriched"
where order_date is null



  
  
      
    ) dbt_internal_test