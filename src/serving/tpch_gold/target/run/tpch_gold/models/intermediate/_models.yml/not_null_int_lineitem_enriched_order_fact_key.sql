
    
    select
      count(*) as failures,
      count(*) != 0 as should_warn,
      count(*) != 0 as should_error
    from (
      
    
  
    
    



select order_fact_key
from "iceberg"."gold_work"."int_lineitem_enriched"
where order_fact_key is null



  
  
      
    ) dbt_internal_test